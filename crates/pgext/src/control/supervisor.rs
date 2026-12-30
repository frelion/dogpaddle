//! Static Supervisor BGW composition root calling
//! `dogpaddle_core::protocol::reconcile_once`.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use dogpaddle_core::ports::{ViewScheduleEntry, WorkerHost};
use dogpaddle_core::protocol::{
    ResyncBackoffState, SupervisorDeps, SupervisorObserver, reconcile_once,
};
use pgrx::bgworkers::{
    BackgroundWorker, BackgroundWorkerBuilder, BackgroundWorkerStatus, DynamicBackgroundWorker,
    SignalWakeFlags,
};
use pgrx::prelude::*;

use crate::catalog::PgCatalogRepo;
use crate::journal::FsJournalAdmin;
use crate::kernel::config::{
    configured_database, configured_max_bootstrap_workers, configured_max_journal_bytes,
    configured_max_slot_lag_bytes, configured_worker_pool_size,
};
use crate::kernel::latch::{my_proc_pid, process_sighup_if_received};
use crate::kernel::repl::LibpqWalFactory;
use crate::kernel::shmem;
use crate::kernel::spi_tx::{is_in_recovery, maybe_log_standby_snapshot, query_local_conninfos};

use super::storage::FsStateStore;

#[derive(Default)]
struct PgWorkerHost {
    decoder: Option<DynamicBackgroundWorker>,
    pool_workers: HashMap<usize, DynamicBackgroundWorker>,
    bootstrap_workers: HashMap<i64, DynamicBackgroundWorker>,
}

impl PgWorkerHost {
    fn drain_all(&mut self) {
        for (view_id, worker) in self.bootstrap_workers.drain() {
            pgrx::log!("dogpaddle: terminating bootstrap worker for view_id={view_id}");
            let _ = worker.terminate().wait_for_shutdown();
        }
        self.terminate_all_pool_workers();
        self.terminate_decoder();
    }

    fn is_handle_alive(handle: &DynamicBackgroundWorker) -> bool {
        matches!(handle.pid(), Ok(_) | Err(BackgroundWorkerStatus::NotYetStarted))
    }
}

impl WorkerHost for PgWorkerHost {
    fn is_decoder_running(&mut self) -> bool {
        match self.decoder.as_ref() {
            None => false,
            Some(w) if Self::is_handle_alive(w) => true,
            Some(_) => {
                self.decoder = None;
                false
            }
        }
    }

    fn spawn_decoder(&mut self) {
        match BackgroundWorkerBuilder::new("dogpaddle decoder")
            .set_type("dogpaddle decoder")
            .set_library("dogpaddle")
            .set_function("dogpaddle_decoder_main")
            .enable_spi_access()
            .set_restart_time(None)
            .set_notify_pid(my_proc_pid())
            .load_dynamic()
        {
            Ok(handle) => {
                pgrx::log!("dogpaddle: launched shared decoder BGW");
                self.decoder = Some(handle);
            }
            Err(err) => {
                pgrx::warning!("dogpaddle: failed to launch shared decoder BGW: {err:?}");
            }
        }
    }

    fn terminate_decoder(&mut self) {
        if let Some(decoder) = self.decoder.take() {
            pgrx::log!("dogpaddle: terminating shared decoder BGW");
            let _ = decoder.terminate().wait_for_shutdown();
        }
    }

    fn is_pool_worker_running(&mut self, shard_id: usize) -> bool {
        match self.pool_workers.get(&shard_id) {
            None => false,
            Some(w) if Self::is_handle_alive(w) => true,
            Some(_) => {
                self.pool_workers.remove(&shard_id);
                false
            }
        }
    }

    fn spawn_pool_worker(&mut self, shard_id: usize) {
        let name = format!("dogpaddle pool {shard_id}");
        match BackgroundWorkerBuilder::new(&name)
            .set_type("dogpaddle pool worker")
            .set_library("dogpaddle")
            .set_function("dogpaddle_pool_worker_main")
            .enable_spi_access()
            .set_restart_time(None)
            .set_argument((shard_id as i64).into_datum())
            .set_notify_pid(my_proc_pid())
            .load_dynamic()
        {
            Ok(handle) => {
                pgrx::log!("dogpaddle: launched pool worker shard={shard_id}");
                self.pool_workers.insert(shard_id, handle);
            }
            Err(err) => {
                pgrx::warning!(
                    "dogpaddle: failed to launch pool worker shard={shard_id}: {err:?}"
                );
            }
        }
    }

    fn terminate_all_pool_workers(&mut self) {
        for (shard_id, worker) in self.pool_workers.drain() {
            pgrx::log!("dogpaddle: terminating pool worker shard={shard_id}");
            let _ = worker.terminate().wait_for_shutdown();
        }
    }

    fn stale_bootstrap_ids(&self, active_ids: &HashSet<i64>) -> Vec<i64> {
        self.bootstrap_workers
            .keys()
            .copied()
            .filter(|id| !active_ids.contains(id))
            .collect()
    }

    fn running_bootstrap_count(&mut self) -> usize {
        self.bootstrap_workers
            .retain(|_, w| Self::is_handle_alive(w));
        self.bootstrap_workers.len()
    }

    fn is_bootstrap_running(&mut self, view_id: i64) -> bool {
        match self.bootstrap_workers.get(&view_id) {
            None => false,
            Some(w) if Self::is_handle_alive(w) => true,
            Some(_) => {
                self.bootstrap_workers.remove(&view_id);
                false
            }
        }
    }

    fn spawn_bootstrap(&mut self, entry: &ViewScheduleEntry) {
        let name = format!("dogpaddle bootstrap {}", entry.view_name);
        match BackgroundWorkerBuilder::new(&name)
            .set_type("dogpaddle bootstrap worker")
            .set_library("dogpaddle")
            .set_function("dogpaddle_bootstrap_worker_main")
            .enable_spi_access()
            .set_restart_time(None)
            .set_argument(entry.view_id.into_datum())
            .set_notify_pid(my_proc_pid())
            .load_dynamic()
        {
            Ok(handle) => {
                pgrx::log!(
                    "dogpaddle: launched bootstrap worker for '{}' (id={})",
                    entry.view_name,
                    entry.view_id
                );
                self.bootstrap_workers.insert(entry.view_id, handle);
            }
            Err(err) => {
                pgrx::warning!(
                    "dogpaddle: failed to launch bootstrap worker for '{}': {err:?}",
                    entry.view_name
                );
            }
        }
    }

    fn terminate_bootstrap(&mut self, view_id: i64) {
        if let Some(worker) = self.bootstrap_workers.remove(&view_id) {
            let _ = worker.terminate().wait_for_shutdown();
        }
    }
}

struct PgSupervisorObserver;

impl SupervisorObserver for PgSupervisorObserver {
    fn log(&self, msg: &str) {
        pgrx::log!("{msg}");
    }

    fn warn(&self, msg: &str) {
        pgrx::warning!("{msg}");
    }
}

/// Entry point for the static DogPaddle supervisor Background Worker.
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn dogpaddle_supervisor_main(_arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);

    let dbname = configured_database();
    BackgroundWorker::connect_worker_to_spi(Some(&dbname), None);

    let pid = std::process::id() as i32;
    shmem::set_supervisor_started(pid);
    pgrx::log!(
        "dogpaddle: supervisor BGW started (pid={pid}, database={dbname}, pool_size={})",
        configured_worker_pool_size()
    );

    let mut conn_infos = if is_in_recovery() {
        pgrx::log!("dogpaddle: standby recovery in progress; supervisor standing by");
        None
    } else {
        match query_local_conninfos(&dbname) {
            Ok(info) => Some(info),
            Err(err) => {
                pgrx::warning!("dogpaddle: failed to query local PG settings: {err}");
                None
            }
        }
    };

    let mut host = PgWorkerHost::default();
    let catalog = PgCatalogRepo;
    let observer = PgSupervisorObserver;
    let mut backoff = ResyncBackoffState::default();
    let mut last_epoch = shmem::catalog_epoch();

    while BackgroundWorker::wait_latch(Some(Duration::from_millis(150))) {
        process_sighup_if_received();

        if is_in_recovery() {
            host.drain_all();
            continue;
        }
        if conn_infos.is_none() {
            match query_local_conninfos(&dbname) {
                Ok(info) => {
                    pgrx::log!("dogpaddle: promoted out of recovery; supervisor activating");
                    conn_infos = Some(info);
                }
                Err(err) => {
                    pgrx::warning!("dogpaddle: failed to query local PG settings: {err}");
                    continue;
                }
            }
        }

        let current_epoch = shmem::catalog_epoch();
        if current_epoch != last_epoch {
            last_epoch = current_epoch;
        }

        if let Some(ref info) = conn_infos {
            let slots = LibpqWalFactory {
                repl_conninfo: info.repl_conninfo.clone(),
            };
            let store = FsStateStore::from_config(&info.data_directory);
            let journal = FsJournalAdmin::new(store.journal_dir());
            let mut deps = SupervisorDeps {
                catalog: &catalog,
                workers: &mut host,
                slots: &slots,
                publications: &catalog,
                journal: &journal,
                state_store: &store,
                observer: &observer,
                max_slot_lag_bytes: configured_max_slot_lag_bytes(),
                max_journal_bytes: configured_max_journal_bytes(),
                pool_size: configured_worker_pool_size(),
                max_bootstrap_workers: configured_max_bootstrap_workers(),
            };
            reconcile_once(&mut deps, &mut backoff);
            if host.running_bootstrap_count() > 0
                || (host.is_decoder_running() && shmem::journal_flushed_lsn() == 0)
            {
                maybe_log_standby_snapshot(1);
            }
        }
    }

    pgrx::log!("dogpaddle: supervisor BGW received shutdown signal, stopping workers");
    host.drain_all();
    shmem::set_supervisor_stopped();
    pgrx::log!("dogpaddle: supervisor BGW exited cleanly");
}
