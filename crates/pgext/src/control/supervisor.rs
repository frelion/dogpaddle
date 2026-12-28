//! Static Supervisor BGW composition root calling
//! `dogpaddle_core::protocol::reconcile_once`.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use dogpaddle_core::ports::{ViewScheduleEntry, WorkerHost};
use dogpaddle_core::protocol::{SupervisorDeps, SupervisorObserver, reconcile_once};
use pgrx::bgworkers::{
    BackgroundWorker, BackgroundWorkerBuilder, BackgroundWorkerStatus, DynamicBackgroundWorker,
    SignalWakeFlags,
};
use pgrx::prelude::*;

use crate::catalog::PgCatalogRepo;
use crate::journal::FsJournalAdmin;
use crate::kernel::config::{
    configured_database, configured_max_journal_bytes, configured_max_slot_lag_bytes,
};
use crate::kernel::latch::{my_proc_pid, process_sighup_if_received};
use crate::kernel::repl::LibpqWalFactory;
use crate::kernel::shmem;
use crate::kernel::spi_tx::query_local_conninfos;

use super::storage::FsStateStore;

#[derive(Default)]
struct PgWorkerHost {
    decoder: Option<DynamicBackgroundWorker>,
    workers: HashMap<i64, DynamicBackgroundWorker>,
}

impl PgWorkerHost {
    fn drain_all(&mut self) {
        for (view_id, worker) in self.workers.drain() {
            pgrx::log!("dogpaddle: terminating view worker for view_id={view_id}");
            let _ = worker.terminate().wait_for_shutdown();
        }
        self.terminate_decoder();
    }
}

impl WorkerHost for PgWorkerHost {
    fn is_decoder_running(&mut self) -> bool {
        match self.decoder.as_ref() {
            None => false,
            Some(w) => match w.pid() {
                Ok(_) | Err(BackgroundWorkerStatus::NotYetStarted) => true,
                Err(_) => {
                    self.decoder = None;
                    false
                }
            },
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

    fn stale_ids(&self, active_ids: &HashSet<i64>) -> Vec<i64> {
        self.workers
            .keys()
            .copied()
            .filter(|id| !active_ids.contains(id))
            .collect()
    }

    fn is_running(&mut self, view_id: i64) -> bool {
        match self.workers.get(&view_id) {
            None => false,
            Some(w) => match w.pid() {
                Ok(_) | Err(BackgroundWorkerStatus::NotYetStarted) => true,
                Err(_) => {
                    self.workers.remove(&view_id);
                    false
                }
            },
        }
    }

    fn spawn(&mut self, entry: &ViewScheduleEntry) {
        let worker_name = format!("dogpaddle view {}", entry.view_name);
        match BackgroundWorkerBuilder::new(&worker_name)
            .set_type("dogpaddle view worker")
            .set_library("dogpaddle")
            .set_function("dogpaddle_view_worker_main")
            .enable_spi_access()
            .set_restart_time(None)
            .set_argument(entry.view_id.into_datum())
            .set_notify_pid(my_proc_pid())
            .load_dynamic()
        {
            Ok(handle) => {
                pgrx::log!(
                    "dogpaddle: launched dynamic view worker for '{}' (id={})",
                    entry.view_name,
                    entry.view_id
                );
                self.workers.insert(entry.view_id, handle);
            }
            Err(err) => {
                pgrx::warning!(
                    "dogpaddle: failed to launch view worker for '{}': {err:?}",
                    entry.view_name
                );
            }
        }
    }

    fn terminate(&mut self, view_id: i64) {
        if let Some(worker) = self.workers.remove(&view_id) {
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
    pgrx::log!("dogpaddle: supervisor BGW started (pid={pid}, database={dbname})");

    let conn_infos = match query_local_conninfos(&dbname) {
        Ok(info) => Some(info),
        Err(err) => {
            pgrx::warning!("dogpaddle: failed to query local PG settings: {err}");
            None
        }
    };

    let mut host = PgWorkerHost::default();
    let catalog = PgCatalogRepo;
    let observer = PgSupervisorObserver;
    let mut last_epoch = shmem::catalog_epoch();

    while BackgroundWorker::wait_latch(Some(Duration::from_millis(150))) {
        process_sighup_if_received();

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
            };
            reconcile_once(&mut deps);
        }
    }

    pgrx::log!("dogpaddle: supervisor BGW received shutdown signal, stopping workers");
    host.drain_all();
    shmem::set_supervisor_stopped();
    pgrx::log!("dogpaddle: supervisor BGW exited cleanly");
}
