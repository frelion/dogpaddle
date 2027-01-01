//! Static Supervisor BGW composition root calling
//! `dogpaddle_core::protocol::reconcile_once`.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use dogpaddle_core::ports::{ViewScheduleEntry, WorkerHost};
use dogpaddle_core::protocol::{
    ResyncBackoffState, SupervisorDeps, SupervisorObserver, reconcile_once,
};
use pgrx::bgworkers::{
    BackgroundWorker, BackgroundWorkerBuilder, BackgroundWorkerStatus, DynamicBackgroundWorker,
    SignalWakeFlags,
};
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

use crate::catalog::PgCatalogRepo;
use crate::journal::FsJournalAdmin;
use crate::kernel::config::{
    configured_database, configured_enabled, configured_max_bootstrap_workers,
    configured_max_journal_bytes, configured_max_slot_lag_bytes, configured_worker_pool_size,
};
use crate::kernel::latch::{my_proc_pid, process_procsignal_barrier, process_sighup_if_received};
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

fn spawn_dynamic_bgw(
    name: &str,
    bgw_type: &str,
    func: &str,
    arg: Option<pg_sys::Datum>,
) -> Option<DynamicBackgroundWorker> {
    let mut builder = BackgroundWorkerBuilder::new(name)
        .set_type(bgw_type)
        .set_library("dogpaddle")
        .set_function(func)
        .enable_spi_access()
        .set_restart_time(None)
        .set_notify_pid(my_proc_pid());
    if arg.is_some() {
        builder = builder.set_argument(arg);
    }
    match builder.load_dynamic() {
        Ok(handle) => {
            pgrx::log!("dogpaddle: launched {name}");
            Some(handle)
        }
        Err(err) => {
            pgrx::warning!("dogpaddle: failed to launch {name}: {err:?}");
            None
        }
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
        self.decoder = spawn_dynamic_bgw(
            "dogpaddle decoder",
            "dogpaddle decoder",
            "dogpaddle_decoder_main",
            None,
        );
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
        if let Some(handle) = spawn_dynamic_bgw(
            &name,
            "dogpaddle pool worker",
            "dogpaddle_pool_worker_main",
            (shard_id as i64).into_datum(),
        ) {
            self.pool_workers.insert(shard_id, handle);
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
        if let Some(handle) = spawn_dynamic_bgw(
            &name,
            "dogpaddle bootstrap worker",
            "dogpaddle_bootstrap_worker_main",
            entry.view_id.into_datum(),
        ) {
            self.bootstrap_workers.insert(entry.view_id, handle);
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

fn spawn_supervisor() -> Option<DynamicBackgroundWorker> {
    spawn_dynamic_bgw(
        "dogpaddle supervisor",
        "dogpaddle supervisor",
        "dogpaddle_supervisor_main",
        None,
    )
}

fn stop_supervisor(slot: &mut Option<(String, DynamicBackgroundWorker)>, reason: &str) {
    let Some((db, handle)) = slot.take() else {
        return;
    };
    let sup_pid = handle.pid().ok();
    pgrx::log!("dogpaddle: launcher stopping supervisor for database '{db}' ({reason})");
    // DB-less launcher leaves SIGUSR1 ignored (no InitProcess/MyProc), so
    // WaitForBackgroundWorkerShutdown() can miss wakeup; poll shmem PID instead.
    let _ = handle.terminate();
    let Some(pid) = sup_pid else {
        return;
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while shmem::supervisor_pid() == pid
        && !BackgroundWorker::sigterm_received()
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(25));
    }
}

/// Entry point for the static DB-less DogPaddle launcher BGW.
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn dogpaddle_launcher_main(_arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);
    pgrx::log!("dogpaddle: launcher BGW started (pid={})", std::process::id());

    let mut supervisor: Option<(String, DynamicBackgroundWorker)> = None;
    let mut last_spawn_at: Option<Instant> = None;

    while BackgroundWorker::wait_latch(Some(Duration::from_millis(150))) {
        process_sighup_if_received();
        if let Some((_, handle)) = supervisor.as_ref()
            && !PgWorkerHost::is_handle_alive(handle)
        {
            supervisor = None;
        }
        if !configured_enabled() {
            stop_supervisor(&mut supervisor, "maintenance mode enabled");
            last_spawn_at = None;
            continue;
        }
        let dbname = configured_database();
        if let Some((cur_db, _)) = supervisor.as_ref()
            && cur_db != &dbname
        {
            stop_supervisor(&mut supervisor, "dogpaddle.database changed");
            last_spawn_at = None;
        }
        let cooldown_ok = last_spawn_at.is_none_or(|t| t.elapsed() >= Duration::from_secs(2));
        if supervisor.is_none() && cooldown_ok {
            last_spawn_at = Some(Instant::now());
            supervisor = spawn_supervisor().map(|h| (dbname, h));
        }
    }

    stop_supervisor(&mut supervisor, "shutdown signal");
    pgrx::log!("dogpaddle: launcher BGW exited cleanly");
}

/// Entry point for the dynamic per-database DogPaddle supervisor Background Worker.
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn dogpaddle_supervisor_main(_arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);
    process_sighup_if_received();
    if !configured_enabled() {
        pgrx::log!("dogpaddle: supervisor exiting immediately (dogpaddle.enabled = off)");
        return;
    }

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
    let mut last_orphan_check = Instant::now() - Duration::from_secs(60);

    while BackgroundWorker::wait_latch(Some(Duration::from_millis(150))) {
        process_sighup_if_received();
        process_procsignal_barrier();
        if !configured_enabled() || configured_database() != dbname {
            pgrx::log!("dogpaddle: supervisor draining connections due to config reload");
            break;
        }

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
            let store = FsStateStore::for_db(
                &info.data_directory,
                info.db_oid,
                info.use_legacy_storage,
            );
            let journal = FsJournalAdmin::new(store.journal_dir());
            let mut deps = SupervisorDeps {
                catalog: &catalog,
                workers: &mut host,
                slots: &slots,
                publications: &catalog,
                journal: &journal,
                state_store: &store,
                observer: &observer,
                slot_name: &info.shared_slot_name,
                max_slot_lag_bytes: configured_max_slot_lag_bytes(),
                max_journal_bytes: configured_max_journal_bytes(),
                pool_size: configured_worker_pool_size(),
                max_bootstrap_workers: configured_max_bootstrap_workers(),
            };
            reconcile_once(&mut deps, &mut backoff);
            if last_orphan_check.elapsed() >= Duration::from_secs(60) {
                last_orphan_check = Instant::now();
                warn_orphan_cluster_slots(configured_max_slot_lag_bytes());
            }
            if host.running_bootstrap_count() > 0
                || (host.is_decoder_running() && shmem::journal_flushed_lsn() == 0)
            {
                maybe_log_standby_snapshot(1);
            }
        }
    }

    pgrx::log!("dogpaddle: supervisor BGW stopping workers and releasing DB connection");
    host.drain_all();
    shmem::reset_journal_flushed_lsn();
    shmem::reset_decoder_safe_lsn();
    shmem::set_supervisor_stopped(pid);
    pgrx::log!("dogpaddle: supervisor BGW exited cleanly");
}

fn warn_orphan_cluster_slots(max_slot_lag_bytes: Option<i64>) {
    let threshold = max_slot_lag_bytes
        .map(|b| (b / 2).max(1))
        .unwrap_or(512 * 1024 * 1024);
    let Ok(orphans) = crate::kernel::spi_tx::run_bgw_tx_fallible(|| {
        Spi::connect(|client| {
            let has_view = client
                .select(
                    "SELECT to_regclass('dogpaddle.cluster_slots') IS NOT NULL",
                    Some(1),
                    &[],
                )?
                .next()
                .and_then(|r| r.get::<bool>(1).ok().flatten())
                .unwrap_or(false);
            if !has_view {
                return Ok::<_, spi::Error>(Vec::new());
            }
            let rows = client.select(
                "SELECT slot_name, COALESCE(database, '<dropped>'), retained_wal_bytes, lifecycle_state
                 FROM dogpaddle.cluster_slots
                 WHERE is_orphan
                   AND retained_wal_bytes > $1",
                None,
                &[DatumWithOid::from(threshold)],
            )?;
            let mut out = Vec::new();
            for row in rows {
                if let (Some(slot), Some(db), Some(bytes), Some(state)) = (
                    row.get::<String>(1)?,
                    row.get::<String>(2)?,
                    row.get::<i64>(3)?,
                    row.get::<String>(4)?,
                ) {
                    out.push((slot, db, bytes, state));
                }
            }
            Ok::<_, spi::Error>(out)
        })
        .map_err(|e| e.to_string())
    }) else {
        return;
    };
    for (slot, db, bytes, state) in orphans {
        pgrx::warning!(
            "dogpaddle: orphan replication slot '{slot}' ({state}, database='{db}') is retaining {bytes} bytes of WAL; inspect dogpaddle.cluster_slots or call dogpaddle.drop_orphan_slots()"
        );
    }
}
