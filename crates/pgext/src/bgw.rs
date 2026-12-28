//! PostgreSQL 18 Background Workers:
//! - Static **Supervisor BGW** (`dogpaddle_supervisor_main`): reconciles
//!   `dogpaddle.views` and supervises one dynamic View BGW per active streaming
//!   table; cleans up slots/workers on `dropping`, `invalid`, and `refresh_requested`.
//! - Dynamic **View BGW** (`dogpaddle_view_worker_main`): owns one streaming
//!   table's `libpq` logical replication connection, isolated DBSP worker
//!   thread (`CircuitKind::DynamicPlan`), cold-start snapshot alignment, and
//!   atomic SPI delta commits.

use std::collections::HashMap;
use std::ffi::{CString, c_int};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use dogpaddle_engine::{
    CircuitKind, EngineCommand, EngineConfig, EngineEvent, EngineHandle, PgOutputMessage,
    StorageSpec, Uuid, decode_pgoutput,
};
use pgrx::bgworkers::{
    BackgroundWorker, BackgroundWorkerBuilder, DynamicBackgroundWorker, SignalWakeFlags,
};
use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};
use pgrx::prelude::*;

use crate::apply::{self, DecodedPlanDml, MappedSourceRelation};
use crate::catalog::{self, ViewRecord, ViewScheduleEntry};
use crate::repl::{CopyMessage, PgConn, format_lsn, parse_lsn};
use crate::shmem;

static GUC_ENABLED: GucSetting<bool> = GucSetting::<bool>::new(true);
static GUC_DATABASE: GucSetting<Option<CString>> =
    GucSetting::<Option<CString>>::new(Some(c"postgres"));
static GUC_STORAGE_DIR: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static GUC_MIN_SPILL_BYTES: GucSetting<i32> = GucSetting::<i32>::new(65_536);
static GUC_MAX_RSS_MB: GucSetting<i32> = GucSetting::<i32>::new(512);
static GUC_CHECKPOINT_INTERVAL_TX: GucSetting<i32> = GucSetting::<i32>::new(100);
static GUC_CHECKPOINT_INTERVAL_SEC: GucSetting<i32> = GucSetting::<i32>::new(30);
static GUC_MAX_SLOT_LAG_KB: GucSetting<i32> = GucSetting::<i32>::new(1_048_576);

/// Register DogPaddle GUCs and the static supervisor Background Worker during
/// `_PG_init`.
pub fn register_gucs_and_supervisor() {
    GucRegistry::define_bool_guc(
        c"dogpaddle.enabled",
        c"Enable the DogPaddle supervisor background worker.",
        c"When disabled, the DogPaddle supervisor background worker will not be launched.",
        &GUC_ENABLED,
        GucContext::Postmaster,
        GucFlags::default(),
    );

    GucRegistry::define_string_guc(
        c"dogpaddle.database",
        c"Default database for DogPaddle background workers.",
        c"Database name that the DogPaddle supervisor and view workers connect to.",
        &GUC_DATABASE,
        GucContext::Postmaster,
        GucFlags::default(),
    );

    GucRegistry::define_string_guc(
        c"dogpaddle.storage_dir",
        c"Directory for DBSP disk spill files and checkpoints.",
        c"When unset or empty, defaults to <data_directory>/dogpaddle_state.",
        &GUC_STORAGE_DIR,
        GucContext::Postmaster,
        GucFlags::default(),
    );

    GucRegistry::define_int_guc(
        c"dogpaddle.min_spill_bytes",
        c"Minimum DBSP batch size in bytes before spilling to disk.",
        c"Set to 0 to spill eagerly; higher values keep small batches in RAM.",
        &GUC_MIN_SPILL_BYTES,
        0,
        i32::MAX,
        GucContext::Sighup,
        GucFlags::default(),
    );

    GucRegistry::define_int_guc(
        c"dogpaddle.max_rss_mb",
        c"Soft RSS memory limit in MiB per View BGW DBSP runtime (0 disables).",
        c"Passed to DBSP Runtime::max_rss_bytes to prevent OOM crashes inside PostgreSQL.",
        &GUC_MAX_RSS_MB,
        0,
        1_048_576,
        GucContext::Sighup,
        GucFlags::default(),
    );

    GucRegistry::define_int_guc(
        c"dogpaddle.checkpoint_interval_tx",
        c"Number of source transactions between DBSP checkpoints (0 disables count trigger).",
        c"After this many committed source transactions, the View BGW persists a DBSP checkpoint and advances slot confirmed_flush_lsn.",
        &GUC_CHECKPOINT_INTERVAL_TX,
        0,
        1_000_000,
        GucContext::Sighup,
        GucFlags::default(),
    );

    GucRegistry::define_int_guc(
        c"dogpaddle.checkpoint_interval_sec",
        c"Seconds between DBSP checkpoints when uncheckpointed transactions exist (0 disables time trigger).",
        c"Limits replay work on restart and bounds WAL retention even on low-traffic tables.",
        &GUC_CHECKPOINT_INTERVAL_SEC,
        0,
        86_400,
        GucContext::Sighup,
        GucFlags::default(),
    );

    GucRegistry::define_int_guc(
        c"dogpaddle.max_slot_lag_kb",
        c"Maximum allowed WAL lag in KiB per replication slot before tripping the circuit breaker (0 disables).",
        c"If a streaming table's replication slot retains more WAL than this limit, the supervisor stops its worker, drops the slot, and marks the view error.",
        &GUC_MAX_SLOT_LAG_KB,
        0,
        i32::MAX,
        GucContext::Sighup,
        GucFlags::default(),
    );

    if !GUC_ENABLED.get() {
        pgrx::log!("dogpaddle: supervisor disabled via dogpaddle.enabled = off");
        return;
    }

    BackgroundWorkerBuilder::new("dogpaddle supervisor")
        .set_type("dogpaddle supervisor")
        .set_library("dogpaddle")
        .set_function("dogpaddle_supervisor_main")
        .enable_spi_access()
        .set_restart_time(Some(Duration::from_secs(2)))
        .load();
}

fn configured_database() -> String {
    GUC_DATABASE
        .get()
        .and_then(|s| s.into_string().ok())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "postgres".to_string())
}

fn resolve_view_storage_dir(data_directory: &str, view_id: i64) -> PathBuf {
    let base = GUC_STORAGE_DIR
        .get()
        .and_then(|s| s.into_string().ok())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(data_directory).join("dogpaddle_state"));
    base.join(format!("view_{view_id}"))
}

fn remove_view_storage_dir(dir: &Path) {
    match std::fs::remove_dir_all(dir) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => pgrx::warning!(
            "dogpaddle: failed to remove storage directory '{}': {e}",
            dir.display()
        ),
    }
}

fn configured_min_spill_bytes() -> u64 {
    GUC_MIN_SPILL_BYTES.get().max(0) as u64
}

fn configured_max_rss_bytes() -> Option<u64> {
    let mb = GUC_MAX_RSS_MB.get();
    if mb > 0 {
        Some((mb as u64) * 1024 * 1024)
    } else {
        None
    }
}

fn configured_checkpoint_interval_tx() -> u64 {
    GUC_CHECKPOINT_INTERVAL_TX.get().max(0) as u64
}

fn configured_checkpoint_interval_sec() -> u64 {
    GUC_CHECKPOINT_INTERVAL_SEC.get().max(0) as u64
}

fn configured_max_slot_lag_bytes() -> Option<i64> {
    let kb = GUC_MAX_SLOT_LAG_KB.get();
    if kb > 0 {
        Some((kb as i64) * 1024)
    } else {
        None
    }
}

struct LocalConnInfos {
    wal_level: String,
    data_directory: String,
    repl_conninfo: String,
    sql_conninfo: String,
}

fn query_local_conninfos(dbname: &str) -> Result<LocalConnInfos, String> {
    let (wal_level, data_directory, port, sock_dirs, user) = run_bgw_tx_fallible(|| {
        let wal_level: String = Spi::get_one("SHOW wal_level")
            .map_err(|e| e.to_string())?
            .unwrap_or_default();
        let data_directory: String = Spi::get_one("SHOW data_directory")
            .map_err(|e| e.to_string())?
            .unwrap_or_default();
        let port: String = Spi::get_one("SHOW port")
            .map_err(|e| e.to_string())?
            .unwrap_or_default();
        let sock_dirs: String = Spi::get_one("SHOW unix_socket_directories")
            .map_err(|e| e.to_string())?
            .unwrap_or_default();
        let user: String = Spi::get_one("SELECT current_user::text")
            .map_err(|e| e.to_string())?
            .unwrap_or_default();
        Ok((wal_level, data_directory, port, sock_dirs, user))
    })?;

    let host = sock_dirs
        .split(',')
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("127.0.0.1");

    let sql_conninfo = format!("host={host} port={port} dbname={dbname} user={user}");
    let repl_conninfo = format!("{sql_conninfo} replication=database");

    Ok(LocalConnInfos {
        wal_level,
        data_directory,
        repl_conninfo,
        sql_conninfo,
    })
}

/// Execute a PostgreSQL BGW transaction that commits iff `f` returns `Ok(T)`,
/// and explicitly aborts (rolling back all partial SPI mutations) if `f`
/// returns `Err(String)` or raises a PostgreSQL `ERROR`.
fn run_bgw_tx_fallible<T, F>(f: F) -> Result<T, String>
where
    F: FnOnce() -> Result<T, String>,
{
    // SAFETY: called strictly on a registered BGW main thread outside any active transaction.
    unsafe {
        pg_sys::SetCurrentStatementStartTimestamp();
        pg_sys::StartTransactionCommand();
        pg_sys::PushActiveSnapshot(pg_sys::GetTransactionSnapshot());
    }

    let outcome = PgTryBuilder::new(AssertUnwindSafe(f))
        .catch_others(|err| Err(format!("PostgreSQL ERROR in BGW transaction: {err:?}")))
        .execute();

    match outcome {
        Ok(val) => {
            // SAFETY: active snapshot and transaction were started above.
            unsafe {
                pg_sys::PopActiveSnapshot();
                pg_sys::CommitTransactionCommand();
            }
            Ok(val)
        }
        Err(err) => {
            // SAFETY: clean rollback on either logical Err or caught PG ERROR.
            unsafe {
                if pg_sys::ActiveSnapshotSet() {
                    pg_sys::PopActiveSnapshot();
                }
                pg_sys::AbortCurrentTransaction();
            }
            Err(err)
        }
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

    // Phase 0 self-test 1: prove bounded-channel roundtrip through isolated DBSP.
    let engine = match EngineHandle::spawn(EngineConfig::default()) {
        Ok(handle) => handle,
        Err(err) => {
            pgrx::warning!("dogpaddle: failed to spawn isolated DBSP engine: {err}");
            shmem::set_engine_self_test_ok(false);
            shmem::set_supervisor_stopped();
            return;
        }
    };

    let self_test_ok = run_phase0_self_test(&engine);
    shmem::set_engine_self_test_ok(self_test_ok);
    if self_test_ok {
        pgrx::log!("dogpaddle: isolated DBSP engine self-test passed");
    } else {
        pgrx::warning!("dogpaddle: isolated DBSP engine self-test failed");
    }

    // Phase 0 self-test 2: prove `libpq` logical replication connection +
    // `CREATE_REPLICATION_SLOT ... (SNAPSHOT 'export')` outside any XID.
    let conn_infos = match query_local_conninfos(&dbname) {
        Ok(info) => {
            let repl_ok = if info.wal_level == "logical" {
                match crate::repl::probe_logical_slot(
                    &info.repl_conninfo,
                    "dogpaddle_phase0_bgw_probe",
                ) {
                    Ok(report) => {
                        pgrx::log!("dogpaddle: BGW logical replication probe passed: {report}");
                        true
                    }
                    Err(err) => {
                        pgrx::warning!("dogpaddle: BGW logical replication probe failed: {err}");
                        false
                    }
                }
            } else {
                pgrx::log!(
                    "dogpaddle: skipping logical replication probe because wal_level = '{}'",
                    info.wal_level
                );
                false
            };
            shmem::set_repl_probe_ok(repl_ok);
            Some(info)
        }
        Err(err) => {
            pgrx::warning!("dogpaddle: failed to query local PG settings: {err}");
            shmem::set_repl_probe_ok(false);
            None
        }
    };

    // Active dynamic View BGWs keyed by `view_id`. Allocated in TopMemoryContext
    // (outside any SPI transaction!) so handles remain valid across loop iterations.
    let mut workers: HashMap<i64, DynamicBackgroundWorker> = HashMap::new();
    let mut last_epoch = shmem::catalog_epoch();

    while BackgroundWorker::wait_latch(Some(Duration::from_millis(150))) {
        if BackgroundWorker::sighup_received() {
            // SAFETY: called on the BGW main thread outside any transaction.
            unsafe {
                pg_sys::ProcessConfigFile(pg_sys::GucContext::PGC_SIGHUP);
            }
        }

        let current_epoch = shmem::catalog_epoch();
        if current_epoch != last_epoch {
            last_epoch = current_epoch;
        }

        if let Some(ref info) = conn_infos {
            reconcile_view_workers(&mut workers, info);
        }
    }

    pgrx::log!("dogpaddle: supervisor BGW received shutdown signal, stopping workers");
    for (view_id, worker) in workers.drain() {
        pgrx::log!("dogpaddle: terminating view worker for view_id={view_id}");
        let _ = worker.terminate().wait_for_shutdown();
    }
    if let Err(err) = engine.shutdown() {
        pgrx::warning!("dogpaddle: error shutting down DBSP engine: {err}");
    }
    shmem::set_supervisor_stopped();
    pgrx::log!("dogpaddle: supervisor BGW exited cleanly");
}

fn reconcile_view_workers(
    workers: &mut HashMap<i64, DynamicBackgroundWorker>,
    info: &LocalConnInfos,
) {
    let entries: Vec<ViewScheduleEntry> = match run_bgw_tx_fallible(|| {
        if !catalog::catalog_exists().map_err(|e| e.to_string())? {
            return Ok(Vec::new());
        }
        catalog::list_schedule_entries().map_err(|e| e.to_string())
    }) {
        Ok(e) => e,
        Err(err) => {
            pgrx::warning!("dogpaddle: supervisor catalog scan failed: {err}");
            return;
        }
    };

    // Terminate workers for views removed from catalog.
    let active_ids: std::collections::HashSet<i64> = entries.iter().map(|e| e.view_id).collect();
    let stale_ids: Vec<i64> = workers
        .keys()
        .copied()
        .filter(|id| !active_ids.contains(id))
        .collect();
    for id in stale_ids {
        if let Some(worker) = workers.remove(&id) {
            let _ = worker.terminate().wait_for_shutdown();
        }
    }

    let max_lag_bytes = configured_max_slot_lag_bytes();

    for entry in entries {
        let view_dir = resolve_view_storage_dir(&info.data_directory, entry.view_id);
        match entry.status.as_str() {
            "dropping" => {
                if let Some(worker) = workers.remove(&entry.view_id) {
                    let _ = worker.terminate().wait_for_shutdown();
                }
                if let Ok(conn) = PgConn::connect(&info.repl_conninfo)
                    && let Err(err) = conn.drop_slot_if_exists(&entry.slot_name)
                {
                    pgrx::warning!(
                        "dogpaddle: failed to drop slot '{}' while dropping view '{}': {err}",
                        entry.slot_name,
                        entry.view_name
                    );
                }
                remove_view_storage_dir(&view_dir);
                if let Err(err) = run_bgw_tx_fallible(|| {
                    catalog::finalize_drop_view_sql(&entry).map_err(|e| e.to_string())
                }) {
                    pgrx::warning!(
                        "dogpaddle: failed to finalize drop for view '{}': {err}",
                        entry.view_name
                    );
                } else {
                    pgrx::log!("dogpaddle: dropped streaming table '{}'", entry.view_name);
                }
            }
            "refresh_requested" => {
                if let Some(worker) = workers.remove(&entry.view_id) {
                    let _ = worker.terminate().wait_for_shutdown();
                }
                remove_view_storage_dir(&view_dir);
                let _ = run_bgw_tx_fallible(|| {
                    catalog::clear_view_checkpoint_for_resync(entry.view_id)
                        .map_err(|e| e.to_string())
                });
                spawn_view_worker(workers, &entry);
            }
            "initializing" | "active" | "resyncing" => {
                // Phase 3 WAL replication slot lag circuit breaker: if a slot
                // retains more WAL than `dogpaddle.max_slot_lag_kb`, trip the
                // fuse immediately so disk cannot fill up.
                if let Some(limit_bytes) = max_lag_bytes
                    && let Ok(Some(lag_bytes)) = run_bgw_tx_fallible(|| {
                        catalog::query_slot_lag_bytes(&entry.slot_name).map_err(|e| e.to_string())
                    })
                    && lag_bytes > limit_bytes
                {
                    let reason = format!(
                        "WAL replication slot '{}' lag ({} bytes) exceeded dogpaddle.max_slot_lag_kb ({} KiB); circuit breaker tripped and slot dropped",
                        entry.slot_name,
                        lag_bytes,
                        limit_bytes / 1024
                    );
                    pgrx::warning!(
                        "dogpaddle: tripping WAL lag circuit breaker for '{}': {reason}",
                        entry.view_name
                    );
                    let _ = run_bgw_tx_fallible(|| {
                        catalog::set_view_status(entry.view_id, "error", Some(&reason))
                            .map_err(|e| e.to_string())
                    });
                    if let Some(worker) = workers.remove(&entry.view_id) {
                        let _ = worker.terminate().wait_for_shutdown();
                    }
                    if let Ok(conn) = PgConn::connect(&info.repl_conninfo)
                        && let Err(err) = conn.drop_slot_if_exists(&entry.slot_name)
                    {
                        pgrx::warning!(
                            "dogpaddle: failed to drop lagging slot '{}': {err}",
                            entry.slot_name
                        );
                    }
                    continue;
                }

                let needs_spawn = match workers.get(&entry.view_id) {
                    None => true,
                    Some(w) => match w.pid() {
                        Ok(_) => false,
                        Err(pgrx::bgworkers::BackgroundWorkerStatus::NotYetStarted) => false,
                        Err(_) => {
                            workers.remove(&entry.view_id);
                            true
                        }
                    },
                };
                if needs_spawn {
                    spawn_view_worker(workers, &entry);
                }
            }
            "invalid" | "error" => {
                // Stop worker and drop replication slot so an invalidated/errored
                // streaming table never retains WAL and fills disk.
                let was_running = workers.remove(&entry.view_id);
                if let Some(worker) = was_running {
                    pgrx::log!(
                        "dogpaddle: stopping worker for {} streaming table '{}' and releasing slot '{}'",
                        entry.status,
                        entry.view_name,
                        entry.slot_name
                    );
                    let _ = worker.terminate().wait_for_shutdown();
                    if let Ok(conn) = PgConn::connect(&info.repl_conninfo) {
                        let _ = conn.drop_slot_if_exists(&entry.slot_name);
                    }
                } else if let Ok(Some(_)) = run_bgw_tx_fallible(|| {
                    catalog::query_slot_confirmed_flush(&entry.slot_name)
                        .map_err(|e| e.to_string())
                }) {
                    pgrx::log!(
                        "dogpaddle: dropping orphaned slot '{}' for {} streaming table '{}'",
                        entry.slot_name,
                        entry.status,
                        entry.view_name
                    );
                    if let Ok(conn) = PgConn::connect(&info.repl_conninfo) {
                        let _ = conn.drop_slot_if_exists(&entry.slot_name);
                    }
                }
                if entry.status == "invalid" {
                    remove_view_storage_dir(&view_dir);
                }
            }
            _ => {
                if let Some(worker) = workers.remove(&entry.view_id) {
                    let _ = worker.terminate().wait_for_shutdown();
                }
            }
        }
    }
}

fn spawn_view_worker(
    workers: &mut HashMap<i64, DynamicBackgroundWorker>,
    entry: &ViewScheduleEntry,
) {
    let worker_name = format!("dogpaddle view {}", entry.view_name);
    let my_pid = unsafe { pg_sys::MyProcPid };
    match BackgroundWorkerBuilder::new(&worker_name)
        .set_type("dogpaddle view worker")
        .set_library("dogpaddle")
        .set_function("dogpaddle_view_worker_main")
        .enable_spi_access()
        .set_restart_time(None)
        .set_argument(entry.view_id.into_datum())
        .set_notify_pid(my_pid)
        .load_dynamic()
    {
        Ok(handle) => {
            pgrx::log!(
                "dogpaddle: launched dynamic view worker for '{}' (id={})",
                entry.view_name,
                entry.view_id
            );
            workers.insert(entry.view_id, handle);
        }
        Err(err) => {
            pgrx::warning!(
                "dogpaddle: failed to launch view worker for '{}': {err:?}",
                entry.view_name
            );
        }
    }
}

enum SessionOutcome {
    Shutdown,
    NeedsResync,
    Reconnect,
    Invalidated(String),
}

struct ActiveSession {
    engine: EngineHandle,
    repl_conn: PgConn,
    applied_lsn: u64,
    checkpoint_lsn: u64,
}

/// Entry point for a dynamic per-view Background Worker.
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn dogpaddle_view_worker_main(arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);

    let view_id = unsafe { i64::from_polymorphic_datum(arg, false, pg_sys::INT8OID) }
        .expect("dogpaddle_view_worker_main requires non-null int8 view_id argument");

    let dbname = configured_database();
    BackgroundWorker::connect_worker_to_spi(Some(&dbname), None);

    let pid = std::process::id() as i32;
    pgrx::log!("dogpaddle: view worker started (view_id={view_id}, pid={pid})");

    let conn_infos = match query_local_conninfos(&dbname) {
        Ok(info) => info,
        Err(err) => {
            pgrx::warning!("dogpaddle[view={view_id}]: failed to query local PG settings: {err}");
            return;
        }
    };

    if conn_infos.wal_level != "logical" {
        let msg = format!(
            "wal_level is '{}', but DogPaddle requires 'logical'",
            conn_infos.wal_level
        );
        let _ = run_bgw_tx_fallible(|| {
            catalog::set_view_status(view_id, "error", Some(&msg)).map_err(|e| e.to_string())
        });
        return;
    }

    while !BackgroundWorker::sigterm_received() {
        let view = match run_bgw_tx_fallible(|| catalog::load_view_record(view_id)) {
            Ok(Some(v)) => v,
            Ok(None) => {
                pgrx::log!("dogpaddle[view={view_id}]: catalog row removed, exiting");
                return;
            }
            Err(err) => {
                pgrx::warning!("dogpaddle[view={view_id}]: failed to load view record: {err}");
                return;
            }
        };

        if !matches!(
            view.status.as_str(),
            "initializing" | "active" | "resyncing"
        ) {
            pgrx::log!(
                "dogpaddle[view={view_id}]: status is '{}', exiting",
                view.status
            );
            return;
        }

        match run_dynamic_view_session(&view, &conn_infos) {
            Ok(SessionOutcome::Shutdown) => {
                pgrx::log!(
                    "dogpaddle[view={}]: shutting down cleanly on SIGTERM",
                    view.view_name
                );
                return;
            }
            Ok(SessionOutcome::NeedsResync) => {
                pgrx::log!(
                    "dogpaddle[view={}]: triggering full snapshot resync",
                    view.view_name
                );
                let _ = run_bgw_tx_fallible(|| {
                    catalog::clear_view_checkpoint_for_resync(view.view_id)
                        .map_err(|e| e.to_string())
                });
                continue;
            }
            Ok(SessionOutcome::Reconnect) => {
                pgrx::log!(
                    "dogpaddle[view={}]: replication stream ended, restarting session",
                    view.view_name
                );
                if !BackgroundWorker::wait_latch(Some(Duration::from_millis(200))) {
                    return;
                }
            }
            Ok(SessionOutcome::Invalidated(reason)) => {
                pgrx::warning!(
                    "dogpaddle[view={}]: schema drift detected, marking invalid: {reason}",
                    view.view_name
                );
                let _ = run_bgw_tx_fallible(|| {
                    catalog::set_view_status(view.view_id, "invalid", Some(&reason))
                        .map_err(|e| e.to_string())
                });
                return;
            }
            Err(err) => {
                pgrx::warning!(
                    "dogpaddle[view={}]: fatal view error (marking status='error'): {err}",
                    view.view_name
                );
                let _ = run_bgw_tx_fallible(|| {
                    catalog::set_view_status(view.view_id, "error", Some(&err))
                        .map_err(|e| e.to_string())
                });
                return;
            }
        }
    }
}

/// Attempt to warm-resume an `active` view from its last durable DBSP
/// checkpoint on disk without re-scanning source tables.
///
/// Safety invariant checked before resuming:
/// - `checkpoint_lsn <= applied_lsn`
/// - replication slot exists and either `applied_lsn == checkpoint_lsn` or
///   `confirmed_flush_lsn <= checkpoint_lsn` (guaranteeing PG will deliver
///   every transaction in `(checkpoint_lsn, applied_lsn]` for silent replay).
fn try_warm_resume(
    view: &ViewRecord,
    conn_infos: &LocalConnInfos,
    view_dir: &Path,
    min_spill_bytes: u64,
    max_rss_bytes: Option<u64>,
) -> Result<ActiveSession, String> {
    if view.status != "active" {
        return Err(format!("view status is '{}', not 'active'", view.status));
    }
    let applied_str = view
        .applied_lsn
        .as_deref()
        .ok_or_else(|| "applied_lsn is NULL".to_string())?;
    let cp_lsn_str = view
        .checkpoint_lsn
        .as_deref()
        .ok_or_else(|| "checkpoint_lsn is NULL".to_string())?;
    let cp_uuid_str = view
        .checkpoint_uuid
        .as_deref()
        .ok_or_else(|| "checkpoint_uuid is NULL".to_string())?;

    let applied_lsn = parse_lsn(applied_str)?;
    let checkpoint_lsn = parse_lsn(cp_lsn_str)?;
    let checkpoint_uuid =
        Uuid::parse_str(cp_uuid_str).map_err(|e| format!("invalid checkpoint UUID: {e}"))?;

    if checkpoint_lsn > applied_lsn {
        return Err(format!(
            "inconsistent catalog LSNs: checkpoint_lsn ({cp_lsn_str}) > applied_lsn ({applied_str})"
        ));
    }
    if !view_dir.is_dir() {
        return Err(format!(
            "checkpoint storage directory '{}' does not exist",
            view_dir.display()
        ));
    }

    let confirmed_flush_opt = run_bgw_tx_fallible(|| {
        catalog::query_slot_confirmed_flush(&view.slot_name).map_err(|e| e.to_string())
    })?;
    let confirmed_flush_str = confirmed_flush_opt
        .ok_or_else(|| format!("replication slot '{}' does not exist", view.slot_name))?;
    let confirmed_flush = parse_lsn(&confirmed_flush_str)?;

    if applied_lsn > checkpoint_lsn && confirmed_flush > checkpoint_lsn {
        return Err(format!(
            "slot confirmed_flush_lsn ({confirmed_flush_str}) advanced past checkpoint_lsn ({cp_lsn_str}) while uncheckpointed transactions exist up to {applied_str}"
        ));
    }

    let engine = EngineHandle::spawn(EngineConfig {
        circuit: CircuitKind::DynamicPlan(Box::new(view.plan.clone())),
        max_rss_bytes,
        storage: Some(StorageSpec {
            dir: view_dir.to_path_buf(),
            min_spill_bytes,
            init_checkpoint: Some(checkpoint_uuid),
        }),
        ..EngineConfig::default()
    })
    .map_err(|e| format!("failed to restore DBSP checkpoint {checkpoint_uuid}: {e}"))?;

    let repl_conn = PgConn::connect(&conn_infos.repl_conninfo)?;
    repl_conn.start_replication(&view.slot_name, checkpoint_lsn, &view.publication_name)?;

    pgrx::log!(
        "dogpaddle[view={}]: resumed from checkpoint {} at checkpoint_lsn={}, applied_lsn={} (silent_replay={})",
        view.view_name,
        checkpoint_uuid,
        format_lsn(checkpoint_lsn),
        format_lsn(applied_lsn),
        applied_lsn > checkpoint_lsn
    );

    Ok(ActiveSession {
        engine,
        repl_conn,
        applied_lsn,
        checkpoint_lsn,
    })
}

/// Perform a full cold-start snapshot alignment, compile a fresh DBSP circuit
/// with disk spill enabled, persist its initial checkpoint, and atomically
/// commit the target table + catalog metadata.
fn cold_start_session(
    view: &ViewRecord,
    conn_infos: &LocalConnInfos,
    view_dir: &Path,
    min_spill_bytes: u64,
    max_rss_bytes: Option<u64>,
) -> Result<ActiveSession, String> {
    // 1. Mark view as resyncing & clear any stale checkpoint pointer in its own
    //    committed transaction (no active XID during CREATE_REPLICATION_SLOT).
    run_bgw_tx_fallible(|| {
        catalog::clear_view_checkpoint_for_resync(view.view_id).map_err(|e| e.to_string())
    })?;

    // 2. Clean per-view storage directory before starting fresh.
    remove_view_storage_dir(view_dir);
    std::fs::create_dir_all(view_dir).map_err(|e| {
        format!(
            "failed to create DBSP storage directory '{}': {e}",
            view_dir.display()
        )
    })?;

    // 3. Open logical replication connection, drop any stale slot, and create
    //    a fresh slot with an exported consistent snapshot.
    let repl_conn = PgConn::connect(&conn_infos.repl_conninfo)?;
    repl_conn.drop_slot_if_exists(&view.slot_name)?;
    let slot = repl_conn.create_slot_export_snapshot(&view.slot_name)?;

    pgrx::log!(
        "dogpaddle[view={}]: created slot '{}' at consistent_point={} (snapshot={})",
        view.view_name,
        slot.slot_name,
        format_lsn(slot.consistent_point),
        slot.snapshot_name
    );

    // 4. Scan all source tables at the exact exported snapshot while the
    //    replication connection keeps the exported snapshot alive.
    let initial_mutations =
        apply::scan_plan_snapshot(&conn_infos.sql_conninfo, &slot.snapshot_name, &view.plan)?;

    // 5. Spawn isolated DBSP worker thread (signals masked) with disk spill +
    //    RSS soft limit enabled, compute initial deltas, and persist initial checkpoint.
    let engine = EngineHandle::spawn(EngineConfig {
        circuit: CircuitKind::DynamicPlan(Box::new(view.plan.clone())),
        max_rss_bytes,
        storage: Some(StorageSpec {
            dir: view_dir.to_path_buf(),
            min_spill_bytes,
            init_checkpoint: None,
        }),
        ..EngineConfig::default()
    })
    .map_err(|e| format!("failed to spawn dynamic DBSP engine: {e}"))?;

    let initial_deltas = engine.step_plan(initial_mutations)?;
    let initial_cp = engine.checkpoint()?;
    let initial_cp_uuid = initial_cp.uuid.to_string();

    // 6. Atomically replace target_table and record applied_lsn = checkpoint_lsn = consistent_point.
    run_bgw_tx_fallible(|| {
        apply::apply_plan_initial_tx(
            view.view_id,
            &view.target_schema,
            &view.target_table,
            &view.plan.output_columns,
            &initial_deltas,
            slot.consistent_point,
            Some(&initial_cp_uuid),
        )
    })?;

    let applied_lsn = slot.consistent_point;
    pgrx::log!(
        "dogpaddle[view={}]: initial snapshot committed ({} delta rows) at applied_lsn={}, checkpoint={}",
        view.view_name,
        initial_deltas.len(),
        format_lsn(applied_lsn),
        initial_cp_uuid
    );

    // 7. Start COPY_BOTH logical replication from consistent_point.
    repl_conn.start_replication(&view.slot_name, applied_lsn, &view.publication_name)?;
    repl_conn.send_standby_status(applied_lsn, false)?;

    Ok(ActiveSession {
        engine,
        repl_conn,
        applied_lsn,
        checkpoint_lsn: applied_lsn,
    })
}

/// Crash-atomic two-phase checkpoint rotation:
/// 1. Write new DBSP checkpoint to disk (old checkpoint remains intact).
/// 2. Atomically commit `(checkpoint_lsn, checkpoint_uuid)` in `dogpaddle.views`.
/// 3. GC superseded checkpoints on disk and advance slot `confirmed_flush_lsn`.
fn persist_checkpoint_and_gc(
    engine: &EngineHandle,
    repl_conn: &PgConn,
    view: &ViewRecord,
    applied_lsn: u64,
    checkpoint_lsn: &mut u64,
    tx_since_checkpoint: &mut u64,
    last_checkpoint_at: &mut Instant,
) -> Result<(), String> {
    let cp = engine.checkpoint()?;
    let cp_lsn_str = format_lsn(applied_lsn);
    let cp_uuid_str = cp.uuid.to_string();

    run_bgw_tx_fallible(|| {
        catalog::update_view_checkpoint(view.view_id, &cp_lsn_str, &cp_uuid_str)
            .map_err(|e| e.to_string())
    })?;

    *checkpoint_lsn = applied_lsn;
    *tx_since_checkpoint = 0;
    *last_checkpoint_at = Instant::now();

    if let Err(err) = engine.gc_checkpoints(cp.uuid) {
        pgrx::warning!(
            "dogpaddle[view={}]: non-fatal checkpoint GC warning: {err}",
            view.view_name
        );
    }

    repl_conn.send_standby_status(*checkpoint_lsn, false)?;
    pgrx::log!(
        "dogpaddle[view={}]: checkpointed {} at checkpoint_lsn={}",
        view.view_name,
        cp_uuid_str,
        cp_lsn_str
    );
    Ok(())
}

fn run_dynamic_view_session(
    view: &ViewRecord,
    conn_infos: &LocalConnInfos,
) -> Result<SessionOutcome, String> {
    let view_dir = resolve_view_storage_dir(&conn_infos.data_directory, view.view_id);
    let min_spill_bytes = configured_min_spill_bytes();
    let max_rss_bytes = configured_max_rss_bytes();

    let ActiveSession {
        engine,
        repl_conn,
        mut applied_lsn,
        mut checkpoint_lsn,
    } = if view.status == "active" {
        match try_warm_resume(view, conn_infos, &view_dir, min_spill_bytes, max_rss_bytes) {
            Ok(session) => session,
            Err(reason) => {
                pgrx::log!(
                    "dogpaddle[view={}]: warm checkpoint resume unavailable ({reason}); falling back to cold-start snapshot resync",
                    view.view_name
                );
                cold_start_session(view, conn_infos, &view_dir, min_spill_bytes, max_rss_bytes)?
            }
        }
    } else {
        cold_start_session(view, conn_infos, &view_dir, min_spill_bytes, max_rss_bytes)?
    };

    let sock_fd = repl_conn.socket_fd();
    let mut relations: HashMap<u32, MappedSourceRelation> = HashMap::new();
    let mut tx_mutations = Vec::new();
    let mut tx_needs_resync = false;
    let mut in_tx = false;
    let mut tx_since_checkpoint: u64 = 0;
    let mut last_checkpoint_at = Instant::now();

    loop {
        if BackgroundWorker::sigterm_received() {
            let _ = engine.shutdown();
            return Ok(SessionOutcome::Shutdown);
        }
        if BackgroundWorker::sighup_received() {
            unsafe {
                pg_sys::ProcessConfigFile(pg_sys::GucContext::PGC_SIGHUP);
            }
        }

        let mut processed_any = false;
        while let Some(copy_msg) = repl_conn.poll_copy_message()? {
            processed_any = true;
            match copy_msg {
                CopyMessage::CopyEnded => {
                    let _ = engine.shutdown();
                    return Ok(SessionOutcome::Reconnect);
                }
                CopyMessage::Keepalive {
                    wal_end,
                    reply_requested,
                    ..
                } => {
                    if reply_requested {
                        // Invariant: NEVER advance slot `confirmed_flush_lsn`
                        // past `checkpoint_lsn` while uncheckpointed commits
                        // exist in `(checkpoint_lsn, applied_lsn]`.
                        let ack_lsn = if !in_tx && applied_lsn == checkpoint_lsn {
                            checkpoint_lsn.max(wal_end)
                        } else {
                            checkpoint_lsn
                        };
                        repl_conn.send_standby_status(ack_lsn, false)?;
                    }
                }
                CopyMessage::XLogData { payload, .. } => {
                    let pg_msg = decode_pgoutput(&payload)
                        .map_err(|e| format!("pgoutput decode error: {e}"))?;
                    match pg_msg {
                        PgOutputMessage::Begin { .. } => {
                            in_tx = true;
                            tx_mutations.clear();
                            tx_needs_resync = false;
                        }
                        PgOutputMessage::Commit { end_lsn, .. } => {
                            in_tx = false;
                            if end_lsn <= checkpoint_lsn {
                                tx_mutations.clear();
                                tx_needs_resync = false;
                                continue;
                            }
                            if end_lsn <= applied_lsn {
                                // Silent replay of `(checkpoint_lsn, applied_lsn]`:
                                // target_table already has this commit; advance
                                // DBSP operator state only and discard deltas.
                                if tx_needs_resync {
                                    let _ = engine.shutdown();
                                    return Ok(SessionOutcome::NeedsResync);
                                }
                                let mutations = std::mem::take(&mut tx_mutations);
                                if !mutations.is_empty() {
                                    let _discarded = engine.step_plan(mutations)?;
                                }
                                pgrx::log!(
                                    "dogpaddle[view={}]: silent-replayed tx at LSN {} (applied_lsn={})",
                                    view.view_name,
                                    format_lsn(end_lsn),
                                    format_lsn(applied_lsn)
                                );
                                continue;
                            }
                            if tx_needs_resync {
                                let _ = engine.shutdown();
                                return Ok(SessionOutcome::NeedsResync);
                            }

                            let mutations = std::mem::take(&mut tx_mutations);
                            let had_mutations = !mutations.is_empty();
                            let deltas = if had_mutations {
                                engine.step_plan(mutations)?
                            } else {
                                Vec::new()
                            };

                            run_bgw_tx_fallible(|| {
                                apply::apply_plan_deltas_tx(
                                    view.view_id,
                                    &view.target_schema,
                                    &view.target_table,
                                    &view.plan.output_columns,
                                    &deltas,
                                    end_lsn,
                                )
                            })?;

                            // Strictly after PG transaction commit succeeds:
                            applied_lsn = end_lsn;
                            if had_mutations {
                                tx_since_checkpoint += 1;
                            }

                            let cp_tx = configured_checkpoint_interval_tx();
                            let cp_sec = configured_checkpoint_interval_sec();
                            let should_checkpoint = (cp_tx > 0 && tx_since_checkpoint >= cp_tx)
                                || (cp_sec > 0
                                    && applied_lsn > checkpoint_lsn
                                    && last_checkpoint_at.elapsed() >= Duration::from_secs(cp_sec));

                            if should_checkpoint {
                                persist_checkpoint_and_gc(
                                    &engine,
                                    &repl_conn,
                                    view,
                                    applied_lsn,
                                    &mut checkpoint_lsn,
                                    &mut tx_since_checkpoint,
                                    &mut last_checkpoint_at,
                                )?;
                            } else {
                                // Report liveness without advancing confirmed_flush past checkpoint_lsn.
                                repl_conn.send_standby_status(checkpoint_lsn, false)?;
                            }
                        }
                        other => match apply::decode_plan_dml(other, &mut relations, &view.plan)? {
                            DecodedPlanDml::Mutations(ms) => tx_mutations.extend(ms),
                            DecodedPlanDml::NeedsResync => tx_needs_resync = true,
                            DecodedPlanDml::SchemaDrift(reason) => {
                                let _ = engine.shutdown();
                                return Ok(SessionOutcome::Invalidated(reason));
                            }
                            DecodedPlanDml::Ignore => {}
                        },
                    }
                }
            }
        }

        if processed_any {
            continue;
        }

        // Time-based idle checkpoint: flush uncheckpointed state so restart
        // replay stays short and replication slot WAL retention stays bounded.
        let cp_sec = configured_checkpoint_interval_sec();
        if !in_tx
            && applied_lsn > checkpoint_lsn
            && cp_sec > 0
            && last_checkpoint_at.elapsed() >= Duration::from_secs(cp_sec)
        {
            persist_checkpoint_and_gc(
                &engine,
                &repl_conn,
                view,
                applied_lsn,
                &mut checkpoint_lsn,
                &mut tx_since_checkpoint,
                &mut last_checkpoint_at,
            )?;
        }

        if !wait_latch_or_socket(sock_fd, 250) {
            let _ = engine.shutdown();
            return Ok(SessionOutcome::Shutdown);
        }
    }
}

/// Sleep on PostgreSQL's `MyLatch` OR readable data on the `libpq` replication
/// socket. Returns `false` if SIGTERM or postmaster death was received.
fn wait_latch_or_socket(sock_fd: c_int, timeout_ms: i64) -> bool {
    let wake_events = (pg_sys::WL_LATCH_SET
        | pg_sys::WL_SOCKET_READABLE
        | pg_sys::WL_TIMEOUT
        | pg_sys::WL_POSTMASTER_DEATH) as c_int;
    // SAFETY: called strictly on the BGW main thread with a live socket fd.
    let rc = unsafe {
        let rc = pg_sys::WaitLatchOrSocket(
            pg_sys::MyLatch,
            wake_events,
            sock_fd,
            timeout_ms as std::ffi::c_long,
            pg_sys::PG_WAIT_EXTENSION,
        );
        pg_sys::ResetLatch(pg_sys::MyLatch);
        rc
    };
    let postmaster_died = (rc & (pg_sys::WL_POSTMASTER_DEATH as c_int)) != 0;
    !BackgroundWorker::sigterm_received() && !postmaster_died
}

fn run_phase0_self_test(engine: &EngineHandle) -> bool {
    if engine
        .send(EngineCommand::StepDistinct {
            deltas: vec![(1, 1), (1, 1), (2, 1)],
        })
        .is_err()
    {
        return false;
    }
    if engine.recv().ok()
        != Some(EngineEvent::StepOutput {
            deltas: vec![(1, 1), (2, 1)],
        })
    {
        return false;
    }
    if engine
        .send(EngineCommand::StepDistinct {
            deltas: vec![(1, -1), (1, -1)],
        })
        .is_err()
    {
        return false;
    }
    engine.recv().ok()
        == Some(EngineEvent::StepOutput {
            deltas: vec![(1, -1)],
        })
}
