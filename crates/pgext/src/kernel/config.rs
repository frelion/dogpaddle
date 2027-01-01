//! DogPaddle GUC definitions and static supervisor BGW registration.
//!
//! Public user surface is intentionally capped at **6 orthogonal GUCs**:
//! - Control & mount: `dogpaddle.enabled`, `dogpaddle.database`, `dogpaddle.storage_dir`
//! - Budgets: `dogpaddle.worker_pool_size` (CPU), `dogpaddle.max_memory_mb` (RAM per pool worker),
//!   `dogpaddle.max_disk_mb` (local journal cap & WAL lag circuit breaker)
//!
//! Operational sub-parameters (`max_bootstrap_workers`, `journal_segment_bytes`,
//! `max_slot_lag_bytes`) are derived automatically. Internal tuning/test hooks
//! are registered with `GucFlags::NO_SHOW_ALL` so they do not clutter `SHOW ALL`.

use std::ffi::CString;
use std::time::Duration;

use dogpaddle_core::protocol::SessionConfig;
use pgrx::bgworkers::BackgroundWorkerBuilder;
use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};

const MIB: u64 = 1024 * 1024;

// Public user-facing GUCs (visible in SHOW ALL; guarded by entropy.py public_guc_count).
static GUC_ENABLED: GucSetting<bool> = GucSetting::<bool>::new(true);
static GUC_DATABASE: GucSetting<Option<CString>> =
    GucSetting::<Option<CString>>::new(Some(c"postgres"));
static GUC_STORAGE_DIR: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static GUC_WORKER_POOL_SIZE: GucSetting<i32> = GucSetting::<i32>::new(4);
static GUC_MAX_MEMORY_MB: GucSetting<i32> = GucSetting::<i32>::new(512);
static GUC_MAX_DISK_MB: GucSetting<i32> = GucSetting::<i32>::new(1_024);

// Hidden internal tuning / test hooks (excluded from SHOW ALL).
static GUC_MIN_SPILL_BYTES: GucSetting<i32> = GucSetting::<i32>::new(65_536);
static GUC_CHECKPOINT_INTERVAL_TX: GucSetting<i32> = GucSetting::<i32>::new(2_000);
static GUC_CHECKPOINT_INTERVAL_SEC: GucSetting<i32> = GucSetting::<i32>::new(30);
static GUC_INTERNAL_APPLY: GucSetting<bool> = GucSetting::<bool>::new(false);

/// Register all DogPaddle GUCs and the static DB-less launcher BGW during `_PG_init`.
pub fn register_gucs_and_supervisor() {
    GucRegistry::define_bool_guc(
        c"dogpaddle.enabled",
        c"Enable DogPaddle background supervisor and worker processes.",
        c"Set to off and reload to drain all DogPaddle database connections for maintenance.",
        &GUC_ENABLED,
        GucContext::Sighup,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"dogpaddle.database",
        c"Database managed by DogPaddle background workers.",
        c"Database name that the DogPaddle supervisor and pool workers connect to.",
        &GUC_DATABASE,
        GucContext::Sighup,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"dogpaddle.storage_dir",
        c"Directory for DBSP spill files, checkpoints, and local change journal.",
        c"When unset or empty, defaults to <data_directory>/dogpaddle_state.",
        &GUC_STORAGE_DIR,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"dogpaddle.worker_pool_size",
        c"Fixed number of resident View Pool Worker BGW processes hosting all active streaming tables.",
        c"Active views are sharded across pool workers by view_id % worker_pool_size.",
        &GUC_WORKER_POOL_SIZE,
        1,
        64,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"dogpaddle.max_memory_mb",
        c"Total soft RSS memory budget in MiB per View Pool Worker process (0 disables).",
        c"Shared dynamically across all active streaming tables mounted on each pool worker.",
        &GUC_MAX_MEMORY_MB,
        0,
        1_048_576,
        GucContext::Sighup,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"dogpaddle.max_disk_mb",
        c"Disk budget in MiB for the local Change Journal rolling cap and WAL lag circuit breaker.",
        c"Caps local journal disk usage and trips the shared replication slot fuse if lag exceeds this budget.",
        &GUC_MAX_DISK_MB,
        1,
        1_048_576,
        GucContext::Sighup,
        GucFlags::default(),
    );

    GucRegistry::define_int_guc(
        c"dogpaddle.min_spill_bytes",
        c"Internal DBSP batch spill threshold in bytes.",
        c"Hidden tuning hook for spill testing; default 65536 bytes.",
        &GUC_MIN_SPILL_BYTES,
        0,
        i32::MAX,
        GucContext::Sighup,
        GucFlags::NO_SHOW_ALL,
    );
    GucRegistry::define_int_guc(
        c"dogpaddle.checkpoint_interval_tx",
        c"Internal transaction count threshold between DBSP checkpoints (0 disables).",
        c"Hidden tuning hook for checkpoint testing; default 2000 transactions.",
        &GUC_CHECKPOINT_INTERVAL_TX,
        0,
        1_000_000,
        GucContext::Sighup,
        GucFlags::NO_SHOW_ALL,
    );
    GucRegistry::define_int_guc(
        c"dogpaddle.checkpoint_interval_sec",
        c"Internal time interval in seconds between DBSP checkpoints (0 disables).",
        c"Hidden tuning hook for checkpoint testing; default 30 seconds.",
        &GUC_CHECKPOINT_INTERVAL_SEC,
        0,
        86_400,
        GucContext::Sighup,
        GucFlags::NO_SHOW_ALL,
    );
    GucRegistry::define_bool_guc(
        c"dogpaddle.internal_apply",
        c"Internal superuser-only guard allowing DogPaddle workers to write target tables.",
        c"Must never be set by application sessions.",
        &GUC_INTERNAL_APPLY,
        GucContext::Suset,
        GucFlags::NO_SHOW_ALL,
    );

    // Static shmem-only launcher: never connects to any database so maintenance mode
    // (`dogpaddle.enabled = off`) drains 100% of DogPaddle DB connections without restart.
    BackgroundWorkerBuilder::new("dogpaddle launcher")
        .set_type("dogpaddle launcher")
        .set_library("dogpaddle")
        .set_function("dogpaddle_launcher_main")
        .set_start_time(pgrx::bgworkers::BgWorkerStartTime::RecoveryFinished)
        .set_restart_time(Some(Duration::from_secs(2)))
        .load();
}

pub fn configured_enabled() -> bool {
    GUC_ENABLED.get()
}

pub fn configured_database() -> String {
    GUC_DATABASE
        .get()
        .and_then(|s| s.into_string().ok())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "postgres".to_string())
}

pub fn configured_storage_dir() -> Option<String> {
    GUC_STORAGE_DIR
        .get()
        .and_then(|s| s.into_string().ok())
        .filter(|s| !s.is_empty())
}

pub fn configured_worker_pool_size() -> usize {
    GUC_WORKER_POOL_SIZE.get().clamp(1, 64) as usize
}

pub fn configured_max_bootstrap_workers() -> usize {
    (configured_worker_pool_size() / 2).clamp(1, 4)
}

pub fn configured_max_journal_bytes() -> u64 {
    (GUC_MAX_DISK_MB.get().max(1) as u64) * MIB
}

pub fn configured_journal_segment_bytes() -> u64 {
    let max_mb = GUC_MAX_DISK_MB.get().max(1) as u64;
    (max_mb / 16).clamp(1, 64) * MIB
}

pub fn configured_max_slot_lag_bytes() -> Option<i64> {
    Some((GUC_MAX_DISK_MB.get().max(1) as i64) * (MIB as i64))
}

pub fn configured_max_memory_mb() -> i32 {
    GUC_MAX_MEMORY_MB.get().max(0)
}

pub fn snapshot_session_config() -> SessionConfig {
    let max_memory_mb = GUC_MAX_MEMORY_MB.get();
    SessionConfig {
        min_spill_bytes: GUC_MIN_SPILL_BYTES.get().max(0) as u64,
        max_rss_bytes: (max_memory_mb > 0).then_some((max_memory_mb as u64) * MIB),
        checkpoint_interval_tx: GUC_CHECKPOINT_INTERVAL_TX.get().max(0) as u64,
        checkpoint_interval_sec: GUC_CHECKPOINT_INTERVAL_SEC.get().max(0) as u64,
        wait_timeout_ms: 200,
        max_batch_txs: 256,
        burst_coalesce_ms: 8,
    }
}
