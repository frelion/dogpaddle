//! DogPaddle GUC definitions and static supervisor BGW registration.

use std::ffi::CString;
use std::time::Duration;

use dogpaddle_core::protocol::SessionConfig;
use pgrx::bgworkers::BackgroundWorkerBuilder;
use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};

static GUC_ENABLED: GucSetting<bool> = GucSetting::<bool>::new(true);
static GUC_DATABASE: GucSetting<Option<CString>> =
    GucSetting::<Option<CString>>::new(Some(c"postgres"));
static GUC_STORAGE_DIR: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static GUC_MIN_SPILL_BYTES: GucSetting<i32> = GucSetting::<i32>::new(65_536);
static GUC_MAX_RSS_MB: GucSetting<i32> = GucSetting::<i32>::new(512);
static GUC_CHECKPOINT_INTERVAL_TX: GucSetting<i32> = GucSetting::<i32>::new(100);
static GUC_CHECKPOINT_INTERVAL_SEC: GucSetting<i32> = GucSetting::<i32>::new(30);
static GUC_MAX_SLOT_LAG_KB: GucSetting<i32> = GucSetting::<i32>::new(1_048_576);

/// Register all DogPaddle GUCs and the static supervisor Background Worker during `_PG_init`.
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

pub fn configured_max_slot_lag_bytes() -> Option<i64> {
    let kb = GUC_MAX_SLOT_LAG_KB.get();
    (kb > 0).then_some((kb as i64) * 1024)
}

pub fn snapshot_session_config() -> SessionConfig {
    let max_rss_mb = GUC_MAX_RSS_MB.get();
    SessionConfig {
        min_spill_bytes: GUC_MIN_SPILL_BYTES.get().max(0) as u64,
        max_rss_bytes: (max_rss_mb > 0).then_some((max_rss_mb as u64) * 1024 * 1024),
        checkpoint_interval_tx: GUC_CHECKPOINT_INTERVAL_TX.get().max(0) as u64,
        checkpoint_interval_sec: GUC_CHECKPOINT_INTERVAL_SEC.get().max(0) as u64,
        wait_timeout_ms: 250,
    }
}
