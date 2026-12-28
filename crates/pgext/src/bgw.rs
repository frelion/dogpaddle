//! PostgreSQL Background Worker (BGW) lifecycle and GUC registration.
//!
//! The BGW main thread exclusively owns all PostgreSQL C APIs (SPI, `libpq`
//! replication, signal handling, `MyLatch`). The DBSP runtime executes on an
//! isolated Rust thread spawned via [`dogpaddle_engine::EngineHandle`].

use std::ffi::CString;
use std::time::Duration;

use dogpaddle_engine::{EngineCommand, EngineConfig, EngineEvent, EngineHandle};
use pgrx::bgworkers::{BackgroundWorker, BackgroundWorkerBuilder, SignalWakeFlags};
use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};
use pgrx::prelude::*;

use crate::shmem;

static GUC_ENABLED: GucSetting<bool> = GucSetting::<bool>::new(true);
static GUC_DATABASE: GucSetting<Option<CString>> =
    GucSetting::<Option<CString>>::new(Some(c"postgres"));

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
        c"Default database for the DogPaddle supervisor background worker.",
        c"Database name that the DogPaddle supervisor connects to on startup.",
        &GUC_DATABASE,
        GucContext::Postmaster,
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
        .set_restart_time(Some(Duration::from_secs(5)))
        .load();
}

/// Entry point for the static DogPaddle supervisor Background Worker.
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn dogpaddle_supervisor_main(_arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);

    let dbname = GUC_DATABASE
        .get()
        .and_then(|s| s.into_string().ok())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "postgres".to_string());

    BackgroundWorker::connect_worker_to_spi(Some(&dbname), None);

    let pid = std::process::id() as i32;
    shmem::set_supervisor_started(pid);
    pgrx::log!(
        "dogpaddle: supervisor BGW started (pid={pid}, database={dbname})"
    );

    // Spawn the isolated DBSP runtime thread with all POSIX signals masked so
    // SIGTERM/SIGHUP stay exclusively on this PostgreSQL BGW thread.
    let engine = match EngineHandle::spawn(EngineConfig::default()) {
        Ok(handle) => handle,
        Err(err) => {
            pgrx::warning!("dogpaddle: failed to spawn isolated DBSP engine: {err}");
            shmem::set_engine_self_test_ok(false);
            shmem::set_supervisor_stopped();
            return;
        }
    };

    // Phase 0 self-test 1: prove bounded-channel roundtrip through isolated DBSP.
    let self_test_ok = run_phase0_self_test(&engine);
    shmem::set_engine_self_test_ok(self_test_ok);
    if self_test_ok {
        pgrx::log!("dogpaddle: isolated DBSP engine self-test passed");
    } else {
        pgrx::warning!("dogpaddle: isolated DBSP engine self-test failed");
    }

    // Phase 0 self-test 2: prove `libpq` logical replication connection +
    // `CREATE_REPLICATION_SLOT ... (SNAPSHOT 'export')` from the BGW main
    // thread (with NO open transaction / XID).
    let repl_ok = run_phase0_repl_probe(&dbname);
    shmem::set_repl_probe_ok(repl_ok);

    // Keep the isolated DBSP thread alive until SIGTERM to verify PG signal
    // delivery and clean shutdown with live DBSP worker threads.
    while BackgroundWorker::wait_latch(Some(Duration::from_secs(1))) {
        if BackgroundWorker::sighup_received() {
            // SAFETY: called on the BGW main thread outside any transaction.
            unsafe {
                pg_sys::ProcessConfigFile(pg_sys::GucContext::PGC_SIGHUP);
            }
        }
    }

    pgrx::log!("dogpaddle: supervisor BGW received shutdown signal, stopping DBSP engine");
    if let Err(err) = engine.shutdown() {
        pgrx::warning!("dogpaddle: error shutting down DBSP engine: {err}");
    }
    shmem::set_supervisor_stopped();
    pgrx::log!("dogpaddle: supervisor BGW exited cleanly");
}

fn run_phase0_repl_probe(dbname: &str) -> bool {
    let conn_params: Result<(String, String, String, String), spi::Error> =
        BackgroundWorker::transaction(|| {
            let wal_level: String = Spi::get_one("SHOW wal_level")?.unwrap_or_default();
            let port: String = Spi::get_one("SHOW port")?.unwrap_or_default();
            let sock_dirs: String =
                Spi::get_one("SHOW unix_socket_directories")?.unwrap_or_default();
            let user: String = Spi::get_one("SELECT current_user::text")?.unwrap_or_default();
            Ok((wal_level, port, sock_dirs, user))
        });

    let (wal_level, port, sock_dirs, user) = match conn_params {
        Ok(v) => v,
        Err(err) => {
            pgrx::warning!("dogpaddle: failed to query local PG settings for repl probe: {err}");
            return false;
        }
    };

    if wal_level != "logical" {
        pgrx::log!(
            "dogpaddle: skipping logical replication probe because wal_level = '{wal_level}' (requires 'logical')"
        );
        return false;
    }

    let host = sock_dirs
        .split(',')
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("127.0.0.1");

    let conninfo =
        format!("host={host} port={port} dbname={dbname} user={user} replication=database");

    match crate::repl::probe_logical_slot(&conninfo, "dogpaddle_phase0_bgw_probe") {
        Ok(report) => {
            pgrx::log!("dogpaddle: BGW logical replication probe passed: {report}");
            true
        }
        Err(err) => {
            pgrx::warning!("dogpaddle: BGW logical replication probe failed: {err}");
            false
        }
    }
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
