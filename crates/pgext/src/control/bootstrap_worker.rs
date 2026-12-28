//! One-shot Bootstrap Worker BGW composition root calling
//! `dogpaddle_core::protocol::run_bootstrap_view`.

use dogpaddle_core::ports::{SupervisorCatalog, ViewStatus};
use dogpaddle_core::protocol::{BootstrapDeps, SessionConfig, SessionObserver, run_bootstrap_view};
use dogpaddle_engine::DbspEngineFactory;
use pgrx::bgworkers::{BackgroundWorker, SignalWakeFlags};
use pgrx::prelude::*;

use crate::catalog::{PgCatalogRepo, load_view_record};
use crate::kernel::config::{configured_database, snapshot_session_config};
use crate::kernel::extract_view_id_datum;
use crate::kernel::latch::process_sighup_if_received;
use crate::kernel::repl::{LibpqSnapshotScanner, LibpqWalFactory};
use crate::kernel::spi_tx::{query_local_conninfos, run_bgw_tx_fallible};
use crate::sink::SpiDeltaSink;

use super::storage::FsStateStore;

struct PgBootstrapObserver;

impl SessionObserver for PgBootstrapObserver {
    fn should_shutdown(&self) -> bool {
        BackgroundWorker::sigterm_received()
    }

    fn poll_signals(&self) {
        process_sighup_if_received();
    }

    fn config(&self) -> SessionConfig {
        snapshot_session_config()
    }

    fn catalog_epoch(&self) -> u64 {
        crate::kernel::shmem::catalog_epoch()
    }

    fn log(&self, msg: &str) {
        pgrx::log!("{msg}");
    }

    fn warn(&self, msg: &str) {
        pgrx::warning!("{msg}");
    }
}

/// Entry point for a short-lived one-shot Bootstrap Worker BGW.
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn dogpaddle_bootstrap_worker_main(arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);

    let view_id = extract_view_id_datum(arg);
    let dbname = configured_database();
    BackgroundWorker::connect_worker_to_spi(Some(&dbname), None);

    let pid = std::process::id() as i32;
    pgrx::log!("dogpaddle: bootstrap worker started (view_id={view_id}, pid={pid})");

    let conn_infos = match query_local_conninfos(&dbname) {
        Ok(info) => info,
        Err(err) => {
            pgrx::warning!(
                "dogpaddle[bootstrap={view_id}]: failed to query local PG settings: {err}"
            );
            return;
        }
    };

    let catalog = PgCatalogRepo;
    if conn_infos.wal_level != "logical" {
        let msg = format!(
            "wal_level is '{}', but DogPaddle requires 'logical'",
            conn_infos.wal_level
        );
        let _ = SupervisorCatalog::set_view_status(&catalog, view_id, ViewStatus::Error, Some(&msg));
        return;
    }

    let view = match run_bgw_tx_fallible(|| load_view_record(view_id)) {
        Ok(Some(v)) => v,
        Ok(None) => {
            pgrx::log!("dogpaddle[bootstrap={view_id}]: catalog row removed, exiting");
            return;
        }
        Err(err) => {
            pgrx::warning!("dogpaddle[bootstrap={view_id}]: failed to load view record: {err}");
            return;
        }
    };

    if !matches!(
        view.status,
        ViewStatus::Initializing | ViewStatus::Resyncing | ViewStatus::RefreshRequested
    ) {
        pgrx::log!(
            "dogpaddle[bootstrap={}]: status is '{}', nothing to bootstrap",
            view.view_name,
            view.status.as_str()
        );
        return;
    }

    let engine_factory = DbspEngineFactory;
    let wal_factory = LibpqWalFactory {
        repl_conninfo: conn_infos.repl_conninfo.clone(),
    };
    let scanner = LibpqSnapshotScanner {
        sql_conninfo: conn_infos.sql_conninfo.clone(),
    };
    let sink = SpiDeltaSink;
    let state_store = FsStateStore::from_config(&conn_infos.data_directory);
    let observer = PgBootstrapObserver;

    let deps = BootstrapDeps {
        engine_factory: &engine_factory,
        wal_factory: &wal_factory,
        scanner: &scanner,
        catalog: &catalog,
        sink: &sink,
        state_store: &state_store,
        observer: &observer,
    };

    if let Err(err) = run_bootstrap_view(&view, &deps) {
        pgrx::warning!(
            "dogpaddle[bootstrap={}]: cold-start failed (marking status='error'): {err}",
            view.view_name
        );
        let _ =
            SupervisorCatalog::set_view_status(&catalog, view.view_id, ViewStatus::Error, Some(&err));
    }
}
