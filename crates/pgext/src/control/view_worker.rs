//! Dynamic per-view BGW composition root calling
//! `dogpaddle_core::protocol::run_view_session` backed by the local Change Journal.

use std::time::{Duration, Instant};

use dogpaddle_core::ports::{SupervisorCatalog, ViewStatus};
use dogpaddle_core::protocol::{
    SessionConfig, SessionDeps, SessionObserver, SessionOutcome, run_view_session,
};
use dogpaddle_engine::DbspEngineFactory;
use pgrx::bgworkers::{BackgroundWorker, SignalWakeFlags};
use pgrx::prelude::*;

use crate::catalog::{PgCatalogRepo, load_view_record};
use crate::journal::FsJournalReader;
use crate::kernel::config::{configured_database, snapshot_session_config};
use crate::kernel::extract_view_id_datum;
use crate::kernel::latch::process_sighup_if_received;
use crate::kernel::repl::{LibpqSnapshotScanner, LibpqWalFactory};
use crate::kernel::spi_tx::{query_local_conninfos, run_bgw_tx_fallible};
use crate::sink::SpiDeltaSink;

use super::storage::FsStateStore;

struct PgSessionObserver;

impl SessionObserver for PgSessionObserver {
    fn should_shutdown(&self) -> bool {
        BackgroundWorker::sigterm_received()
    }

    fn poll_signals(&self) {
        process_sighup_if_received();
    }

    fn config(&self) -> SessionConfig {
        snapshot_session_config()
    }

    fn log(&self, msg: &str) {
        pgrx::log!("{msg}");
    }

    fn warn(&self, msg: &str) {
        pgrx::warning!("{msg}");
    }
}

/// Entry point for a dynamic per-view Background Worker.
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn dogpaddle_view_worker_main(arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);

    let view_id = extract_view_id_datum(arg);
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

    let catalog = PgCatalogRepo;
    if conn_infos.wal_level != "logical" {
        let msg = format!(
            "wal_level is '{}', but DogPaddle requires 'logical'",
            conn_infos.wal_level
        );
        let _ = catalog.set_view_status(view_id, ViewStatus::Error, Some(&msg));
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
    let mut journal_reader = FsJournalReader::new(state_store.journal_dir());
    let observer = PgSessionObserver;

    // Backoff state to prevent pathological tight resync loops if a view
    // repeatedly falls outside a tiny rolling journal window.
    let mut last_resync_at: Option<Instant> = None;
    let mut rapid_resync_count: u32 = 0;

    while !BackgroundWorker::sigterm_received() {
        let view = match run_bgw_tx_fallible(|| load_view_record(view_id)) {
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

        if !view.status.is_runnable() {
            pgrx::log!(
                "dogpaddle[view={view_id}]: status is '{}', exiting",
                view.status.as_str()
            );
            return;
        }

        let mut deps = SessionDeps {
            engine_factory: &engine_factory,
            wal_factory: &wal_factory,
            journal: &mut journal_reader,
            scanner: &scanner,
            catalog: &catalog,
            sink: &sink,
            state_store: &state_store,
            observer: &observer,
        };

        match run_view_session(&view, &mut deps) {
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
                let _ = SupervisorCatalog::clear_checkpoint_for_resync(&catalog, view.view_id);
                if let Some(prev) = last_resync_at
                    && prev.elapsed() < Duration::from_secs(10)
                {
                    rapid_resync_count = (rapid_resync_count + 1).min(5);
                    let backoff = Duration::from_millis(250 * (1u64 << rapid_resync_count));
                    if !BackgroundWorker::wait_latch(Some(backoff)) {
                        return;
                    }
                } else {
                    rapid_resync_count = 0;
                }
                last_resync_at = Some(Instant::now());
                continue;
            }
            Ok(SessionOutcome::Invalidated(reason)) => {
                pgrx::warning!(
                    "dogpaddle[view={}]: schema drift detected, marking invalid: {reason}",
                    view.view_name
                );
                let _ = catalog.set_view_status(view.view_id, ViewStatus::Invalid, Some(&reason));
                return;
            }
            Err(err) => {
                pgrx::warning!(
                    "dogpaddle[view={}]: fatal view error (marking status='error'): {err}",
                    view.view_name
                );
                let _ = catalog.set_view_status(view.view_id, ViewStatus::Error, Some(&err));
                return;
            }
        }
    }
}
