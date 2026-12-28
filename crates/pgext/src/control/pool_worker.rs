//! Resident sharded View Pool Worker BGW composition root calling
//! `dogpaddle_core::protocol::run_pool_worker`.

use dogpaddle_core::protocol::{PoolWorkerDeps, SessionConfig, SessionObserver, run_pool_worker};
use dogpaddle_engine::DbspEngineFactory;
use pgrx::bgworkers::{BackgroundWorker, SignalWakeFlags};
use pgrx::prelude::*;

use crate::catalog::PgCatalogRepo;
use crate::journal::FsJournalReaderFactory;
use crate::kernel::config::{
    configured_database, configured_worker_pool_size, snapshot_session_config,
};
use crate::kernel::extract_view_id_datum;
use crate::kernel::latch::process_sighup_if_received;
use crate::kernel::spi_tx::query_local_conninfos;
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

/// Entry point for one resident View Pool Worker shard.
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn dogpaddle_pool_worker_main(arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);

    let shard_id = extract_view_id_datum(arg).max(0) as usize;
    let pool_size = configured_worker_pool_size();
    let dbname = configured_database();
    BackgroundWorker::connect_worker_to_spi(Some(&dbname), None);

    let pid = std::process::id() as i32;
    pgrx::log!(
        "dogpaddle: pool worker started (shard={shard_id}/{pool_size}, pid={pid}, database={dbname})"
    );

    let conn_infos = match query_local_conninfos(&dbname) {
        Ok(info) => info,
        Err(err) => {
            pgrx::warning!(
                "dogpaddle[pool={shard_id}]: failed to query local PG settings: {err}"
            );
            return;
        }
    };

    let engine_factory = DbspEngineFactory;
    let state_store = FsStateStore::from_config(&conn_infos.data_directory);
    let journal_factory = FsJournalReaderFactory::new(state_store.journal_dir());
    let catalog = PgCatalogRepo;
    let sink = SpiDeltaSink;
    let observer = PgSessionObserver;

    let deps = PoolWorkerDeps {
        engine_factory: &engine_factory,
        journal_factory: &journal_factory,
        catalog: &catalog,
        sink: &sink,
        state_store: &state_store,
        observer: &observer,
    };

    if let Err(err) = run_pool_worker(shard_id, pool_size, &deps) {
        pgrx::warning!("dogpaddle[pool={shard_id}]: pool worker exited with error: {err}");
    } else {
        pgrx::log!("dogpaddle[pool={shard_id}]: shutting down cleanly on SIGTERM");
    }
}
