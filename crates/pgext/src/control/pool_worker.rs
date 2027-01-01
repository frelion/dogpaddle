//! Resident sharded View Pool Worker BGW composition root calling
//! `dogpaddle_core::protocol::run_pool_worker`.

use dogpaddle_core::protocol::{PoolWorkerDeps, run_pool_worker};
use dogpaddle_engine::DbspEngineFactory;
use pgrx::prelude::*;

use crate::catalog::PgCatalogRepo;
use crate::journal::FsJournalReaderFactory;
use crate::kernel::config::configured_worker_pool_size;
use crate::kernel::extract_view_id_datum;
use crate::kernel::latch::my_proc_pid;
use crate::kernel::shmem;
use crate::sink::SpiDeltaSink;

use super::storage::FsStateStore;
use super::{PgSessionObserver, init_bgw_worker};

struct PoolPidGuard(usize, i32);

impl Drop for PoolPidGuard {
    fn drop(&mut self) {
        shmem::unregister_pool_worker(self.0, self.1);
    }
}

/// Entry point for one resident View Pool Worker shard.
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn dogpaddle_pool_worker_main(arg: pg_sys::Datum) {
    let shard_id = extract_view_id_datum(arg).max(0) as usize;
    let pool_size = configured_worker_pool_size();
    let label = format!("pool worker shard={shard_id}/{pool_size}");
    let Some((_dbname, conn_infos)) = init_bgw_worker(&label) else {
        return;
    };
    let _pid_guard = PoolPidGuard(shard_id, my_proc_pid());
    shmem::register_pool_worker(shard_id, _pid_guard.1);

    let engine_factory = DbspEngineFactory;
    let state_store = FsStateStore::for_db(
        &conn_infos.data_directory,
        conn_infos.db_oid,
        conn_infos.use_legacy_storage,
    );
    let journal_factory = FsJournalReaderFactory::new(state_store.journal_dir());
    let catalog = PgCatalogRepo;
    let sink = SpiDeltaSink::default();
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
