//! One-shot Bootstrap Worker BGW composition root calling
//! `dogpaddle_core::protocol::run_bootstrap_view`.

use dogpaddle_core::ports::{SupervisorCatalog, ViewStatus};
use dogpaddle_core::protocol::{BootstrapDeps, run_bootstrap_view};
use dogpaddle_engine::DbspEngineFactory;
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

use crate::catalog::{PgCatalogRepo, load_view_record};
use crate::kernel::extract_view_id_datum;
use crate::kernel::repl::{LibpqSnapshotScanner, LibpqWalFactory};
use crate::kernel::shmem;
use crate::kernel::spi_tx::run_bgw_tx_fallible;
use crate::sink::SpiDeltaSink;

use super::storage::FsStateStore;
use super::{PgSessionObserver, init_bgw_worker};

fn estimate_source_rows(view_id: i64) -> i64 {
    run_bgw_tx_fallible(|| {
        Spi::connect(|client| {
            let est = client
                .select(
                    "SELECT COALESCE(SUM(GREATEST(c.reltuples, 0))::bigint, 0)
                     FROM dogpaddle.view_sources s
                     JOIN pg_catalog.pg_namespace n ON n.nspname = s.source_schema
                     JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = s.source_table
                     WHERE s.view_id = $1",
                    Some(1),
                    &[DatumWithOid::from(view_id)],
                )?
                .next()
                .and_then(|r| r.get::<i64>(1).ok().flatten())
                .unwrap_or(0);
            Ok::<_, spi::Error>(est)
        })
        .map_err(|e| e.to_string())
    })
    .unwrap_or(0)
}

/// Entry point for a short-lived one-shot Bootstrap Worker BGW.
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn dogpaddle_bootstrap_worker_main(arg: pg_sys::Datum) {
    let view_id = extract_view_id_datum(arg);
    let label = format!("bootstrap worker view_id={view_id}");
    let Some((_dbname, conn_infos)) = init_bgw_worker(&label) else {
        return;
    };

    if conn_infos.wal_level != "logical" {
        pgrx::warning!(
            "dogpaddle[bootstrap={view_id}]: wal_level is '{}', requires 'logical'",
            conn_infos.wal_level
        );
        return;
    }

    let catalog = PgCatalogRepo;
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

    let est_rows = estimate_source_rows(view.view_id);
    let _progress_guard = shmem::BootstrapProgressGuard::start(view.view_id, est_rows);

    let engine_factory = DbspEngineFactory;
    let wal_factory = LibpqWalFactory {
        repl_conninfo: conn_infos.repl_conninfo.clone(),
    };
    let scanner = LibpqSnapshotScanner {
        sql_conninfo: conn_infos.sql_conninfo.clone(),
    };
    let sink = SpiDeltaSink::default();
    let state_store = FsStateStore::for_db(
        &conn_infos.data_directory,
        conn_infos.db_oid,
        conn_infos.use_legacy_storage,
    );
    let observer = PgSessionObserver;

    let deps = BootstrapDeps {
        engine_factory: &engine_factory,
        wal_factory: &wal_factory,
        scanner: &scanner,
        catalog: &catalog,
        publications: &catalog,
        sink: &sink,
        state_store: &state_store,
        observer: &observer,
    };

    if let Err(err) = run_bootstrap_view(&view, &deps) {
        let (status, detail) = match dogpaddle_core::types::strip_repr_conflict(&err) {
            Some(reason) => (ViewStatus::Invalid, reason),
            None => (ViewStatus::Error, err.as_str()),
        };
        pgrx::warning!(
            "dogpaddle[bootstrap={}]: cold-start failed (marking status='{}'): {detail}",
            view.view_name,
            status.as_str()
        );
        // Best-effort status persistence right before one-shot bootstrap worker exits.
        let _ = SupervisorCatalog::set_view_status(&catalog, view.view_id, status, Some(detail));
    }
}
