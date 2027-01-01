//! DogPaddle PostgreSQL 18 extension entrypoint.
//!
//! Architecture (strictly unidirectional, see `AGENTS.md`):
//! - `kernel/`   — thin `unsafe` PG 18 / `libpq` / AST adapter cage
//! - `frontend/` — safe Rust SQL validation and `PgQuery -> LogicalPlan` lowering
//! - `catalog/`  — `dogpaddle.views` schema, DDL guards, Event Trigger fuse, repo
//! - `sink/`     — target-table `DeltaSink` adapter (SPI)
//! - `control/`  — Supervisor, Decoder, Pool Worker & Bootstrap Worker BGW composition roots

mod catalog;
mod control;
mod frontend;
mod journal;
mod kernel;
mod sink;

pub use control::{
    dogpaddle_bootstrap_worker_main, dogpaddle_decoder_main, dogpaddle_launcher_main,
    dogpaddle_pool_worker_main, dogpaddle_supervisor_main,
};

use pgrx::prelude::*;

::pgrx::pg_module_magic!(name, version);

#[pg_guard]
pub extern "C-unwind" fn _PG_init() {
    // SAFETY: `process_shared_preload_libraries_in_progress` is a PG global
    // boolean valid during `_PG_init` on the postmaster/backend main thread.
    let preloading = unsafe { pg_sys::process_shared_preload_libraries_in_progress };
    if !preloading {
        return;
    }

    kernel::shmem::init_shmem();
    kernel::config::register_gucs_and_supervisor();
}

/// Return the DogPaddle extension version.
#[pg_extern]
fn dogpaddle_version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

/// Return the PID of the running DogPaddle supervisor BGW (`0` if not running).
#[pg_extern]
fn dogpaddle_supervisor_pid() -> i32 {
    kernel::shmem::supervisor_pid()
}

/// User-facing SQL API in the `dogpaddle` schema.
#[pg_schema]
mod dogpaddle {
    use pgrx::prelude::*;

    use crate::catalog;
    use crate::kernel::shmem;

    /// Create a DBSP-powered incremental streaming table from a PostgreSQL
    /// `SELECT` query (`WHERE`, multi-table `INNER`/`LEFT JOIN`, `GROUP BY`,
    /// `DISTINCT`, `UNION ALL`).
    #[pg_extern]
    fn create_streaming_table(table_name: &str, query_sql: &str) -> i64 {
        match catalog::create_streaming_table(table_name, query_sql) {
            Ok(id) => {
                shmem::schedule_catalog_epoch_bump();
                id
            }
            Err(err) => pgrx::error!("dogpaddle.create_streaming_table failed: {err}"),
        }
    }

    fn run_bool_ddl(op: &str, res: Result<bool, String>) -> bool {
        match res {
            Ok(found) => {
                if found {
                    shmem::schedule_catalog_epoch_bump();
                }
                found
            }
            Err(err) => pgrx::error!("dogpaddle.{op} failed: {err}"),
        }
    }

    /// Drop a DogPaddle streaming table asynchronously (terminates its View
    /// BGW, drops its logical replication slot, publication, target table,
    /// storage directory, and catalog rows).
    #[pg_extern]
    fn drop_streaming_table(table_name: &str) -> bool {
        run_bool_ddl("drop_streaming_table", catalog::request_drop_view(table_name))
    }

    /// Trigger a full consistent-snapshot resync of a streaming table.
    #[pg_extern]
    fn refresh_streaming_table(table_name: &str) -> bool {
        run_bool_ddl(
            "refresh_streaming_table",
            catalog::request_refresh_view(table_name),
        )
    }

    /// Pause incremental maintenance of a streaming table without dropping it.
    #[pg_extern]
    fn pause_streaming_table(table_name: &str) -> bool {
        run_bool_ddl("pause_streaming_table", catalog::request_pause_view(table_name))
    }

    /// Resume a paused streaming table (warm-resumes when the shared slot is continuous,
    /// otherwise triggers a consistent cold-start resync).
    #[pg_extern]
    fn resume_streaming_table(table_name: &str) -> bool {
        run_bool_ddl(
            "resume_streaming_table",
            catalog::request_resume_view(table_name),
        )
    }

    /// Internal lock-free snapshot of active bootstrap progress slots (used by `dogpaddle.view_status`).
    #[pg_extern]
    fn _bootstrap_progress() -> TableIterator<
        'static,
        (
            name!(view_id, i64),
            name!(phase, String),
            name!(rows_done, i64),
            name!(rows_est, i64),
        ),
    > {
        let rows = shmem::snapshot_bootstrap_progress()
            .into_iter()
            .map(|(view_id, phase, rows_done, rows_est)| {
                (view_id, phase.to_string(), rows_done, rows_est)
            });
        TableIterator::new(rows)
    }

    /// Internal fail-closed DDL compatibility check called by `dogpaddle._on_ddl_command_end()`.
    #[pg_extern]
    fn _source_ddl_compatible(def_json: pgrx::JsonB, relid: pg_sys::Oid) -> bool {
        let Ok(json_str) = serde_json::to_string(&def_json.0) else {
            return false;
        };
        catalog::is_source_ddl_compatible(&json_str, relid.to_u32())
    }

    /// Block until `table_name` has applied all WAL committed at call time, or until `timeout_ms`.
    #[pg_extern]
    fn wait_for_sync(table_name: &str, timeout_ms: default!(i32, 5000)) -> bool {
        match catalog::wait_for_sync_view(table_name, timeout_ms) {
            Ok(synced) => synced,
            Err(err) => pgrx::error!("dogpaddle.wait_for_sync failed: {err}"),
        }
    }

    /// Internal upgrade helper recompiling persisted `v0.1.1` plans lacking `NUMERIC` `dscale`.
    #[pg_extern]
    fn _recompile_legacy_numeric_plans() -> i64 {
        match catalog::recompile_legacy_numeric_plans() {
            Ok(cnt) => cnt,
            Err(err) => pgrx::error!("dogpaddle._recompile_legacy_numeric_plans failed: {err}"),
        }
    }

    /// Drop inactive `dogpaddle_slot_%` replication slots belonging to other databases.
    #[pg_extern]
    fn drop_orphan_slots() -> TableIterator<'static, (name!(slot_name, String),)> {
        match catalog::drop_orphan_slots() {
            Ok(dropped) => TableIterator::new(dropped.into_iter().map(|s| (s,))),
            Err(err) => pgrx::error!("dogpaddle.drop_orphan_slots failed: {err}"),
        }
    }

    struct StatusSqlSnapshot {
        db_oid: u32,
        uses_legacy_slot: bool,
        active: i64,
        initializing: i64,
        paused: i64,
        error: i64,
        invalid: i64,
        slot_lag: Option<i64>,
        current_wal: String,
        data_dir: String,
    }

    fn query_status_sql_snapshot() -> Result<StatusSqlSnapshot, spi::Error> {
        Spi::connect(|client| {
            let mut active = 0i64;
            let mut initializing = 0i64;
            let mut paused = 0i64;
            let mut error = 0i64;
            let mut invalid = 0i64;
            let mut rows = client.select(
                "SELECT
                    count(*) FILTER (WHERE status = 'active')::bigint,
                    count(*) FILTER (WHERE status IN ('initializing', 'refresh_requested', 'resyncing'))::bigint,
                    count(*) FILTER (WHERE status = 'paused')::bigint,
                    count(*) FILTER (WHERE status = 'error')::bigint,
                    count(*) FILTER (WHERE status = 'invalid')::bigint
                 FROM dogpaddle.views",
                Some(1),
                &[],
            )?;
            if let Some(row) = rows.next() {
                active = row.get::<i64>(1)?.unwrap_or(0);
                initializing = row.get::<i64>(2)?.unwrap_or(0);
                paused = row.get::<i64>(3)?.unwrap_or(0);
                error = row.get::<i64>(4)?.unwrap_or(0);
                invalid = row.get::<i64>(5)?.unwrap_or(0);
            }
            let db_oid = client
                .select(
                    "SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database()",
                    Some(1),
                    &[],
                )?
                .next()
                .and_then(|r| r.get::<pg_sys::Oid>(1).ok().flatten())
                .map_or(0, pg_sys::Oid::to_u32);
            let slot_row = client
                .select(
                    "SELECT slot_name::text,
                            pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint
                     FROM pg_replication_slots
                     WHERE slot_name IN (
                         'dogpaddle_slot_shared',
                         'dogpaddle_slot_' || (SELECT oid::text FROM pg_catalog.pg_database WHERE datname = current_database())
                     )
                       AND database = current_database()
                     ORDER BY (slot_name = 'dogpaddle_slot_shared') DESC
                     LIMIT 1",
                    Some(1),
                    &[],
                )?
                .next();
            let (uses_legacy_slot, slot_lag) = match slot_row {
                Some(r) => (
                    r.get::<String>(1).ok().flatten().as_deref() == Some("dogpaddle_slot_shared"),
                    r.get::<i64>(2).ok().flatten(),
                ),
                None => (false, None),
            };
            let current_wal = client
                .select("SELECT pg_current_wal_lsn()::text", Some(1), &[])?
                .next()
                .and_then(|r| r.get::<String>(1).ok().flatten())
                .unwrap_or_default();
            let data_dir = client
                .select("SELECT current_setting('data_directory')", Some(1), &[])?
                .next()
                .and_then(|r| r.get::<String>(1).ok().flatten())
                .unwrap_or_default();
            Ok(StatusSqlSnapshot {
                db_oid,
                uses_legacy_slot,
                active,
                initializing,
                paused,
                error,
                invalid,
                slot_lag,
                current_wal,
                data_dir,
            })
        })
    }

    /// Return a single-row global health, budget & lag snapshot for DogPaddle dashboards.
    #[allow(clippy::type_complexity)]
    #[pg_extern]
    fn status() -> TableIterator<
        'static,
        (
            name!(supervisor_pid, i32),
            name!(decoder_pid, i32),
            name!(pool_workers_alive, i32),
            name!(worker_pool_size, i32),
            name!(catalog_epoch, i64),
            name!(journal_flushed_lsn, Option<String>),
            name!(journal_bytes, i64),
            name!(disk_budget_bytes, i64),
            name!(workers_rss_mb, f64),
            name!(memory_budget_mb, i32),
            name!(active_views, i64),
            name!(initializing_views, i64),
            name!(paused_views, i64),
            name!(error_views, i64),
            name!(invalid_views, i64),
            name!(slot_lag_bytes, Option<i64>),
            name!(current_wal_lsn, String),
        ),
    > {
        let supervisor_pid = shmem::supervisor_pid();
        let decoder_pid = shmem::decoder_pid();
        let pool_size = crate::kernel::config::configured_worker_pool_size();
        let pool_workers_alive = shmem::alive_pool_worker_pids(pool_size).len() as i32;
        let catalog_epoch = shmem::catalog_epoch() as i64;
        let raw_flushed = shmem::journal_flushed_lsn();
        let journal_flushed_lsn =
            (raw_flushed > 0).then(|| dogpaddle_core::types::Lsn(raw_flushed).to_string());
        let workers_rss_mb = shmem::total_workers_rss_mb(pool_size);
        let memory_budget_mb =
            (pool_size as i32).saturating_mul(crate::kernel::config::configured_max_memory_mb());
        let disk_budget_bytes =
            crate::kernel::config::configured_max_journal_bytes().min(i64::MAX as u64) as i64;

        let snap = query_status_sql_snapshot()
            .unwrap_or_else(|e| pgrx::error!("dogpaddle.status failed: {e}"));
        let journal_dir =
            crate::control::journal_dir_for(&snap.data_dir, snap.db_oid, snap.uses_legacy_slot);
        let journal_bytes =
            crate::journal::journal_dir_bytes(&journal_dir).min(i64::MAX as u64) as i64;

        TableIterator::once((
            supervisor_pid,
            decoder_pid,
            pool_workers_alive,
            pool_size as i32,
            catalog_epoch,
            journal_flushed_lsn,
            journal_bytes,
            disk_budget_bytes,
            workers_rss_mb,
            memory_budget_mb,
            snap.active,
            snap.initializing,
            snap.paused,
            snap.error,
            snap.invalid,
            snap.slot_lag,
            snap.current_wal,
        ))
    }
}

#[cfg(any(test, feature = "pg_test"))]
#[pg_schema]
mod tests {
    use std::thread;
    use std::time::{Duration, Instant};

    use pgrx::prelude::*;

    #[pg_test]
    fn test_dogpaddle_version() {
        assert_eq!(crate::dogpaddle_version(), env!("CARGO_PKG_VERSION"));
    }

    #[pg_test]
    fn test_supervisor_bgw_running() {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if crate::dogpaddle_supervisor_pid() > 0 {
                break;
            }
            thread::sleep(Duration::from_millis(50));
        }
        assert!(
            crate::dogpaddle_supervisor_pid() > 0,
            "expected dogpaddle supervisor BGW to be running"
        );
    }

    #[pg_test]
    fn test_create_streaming_table_fail_closed_validation() {
        Spi::run("CREATE TABLE public.dp_test_src (id BIGINT PRIMARY KEY, f FLOAT8)").unwrap();
        let err = crate::catalog::create_streaming_table(
            "dp_bad_float_agg",
            "SELECT SUM(f) AS s FROM public.dp_test_src",
        );
        assert!(err.is_err(), "expected float8 SUM to be rejected fail-closed");

        let ok = crate::catalog::create_streaming_table(
            "dp_good_cnt",
            "SELECT id, COUNT(*) AS cnt FROM public.dp_test_src GROUP BY id",
        );
        assert!(ok.is_ok(), "expected valid query to succeed: {ok:?}");
    }
}

/// Required by `cargo pgrx test`.
#[cfg(test)]
pub mod pg_test {
    pub fn setup(_options: Vec<&str>) {}

    #[must_use]
    pub fn postgresql_conf_options() -> Vec<&'static str> {
        vec![
            "shared_preload_libraries = 'dogpaddle'",
            "wal_level = logical",
            "max_replication_slots = 8",
            "max_wal_senders = 8",
            "max_worker_processes = 12",
        ]
    }
}
