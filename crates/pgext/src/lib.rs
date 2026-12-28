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
    dogpaddle_bootstrap_worker_main, dogpaddle_decoder_main, dogpaddle_pool_worker_main,
    dogpaddle_supervisor_main,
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
                shmem::bump_catalog_epoch();
                id
            }
            Err(err) => pgrx::error!("dogpaddle.create_streaming_table failed: {err}"),
        }
    }

    /// Drop a DogPaddle streaming table asynchronously (terminates its View
    /// BGW, drops its logical replication slot, publication, target table,
    /// storage directory, and catalog rows).
    #[pg_extern]
    fn drop_streaming_table(table_name: &str) -> bool {
        match catalog::request_drop_view(table_name) {
            Ok(found) => {
                if found {
                    shmem::bump_catalog_epoch();
                }
                found
            }
            Err(err) => pgrx::error!("dogpaddle.drop_streaming_table failed: {err}"),
        }
    }

    /// Trigger a full consistent-snapshot resync of a streaming table.
    #[pg_extern]
    fn refresh_streaming_table(table_name: &str) -> bool {
        match catalog::request_refresh_view(table_name) {
            Ok(found) => {
                if found {
                    shmem::bump_catalog_epoch();
                }
                found
            }
            Err(err) => pgrx::error!("dogpaddle.refresh_streaming_table failed: {err}"),
        }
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
