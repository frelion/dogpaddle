//! DogPaddle PostgreSQL 18 extension entrypoint.
//!
//! All PostgreSQL C APIs (`pgrx`, SPI, `libpq`, BGW latches, PG `Query` AST)
//! live strictly in this crate and execute on PostgreSQL backend/BGW threads.
//! All stateful DBSP incremental computation lives in `dogpaddle-engine` on
//! isolated Rust threads.

mod apply;
mod bgw;
mod catalog;
mod planner;
mod repl;
mod shmem;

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

    shmem::init_shmem();
    bgw::register_gucs_and_supervisor();
}

/// Return the DogPaddle extension version.
#[pg_extern]
fn dogpaddle_version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

/// Return the PID of the running DogPaddle supervisor BGW (`0` if not loaded
/// via `shared_preload_libraries` or not running).
#[pg_extern]
fn dogpaddle_supervisor_pid() -> i32 {
    shmem::supervisor_pid()
}

/// Return whether the supervisor BGW passed its isolated-DBSP engine self-test.
#[pg_extern]
fn dogpaddle_engine_ready() -> bool {
    shmem::engine_self_test_ok()
}

/// Return whether the supervisor BGW passed its `libpq` logical replication
/// slot + exported snapshot probe.
#[pg_extern]
fn dogpaddle_repl_ready() -> bool {
    shmem::repl_probe_ok()
}

/// Phase 0 diagnostic: connect via `libpq` (`replication=database`), execute
/// `IDENTIFY_SYSTEM`, and create a temporary `pgoutput` logical slot with
/// `SNAPSHOT 'export'`.
#[pg_extern]
fn dogpaddle_probe_replication(conninfo: &str, slot_name: &str) -> String {
    match repl::probe_logical_slot(conninfo, slot_name) {
        Ok(report) => report,
        Err(err) => pgrx::error!("dogpaddle_probe_replication failed: {err}"),
    }
}

/// User-facing SQL API in the `dogpaddle` schema.
#[pg_schema]
mod dogpaddle {
    use pgrx::prelude::*;

    use crate::{catalog, shmem};

    /// Create a DBSP-powered incremental streaming table from a PostgreSQL
    /// `SELECT` query (`WHERE`, multi-table `INNER`/`LEFT JOIN`, `GROUP BY`,
    /// `DISTINCT`, `UNION ALL`).
    ///
    /// Example:
    /// ```sql
    /// SELECT dogpaddle.create_streaming_table('sales_summary', $$
    ///     SELECT c.id, c.name, COUNT(*) AS cnt, SUM(o.amount) AS total
    ///     FROM customers c
    ///     INNER JOIN orders o ON c.id = o.customer_id
    ///     WHERE o.status = 'paid'
    ///     GROUP BY c.id, c.name
    /// $$);
    /// ```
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
    /// BGW, drops its logical replication slot, publication, target table, and
    /// catalog rows).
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
    fn test_phase0_supervisor_bgw_dbsp_and_repl_ready() {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if crate::dogpaddle_supervisor_pid() > 0
                && crate::dogpaddle_engine_ready()
                && crate::dogpaddle_repl_ready()
            {
                break;
            }
            thread::sleep(Duration::from_millis(50));
        }
        assert!(
            crate::dogpaddle_supervisor_pid() > 0,
            "expected dogpaddle supervisor BGW to be running"
        );
        assert!(
            crate::dogpaddle_engine_ready(),
            "expected supervisor BGW isolated DBSP self-test to pass"
        );
        assert!(
            crate::dogpaddle_repl_ready(),
            "expected supervisor BGW libpq logical replication + exported snapshot probe to pass"
        );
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
