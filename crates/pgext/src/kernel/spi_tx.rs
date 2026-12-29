//! Fallible PostgreSQL BGW transaction helper and local connection discovery.

use std::panic::AssertUnwindSafe;

use pgrx::prelude::*;

/// Local PostgreSQL server parameters discovered by a BGW on startup.
#[derive(Debug, Clone)]
pub struct LocalConnInfos {
    pub wal_level: String,
    pub data_directory: String,
    pub repl_conninfo: String,
    pub sql_conninfo: String,
}

/// Execute a PostgreSQL BGW transaction that commits iff `f` returns `Ok(T)`,
/// and explicitly aborts (rolling back all partial SPI mutations) on `Err` or
/// any caught PostgreSQL `ERROR`.
pub fn run_bgw_tx_fallible<T, F>(f: F) -> Result<T, String>
where
    F: FnOnce() -> Result<T, String>,
{
    // SAFETY: called strictly on a registered BGW main thread outside any active transaction.
    unsafe {
        pg_sys::SetCurrentStatementStartTimestamp();
        pg_sys::StartTransactionCommand();
        pg_sys::PushActiveSnapshot(pg_sys::GetTransactionSnapshot());
    }

    let outcome = PgTryBuilder::new(AssertUnwindSafe(f))
        .catch_others(|err| Err(format!("PostgreSQL ERROR in BGW transaction: {err:?}")))
        .execute();

    match outcome {
        Ok(val) => {
            // SAFETY: active snapshot and transaction were started above.
            unsafe {
                pg_sys::PopActiveSnapshot();
                pg_sys::CommitTransactionCommand();
            }
            Ok(val)
        }
        Err(err) => {
            // SAFETY: clean rollback on either logical Err or caught PG ERROR.
            unsafe {
                if pg_sys::ActiveSnapshotSet() {
                    pg_sys::PopActiveSnapshot();
                }
                pg_sys::AbortCurrentTransaction();
            }
            Err(err)
        }
    }
}

/// Execute a fallible mutable SPI block inside a BGW transaction, flattening
/// `spi::Error` and logical errors into a single `Result<T, String>`.
pub fn run_bgw_spi_mut<T, F>(context: &str, f: F) -> Result<T, String>
where
    F: FnOnce(&mut spi::SpiClient<'_>) -> Result<T, String>,
{
    run_bgw_tx_fallible(|| {
        let mut inner: Option<Result<T, String>> = None;
        Spi::connect_mut(|client| {
            inner = Some(f(client));
            Ok::<_, spi::Error>(())
        })
        .map_err(|e| format!("{context}: {e}"))?;
        inner.unwrap_or_else(|| Err(format!("{context}: SPI callback did not execute")))
    })
}

struct ActiveSnapshotGuard;

impl Drop for ActiveSnapshotGuard {
    fn drop(&mut self) {
        // SAFETY: matches the `PushActiveSnapshot` performed when the guard was created.
        unsafe {
            pg_sys::PopActiveSnapshot();
        }
    }
}

/// Run `f` with a freshly acquired MVCC snapshot (`GetLatestSnapshot`) active on PG's stack,
/// enabling polling functions like `dogpaddle.wait_for_sync` to observe concurrent commits.
pub fn with_latest_snapshot<T, F: FnOnce() -> T>(f: F) -> T {
    // SAFETY: called on a backend main thread during a valid transaction.
    unsafe {
        pg_sys::PushActiveSnapshot(pg_sys::GetLatestSnapshot());
    }
    let _guard = ActiveSnapshotGuard;
    f()
}

/// Return `true` while PostgreSQL is in standby/crash recovery (`pg_is_in_recovery()`).
pub fn is_in_recovery() -> bool {
    // SAFETY: `RecoveryInProgress()` reads PG backend recovery state, safe on any BGW main thread.
    unsafe { pg_sys::RecoveryInProgress() }
}

pub fn query_local_conninfos(dbname: &str) -> Result<LocalConnInfos, String> {
    let (wal_level, data_directory, port, sock_dirs, user) = run_bgw_tx_fallible(|| {
        let wal_level: String = Spi::get_one("SHOW wal_level")
            .map_err(|e| e.to_string())?
            .unwrap_or_default();
        let data_directory: String = Spi::get_one("SHOW data_directory")
            .map_err(|e| e.to_string())?
            .unwrap_or_default();
        let port: String = Spi::get_one("SHOW port")
            .map_err(|e| e.to_string())?
            .unwrap_or_default();
        let sock_dirs: String = Spi::get_one("SHOW unix_socket_directories")
            .map_err(|e| e.to_string())?
            .unwrap_or_default();
        let user: String = Spi::get_one("SELECT current_user::text")
            .map_err(|e| e.to_string())?
            .unwrap_or_default();
        Ok((wal_level, data_directory, port, sock_dirs, user))
    })?;

    let host = sock_dirs
        .split(',')
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("127.0.0.1");

    let sql_conninfo = format!("host={host} port={port} dbname={dbname} user={user}");
    let repl_conninfo = format!("{sql_conninfo} replication=database");

    Ok(LocalConnInfos {
        wal_level,
        data_directory,
        repl_conninfo,
        sql_conninfo,
    })
}
