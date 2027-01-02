//! Single source of truth for deterministic PostgreSQL session formatting GUCs.
//!
//! Every connection opened by DogPaddle (snapshot SQL scans, logical replication
//! `walsender` streams, and background worker SPI sessions) must satisfy this
//! contract so `bytea`, temporal, and floating-point text outputs match the
//! canonical wire parsers fail-closed.

use std::ffi::CStr;
use std::panic::AssertUnwindSafe;

use pgrx::prelude::*;

use super::repl::PgConn;
use super::spi_tx::run_bgw_tx_fallible;

const STARTUP_GUC_OPTS: &str = "client_encoding=UTF8 options='-c bytea_output=hex -c DateStyle=ISO,YMD -c IntervalStyle=postgres -c TimeZone=UTC -c extra_float_digits=3'";

const PIN_SESSION_SQL: &str = "\
SET client_encoding = 'UTF8'; \
SET bytea_output = 'hex'; \
SET DateStyle = 'ISO, YMD'; \
SET IntervalStyle = 'postgres'; \
SET TimeZone = 'UTC'; \
SET extra_float_digits = 3";

const VERIFY_SESSION_SQL: &str = "\
SELECT current_setting('bytea_output'), \
       current_setting('client_encoding'), \
       current_setting('DateStyle'), \
       current_setting('TimeZone')";

/// Session contract enforced across every PostgreSQL connection and BGW SPI session.
pub struct SessionContract;

/// A `libpq` SQL connection guaranteed to have been pinned and verified under
/// [`SessionContract`].
pub struct PinnedSqlConn(PgConn);

impl PinnedSqlConn {
    pub fn exec_ok(&self, sql: &str) -> Result<super::repl::PgRes, String> {
        self.0.exec_ok(sql)
    }
}

fn with_contract_options(base_conninfo: &str) -> String {
    if base_conninfo.contains("options=") {
        base_conninfo.to_string()
    } else {
        format!("{base_conninfo} {STARTUP_GUC_OPTS}")
    }
}

fn verify_contract_values(
    bytea_output: &str,
    client_encoding: &str,
    datestyle: &str,
    timezone: &str,
) -> Result<(), String> {
    if bytea_output != "hex" {
        return Err(format!(
            "session contract violated: bytea_output='{bytea_output}', expected 'hex'"
        ));
    }
    if !client_encoding.eq_ignore_ascii_case("UTF8") {
        return Err(format!(
            "session contract violated: client_encoding='{client_encoding}', expected 'UTF8'"
        ));
    }
    if !datestyle.starts_with("ISO") {
        return Err(format!(
            "session contract violated: DateStyle='{datestyle}', expected 'ISO, ...'"
        ));
    }
    if timezone != "UTC" {
        return Err(format!(
            "session contract violated: TimeZone='{timezone}', expected 'UTC'"
        ));
    }
    Ok(())
}

const CANONICAL_OUTPUT_GUCS: &[(&CStr, &CStr)] = &[
    (c"bytea_output", c"hex"),
    (c"DateStyle", c"ISO, YMD"),
    (c"IntervalStyle", c"postgres"),
    (c"TimeZone", c"UTC"),
    (c"extra_float_digits", c"3"),
];

impl SessionContract {
    /// Append canonical startup GUC options to a base `libpq` conninfo string.
    pub fn decorate_conninfo(base_conninfo: &str) -> String {
        with_contract_options(base_conninfo)
    }

    /// Open a logical replication connection carrying the session GUC contract.
    pub fn connect_repl(repl_conninfo: &str) -> Result<PgConn, String> {
        PgConn::connect(&with_contract_options(repl_conninfo))
    }

    /// Open a SQL connection, pin every session GUC explicitly, and verify them.
    pub fn connect_sql(sql_conninfo: &str) -> Result<PinnedSqlConn, String> {
        let conn = PgConn::connect(&with_contract_options(sql_conninfo))?;
        conn.exec_ok(PIN_SESSION_SQL)?;
        let res = conn.exec_ok(VERIFY_SESSION_SQL)?;
        verify_contract_values(
            res.get_str(0, 0).as_deref().unwrap_or(""),
            res.get_str(0, 1).as_deref().unwrap_or(""),
            res.get_str(0, 2).as_deref().unwrap_or(""),
            res.get_str(0, 3).as_deref().unwrap_or(""),
        )?;
        Ok(PinnedSqlConn(conn))
    }

    /// Pin and verify the current BGW backend session GUCs before any SPI work.
    pub fn pin_bgw_spi() -> Result<(), String> {
        run_bgw_tx_fallible(|| {
            Spi::run(PIN_SESSION_SQL).map_err(|e| format!("failed to pin BGW session GUCs: {e}"))?;
            let (bytea, enc, ds, tz) = Spi::connect(|client| {
                let mut rows = client.select(VERIFY_SESSION_SQL, Some(1), &[])?;
                let row = rows
                    .next()
                    .ok_or(spi::Error::InvalidPosition)?;
                Ok::<_, spi::Error>((
                    row.get::<String>(1)?.unwrap_or_default(),
                    row.get::<String>(2)?.unwrap_or_default(),
                    row.get::<String>(3)?.unwrap_or_default(),
                    row.get::<String>(4)?.unwrap_or_default(),
                ))
            })
            .map_err(|e| format!("failed to verify BGW session GUCs: {e}"))?;
            verify_contract_values(&bytea, &enc, &ds, &tz)
        })
    }

    /// Run `f` under canonical output-formatting GUCs and restore the caller's
    /// session GUCs immediately on exit (including `Err` and PG `ERROR`).
    pub fn with_canonical_output_gucs<T>(
        f: impl FnOnce() -> Result<T, String>,
    ) -> Result<T, String> {
        // SAFETY: runs on the PG backend main thread; `NewGUCNestLevel` pairs
        // with `AtEOXact_GUC(true, save_nestlevel)` in `PgTryBuilder::finally`
        // (PostgreSQL's `fmgr_security_definer` save/restore contract).
        let save_nestlevel = unsafe { pg_sys::NewGUCNestLevel() };
        PgTryBuilder::new(AssertUnwindSafe(|| {
            for (name, val) in CANONICAL_OUTPUT_GUCS {
                // SAFETY: static NUL-terminated ASCII C strings for standard
                // `PGC_USERSET` formatting GUCs, applied with `GUC_ACTION_SAVE`
                // inside the active GUC nest level.
                unsafe {
                    pg_sys::set_config_option(
                        name.as_ptr(),
                        val.as_ptr(),
                        pg_sys::GucContext::PGC_USERSET,
                        pg_sys::GucSource::PGC_S_SESSION,
                        pg_sys::GucAction::GUC_ACTION_SAVE,
                        true,
                        pg_sys::ERROR,
                        false,
                    );
                }
            }
            f()
        }))
        .catch_others(|err| Err(format!("SQL constant extraction error: {err:?}")))
        .finally(|| {
            // SAFETY: unwinds the exact nest level opened above, restoring the
            // caller's session GUCs on normal return, Rust panic, or PG ERROR.
            unsafe {
                pg_sys::AtEOXact_GUC(true, save_nestlevel);
            }
        })
        .execute()
    }
}
