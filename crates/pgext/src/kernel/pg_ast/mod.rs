//! Safe boundary around PostgreSQL 18's `raw_parser` and
//! `pg_analyze_and_rewrite_fixedparams`.

mod extract;
mod extract_expr;
mod extract_helpers;
mod types;

use std::ffi::CString;
use std::panic::AssertUnwindSafe;

use pgrx::prelude::*;

pub use types::*;

/// PostgreSQL `PROVOLATILE_IMMUTABLE` constant (`'i'`).
pub const PROVOLATILE_IMMUTABLE: u8 = pg_sys::PROVOLATILE_IMMUTABLE;
/// PostgreSQL `PROVOLATILE_STABLE` constant (`'s'`).
pub const PROVOLATILE_STABLE: u8 = pg_sys::PROVOLATILE_STABLE;

pub const FRAMEOPTION_NONDEFAULT: i32 = pg_sys::FRAMEOPTION_NONDEFAULT as i32;
pub const FRAMEOPTION_RANGE: i32 = pg_sys::FRAMEOPTION_RANGE as i32;
pub const FRAMEOPTION_ROWS: i32 = pg_sys::FRAMEOPTION_ROWS as i32;
pub const FRAMEOPTION_GROUPS: i32 = pg_sys::FRAMEOPTION_GROUPS as i32;
pub const FRAMEOPTION_EXCLUSION: i32 = pg_sys::FRAMEOPTION_EXCLUSION as i32;
pub const FRAMEOPTION_START_UNBOUNDED_PRECEDING: i32 =
    pg_sys::FRAMEOPTION_START_UNBOUNDED_PRECEDING as i32;
pub const FRAMEOPTION_START_CURRENT_ROW: i32 = pg_sys::FRAMEOPTION_START_CURRENT_ROW as i32;
pub const FRAMEOPTION_START_OFFSET_PRECEDING: i32 =
    pg_sys::FRAMEOPTION_START_OFFSET_PRECEDING as i32;
pub const FRAMEOPTION_START_OFFSET_FOLLOWING: i32 =
    pg_sys::FRAMEOPTION_START_OFFSET_FOLLOWING as i32;
pub const FRAMEOPTION_END_UNBOUNDED_FOLLOWING: i32 =
    pg_sys::FRAMEOPTION_END_UNBOUNDED_FOLLOWING as i32;
pub const FRAMEOPTION_END_CURRENT_ROW: i32 = pg_sys::FRAMEOPTION_END_CURRENT_ROW as i32;
pub const FRAMEOPTION_END_OFFSET_PRECEDING: i32 = pg_sys::FRAMEOPTION_END_OFFSET_PRECEDING as i32;
pub const FRAMEOPTION_END_OFFSET_FOLLOWING: i32 = pg_sys::FRAMEOPTION_END_OFFSET_FOLLOWING as i32;

/// Parse, analyze, rewrite, and extract a single SQL `SELECT` query into a
/// safe owned [`PgQuery`] value.
pub fn parse_and_extract_query(query_sql: &str) -> Result<PgQuery, String> {
    let trimmed = query_sql.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return Err("query SQL must not be empty".to_string());
    }
    let c_sql =
        CString::new(trimmed).map_err(|_| "query SQL contains interior NUL byte".to_string())?;

    let query_ptr = PgTryBuilder::new(AssertUnwindSafe(|| {
        // SAFETY: runs inside PG backend under `PgTryBuilder` with a valid
        // NUL-terminated SQL string; `query_ptr` stays in the current memory
        // context and never escapes `parse_and_extract_query`.
        unsafe {
            let raw_list =
                pg_sys::raw_parser(c_sql.as_ptr(), pg_sys::RawParseMode::RAW_PARSE_DEFAULT);
            if extract::list_len(raw_list) != 1 {
                return Err("query SQL must contain exactly one SELECT statement".to_string());
            }
            let raw_stmt = extract::list_nth_ptr::<pg_sys::RawStmt>(raw_list, 0);
            if raw_stmt.is_null() {
                return Err("raw_parser returned null statement".to_string());
            }

            let query_list = pg_sys::pg_analyze_and_rewrite_fixedparams(
                raw_stmt,
                c_sql.as_ptr(),
                std::ptr::null(),
                0,
                std::ptr::null_mut(),
            );
            if extract::list_len(query_list) != 1 {
                return Err(
                    "rewritten query must produce exactly one SELECT Query (rules expanding to multiple queries are unsupported)"
                        .to_string(),
                );
            }
            let q = extract::list_nth_ptr::<pg_sys::Query>(query_list, 0);
            if q.is_null() {
                return Err("pg_analyze_and_rewrite_fixedparams returned null Query".to_string());
            }
            Ok(q)
        }
    }))
    .catch_others(|err| Err(format!("SQL parse/analyze error: {err:?}")))
    .execute()?;

    super::session::SessionContract::with_canonical_output_gucs(|| {
        extract::extract_query(query_ptr)
    })
}
