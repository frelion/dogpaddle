//! Thin `unsafe` PostgreSQL 18 kernel adapter cage.
//!
//! All raw `pg_sys` pointer dereferences, `libpq` FFI calls, BGW latches,
//! GUC registration, shared memory atomics, and transaction boundaries live
//! strictly inside `kernel/`. Upper layers (`frontend`, `catalog`, `sink`,
//! `control`) work exclusively with safe Rust types and `dogpaddle-core` ports.

pub mod config;
pub mod latch;
pub mod pg_ast;
pub mod repl;
pub mod shmem;
pub mod spi_tx;
mod sql_ident;

pub use sql_ident::{quote_ident, quote_qualified};

use pgrx::prelude::*;

/// Safely extract the non-null `int8` `view_id` datum passed to `dogpaddle_view_worker_main`.
pub fn extract_view_id_datum(arg: pg_sys::Datum) -> i64 {
    // SAFETY: `dogpaddle_view_worker_main` is always launched by
    // `PgWorkerHost::spawn` with a non-null `INT8OID` `view_id` datum.
    unsafe { i64::from_polymorphic_datum(arg, false, pg_sys::INT8OID) }
        .expect("dogpaddle_view_worker_main requires non-null int8 view_id argument")
}
