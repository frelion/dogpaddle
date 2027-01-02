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
pub mod session;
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

/// Read the current process resident set size (RSS) in bytes from `/proc/self/statm`.
#[cfg(target_os = "linux")]
pub fn process_rss_bytes() -> Option<u64> {
    const SC_PAGESIZE: core::ffi::c_int = 30;
    unsafe extern "C" {
        fn sysconf(name: core::ffi::c_int) -> core::ffi::c_long;
    }
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let resident_pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    // SAFETY: `sysconf(_SC_PAGESIZE)` reads a process-global immutable constant.
    let page_size = unsafe { sysconf(SC_PAGESIZE) };
    let page_bytes = if page_size > 0 { page_size as u64 } else { 4096 };
    resident_pages.checked_mul(page_bytes)
}

#[cfg(not(target_os = "linux"))]
pub fn process_rss_bytes() -> Option<u64> {
    None
}

/// Ask glibc to return freed top-of-heap arenas back to the OS kernel.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub fn trim_heap() {
    unsafe extern "C" {
        fn malloc_trim(pad: usize) -> core::ffi::c_int;
    }
    // SAFETY: `malloc_trim(0)` is a safe glibc allocator hint called on the BGW main thread.
    unsafe {
        malloc_trim(0);
    }
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub fn trim_heap() {}
