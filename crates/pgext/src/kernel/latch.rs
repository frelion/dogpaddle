//! PostgreSQL BGW latch, socket wait, and `SIGHUP` config reload wrappers.

use std::ffi::c_int;

use pgrx::bgworkers::BackgroundWorker;
use pgrx::prelude::*;

/// Reload `postgresql.conf` GUCs if `SIGHUP` was received since last check.
pub fn process_sighup_if_received() {
    if BackgroundWorker::sighup_received() {
        // SAFETY: called strictly on the BGW main thread outside any transaction.
        unsafe {
            pg_sys::ProcessConfigFile(pg_sys::GucContext::PGC_SIGHUP);
        }
    }
}

/// Accept any pending PostgreSQL `ProcSignalBarrier` (e.g. `DROP DATABASE` smgr release).
///
/// Must only be called from database-connected backends where `MyProc` is initialized.
pub fn process_procsignal_barrier() {
    // SAFETY: called strictly on a DB-connected BGW main thread outside critical sections.
    unsafe {
        if pg_sys::ProcSignalBarrierPending != 0 {
            pg_sys::ProcessProcSignalBarrier();
        }
    }
}

/// Sleep on PostgreSQL's `MyLatch` OR readable data on `sock_fd`.
/// Returns `false` if `SIGTERM` or postmaster death was received.
pub fn wait_latch_or_socket(sock_fd: c_int, timeout_ms: i64) -> bool {
    let wake_events = (pg_sys::WL_LATCH_SET
        | pg_sys::WL_SOCKET_READABLE
        | pg_sys::WL_TIMEOUT
        | pg_sys::WL_POSTMASTER_DEATH) as c_int;
    // SAFETY: called strictly on the BGW main thread with a live socket fd.
    let rc = unsafe {
        let rc = pg_sys::WaitLatchOrSocket(
            pg_sys::MyLatch,
            wake_events,
            sock_fd,
            timeout_ms as std::ffi::c_long,
            pg_sys::PG_WAIT_EXTENSION,
        );
        pg_sys::ResetLatch(pg_sys::MyLatch);
        rc
    };
    process_procsignal_barrier();
    let postmaster_died = (rc & (pg_sys::WL_POSTMASTER_DEATH as c_int)) != 0;
    !BackgroundWorker::sigterm_received() && !postmaster_died
}

/// Sleep briefly on PostgreSQL's `MyLatch` for `timeout_ms` (interruptible by `SIGTERM`).
pub fn wait_latch_timeout(timeout_ms: i64) {
    let wake_events =
        (pg_sys::WL_LATCH_SET | pg_sys::WL_TIMEOUT | pg_sys::WL_POSTMASTER_DEATH) as c_int;
    // SAFETY: called strictly on the BGW main thread.
    unsafe {
        pg_sys::WaitLatch(
            pg_sys::MyLatch,
            wake_events,
            timeout_ms as std::ffi::c_long,
            pg_sys::PG_WAIT_EXTENSION,
        );
        pg_sys::ResetLatch(pg_sys::MyLatch);
    }
    process_procsignal_barrier();
}

/// Current PG backend PID (`MyProcPid`).
pub fn my_proc_pid() -> i32 {
    // SAFETY: `MyProcPid` is initialized for every PG backend/BGW process.
    unsafe { pg_sys::MyProcPid }
}

/// Best-effort wakeup of another PostgreSQL backend's `MyLatch` by PID.
pub fn set_backend_latch(pid: i32) {
    if pid <= 0 {
        return;
    }
    // SAFETY: `BackendPidGetProc` looks up a `PGPROC` slot in PG's fixed
    // shared-memory `allProcs` array; `SetLatch` on a non-null `procLatch`
    // is lock-free and benign even if the backend just exited.
    unsafe {
        let proc = pg_sys::BackendPidGetProc(pid);
        if !proc.is_null() {
            pg_sys::SetLatch(&raw mut (*proc).procLatch);
        }
    }
}
