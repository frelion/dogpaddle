//! PostgreSQL shared memory atomics for supervisor PID, catalog epoch, and journal watermark.

use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};

use pgrx::{PgAtomic, pg_shmem_init};

// SAFETY: `PgAtomic::new` is called with unique static NUL-terminated C strings
// and registered in `init_shmem()` during `_PG_init`.
static SUPERVISOR_PID: PgAtomic<AtomicI32> = unsafe { PgAtomic::new(c"dogpaddle_supervisor_pid") };
// SAFETY: same as above.
static CATALOG_EPOCH: PgAtomic<AtomicU64> = unsafe { PgAtomic::new(c"dogpaddle_catalog_epoch") };
// SAFETY: same as above.
static JOURNAL_FLUSHED_LSN: PgAtomic<AtomicU64> =
    unsafe { PgAtomic::new(c"dogpaddle_journal_flushed_lsn") };

/// Register shared memory hooks during `_PG_init`.
pub fn init_shmem() {
    pg_shmem_init!(SUPERVISOR_PID);
    pg_shmem_init!(CATALOG_EPOCH);
    pg_shmem_init!(JOURNAL_FLUSHED_LSN);
}

pub fn set_supervisor_started(pid: i32) {
    SUPERVISOR_PID.get().store(pid, Ordering::SeqCst);
}

pub fn set_supervisor_stopped() {
    SUPERVISOR_PID.get().store(0, Ordering::SeqCst);
}

pub fn supervisor_pid() -> i32 {
    SUPERVISOR_PID.get().load(Ordering::SeqCst)
}

pub fn bump_catalog_epoch() {
    CATALOG_EPOCH.get().fetch_add(1, Ordering::SeqCst);
}

pub fn catalog_epoch() -> u64 {
    CATALOG_EPOCH.get().load(Ordering::SeqCst)
}

pub fn set_journal_flushed_lsn(lsn: u64) {
    JOURNAL_FLUSHED_LSN.get().fetch_max(lsn, Ordering::SeqCst);
}

pub fn reset_journal_flushed_lsn() {
    JOURNAL_FLUSHED_LSN.get().store(0, Ordering::SeqCst);
}

pub fn journal_flushed_lsn() -> u64 {
    JOURNAL_FLUSHED_LSN.get().load(Ordering::SeqCst)
}
