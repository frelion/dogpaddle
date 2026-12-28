//! Minimal PostgreSQL shared memory state (Phase 0 probe flags removed).

use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};

use pgrx::{PgAtomic, pg_shmem_init};

// SAFETY: `PgAtomic::new` is called with unique static NUL-terminated C strings
// and registered in `init_shmem()` during `_PG_init`.
static SUPERVISOR_PID: PgAtomic<AtomicI32> = unsafe { PgAtomic::new(c"dogpaddle_supervisor_pid") };
// SAFETY: same as above.
static CATALOG_EPOCH: PgAtomic<AtomicU64> = unsafe { PgAtomic::new(c"dogpaddle_catalog_epoch") };

/// Register shared memory hooks during `_PG_init`.
pub fn init_shmem() {
    pg_shmem_init!(SUPERVISOR_PID);
    pg_shmem_init!(CATALOG_EPOCH);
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
