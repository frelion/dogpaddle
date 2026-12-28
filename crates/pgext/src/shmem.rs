//! Shared memory state published by the DogPaddle supervisor BGW.

use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};

use pgrx::{PgAtomic, pg_shmem_init};

/// Process ID of the running supervisor BGW (`0` if not yet started).
static SUPERVISOR_PID: PgAtomic<AtomicI32> = unsafe { PgAtomic::new(c"dogpaddle_supervisor_pid") };

/// Whether the supervisor BGW passed its Phase 0 isolated-DBSP self-test.
static ENGINE_SELF_TEST_OK: PgAtomic<AtomicBool> =
    unsafe { PgAtomic::new(c"dogpaddle_engine_self_test_ok") };

/// Whether the supervisor BGW passed its Phase 0 `libpq` logical replication
/// slot + exported snapshot probe.
static REPL_PROBE_OK: PgAtomic<AtomicBool> =
    unsafe { PgAtomic::new(c"dogpaddle_repl_probe_ok") };

/// Monotonic generation bumped when SQL DDL (`create_mvp_view` / `drop_view`)
/// modifies `dogpaddle.views`, prompting rapid reconciliation.
static CATALOG_EPOCH: PgAtomic<AtomicU64> = unsafe { PgAtomic::new(c"dogpaddle_catalog_epoch") };

/// Register shared memory hooks during `_PG_init`.
pub fn init_shmem() {
    pg_shmem_init!(SUPERVISOR_PID);
    pg_shmem_init!(ENGINE_SELF_TEST_OK);
    pg_shmem_init!(REPL_PROBE_OK);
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

pub fn set_engine_self_test_ok(ok: bool) {
    ENGINE_SELF_TEST_OK.get().store(ok, Ordering::SeqCst);
}

pub fn engine_self_test_ok() -> bool {
    ENGINE_SELF_TEST_OK.get().load(Ordering::SeqCst)
}

pub fn set_repl_probe_ok(ok: bool) {
    REPL_PROBE_OK.get().store(ok, Ordering::SeqCst);
}

pub fn repl_probe_ok() -> bool {
    REPL_PROBE_OK.get().load(Ordering::SeqCst)
}

pub fn bump_catalog_epoch() {
    CATALOG_EPOCH.get().fetch_add(1, Ordering::SeqCst);
}

pub fn catalog_epoch() -> u64 {
    CATALOG_EPOCH.get().load(Ordering::SeqCst)
}
