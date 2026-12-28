//! PostgreSQL shared memory atomics for supervisor PID, catalog epoch,
//! journal watermark, and active Pool Worker PIDs for `SetLatch` wakeups.

use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};

use pgrx::{PgAtomic, pg_shmem_init};

use super::latch::set_backend_latch;

/// Maximum resident pool worker shards supported (matches `dogpaddle.worker_pool_size` max).
pub const MAX_POOL_SHARDS: usize = 64;
const HALF_POOL_SHARDS: usize = MAX_POOL_SHARDS / 2;

// SAFETY: `PgAtomic::new` is called with unique static NUL-terminated C strings
// and registered in `init_shmem()` during `_PG_init`.
static SUPERVISOR_PID: PgAtomic<AtomicI32> = unsafe { PgAtomic::new(c"dogpaddle_supervisor_pid") };
// SAFETY: same as above.
static CATALOG_EPOCH: PgAtomic<AtomicU64> = unsafe { PgAtomic::new(c"dogpaddle_catalog_epoch") };
// SAFETY: same as above.
static JOURNAL_FLUSHED_LSN: PgAtomic<AtomicU64> =
    unsafe { PgAtomic::new(c"dogpaddle_journal_flushed_lsn") };
// SAFETY: same as above. Rust std only implements `Default` for arrays up to len 32.
static POOL_WORKER_PIDS_LO: PgAtomic<[AtomicI32; HALF_POOL_SHARDS]> =
    unsafe { PgAtomic::new(c"dogpaddle_pool_worker_pids_lo") };
// SAFETY: same as above.
static POOL_WORKER_PIDS_HI: PgAtomic<[AtomicI32; HALF_POOL_SHARDS]> =
    unsafe { PgAtomic::new(c"dogpaddle_pool_worker_pids_hi") };

/// Register shared memory hooks during `_PG_init`.
pub fn init_shmem() {
    pg_shmem_init!(SUPERVISOR_PID);
    pg_shmem_init!(CATALOG_EPOCH);
    pg_shmem_init!(JOURNAL_FLUSHED_LSN);
    pg_shmem_init!(POOL_WORKER_PIDS_LO);
    pg_shmem_init!(POOL_WORKER_PIDS_HI);
}

fn pool_pid_slot(shard_id: usize) -> Option<&'static AtomicI32> {
    if shard_id < HALF_POOL_SHARDS {
        POOL_WORKER_PIDS_LO.get().get(shard_id)
    } else {
        POOL_WORKER_PIDS_HI.get().get(shard_id - HALF_POOL_SHARDS)
    }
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

pub fn register_pool_worker(shard_id: usize, pid: i32) {
    if let Some(slot) = pool_pid_slot(shard_id) {
        slot.store(pid, Ordering::SeqCst);
    }
}

pub fn unregister_pool_worker(shard_id: usize, pid: i32) {
    if let Some(slot) = pool_pid_slot(shard_id) {
        // CAS ensures a dying shard never clears a replacement worker's PID.
        let _ = slot.compare_exchange(pid, 0, Ordering::SeqCst, Ordering::SeqCst); // ignore if already overwritten
    }
}

pub fn wake_all_pool_workers() {
    for slot in POOL_WORKER_PIDS_LO
        .get()
        .iter()
        .chain(POOL_WORKER_PIDS_HI.get().iter())
    {
        let pid = slot.load(Ordering::Acquire);
        if pid > 0 {
            set_backend_latch(pid);
        }
    }
}

pub fn bump_catalog_epoch() {
    CATALOG_EPOCH.get().fetch_add(1, Ordering::SeqCst);
    set_backend_latch(supervisor_pid());
    wake_all_pool_workers();
}

pub fn catalog_epoch() -> u64 {
    CATALOG_EPOCH.get().load(Ordering::SeqCst)
}

pub fn set_journal_flushed_lsn(lsn: u64) {
    let prev = JOURNAL_FLUSHED_LSN.get().fetch_max(lsn, Ordering::SeqCst);
    if lsn > prev {
        wake_all_pool_workers();
    }
}

pub fn reset_journal_flushed_lsn() {
    JOURNAL_FLUSHED_LSN.get().store(0, Ordering::SeqCst);
}

pub fn journal_flushed_lsn() -> u64 {
    JOURNAL_FLUSHED_LSN.get().load(Ordering::SeqCst)
}
