//! PostgreSQL shared memory atomics for supervisor/decoder PIDs, catalog epoch,
//! journal watermark, bootstrap progress, and active Pool Worker PIDs for `SetLatch` wakeups.

use std::sync::atomic::{AtomicI32, AtomicI64, AtomicU64, Ordering};

use pgrx::{PgAtomic, pg_shmem_init};

use super::latch::set_backend_latch;

/// Maximum resident pool worker shards supported (matches `dogpaddle.worker_pool_size` max).
pub const MAX_POOL_SHARDS: usize = 64;
const HALF_POOL_SHARDS: usize = MAX_POOL_SHARDS / 2;
const MAX_BOOTSTRAP_SLOTS: usize = 8;

const PHASE_NONE: i32 = 0;
const PHASE_SCANNING: i32 = 1;
const PHASE_CHECKPOINTING: i32 = 2;

// SAFETY: `PgAtomic::new` is called with unique static NUL-terminated C strings
// and registered in `init_shmem()` during `_PG_init`.
static SUPERVISOR_PID: PgAtomic<AtomicI32> = unsafe { PgAtomic::new(c"dogpaddle_supervisor_pid") };
// SAFETY: same as above.
static DECODER_PID: PgAtomic<AtomicI32> = unsafe { PgAtomic::new(c"dogpaddle_decoder_pid") };
// SAFETY: same as above.
static CATALOG_EPOCH: PgAtomic<AtomicU64> = unsafe { PgAtomic::new(c"dogpaddle_catalog_epoch") };
// SAFETY: same as above.
static JOURNAL_FLUSHED_LSN: PgAtomic<AtomicU64> =
    unsafe { PgAtomic::new(c"dogpaddle_journal_flushed_lsn") };
// SAFETY: same as above.
static DECODER_SAFE_LSN: PgAtomic<AtomicU64> =
    unsafe { PgAtomic::new(c"dogpaddle_decoder_safe_lsn") };
// SAFETY: same as above. Rust std only implements `Default` for arrays up to len 32.
static POOL_WORKER_PIDS_LO: PgAtomic<[AtomicI32; HALF_POOL_SHARDS]> =
    unsafe { PgAtomic::new(c"dogpaddle_pool_worker_pids_lo") };
// SAFETY: same as above.
static POOL_WORKER_PIDS_HI: PgAtomic<[AtomicI32; HALF_POOL_SHARDS]> =
    unsafe { PgAtomic::new(c"dogpaddle_pool_worker_pids_hi") };
// SAFETY: same as above. Fixed 8-slot lock-free bootstrap progress table.
static BOOTSTRAP_VIEW_IDS: PgAtomic<[AtomicI64; MAX_BOOTSTRAP_SLOTS]> =
    unsafe { PgAtomic::new(c"dogpaddle_bs_view_ids") };
// SAFETY: same as above.
static BOOTSTRAP_PHASES: PgAtomic<[AtomicI32; MAX_BOOTSTRAP_SLOTS]> =
    unsafe { PgAtomic::new(c"dogpaddle_bs_phases") };
// SAFETY: same as above.
static BOOTSTRAP_ROWS_DONE: PgAtomic<[AtomicI64; MAX_BOOTSTRAP_SLOTS]> =
    unsafe { PgAtomic::new(c"dogpaddle_bs_rows_done") };
// SAFETY: same as above.
static BOOTSTRAP_ROWS_EST: PgAtomic<[AtomicI64; MAX_BOOTSTRAP_SLOTS]> =
    unsafe { PgAtomic::new(c"dogpaddle_bs_rows_est") };

/// Register shared memory hooks during `_PG_init`.
pub fn init_shmem() {
    pg_shmem_init!(SUPERVISOR_PID);
    pg_shmem_init!(DECODER_PID);
    pg_shmem_init!(CATALOG_EPOCH);
    pg_shmem_init!(JOURNAL_FLUSHED_LSN);
    pg_shmem_init!(DECODER_SAFE_LSN);
    pg_shmem_init!(POOL_WORKER_PIDS_LO);
    pg_shmem_init!(POOL_WORKER_PIDS_HI);
    pg_shmem_init!(BOOTSTRAP_VIEW_IDS);
    pg_shmem_init!(BOOTSTRAP_PHASES);
    pg_shmem_init!(BOOTSTRAP_ROWS_DONE);
    pg_shmem_init!(BOOTSTRAP_ROWS_EST);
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

pub fn set_supervisor_stopped(pid: i32) {
    // CAS ensures a dying supervisor never clears a replacement supervisor's PID.
    let _ = SUPERVISOR_PID
        .get()
        .compare_exchange(pid, 0, Ordering::SeqCst, Ordering::SeqCst); // ignore if already overwritten
}

pub fn supervisor_pid() -> i32 {
    SUPERVISOR_PID.get().load(Ordering::SeqCst)
}

pub fn set_decoder_pid(pid: i32) {
    DECODER_PID.get().store(pid, Ordering::SeqCst);
}

pub fn clear_decoder_pid(pid: i32) {
    // CAS ensures a dying decoder never clears a replacement decoder's PID.
    let _ = DECODER_PID
        .get()
        .compare_exchange(pid, 0, Ordering::SeqCst, Ordering::SeqCst); // ignore if already overwritten
}

pub fn decoder_pid() -> i32 {
    DECODER_PID.get().load(Ordering::SeqCst)
}

pub fn record_decoder_safe_lsn(lsn: u64) {
    DECODER_SAFE_LSN.get().fetch_max(lsn, Ordering::Release);
}

pub fn decoder_safe_lsn() -> u64 {
    DECODER_SAFE_LSN.get().load(Ordering::Acquire)
}

pub fn reset_decoder_safe_lsn() {
    DECODER_SAFE_LSN.get().store(0, Ordering::SeqCst);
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

pub fn alive_pool_worker_pids(pool_size: usize) -> Vec<i32> {
    let limit = pool_size.min(MAX_POOL_SHARDS);
    let mut pids = Vec::with_capacity(limit);
    for shard_id in 0..limit {
        if let Some(slot) = pool_pid_slot(shard_id) {
            let pid = slot.load(Ordering::Acquire);
            if pid > 0 {
                pids.push(pid);
            }
        }
    }
    pids
}

fn read_proc_vm_rss_kb(pid: i32) -> u64 {
    let path = format!("/proc/{pid}/status");
    let Ok(content) = std::fs::read_to_string(&path) else {
        return 0;
    };
    for line in content.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            return rest
                .split_whitespace()
                .next()
                .and_then(|n| n.parse::<u64>().ok())
                .unwrap_or(0);
        }
    }
    0
}

pub fn total_workers_rss_mb(pool_size: usize) -> f64 {
    let mut pids = alive_pool_worker_pids(pool_size);
    for pid in [supervisor_pid(), decoder_pid()] {
        if pid > 0 && !pids.contains(&pid) {
            pids.push(pid);
        }
    }
    let total_kb: u64 = pids.into_iter().map(read_proc_vm_rss_kb).sum();
    (total_kb as f64 / 1024.0 * 10.0).round() / 10.0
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

thread_local! {
    static XACT_CB_REGISTERED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static PENDING_EPOCH_BUMP: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

unsafe extern "C-unwind" fn on_catalog_xact_event(
    event: pgrx::pg_sys::XactEvent::Type,
    _arg: *mut std::ffi::c_void,
) {
    match event {
        pgrx::pg_sys::XactEvent::XACT_EVENT_COMMIT
        | pgrx::pg_sys::XactEvent::XACT_EVENT_PARALLEL_COMMIT => {
            if PENDING_EPOCH_BUMP.with(|f| f.replace(false)) {
                bump_catalog_epoch();
            }
        }
        pgrx::pg_sys::XactEvent::XACT_EVENT_ABORT
        | pgrx::pg_sys::XactEvent::XACT_EVENT_PARALLEL_ABORT => {
            PENDING_EPOCH_BUMP.with(|f| f.set(false));
        }
        _ => {}
    }
}

/// Defer `bump_catalog_epoch()` until the enclosing SQL transaction commits so
/// background workers never observe a pre-commit catalog snapshot and miss the change.
pub fn schedule_catalog_epoch_bump() {
    if !XACT_CB_REGISTERED.with(|f| f.replace(true)) {
        // SAFETY: Registered once per backend with a static C-unwind callback and null arg.
        unsafe {
            pgrx::pg_sys::RegisterXactCallback(Some(on_catalog_xact_event), std::ptr::null_mut());
        }
    }
    PENDING_EPOCH_BUMP.with(|f| f.set(true));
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

fn phase_to_code(phase: &str) -> i32 {
    match phase {
        "scanning" => PHASE_SCANNING,
        "checkpointing" => PHASE_CHECKPOINTING,
        _ => PHASE_NONE,
    }
}

fn code_to_phase(code: i32) -> &'static str {
    match code {
        PHASE_SCANNING => "scanning",
        PHASE_CHECKPOINTING => "checkpointing",
        _ => "queued",
    }
}

/// RAII guard claiming a lock-free shared-memory progress slot for an active bootstrap worker.
pub struct BootstrapProgressGuard {
    slot: Option<usize>,
}

impl BootstrapProgressGuard {
    pub fn start(view_id: i64, rows_est: i64) -> Self {
        if view_id <= 0 {
            return Self { slot: None };
        }
        let ids = BOOTSTRAP_VIEW_IDS.get();
        let phases = BOOTSTRAP_PHASES.get();
        let dones = BOOTSTRAP_ROWS_DONE.get();
        let ests = BOOTSTRAP_ROWS_EST.get();
        for (i, slot) in ids.iter().enumerate() {
            if slot
                .compare_exchange(0, view_id, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                dones[i].store(0, Ordering::Release);
                ests[i].store(rows_est.max(0), Ordering::Release);
                phases[i].store(PHASE_SCANNING, Ordering::Release);
                return Self { slot: Some(i) };
            }
        }
        Self { slot: None }
    }
}

impl Drop for BootstrapProgressGuard {
    fn drop(&mut self) {
        if let Some(i) = self.slot {
            BOOTSTRAP_PHASES.get()[i].store(PHASE_NONE, Ordering::Release);
            BOOTSTRAP_ROWS_DONE.get()[i].store(0, Ordering::Release);
            BOOTSTRAP_ROWS_EST.get()[i].store(0, Ordering::Release);
            BOOTSTRAP_VIEW_IDS.get()[i].store(0, Ordering::Release);
        }
    }
}

pub fn update_bootstrap_progress(view_id: i64, phase: &str, rows_done: u64) {
    let ids = BOOTSTRAP_VIEW_IDS.get();
    let code = phase_to_code(phase);
    let done_i64 = rows_done.min(i64::MAX as u64) as i64;
    for (i, slot) in ids.iter().enumerate() {
        if slot.load(Ordering::Acquire) == view_id {
            BOOTSTRAP_ROWS_DONE.get()[i].store(done_i64, Ordering::Release);
            BOOTSTRAP_PHASES.get()[i].store(code, Ordering::Release);
            return;
        }
    }
}

pub fn snapshot_bootstrap_progress() -> Vec<(i64, &'static str, i64, i64)> {
    let ids = BOOTSTRAP_VIEW_IDS.get();
    let phases = BOOTSTRAP_PHASES.get();
    let dones = BOOTSTRAP_ROWS_DONE.get();
    let ests = BOOTSTRAP_ROWS_EST.get();
    let mut out = Vec::new();
    for (i, slot) in ids.iter().enumerate() {
        let view_id = slot.load(Ordering::Acquire);
        if view_id > 0 {
            let phase = code_to_phase(phases[i].load(Ordering::Acquire));
            let rows_done = dones[i].load(Ordering::Acquire);
            let rows_est = ests[i].load(Ordering::Acquire);
            out.push((view_id, phase, rows_done, rows_est));
        }
    }
    out
}
