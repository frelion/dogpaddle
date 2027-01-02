//! Pure-Rust sharded View Pool Worker state machine.
//!
//! One resident Pool Worker hosts all `active` streaming tables assigned to
//! `shard_id = view_id % pool_size`. Each mounted view retains:
//! - its own independent [`ComputeEngine`] (DBSP thread + spill/checkpoint dir),
//! - its own independent [`JournalReader`] cursor and `Relation` metadata map,
//! - its own [`LsnWatermark`] and atomic SPI target-table transaction.
//!
//! Faults, `Trimmed` journal fallbacks, `TRUNCATE`, and schema drift on one view
//! ONLY unmount and transition that single view — sibling views in the same
//! shard continue processing without interruption.

use std::collections::{BTreeMap, HashSet};
use std::time::{Duration, Instant};

use uuid::Uuid;

use crate::ports::{
    ComputeEngine, ComputeEngineFactory, DeltaSink, EngineLaunchConfig, JournalRead, JournalReader,
    JournalReaderFactory, StateStore, StorageSpec, ViewCatalog, ViewRecord, ViewStatus,
};
use crate::wire::RelationCache;

use super::{Lsn, LsnWatermark};

/// Runtime tuning parameters snapshotted by workers.
#[derive(Debug, Clone, Copy)]
pub struct SessionConfig {
    pub min_spill_bytes: u64,
    pub max_rss_bytes: Option<u64>,
    pub checkpoint_interval_tx: u64,
    pub checkpoint_interval_sec: u64,
    pub wait_timeout_ms: i64,
    pub max_batch_txs: usize,
    pub burst_coalesce_ms: u64,
}

/// Observer hooks decoupling protocol execution from PostgreSQL logging and signals.
pub trait SessionObserver {
    fn should_shutdown(&self) -> bool;
    fn poll_signals(&self);
    fn config(&self) -> SessionConfig;
    fn catalog_epoch(&self) -> u64 {
        0
    }
    fn on_bootstrap_progress(&self, _view_id: i64, _phase: &str, _rows_done: u64) {}
    /// Monotonic clock for every scheduling / checkpoint / flush timer (injectable for simulation).
    fn now(&self) -> Instant {
        Instant::now()
    }
    fn process_rss_bytes(&self) -> Option<u64> {
        None
    }
    fn trim_heap(&self) {}
    fn coalesce_wait(&self, ms: u64) {
        std::thread::sleep(Duration::from_millis(ms));
    }
    fn log(&self, msg: &str);
    fn warn(&self, msg: &str);
}

/// All outer-adapter ports required to drive one sharded Pool Worker.
pub struct PoolWorkerDeps<'a, C, J, K, D, O>
where
    C: ComputeEngineFactory,
    J: JournalReaderFactory,
    K: ViewCatalog,
    D: DeltaSink,
    O: SessionObserver,
{
    pub engine_factory: &'a C,
    pub journal_factory: &'a J,
    pub catalog: &'a K,
    pub sink: &'a D,
    pub state_store: &'a dyn StateStore,
    pub observer: &'a O,
}

pub(super) struct MountedView<E: ComputeEngine, R: JournalReader> {
    pub(super) view: ViewRecord,
    pub(super) engine: E,
    pub(super) reader: R,
    pub(super) watermark: LsnWatermark,
    /// Highest `commit_lsn` already absorbed into `engine`.
    pub(super) cursor_lsn: Lsn,
    /// Checkpoint UUID used when this instance was warm-mounted.
    pub(super) mounted_cp_uuid: Uuid,
    pub(super) relations: RelationCache,
    pub(super) tx_since_checkpoint: u64,
    pub(super) last_checkpoint_at: Instant,
    /// Latest unrelated/empty commit LSN not yet persisted to `dogpaddle.views.applied_lsn`.
    pub(super) pending_empty_lsn: Option<Lsn>,
    pub(super) skipped_empty_batches: u32,
    pub(super) last_applied_flush_at: Instant,
    /// Logical time of the current scheduling step (from [`SessionObserver::now`]).
    pub(super) now: Instant,
    /// Active committed multi-chunk tx currently staged into DBSP: `(commit_lsn, pushed_any)`.
    pub(super) staged_chunk_tx: Option<(Lsn, bool)>,
    /// First `TxChunk` observed during burst coalescing, deferred until the current small batch commits.
    pub(super) pending_chunk: Option<(Vec<Vec<u8>>, Lsn, crate::wire::JournalTxChunk)>,
    /// Accumulated execution time (us) used by CFS-style fair scheduling within a shard.
    pub(super) vruntime_us: u64,
    /// Per-view adaptive `read_after` transaction cap to slice heavy views on shared shards.
    pub(super) adaptive_batch_txs: usize,
}

const SLOW_STEP_US: u64 = 50_000;
const FAST_STEP_US: u64 = 15_000;
const VRUNTIME_NORM_THRESHOLD: u64 = 1_000_000_000;

/// Deterministic low-discrepancy phase slot in `0..256` derived from `view_id`.
pub(super) fn checkpoint_phase_slot(view_id: i64) -> u64 {
    ((view_id as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)) >> 56
}

/// Initial tx counter offset in `[0, interval_tx / 2)` to stagger sibling view checkpoints.
pub(super) fn initial_checkpoint_tx_offset(view_id: i64, interval_tx: u64) -> u64 {
    if interval_tx < 16 {
        return 0;
    }
    (checkpoint_phase_slot(view_id) * (interval_tx / 2)) / 256
}

/// Initial elapsed-time offset in `[0, interval_sec / 2)` to stagger time-based checkpoints.
pub(super) fn initial_checkpoint_time_offset(view_id: i64, interval_sec: u64) -> Duration {
    if interval_sec < 10 {
        return Duration::ZERO;
    }
    Duration::from_secs((checkpoint_phase_slot(view_id) * (interval_sec / 2)) / 256)
}

/// AIMD-like batch cap adjustment: halve on slow steps (>50ms), double on fast steps (<15ms).
pub(super) fn next_adaptive_batch(current: usize, elapsed_us: u64, max_batch: usize) -> usize {
    let max_b = max_batch.max(1);
    let cur = current.clamp(1, max_b);
    if elapsed_us > SLOW_STEP_US {
        (cur / 2).max(1)
    } else if elapsed_us < FAST_STEP_US {
        cur.saturating_mul(2).min(max_b)
    } else {
        cur
    }
}

mod checkpoint;
mod memory;
mod step;
use step::step_mounted_view;

pub(super) enum StepResult {
    Idle,
    Progressed,
    NeedsResync,
    Invalidated(String),
}

/// Run the resident event loop for one shard of the View Worker Pool until shutdown.
pub fn run_pool_worker<C, J, K, D, O>(
    shard_id: usize,
    pool_size: usize,
    deps: &PoolWorkerDeps<'_, C, J, K, D, O>,
) -> Result<(), String>
where
    C: ComputeEngineFactory,
    J: JournalReaderFactory,
    K: ViewCatalog,
    D: DeltaSink,
    O: SessionObserver,
{
    let mut mounted: BTreeMap<i64, MountedView<C::Engine, J::Reader>> = BTreeMap::new();
    let start = deps.observer.now();
    let mut last_reconcile = start.checked_sub(Duration::from_secs(10)).unwrap_or(start);
    let mut last_mem_check = start;
    let mut last_epoch: Option<u64> = None;
    let fallback_reconcile_interval = Duration::from_secs(2);
    const MEMORY_CHECK_INTERVAL: Duration = Duration::from_secs(2);

    loop {
        if deps.observer.should_shutdown() {
            for (_, m) in std::mem::take(&mut mounted) {
                m.engine.shutdown();
            }
            return Ok(());
        }
        deps.observer.poll_signals();
        let cfg = deps.observer.config();

        let current_epoch = deps.observer.catalog_epoch();
        if last_epoch != Some(current_epoch)
            || deps.observer.now().saturating_duration_since(last_reconcile) >= fallback_reconcile_interval
        {
            reconcile_shard(shard_id, pool_size, deps, cfg, &mut mounted);
            last_epoch = Some(current_epoch);
            last_reconcile = deps.observer.now();
        }

        if deps.observer.now().saturating_duration_since(last_mem_check) >= MEMORY_CHECK_INTERVAL {
            memory::enforce_memory_budget(deps, cfg, &mut mounted);
            last_mem_check = deps.observer.now();
        }

        if dispatch_one_fair_step(deps, cfg, &mut mounted) {
            continue;
        }

        let min_cursor = mounted
            .values()
            .map(|m| m.cursor_lsn)
            .min()
            .unwrap_or(Lsn::ZERO);
        if !deps
            .journal_factory
            .wait_for_data_or_shutdown(min_cursor, cfg.wait_timeout_ms)
        {
            for (_, m) in std::mem::take(&mut mounted) {
                m.engine.shutdown();
            }
            return Ok(());
        }
    }
}

fn dispatch_one_fair_step<C, J, K, D, O>(
    deps: &PoolWorkerDeps<'_, C, J, K, D, O>,
    cfg: SessionConfig,
    mounted: &mut BTreeMap<i64, MountedView<C::Engine, J::Reader>>,
) -> bool
where
    C: ComputeEngineFactory,
    J: JournalReaderFactory,
    K: ViewCatalog,
    D: DeltaSink,
    O: SessionObserver,
{
    let min_vruntime = mounted.values().map(|m| m.vruntime_us).min().unwrap_or(0);
    if min_vruntime > VRUNTIME_NORM_THRESHOLD {
        for m in mounted.values_mut() {
            m.vruntime_us = m.vruntime_us.saturating_sub(min_vruntime);
        }
    }
    let min_vruntime = if min_vruntime > VRUNTIME_NORM_THRESHOLD {
        0
    } else {
        min_vruntime
    };

    let mut order: Vec<(u64, i64)> = mounted.iter().map(|(&id, m)| (m.vruntime_us, id)).collect();
    order.sort_unstable();
    let shared_shard = mounted.len() > 1;

    for (_, view_id) in order {
        let Some(mv) = mounted.get_mut(&view_id) else {
            continue;
        };
        if !shared_shard {
            mv.adaptive_batch_txs = cfg.max_batch_txs.max(1);
        }
        let t0 = deps.observer.now();
        let outcome = step_mounted_view(mv, deps.catalog, deps.sink, deps.observer, cfg);
        let elapsed_us = deps.observer.now().saturating_duration_since(t0).as_micros().max(1) as u64;
        let unmount = match outcome {
            Ok(StepResult::Progressed) => {
                mv.vruntime_us = mv.vruntime_us.saturating_add(elapsed_us);
                if shared_shard {
                    mv.adaptive_batch_txs =
                        next_adaptive_batch(mv.adaptive_batch_txs, elapsed_us, cfg.max_batch_txs);
                }
                return true;
            }
            Ok(StepResult::Idle) => {
                mv.vruntime_us = mv.vruntime_us.max(min_vruntime);
                false
            }
            Ok(StepResult::NeedsResync) => {
                let _ = deps.catalog.clear_checkpoint_for_resync(view_id);
                true
            }
            Ok(StepResult::Invalidated(reason)) => {
                deps.observer.warn(&format!(
                    "dogpaddle[view={}]: schema drift detected, marking invalid: {reason}",
                    mv.view.view_name
                ));
                let _ = deps
                    .catalog
                    .set_view_status(view_id, ViewStatus::Invalid, Some(&reason));
                true
            }
            Err(err) => {
                if let Some(reason) = crate::types::strip_repr_conflict(&err) {
                    deps.observer.warn(&format!(
                        "dogpaddle[view={}]: representation conflict detected, marking invalid: {reason}",
                        mv.view.view_name
                    ));
                    // Status update failure is logged by catalog adapter; view is unmounted immediately.
                    let _ = deps
                        .catalog
                        .set_view_status(view_id, ViewStatus::Invalid, Some(reason));
                } else {
                    deps.observer.warn(&format!(
                        "dogpaddle[view={}]: fatal view error (marking status='error'): {err}",
                        mv.view.view_name
                    ));
                    // Status update failure cannot recover an already-faulted engine; unmount proceeds.
                    let _ = deps
                        .catalog
                        .set_view_status(view_id, ViewStatus::Error, Some(&err));
                }
                true
            }
        };
        if unmount {
            if let Some(mv) = mounted.remove(&view_id) {
                mv.engine.shutdown();
            }
            return true;
        }
    }
    false
}

fn reconcile_shard<C, J, K, D, O>(
    shard_id: usize,
    pool_size: usize,
    deps: &PoolWorkerDeps<'_, C, J, K, D, O>,
    cfg: SessionConfig,
    mounted: &mut BTreeMap<i64, MountedView<C::Engine, J::Reader>>,
) where
    C: ComputeEngineFactory,
    J: JournalReaderFactory,
    K: ViewCatalog,
    D: DeltaSink,
    O: SessionObserver,
{
    let active_views = match deps.catalog.list_active_views_for_shard(shard_id, pool_size) {
        Ok(vs) => vs,
        Err(err) => {
            deps.observer.warn(&format!(
                "dogpaddle[pool={shard_id}]: failed to list active shard views: {err}"
            ));
            return;
        }
    };

    let active_ids: HashSet<i64> = active_views.iter().map(|v| v.view_id).collect();
    let stale: Vec<i64> = mounted
        .keys()
        .copied()
        .filter(|id| !active_ids.contains(id))
        .collect();
    for id in stale {
        if let Some(mv) = mounted.remove(&id) {
            deps.observer.log(&format!(
                "dogpaddle[view={}]: unmounted from pool worker {shard_id}",
                mv.view.view_name
            ));
            mv.engine.shutdown();
        }
    }

    let assigned_count = active_views.len().max(1);
    let per_view_rss = cfg
        .max_rss_bytes
        .map(|total| (total / assigned_count as u64).max(64 * 1024 * 1024));
    let base_vruntime = mounted.values().map(|m| m.vruntime_us).min().unwrap_or(0);

    for view in active_views {
        // Skip already-mounted views unless their catalog checkpoint was externally replaced.
        if let Some(existing) = mounted.get(&view.view_id)
            && view.checkpoint_uuid == Some(existing.mounted_cp_uuid)
        {
            continue;
        }
        if let Some(old) = mounted.remove(&view.view_id) {
            old.engine.shutdown();
        }

        match try_warm_mount(&view, deps, cfg, per_view_rss, base_vruntime) {
            Ok(mv) => {
                mounted.insert(view.view_id, mv);
            }
            Err(reason) => {
                deps.observer.log(&format!(
                    "dogpaddle[view={}]: warm checkpoint resume unavailable ({reason}); falling back to cold-start snapshot resync",
                    view.view_name
                ));
                let _ = deps.catalog.clear_checkpoint_for_resync(view.view_id);
            }
        }
    }
}

fn try_warm_mount<C, J, K, D, O>(
    view: &ViewRecord,
    deps: &PoolWorkerDeps<'_, C, J, K, D, O>,
    cfg: SessionConfig,
    per_view_max_rss: Option<u64>,
    base_vruntime: u64,
) -> Result<MountedView<C::Engine, J::Reader>, String>
where
    C: ComputeEngineFactory,
    J: JournalReaderFactory,
    K: ViewCatalog,
    D: DeltaSink,
    O: SessionObserver,
{
    let applied_lsn = view
        .applied_lsn
        .ok_or_else(|| "applied_lsn is NULL".to_string())?;
    let checkpoint_lsn = view
        .checkpoint_lsn
        .ok_or_else(|| "checkpoint_lsn is NULL".to_string())?;
    let checkpoint_uuid = view
        .checkpoint_uuid
        .ok_or_else(|| "checkpoint_uuid is NULL".to_string())?;
    let watermark = LsnWatermark::from_persisted(checkpoint_lsn, applied_lsn)?;

    let view_dir = deps.state_store.view_dir(view.view_id);
    if !deps.state_store.dir_exists(view.view_id) {
        return Err(format!(
            "checkpoint storage directory '{}' does not exist",
            view_dir.display()
        ));
    }

    let mut reader = deps.journal_factory.open_reader();
    match reader.read_after(checkpoint_lsn, 0)? {
        JournalRead::Trimmed { earliest_lsn } => {
            return Err(format!(
                "local journal trimmed past checkpoint_lsn ({checkpoint_lsn} < earliest {earliest_lsn})"
            ));
        }
        JournalRead::Corrupt { reason } => {
            return Err(format!(
                "local journal corrupt past checkpoint_lsn ({checkpoint_lsn}: {reason})"
            ));
        }
        _ => {}
    }

    let engine = deps
        .engine_factory
        .spawn(EngineLaunchConfig {
            plan: view.plan.clone(),
            workers: 1,
            max_rss_bytes: per_view_max_rss,
            storage: Some(StorageSpec {
                dir: view_dir,
                min_spill_bytes: cfg.min_spill_bytes,
                init_checkpoint: Some(checkpoint_uuid),
            }),
        })
        .map_err(|e| format!("failed to restore DBSP checkpoint {checkpoint_uuid}: {e}"))?;

    deps.observer.log(&format!(
        "dogpaddle[view={}]: resumed from checkpoint {checkpoint_uuid} at checkpoint_lsn={checkpoint_lsn}, applied_lsn={applied_lsn} (silent_replay={})",
        view.view_name,
        watermark.has_uncheckpointed()
    ));

    let now = deps.observer.now();
    let last_checkpoint_at = now
        .checked_sub(initial_checkpoint_time_offset(
            view.view_id,
            cfg.checkpoint_interval_sec,
        ))
        .unwrap_or(now);
    Ok(MountedView {
        view: view.clone(),
        engine,
        reader,
        watermark,
        cursor_lsn: checkpoint_lsn,
        mounted_cp_uuid: checkpoint_uuid,
        relations: RelationCache::default(),
        tx_since_checkpoint: initial_checkpoint_tx_offset(view.view_id, cfg.checkpoint_interval_tx),
        last_checkpoint_at,
        pending_empty_lsn: None,
        skipped_empty_batches: 0,
        last_applied_flush_at: now,
        now,
        staged_chunk_tx: None,
        pending_chunk: None,
        vruntime_us: base_vruntime,
        adaptive_batch_txs: cfg.max_batch_txs.max(1),
    })
}


#[cfg(test)]
mod tests;
