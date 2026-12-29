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

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::{Duration, Instant};

use uuid::Uuid;

use crate::ports::{
    ComputeEngine, ComputeEngineFactory, DeltaSink, EngineLaunchConfig, JournalRead, JournalReader,
    JournalReaderFactory, StateStore, StorageSpec, ViewCatalog, ViewRecord, ViewStatus,
};
use crate::wire::MappedSourceRelation;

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
    pub(super) view_rel_ids: HashSet<u32>,
    pub(super) relations: HashMap<u32, MappedSourceRelation>,
    pub(super) tx_since_checkpoint: u64,
    pub(super) last_checkpoint_at: Instant,
    /// Latest unrelated/empty commit LSN not yet persisted to `dogpaddle.views.applied_lsn`.
    pub(super) pending_empty_lsn: Option<Lsn>,
    pub(super) skipped_empty_batches: u32,
    pub(super) last_applied_flush_at: Instant,
    /// Active committed multi-chunk tx currently staged into DBSP: `(commit_lsn, pushed_any)`.
    pub(super) staged_chunk_tx: Option<(Lsn, bool)>,
}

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
    let mut last_reconcile = Instant::now() - Duration::from_secs(10);
    let mut last_epoch: Option<u64> = None;
    let fallback_reconcile_interval = Duration::from_secs(2);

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
            || last_reconcile.elapsed() >= fallback_reconcile_interval
        {
            reconcile_shard(shard_id, pool_size, deps, cfg, &mut mounted);
            last_epoch = Some(current_epoch);
            last_reconcile = Instant::now();
        }

        let mut progressed_any = false;
        let mut to_unmount: Vec<i64> = Vec::new();

        for (&view_id, mv) in mounted.iter_mut() {
            match step_mounted_view(mv, deps.catalog, deps.sink, deps.observer, cfg) {
                Ok(StepResult::Progressed) => progressed_any = true,
                Ok(StepResult::Idle) => {}
                Ok(StepResult::NeedsResync) => {
                    let _ = deps.catalog.clear_checkpoint_for_resync(view_id);
                    to_unmount.push(view_id);
                }
                Ok(StepResult::Invalidated(reason)) => {
                    deps.observer.warn(&format!(
                        "dogpaddle[view={}]: schema drift detected, marking invalid: {reason}",
                        mv.view.view_name
                    ));
                    let _ = deps
                        .catalog
                        .set_view_status(view_id, ViewStatus::Invalid, Some(&reason));
                    to_unmount.push(view_id);
                }
                Err(err) => {
                    deps.observer.warn(&format!(
                        "dogpaddle[view={}]: fatal view error (marking status='error'): {err}",
                        mv.view.view_name
                    ));
                    let _ = deps
                        .catalog
                        .set_view_status(view_id, ViewStatus::Error, Some(&err));
                    to_unmount.push(view_id);
                }
            }
        }

        for id in to_unmount {
            if let Some(mv) = mounted.remove(&id) {
                mv.engine.shutdown();
            }
        }

        if progressed_any {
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

        match try_warm_mount(&view, deps, cfg, per_view_rss) {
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
    if let JournalRead::Trimmed { earliest_lsn } = reader.read_after(checkpoint_lsn, 0)? {
        return Err(format!(
            "local journal trimmed past checkpoint_lsn ({checkpoint_lsn} < earliest {earliest_lsn})"
        ));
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

    let view_rel_ids = view.plan.sources.iter().map(|s| s.relid).collect();
    Ok(MountedView {
        view: view.clone(),
        engine,
        reader,
        watermark,
        cursor_lsn: checkpoint_lsn,
        mounted_cp_uuid: checkpoint_uuid,
        view_rel_ids,
        relations: HashMap::new(),
        tx_since_checkpoint: 0,
        last_checkpoint_at: Instant::now(),
        pending_empty_lsn: None,
        skipped_empty_batches: 0,
        last_applied_flush_at: Instant::now(),
        staged_chunk_tx: None,
    })
}


#[cfg(test)]
mod tests;
