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

use crate::plan::SourceMutation;
use crate::ports::{
    ComputeEngine, ComputeEngineFactory, DeltaSink, EngineLaunchConfig, JournalRead, JournalReader,
    JournalReaderFactory, StateStore, StorageSpec, ViewCatalog, ViewRecord, ViewStatus,
};
use crate::wire::{DecodedPlanDml, MappedSourceRelation, decode_pgoutput, decode_plan_dml};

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

struct MountedView<E: ComputeEngine, R: JournalReader> {
    view: ViewRecord,
    engine: E,
    reader: R,
    watermark: LsnWatermark,
    /// Highest `commit_lsn` already absorbed into `engine`.
    cursor_lsn: Lsn,
    /// Checkpoint UUID used when this instance was warm-mounted.
    mounted_cp_uuid: Uuid,
    view_rel_ids: HashSet<u32>,
    relations: HashMap<u32, MappedSourceRelation>,
    tx_since_checkpoint: u64,
    last_checkpoint_at: Instant,
    /// Latest unrelated/empty commit LSN not yet persisted to `dogpaddle.views.applied_lsn`.
    pending_empty_lsn: Option<Lsn>,
    skipped_empty_batches: u32,
    last_applied_flush_at: Instant,
    /// Active committed multi-chunk tx currently staged into DBSP: `(commit_lsn, pushed_any)`.
    staged_chunk_tx: Option<(Lsn, bool)>,
}

const EMPTY_BATCH_FLUSH_INTERVAL: u32 = 16;
const EMPTY_BATCH_FLUSH_MAX_AGE: Duration = Duration::from_millis(500);

enum StepResult {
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

enum TxDecodeOutcome {
    Mutations(Vec<(usize, SourceMutation)>),
    NeedsResync,
    Invalidated(String),
}

fn decode_tx_payloads(
    payloads: &[Vec<u8>],
    view_rel_ids: &HashSet<u32>,
    relations: &mut HashMap<u32, MappedSourceRelation>,
    plan: &crate::plan::LogicalPlan,
) -> Result<TxDecodeOutcome, String> {
    let mut muts = Vec::new();
    for raw in payloads {
        if matches!(raw.first(), Some(b'I' | b'U' | b'D')) && raw.len() >= 5 {
            let rel_id = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]);
            if !view_rel_ids.contains(&rel_id) {
                continue;
            }
        }
        let msg = decode_pgoutput(raw)
            .map_err(|e| format!("journal payload decode error: {e}"))?;
        match decode_plan_dml(msg, relations, plan)? {
            DecodedPlanDml::Mutations(ms) => muts.extend(ms),
            DecodedPlanDml::NeedsResync => return Ok(TxDecodeOutcome::NeedsResync),
            DecodedPlanDml::SchemaDrift(reason) => return Ok(TxDecodeOutcome::Invalidated(reason)),
            DecodedPlanDml::Ignore => {}
        }
    }
    Ok(TxDecodeOutcome::Mutations(muts))
}

fn flush_pending_empty_lsn<E, R, D>(mv: &mut MountedView<E, R>, sink: &D) -> Result<(), String>
where
    E: ComputeEngine,
    R: JournalReader,
    D: DeltaSink,
{
    let Some(lsn) = mv.pending_empty_lsn.take() else {
        return Ok(());
    };
    sink.apply_deltas_tx(&mv.view, &[], lsn)?;
    mv.watermark.advance_applied(lsn);
    mv.skipped_empty_batches = 0;
    mv.last_applied_flush_at = Instant::now();
    Ok(())
}

fn apply_header_relations<E: ComputeEngine, R: JournalReader>(
    mv: &mut MountedView<E, R>,
    header_rels: Vec<Vec<u8>>,
) -> Result<Option<StepResult>, String> {
    for raw_rel in header_rels {
        let msg = decode_pgoutput(&raw_rel)
            .map_err(|e| format!("journal relation decode error: {e}"))?;
        if let DecodedPlanDml::SchemaDrift(reason) =
            decode_plan_dml(msg, &mut mv.relations, &mv.view.plan)?
        {
            return Ok(Some(StepResult::Invalidated(reason)));
        }
    }
    Ok(None)
}

fn record_empty_batch<E: ComputeEngine, R: JournalReader, D: DeltaSink>(
    mv: &mut MountedView<E, R>,
    sink: &D,
    batch_end: Lsn,
) -> Result<StepResult, String> {
    mv.cursor_lsn = batch_end;
    mv.pending_empty_lsn = Some(batch_end);
    mv.skipped_empty_batches += 1;
    if mv.skipped_empty_batches >= EMPTY_BATCH_FLUSH_INTERVAL
        || mv.last_applied_flush_at.elapsed() >= EMPTY_BATCH_FLUSH_MAX_AGE
    {
        flush_pending_empty_lsn(mv, sink)?;
    }
    Ok(StepResult::Progressed)
}

fn finish_live_apply<E, R, K, O>(
    mv: &mut MountedView<E, R>,
    batch_end: Lsn,
    live_mut_txs: u64,
    catalog: &K,
    observer: &O,
    cfg: SessionConfig,
) -> Result<(), String>
where
    E: ComputeEngine,
    R: JournalReader,
    K: ViewCatalog,
    O: SessionObserver,
{
    mv.watermark.advance_applied(batch_end);
    mv.cursor_lsn = batch_end;
    mv.pending_empty_lsn = None;
    mv.skipped_empty_batches = 0;
    mv.last_applied_flush_at = Instant::now();
    mv.tx_since_checkpoint += live_mut_txs;
    if should_checkpoint(mv.watermark, mv.tx_since_checkpoint, mv.last_checkpoint_at, cfg) {
        persist_checkpoint_and_gc(mv, catalog, observer)?;
    }
    Ok(())
}

enum PushOutcome {
    Pushed(bool),
    Stop(StepResult),
}

fn push_relevant_payloads<E: ComputeEngine, R: JournalReader>(
    mv: &mut MountedView<E, R>,
    rel_ids: &[u32],
    payloads: &[Vec<u8>],
) -> Result<PushOutcome, String> {
    if !rel_ids.iter().any(|rid| mv.view_rel_ids.contains(rid)) {
        return Ok(PushOutcome::Pushed(false));
    }
    let muts = match decode_tx_payloads(
        payloads,
        &mv.view_rel_ids,
        &mut mv.relations,
        &mv.view.plan,
    )? {
        TxDecodeOutcome::Mutations(ms) => ms,
        TxDecodeOutcome::NeedsResync => return Ok(PushOutcome::Stop(StepResult::NeedsResync)),
        TxDecodeOutcome::Invalidated(reason) => {
            return Ok(PushOutcome::Stop(StepResult::Invalidated(reason)));
        }
    };
    if muts.is_empty() {
        return Ok(PushOutcome::Pushed(false));
    }
    mv.engine.push_mutations(muts)?;
    Ok(PushOutcome::Pushed(true))
}

fn handle_tx_chunk<E: ComputeEngine, R: JournalReader>(
    mv: &mut MountedView<E, R>,
    relations: Vec<Vec<u8>>,
    commit_lsn: Lsn,
    chunk: crate::wire::JournalTxChunk,
) -> Result<StepResult, String> {
    if let Some(res) = apply_header_relations(mv, relations)? {
        return Ok(res);
    }
    let pushed_now = match push_relevant_payloads(mv, &chunk.rel_ids, &chunk.payloads)? {
        PushOutcome::Pushed(pushed) => pushed,
        PushOutcome::Stop(res) => return Ok(res),
    };
    let prev_had = mv
        .staged_chunk_tx
        .is_some_and(|(lsn, had)| lsn == commit_lsn && had);
    mv.staged_chunk_tx = Some((commit_lsn, prev_had || pushed_now));
    Ok(StepResult::Progressed)
}

#[allow(clippy::too_many_arguments)]
fn finish_staged_chunk_tx<E, R, K, D, O>(
    mv: &mut MountedView<E, R>,
    staged_lsn: Lsn,
    had_staged: bool,
    tail_tx: crate::wire::JournalTxRecord,
    catalog: &K,
    sink: &D,
    observer: &O,
    cfg: SessionConfig,
) -> Result<StepResult, String>
where
    E: ComputeEngine,
    R: JournalReader,
    K: ViewCatalog,
    D: DeltaSink,
    O: SessionObserver,
{
    let pushed_tail = match push_relevant_payloads(mv, &tail_tx.rel_ids, &tail_tx.payloads)? {
        PushOutcome::Pushed(pushed) => pushed,
        PushOutcome::Stop(res) => return Ok(res),
    };
    let end = tail_tx.commit_lsn.max(staged_lsn);
    if !had_staged && !pushed_tail {
        if end <= mv.watermark.applied() {
            mv.cursor_lsn = end;
            return Ok(StepResult::Progressed);
        }
        return record_empty_batch(mv, sink, end);
    }
    if end <= mv.watermark.applied() {
        mv.engine.commit_step_stream(&mut |_| Ok(()))?;
        mv.cursor_lsn = end;
        observer.log(&format!(
            "dogpaddle[view={}]: silent-replayed chunked tx at LSN {end} (applied_lsn={})",
            mv.view.view_name,
            mv.watermark.applied()
        ));
        return Ok(StepResult::Progressed);
    }
    sink.apply_deltas_stream_tx(&mv.view, end, 1, &mut |write_chunk| {
        mv.engine
            .commit_step_stream(&mut |chunk| write_chunk(&chunk))
    })?;
    finish_live_apply(mv, end, 1, catalog, observer, cfg)?;
    Ok(StepResult::Progressed)
}

fn step_mounted_view<E, R, K, D, O>(
    mv: &mut MountedView<E, R>,
    catalog: &K,
    sink: &D,
    observer: &O,
    cfg: SessionConfig,
) -> Result<StepResult, String>
where
    E: ComputeEngine,
    R: JournalReader,
    K: ViewCatalog,
    D: DeltaSink,
    O: SessionObserver,
{
    let max_batch = cfg.max_batch_txs.max(1);
    let (header_rels, txs) = match mv.reader.read_after(mv.cursor_lsn, max_batch)? {
        JournalRead::Trimmed { earliest_lsn } => {
            observer.log(&format!(
                "dogpaddle[view={}]: local journal trimmed past cursor {} (earliest={earliest_lsn}); auto-resyncing via cold-start snapshot",
                mv.view.view_name, mv.cursor_lsn
            ));
            return Ok(StepResult::NeedsResync);
        }
        JournalRead::Empty => {
            // Flush any deferred unrelated-batch LSN immediately once caught up so
            // barrier waits (`wait_for_catchup`) incur zero added latency.
            flush_pending_empty_lsn(mv, sink)?;
            if mv.watermark.has_uncheckpointed()
                && cfg.checkpoint_interval_sec > 0
                && mv.last_checkpoint_at.elapsed() >= Duration::from_secs(cfg.checkpoint_interval_sec)
            {
                persist_checkpoint_and_gc(mv, catalog, observer)?;
            }
            return Ok(StepResult::Idle);
        }
        JournalRead::TxChunk {
            relations,
            commit_lsn,
            chunk,
        } => return handle_tx_chunk(mv, relations, commit_lsn, chunk),
        JournalRead::Batch { relations, txs } => (relations, txs),
    };

    if let Some(res) = apply_header_relations(mv, header_rels)? {
        return Ok(res);
    }

    if let Some((staged_lsn, had_staged)) = mv.staged_chunk_tx.take() {
        let Some(tail_tx) = txs.into_iter().next() else {
            return Ok(StepResult::Progressed);
        };
        return finish_staged_chunk_tx(
            mv, staged_lsn, had_staged, tail_tx, catalog, sink, observer, cfg,
        );
    }

    let mut live_mutations: Vec<(usize, SourceMutation)> = Vec::new();
    let mut live_last_lsn: Option<Lsn> = None;
    let mut live_mut_txs: u64 = 0;

    for tx in txs {
        let end = tx.commit_lsn;
        if end <= mv.cursor_lsn {
            continue;
        }
        let relevant = tx.rel_ids.iter().any(|rid| mv.view_rel_ids.contains(rid));
        let tx_muts = if relevant {
            match decode_tx_payloads(
                &tx.payloads,
                &mv.view_rel_ids,
                &mut mv.relations,
                &mv.view.plan,
            )? {
                TxDecodeOutcome::Mutations(ms) => ms,
                TxDecodeOutcome::NeedsResync => return Ok(StepResult::NeedsResync),
                TxDecodeOutcome::Invalidated(reason) => return Ok(StepResult::Invalidated(reason)),
            }
        } else {
            Vec::new()
        };

        if end <= mv.watermark.applied() {
            if !tx_muts.is_empty() {
                mv.engine.step_stream(tx_muts, &mut |_| Ok(()))?;
            }
            mv.cursor_lsn = end;
            observer.log(&format!(
                "dogpaddle[view={}]: silent-replayed tx at LSN {end} (applied_lsn={})",
                mv.view.view_name,
                mv.watermark.applied()
            ));
            continue;
        }

        if !tx_muts.is_empty() {
            live_mut_txs += 1;
            live_mutations.extend(tx_muts);
        }
        live_last_lsn = Some(end);
    }

    if let Some(batch_end) = live_last_lsn {
        if live_mutations.is_empty() {
            return record_empty_batch(mv, sink, batch_end);
        }
        sink.apply_deltas_stream_tx(&mv.view, batch_end, live_mut_txs, &mut |write_chunk| {
            mv.engine.step_stream(
                std::mem::take(&mut live_mutations),
                &mut |chunk| write_chunk(&chunk),
            )
        })?;
        finish_live_apply(mv, batch_end, live_mut_txs, catalog, observer, cfg)?;
    }
    Ok(StepResult::Progressed)
}

fn should_checkpoint(
    watermark: LsnWatermark,
    tx_since_checkpoint: u64,
    last_checkpoint_at: Instant,
    cfg: SessionConfig,
) -> bool {
    (cfg.checkpoint_interval_tx > 0 && tx_since_checkpoint >= cfg.checkpoint_interval_tx)
        || (cfg.checkpoint_interval_sec > 0
            && watermark.has_uncheckpointed()
            && last_checkpoint_at.elapsed() >= Duration::from_secs(cfg.checkpoint_interval_sec))
}

/// Crash-atomic two-phase checkpoint rotation:
/// 1. Write new checkpoint to disk (old checkpoint remains intact).
/// 2. Durably commit `(checkpoint_lsn, checkpoint_uuid)` in catalog.
/// 3. GC superseded checkpoints.
fn persist_checkpoint_and_gc<E, R, K, O>(
    mv: &mut MountedView<E, R>,
    catalog: &K,
    observer: &O,
) -> Result<(), String>
where
    E: ComputeEngine,
    R: JournalReader,
    K: ViewCatalog,
    O: SessionObserver,
{
    let cp = mv.engine.checkpoint()?;
    let cp_lsn = mv.watermark.applied();
    catalog.update_checkpoint(mv.view.view_id, cp_lsn, cp.uuid)?;

    mv.mounted_cp_uuid = cp.uuid;
    mv.watermark.advance_checkpoint();
    mv.tx_since_checkpoint = 0;
    mv.last_checkpoint_at = Instant::now();

    if let Err(err) = mv.engine.gc_checkpoints(cp.uuid) {
        observer.warn(&format!(
            "dogpaddle[view={}]: non-fatal checkpoint GC warning: {err}",
            mv.view.view_name
        ));
    }

    observer.log(&format!(
        "dogpaddle[view={}]: checkpointed {} at checkpoint_lsn={cp_lsn}",
        mv.view.view_name, cp.uuid
    ));
    Ok(())
}

#[cfg(test)]
#[path = "pool_worker_tests.rs"]
mod tests;
