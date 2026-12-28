//! Explicit state-machine protocol for one streaming table View Worker session
//! reading from the shared local Change Journal:
//! - Cold-start snapshot alignment via a short-lived temporary replication slot
//!   (dropped immediately after initial snapshot + checkpoint commit).
//! - Warm checkpoint resume + silent replay of `(checkpoint_lsn, applied_lsn]`
//!   directly from the local Change Journal (never touching PG WAL).
//! - Micro-batched steady-state consumption with zero-decode `rel_id` skipping.
//! - Automatic cold-start self-healing on `JournalRead::Trimmed` (zero eviction).

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use crate::plan::SourceMutation;
use crate::ports::{
    ComputeEngine, ComputeEngineFactory, DeltaSink, EngineLaunchConfig, JournalRead, JournalReader,
    SnapshotScanner, StateStore, StorageSpec, ViewCatalog, ViewRecord, ViewStatus, WalClient,
    WalClientFactory,
};
use crate::wire::{
    DecodedPlanDml, MappedSourceRelation, decode_pgoutput, decode_plan_dml,
};

use super::{Lsn, LsnWatermark};

/// Explicit outcome of a View Worker session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionOutcome {
    Shutdown,
    NeedsResync,
    Invalidated(String),
}

/// Runtime tuning parameters snapshotted for a session.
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
    fn log(&self, msg: &str);
    fn warn(&self, msg: &str);
}

/// All outer-adapter ports required to drive one View Worker session.
pub struct SessionDeps<'a, C, W, J, S, K, D, O>
where
    C: ComputeEngineFactory,
    W: WalClientFactory,
    J: JournalReader,
    S: SnapshotScanner,
    K: ViewCatalog,
    D: DeltaSink,
    O: SessionObserver,
{
    pub engine_factory: &'a C,
    pub wal_factory: &'a W,
    pub journal: &'a mut J,
    pub scanner: &'a S,
    pub catalog: &'a K,
    pub sink: &'a D,
    pub state_store: &'a dyn StateStore,
    pub observer: &'a O,
}

struct ActiveSession<E: ComputeEngine> {
    engine: E,
    watermark: LsnWatermark,
    /// Highest `commit_lsn` already absorbed into `engine`.
    cursor_lsn: Lsn,
}

/// Run one full streaming table session (warm resume with cold-start fallback,
/// followed by micro-batched local Journal consumption and two-phase checkpointing).
pub fn run_view_session<C, W, J, S, K, D, O>(
    view: &ViewRecord,
    deps: &mut SessionDeps<'_, C, W, J, S, K, D, O>,
) -> Result<SessionOutcome, String>
where
    C: ComputeEngineFactory,
    W: WalClientFactory,
    J: JournalReader,
    S: SnapshotScanner,
    K: ViewCatalog,
    D: DeltaSink,
    O: SessionObserver,
{
    let cfg = deps.observer.config();
    let ActiveSession {
        engine,
        mut watermark,
        mut cursor_lsn,
    } = if view.status == ViewStatus::Active {
        match try_warm_resume(view, deps, cfg) {
            Ok(session) => session,
            Err(reason) => {
                deps.observer.log(&format!(
                    "dogpaddle[view={}]: warm checkpoint resume unavailable ({reason}); falling back to cold-start snapshot resync",
                    view.view_name
                ));
                cold_start_session(view, deps, cfg)?
            }
        }
    } else {
        cold_start_session(view, deps, cfg)?
    };

    let view_rel_ids: HashSet<u32> = view.plan.sources.iter().map(|s| s.relid).collect();
    let mut relations: HashMap<u32, MappedSourceRelation> = HashMap::new();
    let mut tx_since_checkpoint: u64 = 0;
    let mut last_checkpoint_at = Instant::now();

    loop {
        if deps.observer.should_shutdown() {
            engine.shutdown();
            return Ok(SessionOutcome::Shutdown);
        }
        deps.observer.poll_signals();
        let cfg = deps.observer.config();
        let max_batch = cfg.max_batch_txs.max(1);

        match deps.journal.read_after(cursor_lsn, max_batch)? {
            JournalRead::Trimmed { earliest_lsn } => {
                deps.observer.log(&format!(
                    "dogpaddle[view={}]: local journal trimmed past cursor {cursor_lsn} (earliest={earliest_lsn}); auto-resyncing via cold-start snapshot",
                    view.view_name
                ));
                engine.shutdown();
                return Ok(SessionOutcome::NeedsResync);
            }
            JournalRead::Batch {
                relations: header_rels,
                txs,
            } => {
                for raw_rel in header_rels {
                    let msg = decode_pgoutput(&raw_rel)
                        .map_err(|e| format!("journal relation decode error: {e}"))?;
                    if let DecodedPlanDml::SchemaDrift(reason) =
                        decode_plan_dml(msg, &mut relations, &view.plan)?
                    {
                        engine.shutdown();
                        return Ok(SessionOutcome::Invalidated(reason));
                    }
                }

                // Coalesce consecutive live commits (`commit_lsn > watermark.applied()`)
                // into a single micro-batch while silently replaying `(checkpoint, applied]`.
                let mut live_mutations: Vec<(usize, SourceMutation)> = Vec::new();
                let mut live_last_lsn: Option<Lsn> = None;
                let mut live_mut_txs: u64 = 0;

                for tx in txs {
                    let end = tx.commit_lsn;
                    if end <= cursor_lsn {
                        continue;
                    }
                    let relevant = tx.rel_ids.iter().any(|rid| view_rel_ids.contains(rid));

                    if end <= watermark.applied() {
                        // Silent replay of `(checkpoint_lsn, applied_lsn]`:
                        // target_table already has this commit; advance engine only.
                        if relevant {
                            let mut tx_muts = Vec::new();
                            for raw in &tx.payloads {
                                let msg = decode_pgoutput(raw)
                                    .map_err(|e| format!("journal payload decode error: {e}"))?;
                                match decode_plan_dml(msg, &mut relations, &view.plan)? {
                                    DecodedPlanDml::Mutations(ms) => tx_muts.extend(ms),
                                    DecodedPlanDml::NeedsResync => {
                                        engine.shutdown();
                                        return Ok(SessionOutcome::NeedsResync);
                                    }
                                    DecodedPlanDml::SchemaDrift(reason) => {
                                        engine.shutdown();
                                        return Ok(SessionOutcome::Invalidated(reason));
                                    }
                                    DecodedPlanDml::Ignore => {}
                                }
                            }
                            if !tx_muts.is_empty() {
                                let _discarded = engine.step(tx_muts)?;
                            }
                        }
                        cursor_lsn = end;
                        deps.observer.log(&format!(
                            "dogpaddle[view={}]: silent-replayed tx at LSN {end} (applied_lsn={})",
                            view.view_name,
                            watermark.applied()
                        ));
                        continue;
                    }

                    // Live transaction (`end > watermark.applied()`):
                    if relevant {
                        let mut tx_had_muts = false;
                        for raw in &tx.payloads {
                            let msg = decode_pgoutput(raw)
                                .map_err(|e| format!("journal payload decode error: {e}"))?;
                            match decode_plan_dml(msg, &mut relations, &view.plan)? {
                                DecodedPlanDml::Mutations(ms) => {
                                    if !ms.is_empty() {
                                        tx_had_muts = true;
                                        live_mutations.extend(ms);
                                    }
                                }
                                DecodedPlanDml::NeedsResync => {
                                    engine.shutdown();
                                    return Ok(SessionOutcome::NeedsResync);
                                }
                                DecodedPlanDml::SchemaDrift(reason) => {
                                    engine.shutdown();
                                    return Ok(SessionOutcome::Invalidated(reason));
                                }
                                DecodedPlanDml::Ignore => {}
                            }
                        }
                        if tx_had_muts {
                            live_mut_txs += 1;
                        }
                    }
                    live_last_lsn = Some(end);
                }

                if let Some(batch_end) = live_last_lsn {
                    let deltas = if !live_mutations.is_empty() {
                        engine.step(live_mutations)?
                    } else {
                        Vec::new()
                    };
                    deps.sink.apply_deltas_tx(view, &deltas, batch_end)?;

                    watermark.advance_applied(batch_end);
                    cursor_lsn = batch_end;
                    tx_since_checkpoint += live_mut_txs;

                    let cfg = deps.observer.config();
                    if should_checkpoint(watermark, tx_since_checkpoint, last_checkpoint_at, cfg) {
                        persist_checkpoint_and_gc(
                            &engine,
                            deps.catalog,
                            deps.observer,
                            view,
                            &mut watermark,
                            &mut tx_since_checkpoint,
                            &mut last_checkpoint_at,
                        )?;
                    }
                }
                continue;
            }
            JournalRead::Empty => {}
        }

        if watermark.has_uncheckpointed()
            && cfg.checkpoint_interval_sec > 0
            && last_checkpoint_at.elapsed() >= Duration::from_secs(cfg.checkpoint_interval_sec)
        {
            persist_checkpoint_and_gc(
                &engine,
                deps.catalog,
                deps.observer,
                view,
                &mut watermark,
                &mut tx_since_checkpoint,
                &mut last_checkpoint_at,
            )?;
        }

        if !deps
            .journal
            .wait_for_data_or_shutdown(cursor_lsn, cfg.wait_timeout_ms)
        {
            engine.shutdown();
            return Ok(SessionOutcome::Shutdown);
        }
    }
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

fn try_warm_resume<C, W, J, S, K, D, O>(
    view: &ViewRecord,
    deps: &mut SessionDeps<'_, C, W, J, S, K, D, O>,
    cfg: SessionConfig,
) -> Result<ActiveSession<C::Engine>, String>
where
    C: ComputeEngineFactory,
    W: WalClientFactory,
    J: JournalReader,
    S: SnapshotScanner,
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

    // Verify the local journal still covers `checkpoint_lsn` before spawning DBSP.
    if let JournalRead::Trimmed { earliest_lsn } = deps.journal.read_after(checkpoint_lsn, 0)? {
        return Err(format!(
            "local journal trimmed past checkpoint_lsn ({checkpoint_lsn} < earliest {earliest_lsn})"
        ));
    }

    let engine = deps
        .engine_factory
        .spawn(EngineLaunchConfig {
            plan: view.plan.clone(),
            workers: 1,
            max_rss_bytes: cfg.max_rss_bytes,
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

    Ok(ActiveSession {
        engine,
        watermark,
        cursor_lsn: checkpoint_lsn,
    })
}

fn cold_start_session<C, W, J, S, K, D, O>(
    view: &ViewRecord,
    deps: &mut SessionDeps<'_, C, W, J, S, K, D, O>,
    cfg: SessionConfig,
) -> Result<ActiveSession<C::Engine>, String>
where
    C: ComputeEngineFactory,
    W: WalClientFactory,
    J: JournalReader,
    S: SnapshotScanner,
    K: ViewCatalog,
    D: DeltaSink,
    O: SessionObserver,
{
    deps.catalog.clear_checkpoint_for_resync(view.view_id)?;
    let view_dir = deps.state_store.prepare_clean_dir(view.view_id)?;

    // Short-lived temporary slot used strictly to export a consistent snapshot
    // aligned to `consistent_point`; dropped immediately after snapshot scan.
    let temp_slot = format!("dogpaddle_snap_v{}", view.view_id);
    let wal = deps.wal_factory.connect()?;
    wal.drop_slot_if_exists(&temp_slot)?;
    let slot = wal.create_slot_export_snapshot(&temp_slot)?;

    deps.observer.log(&format!(
        "dogpaddle[view={}]: created snapshot slot '{}' at consistent_point={} (snapshot={})",
        view.view_name, slot.slot_name, slot.consistent_point, slot.snapshot_name
    ));

    let scan_res = deps.scanner.scan_snapshot(&slot.snapshot_name, &view.plan);
    // Always release the temporary snapshot slot as soon as the scan finishes!
    if let Err(err) = wal.drop_slot_if_exists(&temp_slot) {
        deps.observer.warn(&format!(
            "dogpaddle[view={}]: failed to drop temporary snapshot slot '{temp_slot}': {err}",
            view.view_name
        ));
    }
    drop(wal);

    let initial_mutations = scan_res?;
    let engine = deps.engine_factory.spawn(EngineLaunchConfig {
        plan: view.plan.clone(),
        workers: 1,
        max_rss_bytes: cfg.max_rss_bytes,
        storage: Some(StorageSpec {
            dir: view_dir,
            min_spill_bytes: cfg.min_spill_bytes,
            init_checkpoint: None,
        }),
    })?;

    let initial_deltas = engine.step(initial_mutations)?;
    let initial_cp = engine.checkpoint()?;

    deps.sink.apply_initial_tx(
        view,
        &initial_deltas,
        slot.consistent_point,
        Some(initial_cp.uuid),
    )?;

    deps.observer.log(&format!(
        "dogpaddle[view={}]: initial snapshot committed ({} delta rows) at applied_lsn={}, checkpoint={}",
        view.view_name,
        initial_deltas.len(),
        slot.consistent_point,
        initial_cp.uuid
    ));

    Ok(ActiveSession {
        engine,
        watermark: LsnWatermark::new_aligned(slot.consistent_point),
        cursor_lsn: slot.consistent_point,
    })
}

/// Crash-atomic two-phase checkpoint rotation:
/// 1. Write new checkpoint to disk (old checkpoint remains intact).
/// 2. Durably commit `(checkpoint_lsn, checkpoint_uuid)` in catalog.
/// 3. GC superseded checkpoints.
fn persist_checkpoint_and_gc<E: ComputeEngine, K: ViewCatalog, O: SessionObserver>(
    engine: &E,
    catalog: &K,
    observer: &O,
    view: &ViewRecord,
    watermark: &mut LsnWatermark,
    tx_since_checkpoint: &mut u64,
    last_checkpoint_at: &mut Instant,
) -> Result<(), String> {
    let cp = engine.checkpoint()?;
    let cp_lsn = watermark.applied();
    catalog.update_checkpoint(view.view_id, cp_lsn, cp.uuid)?;

    watermark.advance_checkpoint();
    *tx_since_checkpoint = 0;
    *last_checkpoint_at = Instant::now();

    if let Err(err) = engine.gc_checkpoints(cp.uuid) {
        observer.warn(&format!(
            "dogpaddle[view={}]: non-fatal checkpoint GC warning: {err}",
            view.view_name
        ));
    }

    observer.log(&format!(
        "dogpaddle[view={}]: checkpointed {} at checkpoint_lsn={cp_lsn}",
        view.view_name, cp.uuid
    ));
    Ok(())
}

#[cfg(test)]
#[path = "session_tests.rs"]
mod tests;
