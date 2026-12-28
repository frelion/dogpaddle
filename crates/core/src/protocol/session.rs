//! Explicit state-machine protocol for one streaming table View Worker session:
//! cold-start snapshot alignment, warm checkpoint resume, silent replay of
//! `(checkpoint_lsn, applied_lsn]`, and crash-atomic two-phase checkpointing.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use crate::plan::SourceMutation;
use crate::ports::{
    ComputeEngine, ComputeEngineFactory, DeltaSink, EngineLaunchConfig, SnapshotScanner,
    StateStore, StorageSpec, ViewCatalog, ViewRecord, ViewStatus, WalClient, WalClientFactory,
    WalEvent,
};
use crate::wire::{DecodedPlanDml, MappedSourceRelation, PgOutputMessage, decode_pgoutput, decode_plan_dml};

use super::{Lsn, LsnWatermark};

/// Explicit outcome of a View Worker session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionOutcome {
    Shutdown,
    NeedsResync,
    Reconnect,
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
pub struct SessionDeps<'a, C, W, S, K, D, O>
where
    C: ComputeEngineFactory,
    W: WalClientFactory,
    S: SnapshotScanner,
    K: ViewCatalog,
    D: DeltaSink,
    O: SessionObserver,
{
    pub engine_factory: &'a C,
    pub wal_factory: &'a W,
    pub scanner: &'a S,
    pub catalog: &'a K,
    pub sink: &'a D,
    pub state_store: &'a dyn StateStore,
    pub observer: &'a O,
}

/// Explicit per-transaction state (replaces loose `in_tx`/`tx_needs_resync` flags).
enum TxState {
    Idle,
    InTx {
        mutations: Vec<(usize, SourceMutation)>,
        needs_resync: bool,
    },
}

impl TxState {
    const fn is_in_tx(&self) -> bool {
        matches!(self, Self::InTx { .. })
    }

    fn begin(&mut self) {
        *self = Self::InTx {
            mutations: Vec::new(),
            needs_resync: false,
        };
    }

    fn push_mutations(&mut self, ms: Vec<(usize, SourceMutation)>) {
        if let Self::InTx { mutations, .. } = self {
            mutations.extend(ms);
        }
    }

    fn mark_needs_resync(&mut self) {
        if let Self::InTx { needs_resync, .. } = self {
            *needs_resync = true;
        }
    }

    fn commit(&mut self) -> (Vec<(usize, SourceMutation)>, bool) {
        match std::mem::replace(self, Self::Idle) {
            Self::InTx {
                mutations,
                needs_resync,
            } => (mutations, needs_resync),
            Self::Idle => (Vec::new(), false),
        }
    }
}

struct ActiveSession<E: ComputeEngine, W: WalClient> {
    engine: E,
    wal: W,
    watermark: LsnWatermark,
}

/// Run one full streaming table session (warm resume with cold-start fallback,
/// followed by the steady-state replication and two-phase checkpoint loop).
pub fn run_view_session<C, W, S, K, D, O>(
    view: &ViewRecord,
    deps: &SessionDeps<'_, C, W, S, K, D, O>,
) -> Result<SessionOutcome, String>
where
    C: ComputeEngineFactory,
    W: WalClientFactory,
    S: SnapshotScanner,
    K: ViewCatalog,
    D: DeltaSink,
    O: SessionObserver,
{
    let cfg = deps.observer.config();
    let ActiveSession {
        engine,
        wal,
        mut watermark,
    } = if view.status == ViewStatus::Active {
        match try_warm_resume(view, deps, cfg) {
            Ok(session) => session,
            Err(reason) => {
                // Emitted at LOG level so operators/tests always see fallback transitions.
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

    let mut relations: HashMap<u32, MappedSourceRelation> = HashMap::new();
    let mut tx_state = TxState::Idle;
    let mut tx_since_checkpoint: u64 = 0;
    let mut last_checkpoint_at = Instant::now();

    loop {
        if deps.observer.should_shutdown() {
            engine.shutdown();
            return Ok(SessionOutcome::Shutdown);
        }
        deps.observer.poll_signals();
        let cfg = deps.observer.config();

        let mut processed_any = false;
        while let Some(event) = wal.poll_event()? {
            processed_any = true;
            match event {
                WalEvent::CopyEnded => {
                    engine.shutdown();
                    return Ok(SessionOutcome::Reconnect);
                }
                WalEvent::Keepalive {
                    wal_end,
                    reply_requested,
                } => {
                    if reply_requested {
                        let ack = watermark.keepalive_ack(tx_state.is_in_tx(), wal_end);
                        wal.send_standby_status(ack, false)?;
                    }
                }
                WalEvent::XLogData(payload) => {
                    let pg_msg = decode_pgoutput(&payload)
                        .map_err(|e| format!("pgoutput decode error: {e}"))?;
                    match pg_msg {
                        PgOutputMessage::Begin { .. } => tx_state.begin(),
                        PgOutputMessage::Commit { end_lsn, .. } => {
                            let (mutations, needs_resync) = tx_state.commit();
                            let end = Lsn(end_lsn);
                            if end <= watermark.checkpoint() {
                                continue;
                            }
                            if end <= watermark.applied() {
                                // Silent replay of `(checkpoint_lsn, applied_lsn]`:
                                // target_table already has this commit; advance engine
                                // state only and discard deltas.
                                if needs_resync {
                                    engine.shutdown();
                                    return Ok(SessionOutcome::NeedsResync);
                                }
                                if !mutations.is_empty() {
                                    let _discarded = engine.step(mutations)?;
                                }
                                deps.observer.log(&format!(
                                    "dogpaddle[view={}]: silent-replayed tx at LSN {end} (applied_lsn={})",
                                    view.view_name,
                                    watermark.applied()
                                ));
                                continue;
                            }
                            if needs_resync {
                                engine.shutdown();
                                return Ok(SessionOutcome::NeedsResync);
                            }

                            let had_mutations = !mutations.is_empty();
                            let deltas = if had_mutations {
                                engine.step(mutations)?
                            } else {
                                Vec::new()
                            };
                            deps.sink.apply_deltas_tx(view, &deltas, end)?;

                            // Strictly after sink transaction commit succeeds:
                            watermark.advance_applied(end);
                            if had_mutations {
                                tx_since_checkpoint += 1;
                            }

                            let cfg = deps.observer.config();
                            if should_checkpoint(
                                watermark,
                                tx_since_checkpoint,
                                last_checkpoint_at,
                                cfg,
                            ) {
                                persist_checkpoint_and_gc(
                                    &engine,
                                    &wal,
                                    deps.catalog,
                                    deps.observer,
                                    view,
                                    &mut watermark,
                                    &mut tx_since_checkpoint,
                                    &mut last_checkpoint_at,
                                )?;
                            } else {
                                wal.send_standby_status(watermark.checkpoint(), false)?;
                            }
                        }
                        other => match decode_plan_dml(other, &mut relations, &view.plan)? {
                            DecodedPlanDml::Mutations(ms) => tx_state.push_mutations(ms),
                            DecodedPlanDml::NeedsResync => tx_state.mark_needs_resync(),
                            DecodedPlanDml::SchemaDrift(reason) => {
                                engine.shutdown();
                                return Ok(SessionOutcome::Invalidated(reason));
                            }
                            DecodedPlanDml::Ignore => {}
                        },
                    }
                }
            }
        }

        if processed_any {
            continue;
        }

        if !tx_state.is_in_tx()
            && watermark.has_uncheckpointed()
            && cfg.checkpoint_interval_sec > 0
            && last_checkpoint_at.elapsed() >= Duration::from_secs(cfg.checkpoint_interval_sec)
        {
            persist_checkpoint_and_gc(
                &engine,
                &wal,
                deps.catalog,
                deps.observer,
                view,
                &mut watermark,
                &mut tx_since_checkpoint,
                &mut last_checkpoint_at,
            )?;
        }

        if !wal.wait_readable_or_shutdown(cfg.wait_timeout_ms) {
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

fn try_warm_resume<C, W, S, K, D, O>(
    view: &ViewRecord,
    deps: &SessionDeps<'_, C, W, S, K, D, O>,
    cfg: SessionConfig,
) -> Result<ActiveSession<C::Engine, W::Client>, String>
where
    C: ComputeEngineFactory,
    W: WalClientFactory,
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

    let confirmed_flush = deps
        .catalog
        .query_slot_confirmed_flush(&view.slot_name)?
        .ok_or_else(|| format!("replication slot '{}' does not exist", view.slot_name))?;
    if watermark.has_uncheckpointed() && confirmed_flush > checkpoint_lsn {
        return Err(format!(
            "slot confirmed_flush_lsn ({confirmed_flush}) advanced past checkpoint_lsn ({checkpoint_lsn}) while uncheckpointed transactions exist up to {applied_lsn}"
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

    let wal = deps.wal_factory.connect()?;
    wal.start_replication(&view.slot_name, checkpoint_lsn, &view.publication_name)?;

    deps.observer.log(&format!(
        "dogpaddle[view={}]: resumed from checkpoint {checkpoint_uuid} at checkpoint_lsn={checkpoint_lsn}, applied_lsn={applied_lsn} (silent_replay={})",
        view.view_name,
        watermark.has_uncheckpointed()
    ));

    Ok(ActiveSession {
        engine,
        wal,
        watermark,
    })
}

fn cold_start_session<C, W, S, K, D, O>(
    view: &ViewRecord,
    deps: &SessionDeps<'_, C, W, S, K, D, O>,
    cfg: SessionConfig,
) -> Result<ActiveSession<C::Engine, W::Client>, String>
where
    C: ComputeEngineFactory,
    W: WalClientFactory,
    S: SnapshotScanner,
    K: ViewCatalog,
    D: DeltaSink,
    O: SessionObserver,
{
    deps.catalog.clear_checkpoint_for_resync(view.view_id)?;
    let view_dir = deps.state_store.prepare_clean_dir(view.view_id)?;

    let wal = deps.wal_factory.connect()?;
    wal.drop_slot_if_exists(&view.slot_name)?;
    let slot = wal.create_slot_export_snapshot(&view.slot_name)?;

    deps.observer.log(&format!(
        "dogpaddle[view={}]: created slot '{}' at consistent_point={} (snapshot={})",
        view.view_name, slot.slot_name, slot.consistent_point, slot.snapshot_name
    ));

    let initial_mutations = deps.scanner.scan_snapshot(&slot.snapshot_name, &view.plan)?;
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

    wal.start_replication(&view.slot_name, slot.consistent_point, &view.publication_name)?;
    wal.send_standby_status(slot.consistent_point, false)?;

    Ok(ActiveSession {
        engine,
        wal,
        watermark: LsnWatermark::new_aligned(slot.consistent_point),
    })
}

/// Crash-atomic two-phase checkpoint rotation:
/// 1. Write new checkpoint to disk (old checkpoint remains intact).
/// 2. Durably commit `(checkpoint_lsn, checkpoint_uuid)` in catalog.
/// 3. GC superseded checkpoints and advance slot `confirmed_flush_lsn`.
#[allow(clippy::too_many_arguments)]
fn persist_checkpoint_and_gc<E: ComputeEngine, W: WalClient, K: ViewCatalog, O: SessionObserver>(
    engine: &E,
    wal: &W,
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

    wal.send_standby_status(watermark.checkpoint(), false)?;
    observer.log(&format!(
        "dogpaddle[view={}]: checkpointed {} at checkpoint_lsn={cp_lsn}",
        view.view_name, cp.uuid
    ));
    Ok(())
}

#[cfg(test)]
#[path = "session_tests.rs"]
mod tests;
