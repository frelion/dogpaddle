//! Per-view journal polling, pgoutput decoding, streaming apply, and checkpoint rotation.

use std::time::{Duration, Instant};

use crate::plan::SourceMutation;
use crate::ports::{
    ComputeEngine, DeltaSink, JournalRead, JournalReader, ViewCatalog,
};
use crate::wire::{DecodedPlanDml, RelationCache, decode_pgoutput, decode_plan_dml};

use super::super::{Lsn, LsnWatermark};
use super::{MountedView, SessionConfig, SessionObserver, StepResult};

const EMPTY_BATCH_FLUSH_INTERVAL: u32 = 16;
const EMPTY_BATCH_FLUSH_MAX_AGE: Duration = Duration::from_millis(500);

enum TxDecodeOutcome {
    Mutations(Vec<(usize, SourceMutation)>),
    NeedsResync,
    Invalidated(String),
}

fn decode_tx_payloads(
    payloads: &[Vec<u8>],
    relations: &mut RelationCache,
    plan: &crate::plan::LogicalPlan,
) -> Result<TxDecodeOutcome, String> {
    let mut muts = Vec::new();
    for raw in payloads {
        if matches!(raw.first(), Some(b'I' | b'U' | b'D')) && raw.len() >= 5 {
            let rel_id = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]);
            if relations.is_ignored(rel_id) {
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
    if !mv.relations.is_tx_relevant(rel_ids) {
        return Ok(PushOutcome::Pushed(false));
    }
    let muts = match decode_tx_payloads(payloads, &mut mv.relations, &mv.view.plan)? {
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

fn log_journal_discontinuity(
    view_name: &str,
    cursor_lsn: Lsn,
    read: &JournalRead,
    observer: &impl SessionObserver,
) -> StepResult {
    match read {
        JournalRead::Trimmed { earliest_lsn } => observer.log(&format!(
            "dogpaddle[view={view_name}]: local journal trimmed past cursor {cursor_lsn} (earliest={earliest_lsn}); auto-resyncing via cold-start snapshot"
        )),
        JournalRead::Corrupt { reason } => observer.warn(&format!(
            "dogpaddle[view={view_name}]: local journal corruption past cursor {cursor_lsn} ({reason}); forcing cold-start resync"
        )),
        _ => {}
    }
    StepResult::NeedsResync
}

fn try_coalesce_burst<E: ComputeEngine, R: JournalReader, O: SessionObserver>(
    mv: &mut MountedView<E, R>,
    header_rels: &mut Vec<Vec<u8>>,
    txs: &mut Vec<crate::wire::JournalTxRecord>,
    max_batch: usize,
    observer: &O,
    cfg: SessionConfig,
) -> Result<Option<StepResult>, String> {
    let burst_cap = max_batch.min(32);
    let should_coalesce = cfg.burst_coalesce_ms > 0
        && mv.staged_chunk_tx.is_none()
        && !txs.is_empty()
        && txs.len() < burst_cap
        && txs.last().is_some_and(|t| t.commit_lsn > mv.watermark.applied())
        && mv.last_applied_flush_at.elapsed() <= Duration::from_millis(250);
    if !should_coalesce {
        return Ok(None);
    }
    observer.coalesce_wait(cfg.burst_coalesce_ms);
    if observer.should_shutdown() {
        return Ok(None);
    }
    let Some(last_lsn) = txs.last().map(|t| t.commit_lsn) else {
        return Ok(None);
    };
    match mv.reader.read_after(last_lsn, max_batch - txs.len())? {
        JournalRead::Batch { relations: r2, txs: t2 } => {
            header_rels.extend(r2);
            txs.extend(t2);
        }
        JournalRead::TxChunk { relations: r2, commit_lsn, chunk } => {
            mv.pending_chunk = Some((r2, commit_lsn, chunk));
        }
        JournalRead::Empty => {}
        read @ (JournalRead::Trimmed { .. } | JournalRead::Corrupt { .. }) => {
            return Ok(Some(log_journal_discontinuity(&mv.view.view_name, mv.cursor_lsn, &read, observer)));
        }
    }
    Ok(None)
}

pub(super) fn step_mounted_view<E, R, K, D, O>(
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
    if let Some((relations, commit_lsn, chunk)) = mv.pending_chunk.take() {
        return handle_tx_chunk(mv, relations, commit_lsn, chunk);
    }
    let max_batch = mv.adaptive_batch_txs.clamp(1, cfg.max_batch_txs.max(1));
    let (mut header_rels, mut txs) = match mv.reader.read_after(mv.cursor_lsn, max_batch)? {
        read @ (JournalRead::Trimmed { .. } | JournalRead::Corrupt { .. }) => {
            return Ok(log_journal_discontinuity(&mv.view.view_name, mv.cursor_lsn, &read, observer));
        }
        JournalRead::Empty => {
            flush_pending_empty_lsn(mv, sink)?;
            if mv.watermark.has_uncheckpointed()
                && cfg.checkpoint_interval_sec > 0
                && mv.last_checkpoint_at.elapsed() >= Duration::from_secs(cfg.checkpoint_interval_sec)
            {
                persist_checkpoint_and_gc(mv, catalog, observer)?;
            }
            return Ok(StepResult::Idle);
        }
        JournalRead::TxChunk { relations, commit_lsn, chunk } => {
            return handle_tx_chunk(mv, relations, commit_lsn, chunk);
        }
        JournalRead::Batch { relations, txs } => (relations, txs),
    };
    if let Some(res) = try_coalesce_burst(mv, &mut header_rels, &mut txs, max_batch, observer, cfg)? {
        return Ok(res);
    }
    if let Some(res) = apply_header_relations(mv, header_rels)? {
        return Ok(res);
    }
    if let Some((staged_lsn, had_staged)) = mv.staged_chunk_tx.take() {
        let Some(tail_tx) = txs.into_iter().next() else {
            return Ok(StepResult::Progressed);
        };
        return finish_staged_chunk_tx(mv, staged_lsn, had_staged, tail_tx, catalog, sink, observer, cfg);
    }

    let mut live_mutations: Vec<(usize, SourceMutation)> = Vec::new();
    let mut live_last_lsn: Option<Lsn> = None;
    let mut live_mut_txs: u64 = 0;

    for tx in txs {
        let end = tx.commit_lsn;
        if end <= mv.cursor_lsn {
            continue;
        }
        let relevant = mv.relations.is_tx_relevant(&tx.rel_ids);
        let tx_muts = if relevant {
            match decode_tx_payloads(&tx.payloads, &mut mv.relations, &mv.view.plan)? {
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
pub(super) fn persist_checkpoint_and_gc<E, R, K, O>(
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
