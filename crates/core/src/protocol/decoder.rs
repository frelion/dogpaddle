//! Pure-Rust Sans-I/O state machine for the single shared Decoder BGW.
//!
//! Responsibilities:
//! 1. Own the single shared logical replication slot (`dogpaddle_slot_shared`)
//!    and stream from the shared publication (`dogpaddle_pub_shared`).
//! 2. Buffer committed transactions in batches, track active `Relation` metadata
//!    for self-contained segment headers, deduplicate `commit_lsn <= flushed_lsn`.
//! 3. Stream huge in-flight transactions to the local [`JournalWriter`] in
//!    bounded uncommitted chunks (`DPJC`) so Decoder RAM stays bounded.
//! 4. Flush batches to the local [`JournalWriter`] (`fsync` once per batch) and
//!    **immediately** ACK PostgreSQL `confirmed_flush_lsn` so `pg_wal` is never
//!    pinned by slow views.

use std::collections::BTreeMap;

use crate::ports::{
    JournalWriter, SHARED_PUBLICATION_NAME, WalClient, WalClientFactory, WalEvent,
};
use crate::wire::{JournalTxChunk, JournalTxRecord, PgOutputHeader, peek_pgoutput_header};

use super::Lsn;

/// Flush an uncommitted chunk once buffered payloads reach 4 MiB.
const DECODER_TX_CHUNK_BYTES: usize = 4 * 1024 * 1024;
/// Flush an uncommitted chunk once buffered messages reach 16,384.
const DECODER_TX_CHUNK_MSGS: usize = 16_384;

/// Outcome of a Decoder session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecoderOutcome {
    Shutdown,
    Reconnect,
}

/// Observer hooks decoupling the Decoder protocol from PG logging and signals.
pub trait DecoderObserver {
    fn should_shutdown(&self) -> bool;
    fn poll_signals(&self);
    fn wait_timeout_ms(&self) -> i64;
    fn query_slot_confirmed_flush(&self, slot_name: &str) -> Result<Option<Lsn>, String>;
    fn on_safe_lsn(&self, _lsn: Lsn) {}
    fn log(&self, msg: &str);
    fn warn(&self, msg: &str);
}

/// Chunking thresholds for streaming large in-flight transactions.
#[derive(Debug, Clone, Copy)]
struct ChunkLimits {
    max_bytes: usize,
    max_msgs: usize,
}

/// Explicit per-transaction accumulator inside the Decoder.
enum DecoderTx {
    Idle,
    InTx {
        begin_lsn: Lsn,
        rel_ids: Vec<u32>,
        payloads: Vec<Vec<u8>>,
        payload_bytes: usize,
        streamed_chunks: bool,
    },
}

impl DecoderTx {
    const fn is_in_tx(&self) -> bool {
        matches!(self, Self::InTx { .. })
    }

    fn begin(&mut self, begin_lsn: Lsn) {
        *self = Self::InTx {
            begin_lsn,
            rel_ids: Vec::new(),
            payloads: Vec::new(),
            payload_bytes: 0,
            streamed_chunks: false,
        };
    }

    fn push(&mut self, rel_id: Option<u32>, payload: Vec<u8>) {
        if let Self::InTx {
            rel_ids,
            payloads,
            payload_bytes,
            ..
        } = self
        {
            if let Some(rid) = rel_id
                && !rel_ids.contains(&rid)
            {
                rel_ids.push(rid);
            }
            *payload_bytes += payload.len();
            payloads.push(payload);
        }
    }

    fn push_rel_ids(&mut self, ids: &[u32], payload: Vec<u8>) {
        if let Self::InTx {
            rel_ids,
            payloads,
            payload_bytes,
            ..
        } = self
        {
            for &rid in ids {
                if !rel_ids.contains(&rid) {
                    rel_ids.push(rid);
                }
            }
            *payload_bytes += payload.len();
            payloads.push(payload);
        }
    }

    fn should_flush_chunk(&self, limits: ChunkLimits) -> bool {
        matches!(
            self,
            Self::InTx {
                payloads,
                payload_bytes,
                ..
            } if !payloads.is_empty()
                && (*payload_bytes >= limits.max_bytes || payloads.len() >= limits.max_msgs)
        )
    }

    fn take_chunk(&mut self) -> Option<(Lsn, JournalTxChunk)> {
        let Self::InTx {
            begin_lsn,
            rel_ids,
            payloads,
            payload_bytes,
            streamed_chunks,
        } = self
        else {
            return None;
        };
        if payloads.is_empty() {
            return None;
        }
        let mut drained_ids = std::mem::take(rel_ids);
        drained_ids.sort_unstable();
        drained_ids.dedup();
        let drained_payloads = std::mem::take(payloads);
        *payload_bytes = 0;
        *streamed_chunks = true;
        Some((
            *begin_lsn,
            JournalTxChunk {
                rel_ids: drained_ids,
                payloads: drained_payloads,
            },
        ))
    }

    fn finish(&mut self, commit_lsn: Lsn) -> (JournalTxRecord, bool) {
        match std::mem::replace(self, Self::Idle) {
            Self::InTx {
                mut rel_ids,
                payloads,
                streamed_chunks,
                ..
            } => {
                rel_ids.sort_unstable();
                rel_ids.dedup();
                (
                    JournalTxRecord {
                        commit_lsn,
                        rel_ids,
                        payloads,
                    },
                    streamed_chunks,
                )
            }
            Self::Idle => (
                JournalTxRecord {
                    commit_lsn,
                    rel_ids: Vec::new(),
                    payloads: Vec::new(),
                },
                false,
            ),
        }
    }
}

struct XlogCtx<'a, W: WalClient, J: JournalWriter, O: DecoderObserver> {
    wal: &'a W,
    journal: &'a mut J,
    observer: &'a O,
    tx: &'a mut DecoderTx,
    active_relations: &'a mut BTreeMap<u32, Vec<u8>>,
    pending_batch: &'a mut Vec<JournalTxRecord>,
    limits: ChunkLimits,
}

fn flush_pending_batch<W: WalClient, J: JournalWriter, O: DecoderObserver>(
    wal: &W,
    journal: &mut J,
    observer: &O,
    active_relations: &BTreeMap<u32, Vec<u8>>,
    pending_batch: &mut Vec<JournalTxRecord>,
) -> Result<(), String> {
    if pending_batch.is_empty() {
        return Ok(());
    }
    let rel_snapshot: Vec<Vec<u8>> = active_relations.values().cloned().collect();
    let new_flushed = journal.append_batch(&rel_snapshot, pending_batch)?;
    observer.on_safe_lsn(new_flushed);
    pending_batch.clear();
    // Immediately ACK PG once durably fsynced to local journal!
    wal.send_standby_status(new_flushed, false)
}

fn maybe_flush_chunk<W: WalClient, J: JournalWriter, O: DecoderObserver>(
    ctx: &mut XlogCtx<'_, W, J, O>,
) -> Result<(), String> {
    if !ctx.tx.should_flush_chunk(ctx.limits) {
        return Ok(());
    }
    // Commit any earlier complete transactions before writing uncommitted chunks
    // for the new in-flight transaction.
    flush_pending_batch(
        ctx.wal,
        ctx.journal,
        ctx.observer,
        ctx.active_relations,
        ctx.pending_batch,
    )?;
    let Some((begin_lsn, chunk)) = ctx.tx.take_chunk() else {
        return Ok(());
    };
    let rel_snapshot: Vec<Vec<u8>> = ctx.active_relations.values().cloned().collect();
    ctx.journal
        .append_tx_chunk(begin_lsn, &rel_snapshot, &chunk)
}

fn process_xlog_payload<W: WalClient, J: JournalWriter, O: DecoderObserver>(
    payload: Vec<u8>,
    ctx: &mut XlogCtx<'_, W, J, O>,
) -> Result<bool, String> {
    let hdr = peek_pgoutput_header(&payload)
        .map_err(|e| format!("decoder pgoutput decode error: {e}"))?;
    match hdr {
        PgOutputHeader::Begin { final_lsn } => {
            ctx.journal.abort_tx_chunks()?;
            ctx.tx.begin(Lsn(final_lsn));
        }
        PgOutputHeader::Commit { end_lsn } => {
            let (rec, was_streamed) = ctx.tx.finish(Lsn(end_lsn));
            let dup_flushed = rec.commit_lsn <= ctx.journal.flushed_lsn();
            let dup_pending = ctx
                .pending_batch
                .last()
                .is_some_and(|last| rec.commit_lsn <= last.commit_lsn);
            if dup_flushed || dup_pending {
                if was_streamed {
                    ctx.journal.abort_tx_chunks()?;
                }
                return Ok(false);
            }
            ctx.pending_batch.push(rec);
            // Streamed txs commit & fsync immediately; normal txs batch up to 128.
            return Ok(was_streamed || ctx.pending_batch.len() >= 128);
        }
        PgOutputHeader::Relation { rel_id } => {
            ctx.active_relations.insert(rel_id, payload.clone());
            ctx.tx.push(None, payload);
            maybe_flush_chunk(ctx)?;
        }
        PgOutputHeader::Dml { rel_id } => {
            ctx.tx.push(Some(rel_id), payload);
            maybe_flush_chunk(ctx)?;
        }
        PgOutputHeader::Truncate { ref rel_ids } => {
            ctx.tx.push_rel_ids(rel_ids, payload);
            maybe_flush_chunk(ctx)?;
        }
        PgOutputHeader::Ignore => {}
    }
    Ok(false)
}

/// Run one Decoder session until shutdown or replication stream disconnect.
pub fn run_decoder_session<W, J, O>(
    wal_factory: &W,
    journal: &mut J,
    observer: &O,
    slot_name: &str,
) -> Result<DecoderOutcome, String>
where
    W: WalClientFactory,
    J: JournalWriter,
    O: DecoderObserver,
{
    run_decoder_session_with_limits(
        wal_factory,
        journal,
        observer,
        slot_name,
        ChunkLimits {
            max_bytes: DECODER_TX_CHUNK_BYTES,
            max_msgs: DECODER_TX_CHUNK_MSGS,
        },
    )
}

fn handle_keepalive<W: WalClient, J: JournalWriter, O: DecoderObserver>(
    wal: &W,
    journal: &mut J,
    observer: &O,
    tx: &DecoderTx,
    pending_batch: &[JournalTxRecord],
    wal_end: Lsn,
    reply_requested: bool,
) -> Result<(), String> {
    let is_idle = !tx.is_in_tx() && pending_batch.is_empty();
    if is_idle {
        observer.on_safe_lsn(wal_end.max(journal.flushed_lsn()));
    }
    if !reply_requested {
        return Ok(());
    }
    // Advance PG's confirmed_flush_lsn only when idle with no buffered commits
    // and after persisting the idle watermark in the local journal; mid-tx
    // replies keep walsender alive at the last durably flushed LSN.
    let ack = if is_idle && wal_end > journal.flushed_lsn() {
        journal.record_idle_ack(wal_end)?;
        wal_end
    } else {
        journal.flushed_lsn()
    };
    wal.send_standby_status(ack, false)
}

fn stream_decoder_loop<W, J, O>(
    wal: &W,
    journal: &mut J,
    observer: &O,
    limits: ChunkLimits,
) -> Result<DecoderOutcome, String>
where
    W: WalClient,
    J: JournalWriter,
    O: DecoderObserver,
{
    let mut active_relations: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
    let mut tx = DecoderTx::Idle;

    loop {
        if observer.should_shutdown() {
            return Ok(DecoderOutcome::Shutdown);
        }
        observer.poll_signals();

        let mut pending_batch: Vec<JournalTxRecord> = Vec::new();
        let mut copy_ended = false;

        // Drain all immediately ready WAL events into a single fsync batch.
        while let Some(event) = wal.poll_event()? {
            match event {
                WalEvent::CopyEnded => {
                    copy_ended = true;
                    break;
                }
                WalEvent::Keepalive {
                    wal_end,
                    reply_requested,
                } => handle_keepalive(
                    wal,
                    journal,
                    observer,
                    &tx,
                    &pending_batch,
                    wal_end,
                    reply_requested,
                )?,
                WalEvent::XLogData(payload) => {
                    let mut ctx = XlogCtx {
                        wal,
                        journal,
                        observer,
                        tx: &mut tx,
                        active_relations: &mut active_relations,
                        pending_batch: &mut pending_batch,
                        limits,
                    };
                    if process_xlog_payload(payload, &mut ctx)? {
                        break;
                    }
                }
            }
        }

        if !pending_batch.is_empty() {
            flush_pending_batch(
                wal,
                journal,
                observer,
                &active_relations,
                &mut pending_batch,
            )?;
            continue;
        }

        if copy_ended {
            return Ok(DecoderOutcome::Reconnect);
        }

        if !wal.wait_readable_or_shutdown(observer.wait_timeout_ms()) {
            return Ok(DecoderOutcome::Shutdown);
        }
    }
}

fn run_decoder_session_with_limits<W, J, O>(
    wal_factory: &W,
    journal: &mut J,
    observer: &O,
    slot_name: &str,
    limits: ChunkLimits,
) -> Result<DecoderOutcome, String>
where
    W: WalClientFactory,
    J: JournalWriter,
    O: DecoderObserver,
{
    let wal = wal_factory.connect()?;
    match observer.query_slot_confirmed_flush(slot_name)? {
        None => {
            let snap = wal.create_slot_export_snapshot(slot_name)?;
            journal.reset_to_origin(snap.consistent_point)?;
            observer.on_safe_lsn(snap.consistent_point);
            observer.log(&format!(
                "dogpaddle[decoder]: created shared slot '{}' at consistent_point={}",
                snap.slot_name, snap.consistent_point
            ));
        }
        Some(confirmed_lsn) => {
            if journal.reconcile_acked_lsn(confirmed_lsn)? {
                observer.warn(&format!(
                    "dogpaddle[decoder]: local journal continuity could not be proven up to slot '{}' confirmed_flush_lsn={confirmed_lsn}; advanced retention boundary to force lagging view resync",
                    slot_name
                ));
            }
            observer.on_safe_lsn(confirmed_lsn.max(journal.flushed_lsn()));
        }
    }

    // `Lsn(0)` tells PostgreSQL to start streaming from the slot's `confirmed_flush_lsn`.
    wal.start_replication(slot_name, Lsn(0), SHARED_PUBLICATION_NAME)?;
    observer.log(&format!(
        "dogpaddle[decoder]: streaming shared slot '{}' (journal flushed_lsn={})",
        slot_name,
        journal.flushed_lsn()
    ));

    let res = stream_decoder_loop(&wal, journal, observer, limits);
    if let Err(abort_err) = journal.abort_tx_chunks() {
        observer.warn(&format!(
            "dogpaddle[decoder]: failed to roll back uncommitted tx chunks on session exit: {abort_err}"
        ));
        if res.is_ok() {
            return Err(abort_err);
        }
    }
    res
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::collections::VecDeque;

    use super::*;
    use crate::ports::SlotSnapshot;

    struct FakeWal {
        events: RefCell<VecDeque<Result<WalEvent, String>>>,
        acks: std::rc::Rc<RefCell<Vec<Lsn>>>,
        created: RefCell<Vec<String>>,
    }

    impl FakeWal {
        fn new(events: Vec<WalEvent>) -> Self {
            Self::from_results(events.into_iter().map(Ok).collect())
        }

        fn from_results(events: Vec<Result<WalEvent, String>>) -> Self {
            Self {
                events: RefCell::new(events.into()),
                acks: std::rc::Rc::new(RefCell::new(Vec::new())),
                created: RefCell::new(Vec::new()),
            }
        }
    }

    impl WalClient for FakeWal {
        fn drop_slot_if_exists(&self, _slot: &str) -> Result<(), String> {
            Ok(())
        }
        fn create_slot_export_snapshot(&self, slot: &str) -> Result<SlotSnapshot, String> {
            self.created.borrow_mut().push(slot.to_string());
            Ok(SlotSnapshot {
                slot_name: slot.to_string(),
                consistent_point: Lsn(100),
                snapshot_name: "snap".to_string(),
            })
        }
        fn start_replication(&self, _s: &str, _l: Lsn, _p: &str) -> Result<(), String> {
            Ok(())
        }
        fn poll_event(&self) -> Result<Option<WalEvent>, String> {
            self.events.borrow_mut().pop_front().transpose()
        }
        fn send_standby_status(&self, flushed: Lsn, _req: bool) -> Result<(), String> {
            self.acks.borrow_mut().push(flushed);
            Ok(())
        }
        fn wait_readable_or_shutdown(&self, _timeout_ms: i64) -> bool {
            false
        }
    }

    struct FakeWalFactory(RefCell<VecDeque<FakeWal>>);
    impl FakeWalFactory {
        fn single(wal: FakeWal) -> Self {
            Self(RefCell::new(VecDeque::from([wal])))
        }
    }
    impl WalClientFactory for FakeWalFactory {
        type Client = FakeWal;
        fn connect(&self) -> Result<FakeWal, String> {
            Ok(self.0.borrow_mut().pop_front().unwrap())
        }
    }

    #[derive(Default)]
    struct FakeJournal {
        flushed: Lsn,
        batches: Vec<(Vec<Vec<u8>>, Vec<JournalTxRecord>)>,
        chunks: Vec<(Lsn, JournalTxChunk)>,
        staged_chunks: usize,
        aborts: usize,
    }

    impl JournalWriter for FakeJournal {
        fn flushed_lsn(&self) -> Lsn {
            self.flushed
        }
        fn append_batch(
            &mut self,
            active_relations: &[Vec<u8>],
            txs: &[JournalTxRecord],
        ) -> Result<Lsn, String> {
            if let Some(last) = txs.last() {
                self.flushed = last.commit_lsn;
            }
            self.staged_chunks = 0;
            self.batches.push((active_relations.to_vec(), txs.to_vec()));
            Ok(self.flushed)
        }
        fn append_tx_chunk(
            &mut self,
            begin_lsn: Lsn,
            _active_relations: &[Vec<u8>],
            chunk: &JournalTxChunk,
        ) -> Result<(), String> {
            self.staged_chunks += 1;
            self.chunks.push((begin_lsn, chunk.clone()));
            Ok(())
        }
        fn abort_tx_chunks(&mut self) -> Result<(), String> {
            if self.staged_chunks > 0 {
                self.staged_chunks = 0;
                self.aborts += 1;
            }
            Ok(())
        }
    }

    struct FakeObs {
        slot_confirmed: Cell<Option<Lsn>>,
    }
    impl DecoderObserver for FakeObs {
        fn should_shutdown(&self) -> bool {
            false
        }
        fn poll_signals(&self) {}
        fn wait_timeout_ms(&self) -> i64 {
            10
        }
        fn query_slot_confirmed_flush(&self, _slot: &str) -> Result<Option<Lsn>, String> {
            Ok(self.slot_confirmed.get())
        }
        fn log(&self, _msg: &str) {}
        fn warn(&self, _msg: &str) {}
    }

    fn begin_bytes(lsn: u64) -> Vec<u8> {
        let mut b = vec![b'B'];
        b.extend_from_slice(&lsn.to_be_bytes());
        b.extend_from_slice(&0i64.to_be_bytes());
        b.extend_from_slice(&1u32.to_be_bytes());
        b
    }

    fn commit_bytes(end_lsn: u64) -> Vec<u8> {
        let mut b = vec![b'C', 0u8];
        b.extend_from_slice(&end_lsn.to_be_bytes());
        b.extend_from_slice(&end_lsn.to_be_bytes());
        b.extend_from_slice(&0i64.to_be_bytes());
        b
    }

    fn insert_bytes(rel_id: u32) -> Vec<u8> {
        let mut b = vec![b'I'];
        b.extend_from_slice(&rel_id.to_be_bytes());
        b.push(b'N');
        b.extend_from_slice(&0u16.to_be_bytes());
        b
    }

    #[test]
    fn decoder_dedups_already_flushed_and_batches_new_commits() {
        let wal = FakeWal::new(vec![
            WalEvent::XLogData(begin_bytes(100)),
            WalEvent::XLogData(insert_bytes(16384)),
            WalEvent::XLogData(commit_bytes(100)),
            WalEvent::XLogData(begin_bytes(200)),
            WalEvent::XLogData(insert_bytes(16384)),
            WalEvent::XLogData(commit_bytes(200)),
            WalEvent::XLogData(begin_bytes(300)),
            WalEvent::XLogData(commit_bytes(300)),
        ]);
        let factory = FakeWalFactory::single(wal);
        let mut journal = FakeJournal {
            flushed: Lsn(100),
            ..FakeJournal::default()
        };
        let obs = FakeObs {
            slot_confirmed: Cell::new(Some(Lsn(100))),
        };

        let out = run_decoder_session(&factory, &mut journal, &obs, "dogpaddle_slot_shared").unwrap();
        assert_eq!(out, DecoderOutcome::Shutdown);
        assert_eq!(journal.flushed, Lsn(300));
        assert_eq!(journal.batches.len(), 1);
        assert_eq!(journal.batches[0].1.len(), 2);
        assert_eq!(journal.batches[0].1[0].commit_lsn, Lsn(200));
        assert_eq!(journal.batches[0].1[0].rel_ids, vec![16384]);
        assert_eq!(journal.batches[0].1[1].commit_lsn, Lsn(300));
        assert!(journal.batches[0].1[1].rel_ids.is_empty());
        assert!(journal.chunks.is_empty());
        assert_eq!(journal.aborts, 0);
    }

    #[test]
    fn decoder_streams_large_tx_chunks_and_aborts_orphans_on_copy_ended() {
        let wal = FakeWal::new(vec![
            WalEvent::XLogData(begin_bytes(150)),
            WalEvent::XLogData(insert_bytes(10)),
            WalEvent::XLogData(commit_bytes(150)),
            WalEvent::XLogData(begin_bytes(200)),
            WalEvent::XLogData(insert_bytes(20)),
            WalEvent::XLogData(insert_bytes(20)),
            WalEvent::XLogData(insert_bytes(21)),
            WalEvent::XLogData(insert_bytes(20)),
            WalEvent::XLogData(insert_bytes(21)),
            WalEvent::XLogData(commit_bytes(250)),
            WalEvent::XLogData(begin_bytes(300)),
            WalEvent::XLogData(insert_bytes(30)),
            WalEvent::XLogData(insert_bytes(30)),
            WalEvent::CopyEnded,
        ]);
        let factory = FakeWalFactory::single(wal);
        let mut journal = FakeJournal::default();
        let obs = FakeObs {
            slot_confirmed: Cell::new(Some(Lsn::ZERO)),
        };
        let limits = ChunkLimits {
            max_bytes: usize::MAX,
            max_msgs: 2,
        };

        let out = run_decoder_session_with_limits(
            &factory,
            &mut journal,
            &obs,
            "dogpaddle_slot_shared",
            limits,
        )
        .unwrap();
        assert_eq!(out, DecoderOutcome::Reconnect);
        assert_eq!(journal.flushed, Lsn(250));
        assert_eq!(journal.chunks.len(), 3);
        assert_eq!(journal.chunks[0].0, Lsn(200));
        assert_eq!(journal.chunks[1].0, Lsn(200));
        assert_eq!(journal.chunks[2].0, Lsn(300));
        assert_eq!(journal.batches.len(), 2);
        assert_eq!(journal.batches[0].1[0].commit_lsn, Lsn(150));
        assert_eq!(journal.batches[1].1[0].commit_lsn, Lsn(250));
        assert_eq!(journal.batches[1].1[0].payloads.len(), 1);
        assert_eq!(journal.aborts, 1);
    }

    #[test]
    fn decoder_reconnect_after_mid_tx_transport_error_never_duplicates_chunks() {
        use crate::journal::{SegmentedJournalReader, SegmentedJournalWriter};
        use crate::ports::{JournalRead, JournalReader};

        let dir = std::env::temp_dir().join(format!(
            "dogpaddle-decoder-midtx-err-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let (mut journal, _) = SegmentedJournalWriter::open(dir.clone(), 4096).unwrap();

        // Session 1: commits LSN 100, then flushes 1 chunk of tx 200 before hitting a transport error!
        let wal1 = FakeWal::from_results(vec![
            Ok(WalEvent::XLogData(begin_bytes(100))),
            Ok(WalEvent::XLogData(insert_bytes(10))),
            Ok(WalEvent::XLogData(commit_bytes(100))),
            Ok(WalEvent::XLogData(begin_bytes(200))),
            Ok(WalEvent::XLogData(insert_bytes(20))),
            Ok(WalEvent::XLogData(insert_bytes(21))),
            Err("simulated libpq socket disconnect mid-transaction".to_string()),
        ]);
        // Session 2: reconnects on the SAME journal instance; PG re-streams tx 200 from the beginning.
        let wal2 = FakeWal::new(vec![
            WalEvent::XLogData(begin_bytes(200)),
            WalEvent::XLogData(insert_bytes(20)),
            WalEvent::XLogData(insert_bytes(21)),
            WalEvent::XLogData(insert_bytes(22)),
            WalEvent::XLogData(commit_bytes(200)),
        ]);
        let factory = FakeWalFactory(RefCell::new(VecDeque::from([wal1, wal2])));
        let obs = FakeObs {
            slot_confirmed: Cell::new(Some(Lsn::ZERO)),
        };
        let limits = ChunkLimits {
            max_bytes: usize::MAX,
            max_msgs: 2,
        };

        let err = run_decoder_session_with_limits(
            &factory,
            &mut journal,
            &obs,
            "dogpaddle_slot_shared",
            limits,
        );
        assert!(err.is_err());
        assert_eq!(journal.flushed_lsn(), Lsn(100));

        obs.slot_confirmed.set(Some(Lsn(100)));
        let out = run_decoder_session_with_limits(
            &factory,
            &mut journal,
            &obs,
            "dogpaddle_slot_shared",
            limits,
        )
        .unwrap();
        assert_eq!(out, DecoderOutcome::Shutdown);
        assert_eq!(journal.flushed_lsn(), Lsn(200));

        // Verify reader observes tx 100 (1 payload) and tx 200 (exactly 3 payloads, zero duplicate chunk!).
        let mut reader = SegmentedJournalReader::new(dir.clone());
        match reader.read_after(Lsn::ZERO, 16).unwrap() {
            JournalRead::Batch { txs, .. } => {
                assert_eq!(txs.len(), 1);
                assert_eq!(txs[0].commit_lsn, Lsn(100));
                assert_eq!(txs[0].payloads.len(), 1);
            }
            other => panic!("expected tx 100 batch, got {other:?}"),
        }
        let mut tx200_payloads = Vec::new();
        match reader.read_after(Lsn(100), 16).unwrap() {
            JournalRead::TxChunk {
                commit_lsn, chunk, ..
            } => {
                assert_eq!(commit_lsn, Lsn(200));
                tx200_payloads.extend(chunk.payloads);
            }
            other => panic!("expected tx 200 chunk, got {other:?}"),
        }
        match reader.read_after(Lsn(100), 16).unwrap() {
            JournalRead::Batch { txs, .. } => {
                assert_eq!(txs.len(), 1);
                assert_eq!(txs[0].commit_lsn, Lsn(200));
                tx200_payloads.extend(txs[0].payloads.clone());
            }
            other => panic!("expected tx 200 tail commit, got {other:?}"),
        }
        assert_eq!(
            tx200_payloads,
            vec![insert_bytes(20), insert_bytes(21), insert_bytes(22)],
            "mid-tx transport error reconnect must not duplicate uncommitted chunks"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn decoder_replies_to_keepalive_mid_tx_without_advancing_lsn() {
        let wal = FakeWal::new(vec![
            WalEvent::XLogData(begin_bytes(500)),
            WalEvent::XLogData(insert_bytes(16384)),
            WalEvent::Keepalive {
                wal_end: Lsn(500),
                reply_requested: true,
            },
            WalEvent::XLogData(insert_bytes(16384)),
            WalEvent::XLogData(commit_bytes(500)),
        ]);
        let acks = std::rc::Rc::clone(&wal.acks);
        let factory = FakeWalFactory::single(wal);
        let mut journal = FakeJournal {
            flushed: Lsn(100),
            ..FakeJournal::default()
        };
        let obs = FakeObs {
            slot_confirmed: Cell::new(Some(Lsn(100))),
        };

        let out = run_decoder_session(&factory, &mut journal, &obs, "dogpaddle_slot_shared").unwrap();
        assert_eq!(out, DecoderOutcome::Shutdown);
        assert_eq!(*acks.borrow(), vec![Lsn(100), Lsn(500)]);
    }
}
