//! Pure-Rust Sans-I/O state machine for the single shared Decoder BGW.
//!
//! Responsibilities:
//! 1. Own the single shared logical replication slot (`dogpaddle_slot_shared`)
//!    and stream from the shared publication (`dogpaddle_pub_shared`).
//! 2. Buffer committed transactions in batches, track active `Relation` metadata
//!    for self-contained segment headers, deduplicate `commit_lsn <= flushed_lsn`.
//! 3. Flush batches to the local [`JournalWriter`] (`fsync` once per batch) and
//!    **immediately** ACK PostgreSQL `confirmed_flush_lsn` so `pg_wal` is never
//!    pinned by slow views.

use std::collections::BTreeMap;

use crate::ports::{
    JournalWriter, SHARED_PUBLICATION_NAME, SHARED_SLOT_NAME, WalClient, WalClientFactory, WalEvent,
};
use crate::wire::{JournalTxRecord, PgOutputMessage, decode_pgoutput};

use super::Lsn;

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
    fn query_slot_exists(&self, slot_name: &str) -> Result<bool, String>;
    fn log(&self, msg: &str);
    fn warn(&self, msg: &str);
}

/// Explicit per-transaction accumulator inside the Decoder.
enum DecoderTx {
    Idle,
    InTx {
        rel_ids: Vec<u32>,
        payloads: Vec<Vec<u8>>,
    },
}

impl DecoderTx {
    const fn is_in_tx(&self) -> bool {
        matches!(self, Self::InTx { .. })
    }

    fn begin(&mut self) {
        *self = Self::InTx {
            rel_ids: Vec::new(),
            payloads: Vec::new(),
        };
    }

    fn push(&mut self, rel_id: Option<u32>, payload: Vec<u8>) {
        if let Self::InTx { rel_ids, payloads } = self {
            if let Some(rid) = rel_id
                && !rel_ids.contains(&rid)
            {
                rel_ids.push(rid);
            }
            payloads.push(payload);
        }
    }

    fn push_rel_ids(&mut self, ids: &[u32], payload: Vec<u8>) {
        if let Self::InTx { rel_ids, payloads } = self {
            for &rid in ids {
                if !rel_ids.contains(&rid) {
                    rel_ids.push(rid);
                }
            }
            payloads.push(payload);
        }
    }

    fn finish(&mut self, commit_lsn: Lsn) -> JournalTxRecord {
        match std::mem::replace(self, Self::Idle) {
            Self::InTx {
                mut rel_ids,
                payloads,
            } => {
                rel_ids.sort_unstable();
                JournalTxRecord {
                    commit_lsn,
                    rel_ids,
                    payloads,
                }
            }
            Self::Idle => JournalTxRecord {
                commit_lsn,
                rel_ids: Vec::new(),
                payloads: Vec::new(),
            },
        }
    }
}

/// Run one Decoder session until shutdown or replication stream disconnect.
pub fn run_decoder_session<W, J, O>(
    wal_factory: &W,
    journal: &mut J,
    observer: &O,
) -> Result<DecoderOutcome, String>
where
    W: WalClientFactory,
    J: JournalWriter,
    O: DecoderObserver,
{
    let wal = wal_factory.connect()?;
    if !observer.query_slot_exists(SHARED_SLOT_NAME)? {
        let snap = wal.create_slot_export_snapshot(SHARED_SLOT_NAME)?;
        observer.log(&format!(
            "dogpaddle[decoder]: created shared slot '{}' at consistent_point={}",
            snap.slot_name, snap.consistent_point
        ));
    }

    // `Lsn(0)` tells PostgreSQL to start streaming from the slot's `confirmed_flush_lsn`.
    wal.start_replication(SHARED_SLOT_NAME, Lsn(0), SHARED_PUBLICATION_NAME)?;
    observer.log(&format!(
        "dogpaddle[decoder]: streaming shared slot '{}' (journal flushed_lsn={})",
        SHARED_SLOT_NAME,
        journal.flushed_lsn()
    ));

    let mut active_relations: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
    let mut tx = DecoderTx::Idle;

    loop {
        if observer.should_shutdown() {
            return Ok(DecoderOutcome::Shutdown);
        }
        observer.poll_signals();

        let mut pending_batch: Vec<JournalTxRecord> = Vec::new();
        let mut keepalive_ack: Option<Lsn> = None;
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
                } => {
                    if reply_requested {
                        keepalive_ack = Some(wal_end);
                    }
                }
                WalEvent::XLogData(payload) => {
                    let msg = decode_pgoutput(&payload)
                        .map_err(|e| format!("decoder pgoutput decode error: {e}"))?;
                    match msg {
                        PgOutputMessage::Begin { .. } => tx.begin(),
                        PgOutputMessage::Commit { end_lsn, .. } => {
                            let rec = tx.finish(Lsn(end_lsn));
                            if rec.commit_lsn <= journal.flushed_lsn() {
                                continue;
                            }
                            if let Some(last) = pending_batch.last()
                                && rec.commit_lsn <= last.commit_lsn
                            {
                                continue;
                            }
                            pending_batch.push(rec);
                            // Bound per-fsync batch size so readers see updates promptly.
                            if pending_batch.len() >= 128 {
                                break;
                            }
                        }
                        PgOutputMessage::Relation(ref rel) => {
                            active_relations.insert(rel.rel_id, payload.clone());
                            tx.push(None, payload);
                        }
                        PgOutputMessage::Insert { rel_id, .. }
                        | PgOutputMessage::Update { rel_id, .. }
                        | PgOutputMessage::Delete { rel_id, .. } => {
                            tx.push(Some(rel_id), payload);
                        }
                        PgOutputMessage::Truncate { ref rel_ids, .. } => {
                            tx.push_rel_ids(rel_ids, payload);
                        }
                        PgOutputMessage::Origin { .. }
                        | PgOutputMessage::Type { .. }
                        | PgOutputMessage::Message { .. } => {}
                    }
                }
            }
        }

        if !pending_batch.is_empty() {
            let rel_snapshot: Vec<Vec<u8>> = active_relations.values().cloned().collect();
            let new_flushed = journal.append_batch(&rel_snapshot, &pending_batch)?;
            // Immediately ACK PG once durably fsynced to local journal!
            wal.send_standby_status(new_flushed, false)?;
            continue;
        }

        if copy_ended {
            return Ok(DecoderOutcome::Reconnect);
        }

        if let Some(wal_end) = keepalive_ack {
            // When idle (not mid-transaction) with no pending batch, advance PG's
            // confirmed_flush_lsn over unrelated-table WAL as well.
            let ack = if !tx.is_in_tx() && wal_end > journal.flushed_lsn() {
                wal_end
            } else {
                journal.flushed_lsn()
            };
            wal.send_standby_status(ack, false)?;
        }

        if !wal.wait_readable_or_shutdown(observer.wait_timeout_ms()) {
            return Ok(DecoderOutcome::Shutdown);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::collections::VecDeque;

    use super::*;
    use crate::ports::SlotSnapshot;

    struct FakeWal {
        events: RefCell<VecDeque<WalEvent>>,
        acks: RefCell<Vec<Lsn>>,
        created: RefCell<Vec<String>>,
    }

    impl FakeWal {
        fn new(events: Vec<WalEvent>) -> Self {
            Self {
                events: RefCell::new(events.into()),
                acks: RefCell::new(Vec::new()),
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
            Ok(self.events.borrow_mut().pop_front())
        }
        fn send_standby_status(&self, flushed: Lsn, _req: bool) -> Result<(), String> {
            self.acks.borrow_mut().push(flushed);
            Ok(())
        }
        fn wait_readable_or_shutdown(&self, _timeout_ms: i64) -> bool {
            false
        }
    }

    struct FakeWalFactory(RefCell<Option<FakeWal>>);
    impl WalClientFactory for FakeWalFactory {
        type Client = FakeWal;
        fn connect(&self) -> Result<FakeWal, String> {
            Ok(self.0.borrow_mut().take().unwrap())
        }
    }

    struct FakeJournal {
        flushed: Lsn,
        batches: Vec<(Vec<Vec<u8>>, Vec<JournalTxRecord>)>,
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
            self.batches.push((active_relations.to_vec(), txs.to_vec()));
            Ok(self.flushed)
        }
    }

    struct FakeObs {
        slot_exists: Cell<bool>,
    }
    impl DecoderObserver for FakeObs {
        fn should_shutdown(&self) -> bool {
            false
        }
        fn poll_signals(&self) {}
        fn wait_timeout_ms(&self) -> i64 {
            10
        }
        fn query_slot_exists(&self, _slot: &str) -> Result<bool, String> {
            Ok(self.slot_exists.get())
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
            // Already flushed tx (LSN 100 <= 100): must be deduplicated
            WalEvent::XLogData(begin_bytes(100)),
            WalEvent::XLogData(insert_bytes(16384)),
            WalEvent::XLogData(commit_bytes(100)),
            // New tx 1 (LSN 200)
            WalEvent::XLogData(begin_bytes(200)),
            WalEvent::XLogData(insert_bytes(16384)),
            WalEvent::XLogData(commit_bytes(200)),
            // New tx 2 (LSN 300, barrier / empty)
            WalEvent::XLogData(begin_bytes(300)),
            WalEvent::XLogData(commit_bytes(300)),
        ]);
        let factory = FakeWalFactory(RefCell::new(Some(wal)));
        let mut journal = FakeJournal {
            flushed: Lsn(100),
            batches: Vec::new(),
        };
        let obs = FakeObs {
            slot_exists: Cell::new(true),
        };

        let out = run_decoder_session(&factory, &mut journal, &obs).unwrap();
        assert_eq!(out, DecoderOutcome::Shutdown);
        assert_eq!(journal.flushed, Lsn(300));
        assert_eq!(journal.batches.len(), 1);
        assert_eq!(journal.batches[0].1.len(), 2);
        assert_eq!(journal.batches[0].1[0].commit_lsn, Lsn(200));
        assert_eq!(journal.batches[0].1[0].rel_ids, vec![16384]);
        assert_eq!(journal.batches[0].1[1].commit_lsn, Lsn(300));
        assert!(journal.batches[0].1[1].rel_ids.is_empty());
    }
}
