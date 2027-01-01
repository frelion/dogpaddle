//! DST: PostgreSQL slot -> real decoder session -> real segmented journal
//! (simulated disk) -> real GC + independent readers.
//!
//! Oracles (checked after every step):
//! 1. every reader observes exactly the PG commit sequence after its cursor:
//!    no gap, no duplicate, byte-exact payloads (chunked txs reassembled);
//! 2. `JournalRead::Corrupt` never happens (no disk tampering in this sim);
//! 3. after a crash, the durable manifest satisfies
//!    `slot.confirmed_flush_lsn <= manifest.acked_safe_lsn`;
//! 4. once faults stop, every reader catches up (liveness).

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use super::{Faults, Rng, SimFs, Supervised, run_seeds, supervise};
use crate::journal::{SegmentedJournalAdmin, SegmentedJournalReader, SegmentedJournalWriter};
use crate::ports::{
    DurableFs, JournalAdmin, JournalRead, JournalReader, SlotSnapshot, WalClient, WalClientFactory, WalEvent,
};
use crate::protocol::DecoderObserver;
use crate::protocol::decoder::{ChunkLimits, run_decoder_session_with_limits};
use crate::types::Lsn;
use crate::wire::JournalManifest;

const SLOT: &str = "dst_slot";
const REL: u32 = 16_384;

struct SimTx {
    commit: Lsn,
    msgs: Vec<Vec<u8>>,
}

struct Pg {
    txs: Vec<SimTx>,
    committed: usize,
    confirmed: Option<Lsn>,
    origin: Lsn,
    rng: Rng,
}

impl Pg {
    fn new(rng: &mut Rng) -> Self {
        let n = 8 + rng.below(40) as usize;
        let mut lsn = 100u64;
        let txs = (0..n)
            .map(|i| {
                lsn += 10 + rng.below(20);
                let span = if rng.chance(2_000) { 12 } else { 3 };
                let rows = 1 + rng.below(span) as usize;
                let mut msgs = Vec::new();
                if rng.chance(3_000) {
                    let mut r = vec![b'R'];
                    r.extend_from_slice(&REL.to_be_bytes());
                    r.extend_from_slice(format!("rel@{i}").as_bytes());
                    msgs.push(r);
                }
                for row in 0..rows {
                    let mut m = vec![b'I'];
                    m.extend_from_slice(&REL.to_be_bytes());
                    m.extend_from_slice(b"N\x00\x00");
                    m.extend_from_slice(format!("tx{i}row{row}").as_bytes());
                    msgs.push(m);
                }
                SimTx { commit: Lsn(lsn), msgs }
            })
            .collect();
        Self {
            txs,
            committed: 0,
            confirmed: None,
            origin: Lsn::ZERO,
            rng: rng.clone(),
        }
    }

    fn visible(&self) -> &[SimTx] {
        &self.txs[..self.committed]
    }

    fn last_commit(&self) -> Lsn {
        self.visible().last().map_or(Lsn(100), |t| t.commit)
    }

    fn next_after(&self, cursor: Lsn) -> Option<&SimTx> {
        self.visible().iter().find(|t| t.commit > cursor)
    }

    /// Build one replication session's event stream starting at the slot position.
    fn stream(&mut self) -> VecDeque<Result<WalEvent, String>> {
        let confirmed = self.confirmed.unwrap_or(Lsn::ZERO);
        let mut start = self.visible().partition_point(|t| t.commit <= confirmed);
        start = start.saturating_sub(self.rng.below(3) as usize);
        let mut out = VecDeque::new();
        let mut prev_end = confirmed;
        for tx in &self.txs[start..self.committed] {
            // Walsender `sentPtr` never reaches past the start of an unsent commit
            // record, whose end (the journal key) lies strictly beyond it.
            let wal_end = Lsn(prev_end.0.max(confirmed.0) + 1 + self.rng.below(4));
            if wal_end < tx.commit && self.rng.chance(2_000) {
                out.push_back(Ok(WalEvent::Keepalive {
                    wal_end,
                    reply_requested: self.rng.chance(5_000),
                }));
            }
            out.push_back(Ok(WalEvent::XLogData(begin_msg(tx.commit))));
            out.extend(tx.msgs.iter().cloned().map(|m| Ok(WalEvent::XLogData(m))));
            out.push_back(Ok(WalEvent::XLogData(commit_msg(tx.commit))));
            prev_end = tx.commit;
        }
        let cut = self.rng.below(out.len() as u64 + 2) as usize;
        out.truncate(cut.min(out.len()));
        match self.rng.below(3) {
            0 => out.push_back(Err("simulated replication socket reset".to_string())),
            1 => out.push_back(Ok(WalEvent::CopyEnded)),
            _ => {}
        }
        out
    }
}

fn begin_msg(lsn: Lsn) -> Vec<u8> {
    let mut b = vec![b'B'];
    b.extend_from_slice(&lsn.0.to_be_bytes());
    b.extend_from_slice(&0i64.to_be_bytes());
    b.extend_from_slice(&1u32.to_be_bytes());
    b
}

fn commit_msg(lsn: Lsn) -> Vec<u8> {
    let mut b = vec![b'C', 0u8];
    b.extend_from_slice(&lsn.0.to_be_bytes());
    b.extend_from_slice(&lsn.0.to_be_bytes());
    b.extend_from_slice(&0i64.to_be_bytes());
    b
}

type SharedPg = Rc<RefCell<Pg>>;

struct SimWal {
    pg: SharedPg,
    events: RefCell<VecDeque<Result<WalEvent, String>>>,
}

impl WalClient for SimWal {
    fn drop_slot_if_exists(&self, _slot: &str) -> Result<(), String> {
        Ok(())
    }

    fn create_slot_export_snapshot(&self, slot: &str) -> Result<SlotSnapshot, String> {
        let mut pg = self.pg.borrow_mut();
        let at = pg.last_commit();
        pg.confirmed = Some(at);
        pg.origin = at;
        Ok(SlotSnapshot {
            slot_name: slot.to_string(),
            consistent_point: at,
            snapshot_name: "dst-snap".to_string(),
        })
    }

    fn start_replication(&self, _slot: &str, _lsn: Lsn, _publication: &str) -> Result<(), String> {
        *self.events.borrow_mut() = self.pg.borrow_mut().stream();
        Ok(())
    }

    fn poll_event(&self) -> Result<Option<WalEvent>, String> {
        self.events.borrow_mut().pop_front().transpose()
    }

    fn send_standby_status(&self, flushed: Lsn, _reply: bool) -> Result<(), String> {
        let mut pg = self.pg.borrow_mut();
        pg.confirmed = Some(pg.confirmed.unwrap_or(Lsn::ZERO).max(flushed));
        Ok(())
    }

    fn wait_readable_or_shutdown(&self, _timeout_ms: i64) -> bool {
        false
    }
}

struct SimWalFactory(SharedPg);

impl WalClientFactory for SimWalFactory {
    type Client = SimWal;

    fn connect(&self) -> Result<SimWal, String> {
        Ok(SimWal {
            pg: self.0.clone(),
            events: RefCell::new(VecDeque::new()),
        })
    }
}

struct SimObserver {
    pg: SharedPg,
    lost_continuity: Cell<bool>,
}

impl DecoderObserver for SimObserver {
    fn should_shutdown(&self) -> bool {
        false
    }
    fn poll_signals(&self) {}
    fn wait_timeout_ms(&self) -> i64 {
        0
    }
    fn query_slot_confirmed_flush(&self, _slot: &str) -> Result<Option<Lsn>, String> {
        Ok(self.pg.borrow().confirmed)
    }
    fn log(&self, _msg: &str) {}
    fn warn(&self, msg: &str) {
        let pg = self.pg.borrow();
        if msg.contains("continuity could not be proven") && pg.confirmed > Some(pg.origin) {
            self.lost_continuity.set(true);
        }
    }
}

/// One mounted view consuming the journal through its own cursor.
struct SimView {
    reader: Option<SegmentedJournalReader<SimFs>>,
    cursor: Lsn,
    staged: Option<(Lsn, Vec<Vec<u8>>)>,
    max_txs: usize,
    budget: usize,
}

impl SimView {
    fn check(pg: &Pg, cursor: Lsn, commit: Lsn, payloads: &[Vec<u8>]) -> Result<(), String> {
        let Some(want) = pg.next_after(cursor) else {
            return Err(format!("reader returned commit {commit} beyond PG history"));
        };
        if want.commit != commit || want.msgs != payloads {
            return Err(format!(
                "gap/dup/payload mismatch after cursor {cursor}: got commit {commit}, want {}",
                want.commit
            ));
        }
        Ok(())
    }

    fn step(&mut self, fs: &SimFs, dir: &Path, pg: &Pg) -> Result<(), String> {
        let reader = self.reader.get_or_insert_with(|| {
            SegmentedJournalReader::with_byte_budget(fs.clone(), dir.to_path_buf(), self.budget)
        });
        let read = match reader.read_after(self.cursor, self.max_txs) {
            Ok(r) => r,
            Err(_) => {
                self.reader = None;
                self.staged = None;
                return Ok(());
            }
        };
        match read {
            JournalRead::Empty => {}
            JournalRead::Corrupt { reason } => return Err(format!("journal Corrupt: {reason}")),
            JournalRead::Trimmed { earliest_lsn } => {
                // Cold resync: a fresh snapshot covers everything up to the retention boundary.
                self.cursor = self.cursor.max(earliest_lsn);
                self.reader = None;
                self.staged = None;
            }
            JournalRead::TxChunk { commit_lsn, chunk, .. } => {
                let staged = self.staged.get_or_insert_with(|| (commit_lsn, Vec::new()));
                if staged.0 != commit_lsn {
                    return Err("chunk commit_lsn changed mid-transaction".to_string());
                }
                staged.1.extend(chunk.payloads);
            }
            JournalRead::Batch { txs, .. } => {
                if let Some((lsn, mut payloads)) = self.staged.take() {
                    let [tail] = txs.as_slice() else {
                        return Err("chunked tx tail must arrive alone".to_string());
                    };
                    if tail.commit_lsn != lsn {
                        return Err("chunked tx tail commit mismatch".to_string());
                    }
                    payloads.extend(tail.payloads.iter().cloned());
                    Self::check(pg, self.cursor, lsn, &payloads)?;
                    self.cursor = lsn;
                } else {
                    for tx in &txs {
                        Self::check(pg, self.cursor, tx.commit_lsn, &tx.payloads)?;
                        self.cursor = tx.commit_lsn;
                    }
                }
            }
        }
        Ok(())
    }
}

struct Sim {
    fs: SimFs,
    dir: PathBuf,
    pg: SharedPg,
    observer: SimObserver,
    writer: Option<SegmentedJournalWriter<SimFs>>,
    views: Vec<SimView>,
    rng: Rng,
    segment_bytes: u64,
    limits: ChunkLimits,
}

impl Sim {
    fn new(seed: u64) -> Self {
        let mut rng = Rng::new(seed);
        let pg = Rc::new(RefCell::new(Pg::new(&mut rng)));
        let views = (0..1 + rng.below(3))
            .map(|_| SimView {
                reader: None,
                cursor: Lsn::ZERO,
                staged: None,
                max_txs: 1 + rng.below(6) as usize,
                budget: 64 + rng.below(512) as usize,
            })
            .collect();
        Self {
            fs: SimFs::new(rng.next_u64()),
            dir: PathBuf::from("/pgdata/dogpaddle/journal"),
            observer: SimObserver {
                pg: pg.clone(),
                lost_continuity: Cell::new(false),
            },
            pg,
            writer: None,
            views,
            segment_bytes: 96 + rng.below(400),
            limits: ChunkLimits {
                max_bytes: 32 + rng.below(256) as usize,
                max_msgs: 2 + rng.below(4) as usize,
            },
            rng,
        }
    }

    fn reboot(&mut self) -> Result<(), String> {
        self.fs.crash();
        self.writer = None;
        for v in &mut self.views {
            v.reader = None;
            v.staged = None;
        }
        let confirmed = self.pg.borrow().confirmed;
        let origin = self.pg.borrow().origin;
        if let Some(confirmed) = confirmed.filter(|c| *c > origin) {
            let durable = self.durable_acked_lsn();
            if durable.is_none_or(|acked| acked < confirmed) {
                return Err(format!(
                    "acked data lost by crash: slot confirmed {confirmed} > durable acked {durable:?}"
                ));
            }
        }
        Ok(())
    }

    /// `acked_safe_lsn` of the manifest as it survives the crash.
    fn durable_acked_lsn(&self) -> Option<Lsn> {
        let path = self.dir.join("journal_manifest");
        if !self.fs.exists(&path) {
            return None;
        }
        JournalManifest::decode(&self.fs.raw_read(&path))
            .ok()
            .map(|(m, _)| m.acked_safe_lsn)
    }

    fn decoder_step(&mut self) -> Result<(), String> {
        if self.writer.is_none() {
            match SegmentedJournalWriter::open(self.fs.clone(), self.dir.clone(), self.segment_bytes) {
                Ok((w, _)) => self.writer = Some(w),
                Err(_) => return Ok(()),
            }
        }
        let writer = self.writer.as_mut().expect("opened above");
        let factory = SimWalFactory(self.pg.clone());
        // Session errors are retried with the same writer, exactly like the decoder BGW loop.
        let _ = run_decoder_session_with_limits(&factory, writer, &self.observer, SLOT, self.limits);
        if self.observer.lost_continuity.get() {
            return Err("decoder had to discard acked journal continuity".to_string());
        }
        Ok(())
    }

    fn gc_step(&mut self) {
        let min = self.views.iter().map(|v| v.cursor).min();
        let max_bytes = [u64::MAX, 400, 2_000][self.rng.below(3) as usize];
        // GC failures under injected faults are legal; the oracles judge the outcome.
        let _ = SegmentedJournalAdmin::new(self.fs.clone(), self.dir.clone()).gc_segments(min, max_bytes);
    }

    fn views_step(&mut self) -> Result<(), String> {
        // Views are mounted only after the decoder bootstrapped the shared slot and journal.
        if !self.fs.exists(&self.dir.join("journal_manifest")) {
            return Ok(());
        }
        let pg = self.pg.borrow();
        for v in &mut self.views {
            v.step(&self.fs, &self.dir, &pg)?;
        }
        Ok(())
    }

    fn round(&mut self) -> Result<(), String> {
        {
            let mut pg = self.pg.borrow_mut();
            pg.committed = (pg.committed + self.rng.below(3) as usize).min(pg.txs.len());
        }
        let action = self.rng.below(4);
        let outcome = match action {
            0 | 1 => supervise(|| self.decoder_step()),
            2 => supervise(|| {
                self.gc_step();
                Ok(())
            }),
            _ => supervise(|| self.views_step()),
        };
        match outcome {
            Supervised::Ran(r) => r,
            Supervised::Crashed => self.reboot(),
        }
    }

    fn caught_up(&self) -> bool {
        let last = self.pg.borrow().last_commit();
        self.views.iter().all(|v| v.cursor >= last)
    }
}

fn simulate(seed: u64) -> Result<(), String> {
    let mut sim = Sim::new(seed);
    let io_error = [0, 30, 150][sim.rng.below(3) as usize];
    let crash = [0, 20, 80][sim.rng.below(3) as usize];
    sim.fs.set_faults(Faults { io_error, crash });
    for _ in 0..300 {
        sim.round()?;
    }
    sim.fs.set_faults(Faults::default());
    let total = sim.pg.borrow().txs.len();
    sim.pg.borrow_mut().committed = total;
    for _ in 0..400 {
        if sim.caught_up() {
            return Ok(());
        }
        sim.decoder_step()?;
        sim.gc_step();
        sim.views_step()?;
    }
    Err("liveness: views never caught up after faults stopped".to_string())
}

#[test]
fn dst_decoder_journal_gc_readers() {
    run_seeds("decoder_journal", 300, simulate);
}
