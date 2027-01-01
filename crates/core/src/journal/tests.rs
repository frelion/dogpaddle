use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::ports::{JournalAdmin, JournalRead, JournalReader, JournalWriter};
use crate::types::Lsn;
use crate::wire::{JournalTxChunk, JournalTxRecord, SegmentHeader};

use super::*;

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "dogpaddle-core-journal-{tag}-{}-{n}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn tx_rec(lsn: u64, tag: &str) -> JournalTxRecord {
    JournalTxRecord {
        commit_lsn: Lsn(lsn),
        rel_ids: vec![10],
        payloads: vec![format!("I:{lsn}:{tag}").into_bytes()],
    }
}

type CommittedTxLog = Vec<(Lsn, Vec<Vec<u8>>)>;

fn drain_all_committed(
    reader: &mut SegmentedJournalReader,
    cursor: &mut Lsn,
    max_txs: usize,
) -> Result<CommittedTxLog, JournalRead> {
    let mut out = Vec::new();
    let mut staged: Vec<Vec<u8>> = Vec::new();
    let mut staged_lsn: Option<Lsn> = None;
    loop {
        match reader.read_after(*cursor, max_txs).unwrap() {
            JournalRead::Empty => break,
            other @ (JournalRead::Trimmed { .. } | JournalRead::Corrupt { .. }) => {
                return Err(other);
            }
            JournalRead::TxChunk { commit_lsn, chunk, .. } => {
                if let Some(prev) = staged_lsn {
                    assert_eq!(prev, commit_lsn);
                }
                staged_lsn = Some(commit_lsn);
                staged.extend(chunk.payloads);
            }
            JournalRead::Batch { txs, .. } => {
                if let Some(expected_lsn) = staged_lsn.take() {
                    assert_eq!(txs.len(), 1);
                    let tail = txs.into_iter().next().unwrap();
                    assert_eq!(tail.commit_lsn, expected_lsn);
                    staged.extend(tail.payloads);
                    *cursor = tail.commit_lsn;
                    out.push((tail.commit_lsn, std::mem::take(&mut staged)));
                } else {
                    for tx in txs {
                        assert!(tx.commit_lsn > *cursor);
                        *cursor = tx.commit_lsn;
                        out.push((tx.commit_lsn, tx.payloads));
                    }
                }
            }
        }
    }
    assert!(staged_lsn.is_none(), "chunked tx must deliver committing tail");
    Ok(out)
}

#[test]
fn byte_budget_mid_segment_never_skips_across_segments() {
    let tmp = TempDir::new("budget-continuity");
    let (mut writer, _) = SegmentedJournalWriter::open(tmp.path().to_path_buf(), 64).unwrap();

    // Put 3 commits in segment 1 before forcing rotation into segment 2 and segment 3.
    writer
        .append_batch(&[], &[tx_rec(100, "a"), tx_rec(110, "b"), tx_rec(120, "c")])
        .unwrap();
    writer
        .append_batch(&[], &[tx_rec(200, "d"), tx_rec(210, "e")])
        .unwrap();
    writer
        .append_batch(&[], &[tx_rec(300, "f")])
        .unwrap();
    assert!(list_segments(tmp.path()).unwrap().len() >= 3);

    // Tiny byte_budget (1 byte) forces the reader to stop after 1 frame even when max_txs=64!
    let mut reader = SegmentedJournalReader::with_byte_budget(tmp.path().to_path_buf(), 1);
    let mut cursor = Lsn::ZERO;
    let mut got_lsns = Vec::new();
    while let JournalRead::Batch { txs, .. } = reader.read_after(cursor, 64).unwrap() {
        assert_eq!(txs.len(), 1);
        cursor = txs[0].commit_lsn;
        got_lsns.push(cursor.0);
    }
    assert_eq!(got_lsns, vec![100, 110, 120, 200, 210, 300]);

    // Also verify normal tx followed by a chunked tx inside segment 1 with segment 2 present.
    let tmp2 = TempDir::new("chunk-boundary-across-segs");
    let (mut w2, _) = SegmentedJournalWriter::open(tmp2.path().to_path_buf(), 4096).unwrap();
    w2.append_batch(&[], &[tx_rec(10, "pre")]).unwrap();
    w2.append_tx_chunk(
        Lsn(15),
        &[],
        &JournalTxChunk {
            rel_ids: vec![10],
            payloads: vec![b"I:20:c1".to_vec()],
        },
    )
    .unwrap();
    w2.append_batch(&[], &[tx_rec(20, "c2")]).unwrap();
    w2.set_segment_bytes(64);
    w2.append_batch(&[], &[tx_rec(30, "post")]).unwrap();
    assert_eq!(list_segments(tmp2.path()).unwrap().len(), 2);

    let mut r2 = SegmentedJournalReader::new(tmp2.path().to_path_buf());
    let mut c2 = Lsn::ZERO;
    let got2 = drain_all_committed(&mut r2, &mut c2, 64).unwrap();
    let lsns2: Vec<u64> = got2.iter().map(|(l, _)| l.0).collect();
    assert_eq!(lsns2, vec![10, 20, 30]);
    assert_eq!(got2[1].1, vec![b"I:20:c1".to_vec(), b"I:20:c2".to_vec()]);
}

#[test]
fn speculative_segment_header_first_lsn_never_advances_durable_flushed_lsn() {
    let tmp = TempDir::new("speculative-hdr");
    let (mut writer, _) = SegmentedJournalWriter::open(tmp.path().to_path_buf(), 64).unwrap();
    writer.append_batch(&[], &[tx_rec(100, "committed")]).unwrap();
    drop(writer);

    // Simulate a crash immediately after rotating a new segment header at first_lsn=250
    // before any Commit frame was written.
    let orphan_seg = segment_path(tmp.path(), Lsn(250));
    let hdr = SegmentHeader {
        first_lsn: Lsn(250),
        relations: Vec::new(),
    };
    fs::write(&orphan_seg, hdr.encode()).unwrap();

    let (mut recovered, report) =
        SegmentedJournalWriter::open(tmp.path().to_path_buf(), 64).unwrap();
    assert_eq!(report.flushed_lsn, Lsn(100));
    assert_eq!(recovered.flushed_lsn(), Lsn(100));
    assert!(!orphan_seg.exists(), "commit-less rotated tail segment must be removed");

    // Re-delivered tx at LSN 200 (< 250!) must NOT be deduplicated away and must remain readable.
    recovered.append_batch(&[], &[tx_rec(200, "replayed")]).unwrap();
    let mut reader = SegmentedJournalReader::new(tmp.path().to_path_buf());
    let mut cursor = Lsn::ZERO;
    let got = drain_all_committed(&mut reader, &mut cursor, 16).unwrap();
    assert_eq!(got.iter().map(|(l, _)| l.0).collect::<Vec<_>>(), vec![100, 200]);
}

#[test]
fn corrupt_acked_frame_forces_trim_resync_while_idle_ack_and_unacked_tail_preserve_warm_resume() {
    let tmp = TempDir::new("ack-fence");
    let (mut writer, _) = SegmentedJournalWriter::open(tmp.path().to_path_buf(), 4096).unwrap();
    writer
        .append_batch(&[], &[tx_rec(100, "t1"), tx_rec(200, "t2"), tx_rec(300, "t3")])
        .unwrap();
    // Persist idle WAL advance to 450 (no published commits in (300, 450]).
    writer.record_idle_ack(Lsn(450)).unwrap();
    drop(writer);

    // 1. Append un-ACKed torn garbage at the very tail; slot confirmed_flush_lsn is 450.
    let seg_path = list_segments(tmp.path()).unwrap().pop().unwrap().path;
    let clean_len = fs::metadata(&seg_path).unwrap().len();
    {
        let mut f = OpenOptions::new().append(true).open(&seg_path).unwrap();
        f.write_all(b"BAD!TORN_UNACKED_TAIL").unwrap();
    }
    let (mut w_ok, rep_ok) = SegmentedJournalWriter::open(tmp.path().to_path_buf(), 4096).unwrap();
    assert!(rep_ok.truncated_tail.is_some());
    assert_eq!(w_ok.flushed_lsn(), Lsn(300));
    assert_eq!(w_ok.proven_safe_lsn(), Lsn(450));
    // All ACKed data up to 450 is proven intact -> NO forced trim!
    assert!(!w_ok.reconcile_acked_lsn(Lsn(450)).unwrap());
    assert_eq!(read_trimmed_lsn(tmp.path()), Lsn::ZERO);
    assert_eq!(fs::metadata(&seg_path).unwrap().len(), clean_len);
    drop(w_ok);

    // 2. Corrupt a byte inside the ALREADY-ACKed frame at LSN 300!
    {
        let mut f = OpenOptions::new().read(true).write(true).open(&seg_path).unwrap();
        f.seek(SeekFrom::End(-4)).unwrap();
        f.write_all(b"XXXX").unwrap();
    }

    // Live reader before Decoder restart must report Corrupt (never silently treat as EOF!).
    let mut live_reader = SegmentedJournalReader::new(tmp.path().to_path_buf());
    assert!(matches!(
        live_reader.read_after(Lsn(200), 10).unwrap(),
        JournalRead::Corrupt { .. }
    ));

    // When Decoder reopens and reconciles against PG slot confirmed_flush_lsn=450 (or 300),
    // it detects proven_safe_lsn (200) < 450 and advances trimmed_lsn=450!
    let (mut w_bad, _) = SegmentedJournalWriter::open(tmp.path().to_path_buf(), 4096).unwrap();
    assert_eq!(w_bad.flushed_lsn(), Lsn(200));
    assert!(w_bad.reconcile_acked_lsn(Lsn(450)).unwrap());
    assert_eq!(read_trimmed_lsn(tmp.path()), Lsn(450));

    // Lagging view at LSN 200 is forced to resync; already-caught-up view at LSN 450 stays warm!
    let mut lag_reader = SegmentedJournalReader::new(tmp.path().to_path_buf());
    assert_eq!(
        lag_reader.read_after(Lsn(200), 10).unwrap(),
        JournalRead::Trimmed {
            earliest_lsn: Lsn(450)
        }
    );
    let mut warm_reader = SegmentedJournalReader::new(tmp.path().to_path_buf());
    assert_eq!(warm_reader.read_after(Lsn(450), 10).unwrap(), JournalRead::Empty);
}

#[test]
fn gc_plan_and_admin_advance_trimmed_lsn_before_deleting_segments() {
    let s = |first: u64, size: u64| SegmentFile {
        first_lsn: Lsn(first),
        path: PathBuf::from(format!("seg_{first:016x}.dpj")),
        size,
    };
    let p1 = plan_gc(vec![s(10, 5), s(20, 5), s(30, 5)], Some(Lsn(25)), u64::MAX);
    assert_eq!(p1.doomed.len(), 1);
    assert_eq!(p1.new_trimmed_lsn, Some(Lsn(20)));

    let p2 = plan_gc(vec![s(10, 5), s(20, 5), s(30, 5)], None, 1);
    assert_eq!(p2.doomed.len(), 2);
    assert_eq!(p2.new_trimmed_lsn, Some(Lsn(30)));

    let tmp = TempDir::new("gc-admin");
    for first in [10u64, 20, 30] {
        fs::write(segment_path(tmp.path(), Lsn(first)), [0u8; 8]).unwrap();
    }
    let rep = SegmentedJournalAdmin::new(tmp.path().to_path_buf())
        .gc_segments(Some(Lsn(25)), u64::MAX)
        .unwrap();
    assert_eq!(rep.removed_segments, 1);
    assert_eq!(read_trimmed_lsn(tmp.path()), Lsn(20));
}

#[test]
fn randomized_segmented_journal_state_machine_invariants() {
    // Deterministic xorshift64 PRNG so pure-Rust tests need no external rng crate.
    let mut seed = 0xD06F_ADD1_E202_7015u64;
    let mut next_u64 = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };

    let tmp = TempDir::new("model-check");
    let (mut writer, _) = SegmentedJournalWriter::open(tmp.path().to_path_buf(), 180).unwrap();
    let mut fast_reader = SegmentedJournalReader::with_byte_budget(tmp.path().to_path_buf(), 90);
    let mut slow_reader = SegmentedJournalReader::with_byte_budget(tmp.path().to_path_buf(), 260);

    let mut oracle: Vec<(Lsn, Vec<Vec<u8>>)> = Vec::new();
    let mut fast_idx = 0usize;
    let mut slow_idx = 0usize;
    let mut fast_cursor = Lsn::ZERO;
    let mut slow_cursor = Lsn::ZERO;
    let mut next_lsn = 100u64;
    let mut slot_acked = Lsn::ZERO;

    for step in 0..160 {
        match next_u64() % 6 {
            0 | 1 => {
                // Batch of 1..=3 normal commits.
                let cnt = ((next_u64() % 3) + 1) as usize;
                let mut batch = Vec::with_capacity(cnt);
                for k in 0..cnt {
                    next_lsn += 10;
                    let rec = tx_rec(next_lsn, &format!("s{step}_{k}"));
                    oracle.push((rec.commit_lsn, rec.payloads.clone()));
                    batch.push(rec);
                }
                let flushed = writer.append_batch(&[], &batch).unwrap();
                slot_acked = flushed;
            }
            2 => {
                // Committed multi-chunk transaction (2..=4 chunks + tail).
                let n_chunks = ((next_u64() % 3) + 2) as usize;
                let begin_lsn = Lsn(next_lsn + 1);
                let mut expected_payloads = Vec::new();
                for c in 0..n_chunks {
                    let p = format!("C:{step}:{c}:payload").into_bytes();
                    expected_payloads.push(p.clone());
                    writer
                        .append_tx_chunk(
                            begin_lsn,
                            &[],
                            &JournalTxChunk {
                                rel_ids: vec![10],
                                payloads: vec![p],
                            },
                        )
                        .unwrap();
                }
                // Uncommitted chunks MUST NOT be visible to readers before commit!
                if fast_idx == oracle.len() {
                    assert_eq!(fast_reader.read_after(fast_cursor, 4).unwrap(), JournalRead::Empty);
                }
                next_lsn += 20;
                let tail_p = format!("C:{step}:tail").into_bytes();
                expected_payloads.push(tail_p.clone());
                let tail = JournalTxRecord {
                    commit_lsn: Lsn(next_lsn),
                    rel_ids: vec![10],
                    payloads: vec![tail_p],
                };
                let flushed = writer.append_batch(&[], &[tail]).unwrap();
                slot_acked = flushed;
                oracle.push((Lsn(next_lsn), expected_payloads));
            }
            3 => {
                // Aborted multi-chunk transaction (possibly after segment rotation).
                let begin_lsn = Lsn(next_lsn + 5);
                writer
                    .append_tx_chunk(
                        begin_lsn,
                        &[],
                        &JournalTxChunk {
                            rel_ids: vec![99],
                            payloads: vec![b"ABORTED_CHUNK".to_vec()],
                        },
                    )
                    .unwrap();
                writer.abort_tx_chunks().unwrap();
            }
            4 => {
                // Idle WAL keepalive advancing PG slot confirmed_flush_lsn.
                next_lsn += 7;
                writer.record_idle_ack(Lsn(next_lsn)).unwrap();
                slot_acked = Lsn(next_lsn);
            }
            _ => {
                // Simulated crash (with optional un-ACKed orphan chunk / torn tail bytes) + recovery!
                if next_u64() % 2 == 0 {
                    writer
                        .append_tx_chunk(
                            Lsn(next_lsn + 3),
                            &[],
                            &JournalTxChunk {
                                rel_ids: vec![77],
                                payloads: vec![b"CRASH_ORPHAN".to_vec()],
                            },
                        )
                        .unwrap();
                }
                drop(writer);
                if let Ok(mut segs) = list_segments(tmp.path())
                    && let Some(last) = segs.pop()
                    && next_u64() % 2 == 0
                {
                    let mut f = OpenOptions::new().append(true).open(&last.path).unwrap();
                    f.write_all(b"DPJF\x99").unwrap();
                }
                let (mut reopened, _) =
                    SegmentedJournalWriter::open(tmp.path().to_path_buf(), 180).unwrap();
                assert!(
                    !reopened.reconcile_acked_lsn(slot_acked).unwrap(),
                    "crash without losing ACKed frames must recover seamlessly"
                );
                writer = reopened;
            }
        }

        // Advance fast_reader on every step and slow_reader every 4 steps with small max_txs.
        let fast_max = ((next_u64() % 3) + 1) as usize;
        for (lsn, payloads) in drain_all_committed(&mut fast_reader, &mut fast_cursor, fast_max).unwrap() {
            assert_eq!((lsn, payloads), oracle[fast_idx], "fast_reader continuity mismatch at idx={fast_idx}");
            fast_idx += 1;
        }
        if step % 4 == 0 {
            let slow_max = ((next_u64() % 5) + 1) as usize;
            for (lsn, payloads) in drain_all_committed(&mut slow_reader, &mut slow_cursor, slow_max).unwrap() {
                assert_eq!((lsn, payloads), oracle[slow_idx], "slow_reader continuity mismatch at idx={slow_idx}");
                slow_idx += 1;
            }
        }
    }

    for (lsn, payloads) in drain_all_committed(&mut fast_reader, &mut fast_cursor, 16).unwrap() {
        assert_eq!((lsn, payloads), oracle[fast_idx]);
        fast_idx += 1;
    }
    for (lsn, payloads) in drain_all_committed(&mut slow_reader, &mut slow_cursor, 16).unwrap() {
        assert_eq!((lsn, payloads), oracle[slow_idx]);
        slow_idx += 1;
    }
    assert_eq!(fast_idx, oracle.len());
    assert_eq!(slow_idx, oracle.len());
}
