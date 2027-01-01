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
            JournalRead::TxChunk {
                commit_lsn, chunk, ..
            } => {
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
    assert!(
        staged_lsn.is_none(),
        "chunked tx must deliver committing tail"
    );
    Ok(out)
}

#[test]
fn byte_budget_mid_segment_never_skips_across_segments() {
    let tmp = TempDir::new("budget-continuity");
    let (mut writer, _) = SegmentedJournalWriter::open(tmp.path().to_path_buf(), 64).unwrap();

    writer
        .append_batch(&[], &[tx_rec(100, "a"), tx_rec(110, "b"), tx_rec(120, "c")])
        .unwrap();
    writer
        .append_batch(&[], &[tx_rec(200, "d"), tx_rec(210, "e")])
        .unwrap();
    writer.append_batch(&[], &[tx_rec(300, "f")]).unwrap();
    assert!(list_dpj_files(tmp.path()).unwrap().len() >= 3);

    let mut reader = SegmentedJournalReader::with_byte_budget(tmp.path().to_path_buf(), 1);
    let mut cursor = Lsn::ZERO;
    let mut got_lsns = Vec::new();
    while let JournalRead::Batch { txs, .. } = reader.read_after(cursor, 64).unwrap() {
        assert_eq!(txs.len(), 1);
        cursor = txs[0].commit_lsn;
        got_lsns.push(cursor.0);
    }
    assert_eq!(got_lsns, vec![100, 110, 120, 200, 210, 300]);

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
    assert_eq!(list_dpj_files(tmp2.path()).unwrap().len(), 2);

    let mut r2 = SegmentedJournalReader::new(tmp2.path().to_path_buf());
    let mut c2 = Lsn::ZERO;
    let got2 = drain_all_committed(&mut r2, &mut c2, 64).unwrap();
    assert_eq!(
        got2.iter().map(|(l, _)| l.0).collect::<Vec<_>>(),
        vec![10, 20, 30]
    );
    assert_eq!(got2[1].1, vec![b"I:20:c1".to_vec(), b"I:20:c2".to_vec()]);
}

#[test]
fn concurrent_staging_rotation_and_gc_never_promotes_uncommitted_lsn() {
    let tmp = TempDir::new("staging-gc-isolation");
    let (mut writer, _) = SegmentedJournalWriter::open(tmp.path().to_path_buf(), 64).unwrap();
    let admin = SegmentedJournalAdmin::new(tmp.path().to_path_buf());

    // Seg 1: 100..=120 (will become sealed when Seg 2 commits).
    writer
        .append_batch(&[], &[tx_rec(100, "s1a"), tx_rec(120, "s1b")])
        .unwrap();
    // Seg 2: 200..=220 (active tail, !sealed).
    writer
        .append_batch(&[], &[tx_rec(200, "s2a"), tx_rec(220, "s2b")])
        .unwrap();

    // Rotate into uncommitted staging Seg 3 for a large tx at begin_lsn = 900.
    writer
        .append_tx_chunk(
            Lsn(900),
            &[],
            &JournalTxChunk {
                rel_ids: vec![10],
                payloads: vec![b"UNCOMMITTED_CHUNK_900".to_vec()],
            },
        )
        .unwrap();
    let staging_seg3 = segment_path(tmp.path(), 3);
    assert!(staging_seg3.exists(), "staging seg_3 should exist on disk");

    // Concurrent GC with aggressive min_retained_lsn=999 & max_bytes=1:
    // MUST trim sealed Seg 1 (setting retained_after_lsn = 120), MUST keep active Seg 2,
    // and MUST NOT see or promote uncommitted Seg 3 (begin_lsn = 900)!
    let gc_rep = admin.gc_segments(Some(Lsn(999)), 1).unwrap();
    assert_eq!(gc_rep.removed_segments, 1);
    assert_eq!(read_retained_after_lsn(tmp.path()), Some(Lsn(120)));

    // Simulate hard crash before tx 900 commits (plus orphan staging header seg_4).
    drop(writer);
    let orphan_seg4 = segment_path(tmp.path(), 4);
    fs::write(
        &orphan_seg4,
        SegmentHeader {
            epoch: 1,
            seq: 4,
            prev_seq: 3,
            relations: Vec::new(),
        }
        .encode(),
    )
    .unwrap();

    // Restart after clean GC + crashed uncommitted staging segment:
    // Zero false corruption, durable flushed_lsn remains 220 (never 900!), and staging files are swept!
    let (mut recovered, rep) =
        SegmentedJournalWriter::open(tmp.path().to_path_buf(), 64).unwrap();
    assert_eq!(rep.corrupt_reason, None);
    assert_eq!(rep.flushed_lsn, Lsn(220));
    assert_eq!(recovered.flushed_lsn(), Lsn(220));
    assert!(!staging_seg3.exists());
    assert!(!orphan_seg4.exists());
    assert!(!recovered.reconcile_acked_lsn(Lsn(220)).unwrap());

    // Re-streamed tx at LSN 300 (< 900!) commits cleanly on top of GC'd manifest.
    recovered
        .append_batch(&[], &[tx_rec(300, "replayed")])
        .unwrap();
    assert_eq!(read_retained_after_lsn(tmp.path()), Some(Lsn(120)));

    let mut reader = SegmentedJournalReader::new(tmp.path().to_path_buf());
    assert_eq!(
        reader.read_after(Lsn(100), 16).unwrap(),
        JournalRead::Trimmed {
            earliest_lsn: Lsn(120)
        }
    );
    let mut cursor = Lsn(120);
    let got = drain_all_committed(&mut reader, &mut cursor, 16).unwrap();
    assert_eq!(
        got.iter().map(|(l, _)| l.0).collect::<Vec<_>>(),
        vec![200, 220, 300]
    );
}

#[test]
fn missing_intermediate_segment_detected_by_reader_and_ack_reconciliation() {
    let tmp = TempDir::new("missing-mid-seg");
    let (mut writer, _) = SegmentedJournalWriter::open(tmp.path().to_path_buf(), 64).unwrap();
    writer.append_batch(&[], &[tx_rec(100, "s1")]).unwrap();
    writer.append_batch(&[], &[tx_rec(200, "s2")]).unwrap();
    writer.append_batch(&[], &[tx_rec(300, "s3")]).unwrap();
    drop(writer);

    // Delete intermediate segment seq=2 on disk while seg_1 and seg_3 remain.
    fs::remove_file(segment_path(tmp.path(), 2)).unwrap();

    // 1. Reader at LSN 100 MUST detect missing seq=2 as Corrupt (never skip to 300!).
    let mut reader = SegmentedJournalReader::new(tmp.path().to_path_buf());
    assert!(matches!(
        reader.read_after(Lsn(100), 16).unwrap(),
        JournalRead::Corrupt { .. }
    ));

    // 2. Writer open + reconcile_acked_lsn(300) MUST fail continuity proof and reset epoch to 300.
    let (mut reopened, rep) =
        SegmentedJournalWriter::open(tmp.path().to_path_buf(), 64).unwrap();
    assert!(rep.corrupt_reason.is_some());
    assert_eq!(reopened.proven_safe_lsn(), Lsn::ZERO);
    assert!(reopened.reconcile_acked_lsn(Lsn(300)).unwrap());
    assert_eq!(read_retained_after_lsn(tmp.path()), Some(Lsn(300)));

    let mut lag_reader = SegmentedJournalReader::new(tmp.path().to_path_buf());
    assert_eq!(
        lag_reader.read_after(Lsn(100), 16).unwrap(),
        JournalRead::Trimmed {
            earliest_lsn: Lsn(300)
        }
    );
}

#[test]
fn missing_or_truncated_manifest_never_bypasses_cold_resync() {
    let tmp = TempDir::new("manifest-tamper");
    let (mut writer, _) = SegmentedJournalWriter::open(tmp.path().to_path_buf(), 64).unwrap();
    writer.append_batch(&[], &[tx_rec(100, "s1")]).unwrap();
    writer.append_batch(&[], &[tx_rec(200, "s2")]).unwrap();
    drop(writer);

    let admin = SegmentedJournalAdmin::new(tmp.path().to_path_buf());
    admin.gc_segments(Some(Lsn(150)), u64::MAX).unwrap();
    assert_eq!(read_retained_after_lsn(tmp.path()), Some(Lsn(100)));

    let manifest_path = tmp.path().join("journal_manifest");

    // 1. Truncate journal_manifest to 5 bytes -> Reader returns Corrupt, GC refuses with Err.
    let saved = fs::read(&manifest_path).unwrap();
    fs::write(&manifest_path, &saved[..5]).unwrap();
    let mut r_trunc = SegmentedJournalReader::new(tmp.path().to_path_buf());
    assert!(matches!(
        r_trunc.read_after(Lsn(50), 16).unwrap(),
        JournalRead::Corrupt { .. }
    ));
    assert!(admin.gc_segments(Some(Lsn(150)), u64::MAX).is_err());

    // 2. Delete journal_manifest completely -> Reader STILL returns Corrupt (never defaults to LSN 0!).
    fs::remove_file(&manifest_path).unwrap();
    let mut r_missing = SegmentedJournalReader::new(tmp.path().to_path_buf());
    assert!(matches!(
        r_missing.read_after(Lsn(50), 16).unwrap(),
        JournalRead::Corrupt { .. }
    ));
    assert!(admin.gc_segments(Some(Lsn(150)), u64::MAX).is_err());

    // 3. Reopening writer detects missing manifest in non-empty dir and forces resync to slot ACK.
    let (mut w_rec, rep) = SegmentedJournalWriter::open(tmp.path().to_path_buf(), 64).unwrap();
    assert!(rep.corrupt_reason.is_some());
    assert!(w_rec.reconcile_acked_lsn(Lsn(200)).unwrap());
    assert_eq!(
        r_missing.read_after(Lsn(50), 16).unwrap(),
        JournalRead::Trimmed {
            earliest_lsn: Lsn(200)
        }
    );
}

#[test]
fn corrupt_acked_frame_forces_trim_resync_while_idle_ack_and_unacked_tail_preserve_warm_resume() {
    let tmp = TempDir::new("ack-fence");
    let (mut writer, _) = SegmentedJournalWriter::open(tmp.path().to_path_buf(), 4096).unwrap();
    writer
        .append_batch(
            &[],
            &[tx_rec(100, "t1"), tx_rec(200, "t2"), tx_rec(300, "t3")],
        )
        .unwrap();
    writer.record_idle_ack(Lsn(450)).unwrap();
    drop(writer);

    // 1. Append un-ACKed torn garbage past committed_bytes; slot confirmed_flush_lsn is 450.
    let seg_path = segment_path(tmp.path(), 1);
    let clean_len = fs::metadata(&seg_path).unwrap().len();
    {
        let mut f = OpenOptions::new().append(true).open(&seg_path).unwrap();
        f.write_all(b"BAD!TORN_UNACKED_TAIL").unwrap();
    }
    let (mut w_ok, rep_ok) = SegmentedJournalWriter::open(tmp.path().to_path_buf(), 4096).unwrap();
    assert!(rep_ok.truncated_tail.is_some());
    assert_eq!(w_ok.flushed_lsn(), Lsn(300));
    assert_eq!(w_ok.proven_safe_lsn(), Lsn(450));
    assert!(!w_ok.reconcile_acked_lsn(Lsn(450)).unwrap());
    assert_eq!(read_retained_after_lsn(tmp.path()), Some(Lsn::ZERO));
    assert_eq!(fs::metadata(&seg_path).unwrap().len(), clean_len);
    drop(w_ok);

    // 2. Corrupt a byte inside the ALREADY-ACKed frame at LSN 300.
    {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&seg_path)
            .unwrap();
        f.seek(SeekFrom::End(-4)).unwrap();
        f.write_all(b"XXXX").unwrap();
    }

    let mut live_reader = SegmentedJournalReader::new(tmp.path().to_path_buf());
    assert!(matches!(
        live_reader.read_after(Lsn(200), 10).unwrap(),
        JournalRead::Corrupt { .. }
    ));

    let (mut w_bad, rep_bad) =
        SegmentedJournalWriter::open(tmp.path().to_path_buf(), 4096).unwrap();
    assert!(rep_bad.corrupt_reason.is_some());
    assert!(w_bad.reconcile_acked_lsn(Lsn(450)).unwrap());
    assert_eq!(read_retained_after_lsn(tmp.path()), Some(Lsn(450)));

    let mut lag_reader = SegmentedJournalReader::new(tmp.path().to_path_buf());
    assert_eq!(
        lag_reader.read_after(Lsn(200), 10).unwrap(),
        JournalRead::Trimmed {
            earliest_lsn: Lsn(450)
        }
    );
    let mut warm_reader = SegmentedJournalReader::new(tmp.path().to_path_buf());
    assert_eq!(
        warm_reader.read_after(Lsn(450), 10).unwrap(),
        JournalRead::Empty
    );
}

#[test]
fn randomized_segmented_journal_state_machine_invariants() {
    let mut seed = 0xD06F_ADD1_E202_7016u64;
    let mut next_u64 = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };

    let tmp = TempDir::new("model-check");
    let (mut writer, _) = SegmentedJournalWriter::open(tmp.path().to_path_buf(), 180).unwrap();
    let admin = SegmentedJournalAdmin::new(tmp.path().to_path_buf());
    let mut fast_reader = SegmentedJournalReader::with_byte_budget(tmp.path().to_path_buf(), 90);
    let mut slow_reader = SegmentedJournalReader::with_byte_budget(tmp.path().to_path_buf(), 260);

    let mut oracle: Vec<(Lsn, Vec<Vec<u8>>)> = Vec::new();
    let mut fast_idx = 0usize;
    let mut slow_idx = 0usize;
    let mut fast_cursor = Lsn::ZERO;
    let mut slow_cursor = Lsn::ZERO;
    let mut next_lsn = 100u64;
    let mut slot_acked = Lsn::ZERO;

    for step in 0..180 {
        match next_u64() % 7 {
            0 | 1 => {
                let cnt = ((next_u64() % 3) + 1) as usize;
                let mut batch = Vec::with_capacity(cnt);
                for k in 0..cnt {
                    next_lsn += 10;
                    let rec = tx_rec(next_lsn, &format!("s{step}_{k}"));
                    oracle.push((rec.commit_lsn, rec.payloads.clone()));
                    batch.push(rec);
                }
                slot_acked = writer.append_batch(&[], &batch).unwrap();
            }
            2 => {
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
                if fast_idx == oracle.len() {
                    assert_eq!(
                        fast_reader.read_after(fast_cursor, 4).unwrap(),
                        JournalRead::Empty
                    );
                }
                // Interleave concurrent GC while uncommitted chunks are staged!
                let min_ret = fast_cursor.min(slow_cursor);
                admin.gc_segments(Some(min_ret), u64::MAX).unwrap();

                next_lsn += 20;
                let tail_p = format!("C:{step}:tail").into_bytes();
                expected_payloads.push(tail_p.clone());
                let tail = JournalTxRecord {
                    commit_lsn: Lsn(next_lsn),
                    rel_ids: vec![10],
                    payloads: vec![tail_p],
                };
                slot_acked = writer.append_batch(&[], &[tail]).unwrap();
                oracle.push((Lsn(next_lsn), expected_payloads));
            }
            3 => {
                writer
                    .append_tx_chunk(
                        Lsn(next_lsn + 5),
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
                next_lsn += 7;
                writer.record_idle_ack(Lsn(next_lsn)).unwrap();
                slot_acked = Lsn(next_lsn);
            }
            5 => {
                let min_ret = fast_cursor.min(slow_cursor);
                admin.gc_segments(Some(min_ret), u64::MAX).unwrap();
            }
            _ => {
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
                if let Ok(mut segs) = list_dpj_files(tmp.path())
                    && let Some((_, last_path, _)) = segs.pop()
                    && next_u64() % 2 == 0
                {
                    let mut f = OpenOptions::new().append(true).open(&last_path).unwrap();
                    f.write_all(b"DPJF\x99").unwrap();
                }
                let (mut reopened, rep) =
                    SegmentedJournalWriter::open(tmp.path().to_path_buf(), 180).unwrap();
                assert_eq!(rep.corrupt_reason, None);
                assert!(!reopened.reconcile_acked_lsn(slot_acked).unwrap());
                writer = reopened;
            }
        }

        let fast_max = ((next_u64() % 3) + 1) as usize;
        for (lsn, payloads) in drain_all_committed(&mut fast_reader, &mut fast_cursor, fast_max).unwrap() {
            assert_eq!((lsn, payloads), oracle[fast_idx]);
            fast_idx += 1;
        }
        if step % 4 == 0 {
            let slow_max = ((next_u64() % 5) + 1) as usize;
            for (lsn, payloads) in drain_all_committed(&mut slow_reader, &mut slow_cursor, slow_max).unwrap() {
                assert_eq!((lsn, payloads), oracle[slow_idx]);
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
