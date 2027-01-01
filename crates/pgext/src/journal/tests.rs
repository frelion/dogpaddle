#[pgrx::pg_schema]
mod tests {
    use std::fs;
    use std::path::PathBuf;

    use dogpaddle_core::ports::{JournalAdmin, JournalRead, JournalReader, JournalWriter};
    use dogpaddle_core::types::Lsn;
    use dogpaddle_core::wire::{JournalTxChunk, JournalTxRecord};
    use pgrx::prelude::*;

    use crate::kernel::shmem;

    use super::super::*;

fn seg(first: u64, size: u64) -> SegmentFile {
    SegmentFile {
        first_lsn: Lsn(first),
        path: PathBuf::from(format!("seg_{first:016x}.dpj")),
        size,
    }
}

fn fresh_test_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("dp-journal-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir); // best-effort clean before test
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[pg_test]
fn gc_plan_retention_advances_trimmed_lsn_honestly() {
    let plan = plan_gc(vec![seg(10, 5), seg(20, 5), seg(30, 5)], Some(Lsn(25)), u64::MAX);
    assert_eq!(plan.doomed.len(), 1);
    assert_eq!(plan.new_trimmed_lsn, Some(Lsn(20)));
    assert_eq!(plan.earliest_lsn, Some(Lsn(20)));

    let dir = fresh_test_dir("gc-pass1-trim");
    shmem::reset_journal_flushed_lsn();
    for first in [10u64, 20, 30] {
        fs::write(segment_path(&dir, Lsn(first)), vec![0u8; 8]).unwrap();
    }
    let report = FsJournalAdmin::new(dir.clone())
        .gc_segments(Some(Lsn(25)), u64::MAX)
        .unwrap();
    assert_eq!(report.removed_segments, 1);
    assert_eq!(read_trimmed_lsn(&dir), Lsn(20));

    let mut reader = FsJournalReader::new(dir.clone());
    assert_eq!(
        reader.read_after(Lsn(15), 10).unwrap(),
        JournalRead::Trimmed {
            earliest_lsn: Lsn(20)
        }
    );
    assert!(!matches!(
        reader.read_after(Lsn(20), 0).unwrap(),
        JournalRead::Trimmed { .. }
    ));
    fs::remove_dir_all(&dir).unwrap();
}

#[pg_test]
fn gc_plan_fifo_cap_always_keeps_newest_and_reports_trim() {
    let plan = plan_gc(vec![seg(10, 5), seg(20, 5), seg(30, 5)], None, 1);
    assert_eq!(plan.doomed.len(), 2);
    assert_eq!(plan.new_trimmed_lsn, Some(Lsn(30)));
    assert_eq!(plan.earliest_lsn, Some(Lsn(30)));
}

#[pg_test]
fn gc_trimmed_lsn_is_durable_before_segments_are_deleted() {
    let dir = fresh_test_dir("gc-order");
    for first in [10u64, 20, 30] {
        fs::write(segment_path(&dir, Lsn(first)), vec![0u8; 8]).unwrap();
    }
    let report = FsJournalAdmin::new(dir.clone()).gc_segments(None, 1).unwrap();
    assert_eq!(report.removed_segments, 2);
    assert_eq!(read_trimmed_lsn(&dir), Lsn(30));
    assert_eq!(list_segments(&dir).unwrap().len(), 1);
    fs::remove_dir_all(&dir).unwrap();
}

#[pg_test]
fn chunked_tx_is_invisible_until_commit_and_merges_cleanly() {
    let dir = fresh_test_dir("chunk-merge");
    shmem::reset_journal_flushed_lsn();
    let mut writer = FsJournalWriter::open(dir.clone(), 4096).unwrap();
    let mut reader = FsJournalReader::new(dir.clone());

    let chunk1 = JournalTxChunk {
        rel_ids: vec![20],
        payloads: vec![b"I_1".to_vec()],
    };
    let chunk2 = JournalTxChunk {
        rel_ids: vec![10],
        payloads: vec![b"I_2".to_vec()],
    };
    writer.append_tx_chunk(Lsn(100), &[], &chunk1).unwrap();
    writer.append_tx_chunk(Lsn(100), &[], &chunk2).unwrap();
    assert_eq!(writer.flushed_lsn(), Lsn(0));
    assert_eq!(reader.read_after(Lsn(0), 10).unwrap(), JournalRead::Empty);

    let tail = JournalTxRecord {
        commit_lsn: Lsn(150),
        rel_ids: vec![20, 30],
        payloads: vec![b"I_3".to_vec()],
    };
    let flushed = writer.append_batch(&[], &[tail]).unwrap();
    assert_eq!(flushed, Lsn(150));

    let JournalRead::TxChunk {
        commit_lsn: c1_lsn,
        chunk: got1,
        ..
    } = reader.read_after(Lsn(0), 10).unwrap()
    else {
        panic!("expected first streamed TxChunk");
    };
    assert_eq!(c1_lsn, Lsn(150));
    assert_eq!(got1, chunk1);

    let JournalRead::TxChunk {
        commit_lsn: c2_lsn,
        chunk: got2,
        ..
    } = reader.read_after(Lsn(0), 10).unwrap()
    else {
        panic!("expected second streamed TxChunk");
    };
    assert_eq!(c2_lsn, Lsn(150));
    assert_eq!(got2, chunk2);

    let JournalRead::Batch { txs, .. } = reader.read_after(Lsn(0), 10).unwrap() else {
        panic!("expected committing tail batch");
    };
    assert_eq!(txs.len(), 1);
    assert_eq!(txs[0].commit_lsn, Lsn(150));
    assert_eq!(txs[0].rel_ids, vec![20, 30]);
    assert_eq!(txs[0].payloads, vec![b"I_3".to_vec()]);

    // Orphan chunks must be truncated on reopen after a simulated crash.
    writer.append_tx_chunk(Lsn(200), &[], &chunk1).unwrap();
    drop(writer);
    let recovered = FsJournalWriter::open(dir.clone(), 4096).unwrap();
    assert_eq!(recovered.flushed_lsn(), Lsn(150));
    assert_eq!(reader.read_after(Lsn(150), 10).unwrap(), JournalRead::Empty);
    fs::remove_dir_all(&dir).unwrap();
}
}
