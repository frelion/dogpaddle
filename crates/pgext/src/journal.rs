//! Thin PostgreSQL shared-memory and BGW latch adapter around [`dogpaddle_core::journal`].

use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use dogpaddle_core::journal::{
    SegmentedJournalAdmin, SegmentedJournalReader, SegmentedJournalWriter,
};
use dogpaddle_core::ports::{
    DurableFs, JournalAdmin, JournalGcReport, JournalRead, JournalReader, JournalReaderFactory,
    JournalWriter, OpenMode,
};
use dogpaddle_core::types::Lsn;
use dogpaddle_core::wire::{JournalTxChunk, JournalTxRecord};
use pgrx::bgworkers::BackgroundWorker;

use crate::kernel::shmem;

/// OS filesystem adapter implementing the journal's [`DurableFs`] port.
#[derive(Debug, Clone, Copy, Default)]
pub struct OsFs;

impl DurableFs for OsFs {
    type File = File;
    type Lock = File;

    fn create_dir_all(&self, dir: &Path) -> io::Result<()> {
        fs::create_dir_all(dir)
    }

    fn lock_exclusive(&self, path: &Path) -> io::Result<File> {
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)?;
        file.lock()?;
        Ok(file)
    }

    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<File> {
        let mut opts = OpenOptions::new();
        opts.read(true);
        match mode {
            OpenMode::Read => {}
            OpenMode::ReadWrite => {
                opts.write(true);
            }
            OpenMode::CreateTruncate => {
                opts.write(true).create(true).truncate(true);
            }
        }
        opts.open(path)
    }

    fn file_len(&self, file: &mut File) -> io::Result<u64> {
        Ok(file.metadata()?.len())
    }

    fn set_len(&self, file: &mut File, len: u64) -> io::Result<()> {
        file.set_len(len)
    }

    fn sync_file(&self, file: &mut File) -> io::Result<()> {
        file.sync_all()
    }

    fn read_all(&self, path: &Path) -> io::Result<Vec<u8>> {
        fs::read(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        fs::rename(from, to)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        fs::remove_file(path)
    }

    fn remove_dir_all(&self, dir: &Path) -> io::Result<()> {
        fs::remove_dir_all(dir)
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        File::open(dir)?.sync_all()
    }

    fn list_dir(&self, dir: &Path) -> io::Result<Vec<(String, u64)>> {
        let mut out = Vec::new();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let meta = entry.metadata()?;
            if meta.is_file() {
                out.push((entry.file_name().to_string_lossy().into_owned(), meta.len()));
            }
        }
        Ok(out)
    }

    fn exists(&self, path: &Path) -> bool {
        path.exists()
    }
}

/// Total on-disk bytes of the journal segments and manifest under `dir`.
pub fn journal_dir_bytes(dir: &Path) -> u64 {
    dogpaddle_core::journal::journal_dir_bytes(&OsFs, dir)
}

/// PG-aware journal writer publishing durable `flushed_lsn` updates into shared memory.
pub struct FsJournalWriter {
    inner: SegmentedJournalWriter<OsFs>,
}

impl FsJournalWriter {
    pub fn open(dir: PathBuf, segment_bytes: u64) -> Result<Self, String> {
        let (inner, report) = SegmentedJournalWriter::open(OsFs, dir, segment_bytes)?;
        if let Some((path, old_len, new_len)) = report.truncated_tail {
            pgrx::log!(
                "dogpaddle[journal]: truncating uncommitted/torn tail of '{}' from {old_len} to {new_len} bytes",
                path.display()
            );
        }
        if let Some(reason) = &report.corrupt_reason {
            pgrx::warning!("dogpaddle[journal]: detected journal corruption during open: {reason}");
            shmem::reset_journal_flushed_lsn();
        } else {
            shmem::set_journal_flushed_lsn(inner.flushed_lsn().0);
        }
        Ok(Self { inner })
    }

    pub fn set_segment_bytes(&mut self, bytes: u64) {
        self.inner.set_segment_bytes(bytes);
    }
}

impl JournalWriter for FsJournalWriter {
    fn flushed_lsn(&self) -> Lsn {
        self.inner.flushed_lsn()
    }

    fn append_batch(
        &mut self,
        active_relations: &[Vec<u8>],
        txs: &[JournalTxRecord],
    ) -> Result<Lsn, String> {
        let lsn = self.inner.append_batch(active_relations, txs)?;
        shmem::set_journal_flushed_lsn(lsn.0);
        Ok(lsn)
    }

    fn append_tx_chunk(
        &mut self,
        begin_lsn: Lsn,
        active_relations: &[Vec<u8>],
        chunk: &JournalTxChunk,
    ) -> Result<(), String> {
        self.inner.append_tx_chunk(begin_lsn, active_relations, chunk)
    }

    fn abort_tx_chunks(&mut self) -> Result<(), String> {
        self.inner.abort_tx_chunks()
    }

    fn record_idle_ack(&mut self, safe_lsn: Lsn) -> Result<(), String> {
        self.inner.record_idle_ack(safe_lsn)
    }

    fn reconcile_acked_lsn(&mut self, acked_lsn: Lsn) -> Result<bool, String> {
        let reset = self.inner.reconcile_acked_lsn(acked_lsn)?;
        shmem::set_journal_flushed_lsn(self.inner.flushed_lsn().0);
        Ok(reset)
    }

    fn reset_to_origin(&mut self, origin_lsn: Lsn) -> Result<(), String> {
        self.inner.reset_to_origin(origin_lsn)?;
        shmem::set_journal_flushed_lsn(self.inner.flushed_lsn().0);
        Ok(())
    }
}

/// PG-aware journal reader delegating reads to [`SegmentedJournalReader`] and sleeps to BGW latches.
pub struct FsJournalReader {
    inner: SegmentedJournalReader<OsFs>,
}

impl FsJournalReader {
    pub fn new(dir: PathBuf) -> Self {
        Self {
            inner: SegmentedJournalReader::new(OsFs, dir),
        }
    }
}

fn wait_for_journal_or_shutdown(known_lsn: Lsn, timeout_ms: i64) -> bool {
    if shmem::journal_flushed_lsn() > known_lsn.0 {
        return !BackgroundWorker::sigterm_received();
    }
    let ms = timeout_ms.clamp(10, 500) as u64;
    BackgroundWorker::wait_latch(Some(Duration::from_millis(ms)))
}

impl JournalReader for FsJournalReader {
    fn read_after(&mut self, after_lsn: Lsn, max_txs: usize) -> Result<JournalRead, String> {
        self.inner.read_after_disk(after_lsn, max_txs)
    }

    fn wait_for_data_or_shutdown(&self, known_lsn: Lsn, timeout_ms: i64) -> bool {
        wait_for_journal_or_shutdown(known_lsn, timeout_ms)
    }
}

/// Factory opening independent [`FsJournalReader`] cursors inside a Pool Worker.
#[derive(Debug, Clone)]
pub struct FsJournalReaderFactory {
    dir: PathBuf,
}

impl FsJournalReaderFactory {
    pub fn new(dir: PathBuf) -> Self {
        Self { dir }
    }
}

impl JournalReaderFactory for FsJournalReaderFactory {
    type Reader = FsJournalReader;

    fn open_reader(&self) -> Self::Reader {
        FsJournalReader::new(self.dir.clone())
    }

    fn wait_for_data_or_shutdown(&self, min_known_lsn: Lsn, timeout_ms: i64) -> bool {
        wait_for_journal_or_shutdown(min_known_lsn, timeout_ms)
    }
}

/// PG-aware journal GC adapter resetting shared-memory watermark when all segments are removed.
#[derive(Debug, Clone)]
pub struct FsJournalAdmin {
    inner: SegmentedJournalAdmin<OsFs>,
}

impl FsJournalAdmin {
    pub fn new(dir: PathBuf) -> Self {
        Self {
            inner: SegmentedJournalAdmin::new(OsFs, dir),
        }
    }
}

impl JournalAdmin for FsJournalAdmin {
    fn gc_segments(
        &self,
        min_retained_lsn: Option<Lsn>,
        max_journal_bytes: u64,
    ) -> Result<JournalGcReport, String> {
        self.inner.gc_segments(min_retained_lsn, max_journal_bytes)
    }

    fn remove_all(&self) -> Result<(), String> {
        shmem::reset_journal_flushed_lsn();
        self.inner.remove_all()
    }
}

#[cfg(any(test, feature = "pg_test"))]
#[pgrx::pg_schema]
mod tests {
    use super::*;
    use pgrx::prelude::*;

    #[pg_test]
    fn fs_journal_publishes_flushed_lsn_to_shmem_and_resets_on_remove_all() {
        let dir = std::env::temp_dir().join(format!("dp_pg_journal_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir); // best-effort test dir cleanup
        let mut writer = FsJournalWriter::open(dir.clone(), 4096).expect("open writer");
        let tx = JournalTxRecord {
            commit_lsn: Lsn(500),
            rel_ids: vec![1],
            payloads: vec![b"I\x00\x00\x00\x01N\x00\x00".to_vec()],
        };
        writer
            .append_batch(&[b"R\x00\x00\x00\x01".to_vec()], &[tx])
            .expect("append");
        assert!(shmem::journal_flushed_lsn() >= 500);

        let mut reader = FsJournalReader::new(dir.clone());
        assert_eq!(
            reader.read_after(Lsn(500), 8).expect("fast empty"),
            JournalRead::Empty
        );
        match reader.read_after(Lsn(100), 8).expect("read batch") {
            JournalRead::Batch { txs, .. } => assert_eq!(txs.len(), 1),
            other => panic!("expected batch, got {other:?}"),
        }

        let admin = FsJournalAdmin::new(dir.clone());
        admin.remove_all().expect("remove_all");
        assert_eq!(shmem::journal_flushed_lsn(), 0);
        let _ = std::fs::remove_dir_all(&dir); // best-effort test dir cleanup
    }
}
