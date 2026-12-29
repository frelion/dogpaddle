//! Append-only disk journal writer owned by the single Decoder BGW.

use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use dogpaddle_core::ports::JournalWriter;
use dogpaddle_core::types::Lsn;
use dogpaddle_core::wire::{JournalFrame, JournalTxChunk, JournalTxRecord, SegmentHeader};

use crate::kernel::shmem;

use super::{
    list_segments, read_next_frame, read_segment_header, read_trimmed_lsn, segment_path,
    write_trimmed_lsn,
};

/// Append-only disk journal writer owned by the single Decoder BGW.
pub struct FsJournalWriter {
    dir: PathBuf,
    segment_bytes: u64,
    flushed_lsn: Lsn,
    current_file: Option<File>,
    current_size: u64,
    committed_size: u64,
    in_streamed_tx: bool,
}

impl FsJournalWriter {
    fn recover_tail_segment(
        path: &Path,
        flushed_lsn: &mut Lsn,
    ) -> Result<Option<(File, u64)>, String> {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .map_err(|e| format!("failed to reopen '{}': {e}", path.display()))?;
        let file_len = f
            .metadata()
            .map_err(|e| format!("failed to stat '{}': {e}", path.display()))?
            .len();

        let mut scratch = Vec::new();
        let Some((hdr, mut pos)) = read_segment_header(&mut f, &mut scratch)? else {
            // Unreadable/empty tail header from crash during rotation: remove it.
            let _ = fs::remove_file(path); // best-effort cleanup of corrupt empty tail
            return Ok(None);
        };
        *flushed_lsn = (*flushed_lsn).max(hdr.first_lsn);

        let mut last_committed_pos = pos;
        while let Some((frame, consumed)) = read_next_frame(&mut f, &mut scratch)? {
            pos += consumed;
            if let JournalFrame::Commit(rec) = frame {
                *flushed_lsn = (*flushed_lsn).max(rec.commit_lsn);
                last_committed_pos = pos;
            }
        }

        if last_committed_pos < file_len {
            pgrx::log!(
                "dogpaddle[journal]: truncating uncommitted/torn tail of '{}' from {file_len} to {last_committed_pos} bytes",
                path.display()
            );
            f.set_len(last_committed_pos)
                .map_err(|e| format!("failed to truncate tail segment: {e}"))?;
            f.sync_all()
                .map_err(|e| format!("failed to fsync truncated segment: {e}"))?;
        }
        f.seek(SeekFrom::Start(last_committed_pos))
            .map_err(|e| format!("failed to seek tail segment: {e}"))?;
        Ok(Some((f, last_committed_pos)))
    }

    /// Open or create the journal directory and recover the tail segment by
    /// validating CRC32 frames and truncating any torn or uncommitted trailing chunks.
    pub fn open(dir: PathBuf, segment_bytes: u64) -> Result<Self, String> {
        fs::create_dir_all(&dir)
            .map_err(|e| format!("failed to create journal dir '{}': {e}", dir.display()))?;
        let segs = list_segments(&dir)?;
        let mut flushed_lsn = read_trimmed_lsn(&dir);
        let (current_file, current_size) = match segs.last() {
            Some(last) => match Self::recover_tail_segment(&last.path, &mut flushed_lsn)? {
                Some((f, sz)) => (Some(f), sz),
                None => (None, 0),
            },
            None => (None, 0),
        };

        shmem::set_journal_flushed_lsn(flushed_lsn.0);
        Ok(Self {
            dir,
            segment_bytes: segment_bytes.max(4096),
            flushed_lsn,
            current_file,
            current_size,
            committed_size: current_size,
            in_streamed_tx: false,
        })
    }

    pub fn set_segment_bytes(&mut self, bytes: u64) {
        self.segment_bytes = bytes.max(4096);
    }

    fn rotate_segment(&mut self, first_lsn: Lsn, active_relations: &[Vec<u8>]) -> Result<(), String> {
        let path = segment_path(&self.dir, first_lsn);
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|e| format!("failed to create segment '{}': {e}", path.display()))?;
        let hdr = SegmentHeader {
            first_lsn,
            relations: active_relations.to_vec(),
        };
        let encoded = hdr.encode();
        file.write_all(&encoded)
            .map_err(|e| format!("failed to write segment header: {e}"))?;
        self.current_size = encoded.len() as u64;
        self.committed_size = self.current_size;
        self.current_file = Some(file);
        Ok(())
    }
}

impl JournalWriter for FsJournalWriter {
    fn flushed_lsn(&self) -> Lsn {
        self.flushed_lsn
    }

    fn append_batch(
        &mut self,
        active_relations: &[Vec<u8>],
        txs: &[JournalTxRecord],
    ) -> Result<Lsn, String> {
        if txs.is_empty() {
            return Ok(self.flushed_lsn);
        }

        if !self.in_streamed_tx && (self.current_file.is_none() || self.current_size >= self.segment_bytes) {
            self.rotate_segment(txs[0].commit_lsn, active_relations)?;
        }

        let mut buf = Vec::new();
        for tx in txs {
            buf.extend_from_slice(&tx.encode());
        }

        let file = self.current_file.as_mut().expect("segment file must be open");
        file.write_all(&buf)
            .map_err(|e| format!("failed to append journal batch: {e}"))?;
        file.sync_data()
            .map_err(|e| format!("failed to fsync journal batch: {e}"))?;

        self.current_size += buf.len() as u64;
        self.committed_size = self.current_size;
        self.in_streamed_tx = false;
        self.flushed_lsn = txs.last().unwrap().commit_lsn;
        shmem::set_journal_flushed_lsn(self.flushed_lsn.0);
        Ok(self.flushed_lsn)
    }

    fn append_tx_chunk(
        &mut self,
        begin_lsn: Lsn,
        active_relations: &[Vec<u8>],
        chunk: &JournalTxChunk,
    ) -> Result<(), String> {
        if !self.in_streamed_tx && (self.current_file.is_none() || self.current_size >= self.segment_bytes) {
            let seg_lsn = begin_lsn.max(Lsn(self.flushed_lsn.0.saturating_add(1)));
            self.rotate_segment(seg_lsn, active_relations)?;
        }

        let encoded = chunk.encode();
        let file = self.current_file.as_mut().expect("segment file must be open");
        file.write_all(&encoded)
            .map_err(|e| format!("failed to append journal tx chunk: {e}"))?;
        self.current_size += encoded.len() as u64;
        self.in_streamed_tx = true;
        Ok(())
    }

    fn abort_tx_chunks(&mut self) -> Result<(), String> {
        if !self.in_streamed_tx {
            return Ok(());
        }
        if let Some(file) = self.current_file.as_mut() {
            file.set_len(self.committed_size)
                .map_err(|e| format!("failed to truncate aborted tx chunks: {e}"))?;
            file.seek(SeekFrom::Start(self.committed_size))
                .map_err(|e| format!("failed to seek after aborting tx chunks: {e}"))?;
        }
        self.current_size = self.committed_size;
        self.in_streamed_tx = false;
        Ok(())
    }

    fn reset_to_origin(&mut self, origin_lsn: Lsn) -> Result<(), String> {
        self.current_file = None;
        self.current_size = 0;
        self.committed_size = 0;
        self.in_streamed_tx = false;

        // Publish trimmed_lsn BEFORE deleting stale segments so lagging readers
        // never observe a silent gap after failover or manual slot recreation.
        write_trimmed_lsn(&self.dir, origin_lsn)?;
        super::remove_segment_files(&list_segments(&self.dir)?)?;
        self.flushed_lsn = self.flushed_lsn.max(origin_lsn);
        shmem::set_journal_flushed_lsn(self.flushed_lsn.0);
        Ok(())
    }
}
