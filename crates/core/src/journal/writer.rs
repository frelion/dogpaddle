//! Pure-Rust append-only segmented journal writer and crash recovery protocol.

use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::ports::JournalWriter;
use crate::types::Lsn;
use crate::wire::{JournalFrame, JournalTxChunk, JournalTxRecord, SegmentHeader};

use super::{
    FrameRead, HeaderRead, JournalWatermark, list_segments, read_next_frame, read_segment_header,
    read_trimmed_lsn, read_watermark, remove_segment_files, segment_path, write_trimmed_lsn,
    write_watermark,
};

/// Recovery diagnostics returned when opening a [`SegmentedJournalWriter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalOpenReport {
    pub flushed_lsn: Lsn,
    /// `(segment_path, old_len, truncated_to)` when uncommitted or torn tail bytes were trimmed.
    pub truncated_tail: Option<(PathBuf, u64, u64)>,
    /// Set if any closed non-tail segment failed framing/CRC/continuity validation.
    pub corrupt_reason: Option<String>,
}

/// Append-only disk journal writer owned by the single Decoder worker.
pub struct SegmentedJournalWriter {
    dir: PathBuf,
    segment_bytes: u64,
    flushed_lsn: Lsn,
    cached_safe_lsn: Lsn,
    corrupt_reason: Option<String>,
    current_path: Option<PathBuf>,
    current_file: Option<File>,
    header_size: u64,
    current_size: u64,
    committed_size: u64,
    in_streamed_tx: bool,
}

impl SegmentedJournalWriter {
    fn verify_closed_segment(
        path: &Path,
        flushed_lsn: &mut Lsn,
        scratch: &mut Vec<u8>,
    ) -> Result<Option<String>, String> {
        let mut f = File::open(path)
            .map_err(|e| format!("failed to open segment '{}': {e}", path.display()))?;
        let hdr = match read_segment_header(&mut f, scratch)? {
            HeaderRead::Header(hdr, _) => hdr,
            HeaderRead::CleanEof => {
                return Ok(Some(format!(
                    "closed segment '{}' has truncated header",
                    path.display()
                )));
            }
            HeaderRead::Corrupt(err) => {
                return Ok(Some(format!(
                    "closed segment '{}' header corrupt: {err}",
                    path.display()
                )));
            }
        };
        if hdr.first_lsn <= *flushed_lsn && *flushed_lsn > Lsn::ZERO {
            return Ok(Some(format!(
                "closed segment '{}' first_lsn {} does not advance past {}",
                path.display(),
                hdr.first_lsn,
                *flushed_lsn
            )));
        }
        let mut commits = 0usize;
        let mut pending_chunks = false;
        loop {
            match read_next_frame(&mut f, scratch)? {
                FrameRead::Frame(JournalFrame::Chunk(_), _) => pending_chunks = true,
                FrameRead::Frame(JournalFrame::Commit(rec), _) => {
                    if rec.commit_lsn <= *flushed_lsn {
                        return Ok(Some(format!(
                            "non-monotonic commit_lsn {} <= {} in '{}'",
                            rec.commit_lsn,
                            *flushed_lsn,
                            path.display()
                        )));
                    }
                    *flushed_lsn = rec.commit_lsn;
                    commits += 1;
                    pending_chunks = false;
                }
                FrameRead::CleanEof { partial_bytes: 0 } => break,
                FrameRead::CleanEof { partial_bytes } => {
                    return Ok(Some(format!(
                        "closed segment '{}' has {partial_bytes} truncated trailing bytes",
                        path.display()
                    )));
                }
                FrameRead::Corrupt(err) => {
                    return Ok(Some(format!(
                        "closed segment '{}' frame corrupt: {err}",
                        path.display()
                    )));
                }
            }
        }
        if commits == 0 || pending_chunks {
            return Ok(Some(format!(
                "closed segment '{}' missing complete commit (commits={commits}, pending_chunks={pending_chunks})",
                path.display()
            )));
        }
        Ok(None)
    }

    #[allow(clippy::type_complexity)]
    fn recover_tail_segment(
        path: &Path,
        flushed_lsn: &mut Lsn,
        scratch: &mut Vec<u8>,
    ) -> Result<(Option<(File, u64, u64)>, Option<(PathBuf, u64, u64)>), String> {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .map_err(|e| format!("failed to reopen '{}': {e}", path.display()))?;
        let file_len = f
            .metadata()
            .map_err(|e| format!("failed to stat '{}': {e}", path.display()))?
            .len();

        let hdr_end = match read_segment_header(&mut f, scratch)? {
            HeaderRead::Header(_, hdr_end) => hdr_end,
            HeaderRead::CleanEof => {
                drop(f);
                let _ = fs::remove_file(path); // best-effort removal of incomplete rotation header
                return Ok((None, None));
            }
            HeaderRead::Corrupt(_) => {
                drop(f);
                let _ = fs::remove_file(path); // best-effort removal of corrupt tail header
                let trunc = (file_len > 0).then(|| (path.to_path_buf(), file_len, 0));
                return Ok((None, trunc));
            }
        };

        let mut pos = hdr_end;
        let mut last_committed_pos = hdr_end;
        while let FrameRead::Frame(frame, consumed) = read_next_frame(&mut f, scratch)? {
            pos += consumed;
            if let JournalFrame::Commit(rec) = frame {
                if rec.commit_lsn <= *flushed_lsn {
                    break;
                }
                *flushed_lsn = rec.commit_lsn;
                last_committed_pos = pos;
            }
        }

        let truncated = if last_committed_pos < file_len {
            Some((path.to_path_buf(), file_len, last_committed_pos))
        } else {
            None
        };

        if last_committed_pos == hdr_end {
            // Segment holds zero committed transactions (crashed right after rotation or
            // during uncommitted chunks); delete it so its speculative `first_lsn` never lingers.
            drop(f);
            let _ = fs::remove_file(path); // best-effort removal of commit-less tail segment
            return Ok((None, truncated));
        }

        if last_committed_pos < file_len {
            f.set_len(last_committed_pos)
                .map_err(|e| format!("failed to truncate tail segment: {e}"))?;
            f.sync_all()
                .map_err(|e| format!("failed to fsync truncated segment: {e}"))?;
        }
        f.seek(SeekFrom::Start(last_committed_pos))
            .map_err(|e| format!("failed to seek tail segment: {e}"))?;
        Ok((Some((f, hdr_end, last_committed_pos)), truncated))
    }

    /// Open or create the journal directory, verifying all closed segments and
    /// recovering the tail segment to its last verified `Commit` frame.
    pub fn open(dir: PathBuf, segment_bytes: u64) -> Result<(Self, JournalOpenReport), String> {
        fs::create_dir_all(&dir)
            .map_err(|e| format!("failed to create journal dir '{}': {e}", dir.display()))?;
        let segs = list_segments(&dir)?;
        let mut flushed_lsn = read_trimmed_lsn(&dir);
        let mut corrupt_reason = None;
        let mut truncated_tail = None;
        let mut scratch = Vec::new();

        if segs.len() > 1 {
            for seg in &segs[..segs.len() - 1] {
                if let Some(reason) =
                    Self::verify_closed_segment(&seg.path, &mut flushed_lsn, &mut scratch)?
                {
                    corrupt_reason = Some(reason);
                    break;
                }
            }
        }

        let (current_path, current_file, header_size, current_size) =
            match (corrupt_reason.is_none(), segs.last()) {
                (true, Some(last)) => {
                    let (opened, trunc) =
                        Self::recover_tail_segment(&last.path, &mut flushed_lsn, &mut scratch)?;
                    truncated_tail = trunc;
                    match opened {
                        Some((f, hdr_sz, sz)) => (Some(last.path.clone()), Some(f), hdr_sz, sz),
                        None => (None, None, 0, 0),
                    }
                }
                _ => (None, None, 0, 0),
            };

        let cached_safe_lsn = read_watermark(&dir)
            .filter(|wm| wm.commit_lsn == flushed_lsn && wm.safe_lsn > flushed_lsn)
            .map_or(flushed_lsn, |wm| wm.safe_lsn);

        let report = JournalOpenReport {
            flushed_lsn,
            truncated_tail,
            corrupt_reason: corrupt_reason.clone(),
        };
        Ok((
            Self {
                dir,
                segment_bytes: segment_bytes.max(64),
                flushed_lsn,
                cached_safe_lsn,
                corrupt_reason,
                current_path,
                current_file,
                header_size,
                current_size,
                committed_size: current_size,
                in_streamed_tx: false,
            },
            report,
        ))
    }

    pub fn set_segment_bytes(&mut self, bytes: u64) {
        self.segment_bytes = bytes.max(64);
    }

    /// Highest WAL LSN proven to be losslessly covered by the local journal.
    pub fn proven_safe_lsn(&self) -> Lsn {
        if self.corrupt_reason.is_some() {
            return Lsn::ZERO;
        }
        self.flushed_lsn.max(self.cached_safe_lsn)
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
        let hdr_len = encoded.len() as u64;
        self.header_size = hdr_len;
        self.current_size = hdr_len;
        self.committed_size = hdr_len;
        self.current_path = Some(path);
        self.current_file = Some(file);
        Ok(())
    }
}

impl JournalWriter for SegmentedJournalWriter {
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
        if !self.in_streamed_tx
            && (self.current_file.is_none() || self.current_size >= self.segment_bytes)
        {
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
        self.cached_safe_lsn = self.cached_safe_lsn.max(self.flushed_lsn);
        Ok(self.flushed_lsn)
    }

    fn append_tx_chunk(
        &mut self,
        begin_lsn: Lsn,
        active_relations: &[Vec<u8>],
        chunk: &JournalTxChunk,
    ) -> Result<(), String> {
        if !self.in_streamed_tx
            && (self.current_file.is_none() || self.current_size >= self.segment_bytes)
        {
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
        self.in_streamed_tx = false;
        if self.committed_size <= self.header_size {
            self.current_file = None;
            if let Some(path) = self.current_path.take() {
                let _ = fs::remove_file(path); // best-effort removal of uncommitted rotated segment
            }
            self.header_size = 0;
            self.current_size = 0;
            self.committed_size = 0;
            return Ok(());
        }
        if let Some(file) = self.current_file.as_mut() {
            file.set_len(self.committed_size)
                .map_err(|e| format!("failed to truncate aborted tx chunks: {e}"))?;
            file.seek(SeekFrom::Start(self.committed_size))
                .map_err(|e| format!("failed to seek after aborting tx chunks: {e}"))?;
        }
        self.current_size = self.committed_size;
        Ok(())
    }

    fn record_idle_ack(&mut self, safe_lsn: Lsn) -> Result<(), String> {
        if safe_lsn <= self.proven_safe_lsn() {
            return Ok(());
        }
        write_watermark(
            &self.dir,
            JournalWatermark {
                commit_lsn: self.flushed_lsn,
                safe_lsn,
            },
        )?;
        self.cached_safe_lsn = safe_lsn;
        Ok(())
    }

    fn reconcile_acked_lsn(&mut self, acked_lsn: Lsn) -> Result<bool, String> {
        if self.corrupt_reason.is_none() && self.proven_safe_lsn() >= acked_lsn {
            return Ok(false);
        }
        self.corrupt_reason = None;
        self.reset_to_origin(acked_lsn)?;
        Ok(true)
    }

    fn reset_to_origin(&mut self, origin_lsn: Lsn) -> Result<(), String> {
        self.current_file = None;
        self.current_path = None;
        self.header_size = 0;
        self.current_size = 0;
        self.committed_size = 0;
        self.in_streamed_tx = false;
        self.corrupt_reason = None;

        let trim_target = self.flushed_lsn.max(origin_lsn);
        write_trimmed_lsn(&self.dir, trim_target)?;
        write_watermark(
            &self.dir,
            JournalWatermark {
                commit_lsn: origin_lsn,
                safe_lsn: origin_lsn,
            },
        )?;
        remove_segment_files(&list_segments(&self.dir)?)?;
        self.flushed_lsn = origin_lsn;
        self.cached_safe_lsn = origin_lsn;
        Ok(())
    }
}
