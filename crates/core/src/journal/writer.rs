//! Pure-Rust append-only segmented journal writer and manifest-driven crash recovery.

use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::PathBuf;

use crate::ports::JournalWriter;
use crate::types::Lsn;
use crate::wire::{
    JournalManifest, JournalTxChunk, JournalTxRecord, SegmentHeader, SegmentMeta,
};

use super::verify::{VerifiedTail, verify_one_segment};
use super::{
    ManifestRead, acquire_journal_lock, has_non_lock_files, read_manifest, remove_file_if_exists,
    segment_path, sweep_unlisted_files, write_manifest_locked,
};

/// Recovery diagnostics returned when opening a [`SegmentedJournalWriter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalOpenReport {
    pub flushed_lsn: Lsn,
    /// `(segment_path, old_len, truncated_to)` when uncommitted tail bytes or staging files were trimmed.
    pub truncated_tail: Option<(PathBuf, u64, u64)>,
    /// Set if the manifest or any committed segment failed framing/CRC/chain validation.
    pub corrupt_reason: Option<String>,
}

/// Explicit writer tail state machine (makes illegal staging/commit states unrepresentable).
enum TailState {
    Closed,
    ActiveSegment {
        seq: u64,
        path: PathBuf,
        file: File,
        committed_size: u64,
        written_size: u64,
    },
    StagingNewSegment {
        seq: u64,
        prev_seq: u64,
        path: PathBuf,
        file: File,
        written_size: u64,
    },
}

impl TailState {
    const fn has_uncommitted_chunks(&self) -> bool {
        match self {
            Self::Closed => false,
            Self::ActiveSegment {
                committed_size,
                written_size,
                ..
            } => *written_size > *committed_size,
            Self::StagingNewSegment { .. } => true,
        }
    }

    const fn needs_rotation(&self, segment_bytes: u64) -> bool {
        match self {
            Self::Closed => true,
            Self::ActiveSegment {
                committed_size,
                written_size,
                ..
            } => *written_size == *committed_size && *committed_size >= segment_bytes,
            Self::StagingNewSegment { .. } => false,
        }
    }
}

/// Append-only disk journal writer owned exclusively by the single Decoder worker.
pub struct SegmentedJournalWriter {
    dir: PathBuf,
    segment_bytes: u64,
    manifest: JournalManifest,
    corrupt_reason: Option<String>,
    tail: TailState,
}

impl SegmentedJournalWriter {
    /// Open or initialize the journal directory, verifying `journal_manifest` and
    /// every committed segment in the chain.
    pub fn open(dir: PathBuf, segment_bytes: u64) -> Result<(Self, JournalOpenReport), String> {
        let lock = acquire_journal_lock(&dir)?;
        let segment_bytes = segment_bytes.max(64);
        let manifest = match read_manifest(&dir)? {
            ManifestRead::Missing => {
                if has_non_lock_files(&dir)? {
                    let rep = JournalOpenReport {
                        flushed_lsn: Lsn::ZERO,
                        truncated_tail: None,
                        corrupt_reason: Some(
                            "journal_manifest missing in non-empty journal directory".to_string(),
                        ),
                    };
                    return Ok((Self::new_corrupt(dir, segment_bytes, rep.corrupt_reason.clone()), rep));
                }
                let init = JournalManifest::initial();
                write_manifest_locked(&dir, &lock, &init)?;
                let rep = JournalOpenReport {
                    flushed_lsn: Lsn::ZERO,
                    truncated_tail: None,
                    corrupt_reason: None,
                };
                return Ok((
                    Self {
                        dir,
                        segment_bytes,
                        manifest: init,
                        corrupt_reason: None,
                        tail: TailState::Closed,
                    },
                    rep,
                ));
            }
            ManifestRead::Corrupt(reason) => {
                let rep = JournalOpenReport {
                    flushed_lsn: Lsn::ZERO,
                    truncated_tail: None,
                    corrupt_reason: Some(reason.clone()),
                };
                return Ok((Self::new_corrupt(dir, segment_bytes, Some(reason)), rep));
            }
            ManifestRead::Loaded(m) => m,
        };

        let mut prev_lsn = manifest.retained_after_lsn;
        let mut scratch = Vec::new();
        let mut tail = TailState::Closed;
        let mut truncated_tail = None;

        for (idx, meta) in manifest.segments.iter().enumerate() {
            let is_tail = idx + 1 == manifest.segments.len();
            match verify_one_segment(&dir, manifest.epoch, meta, is_tail, &mut prev_lsn, &mut scratch)? {
                VerifiedTail::Corrupt(reason) => {
                    let rep = JournalOpenReport {
                        flushed_lsn: Lsn::ZERO,
                        truncated_tail: None,
                        corrupt_reason: Some(reason.clone()),
                    };
                    return Ok((Self::new_corrupt(dir, segment_bytes, Some(reason)), rep));
                }
                VerifiedTail::Clean(opened, trunc) => {
                    if trunc.is_some() {
                        truncated_tail = trunc;
                    }
                    if let Some((file, sz)) = opened {
                        tail = TailState::ActiveSegment {
                            seq: meta.seq,
                            path: segment_path(&dir, meta.seq),
                            file,
                            committed_size: sz,
                            written_size: sz,
                        };
                    }
                }
            }
        }

        let keep: Vec<u64> = manifest.segments.iter().map(|s| s.seq).collect();
        let swept = sweep_unlisted_files(&dir, &keep)?;
        if truncated_tail.is_none() {
            truncated_tail = swept;
        }
        let report = JournalOpenReport {
            flushed_lsn: manifest.durable_commit_lsn,
            truncated_tail,
            corrupt_reason: None,
        };
        Ok((
            Self {
                dir,
                segment_bytes,
                manifest,
                corrupt_reason: None,
                tail,
            },
            report,
        ))
    }

    fn new_corrupt(dir: PathBuf, segment_bytes: u64, corrupt_reason: Option<String>) -> Self {
        Self {
            dir,
            segment_bytes,
            manifest: JournalManifest::initial(),
            corrupt_reason,
            tail: TailState::Closed,
        }
    }

    pub fn set_segment_bytes(&mut self, bytes: u64) {
        self.segment_bytes = bytes.max(64);
    }

    /// Highest WAL LSN proven to be losslessly covered by the local journal.
    pub fn proven_safe_lsn(&self) -> Lsn {
        if self.corrupt_reason.is_some() {
            return Lsn::ZERO;
        }
        self.manifest.acked_safe_lsn
    }

    fn ensure_healthy(&self) -> Result<(), String> {
        if let Some(reason) = &self.corrupt_reason {
            return Err(format!(
                "refusing journal write before ACK reconciliation ({reason})"
            ));
        }
        Ok(())
    }

    fn load_disk_manifest_for_update(&self) -> Result<JournalManifest, String> {
        match read_manifest(&self.dir)? {
            ManifestRead::Loaded(m) if m.epoch == self.manifest.epoch => Ok(m),
            ManifestRead::Loaded(m) => Err(format!(
                "journal_manifest epoch changed unexpectedly ({} != {})",
                m.epoch, self.manifest.epoch
            )),
            ManifestRead::Missing => Err("journal_manifest vanished during active write".to_string()),
            ManifestRead::Corrupt(reason) => Err(reason),
        }
    }

    fn stage_new_segment(&mut self, active_relations: &[Vec<u8>]) -> Result<(), String> {
        let seq = self.manifest.next_seq;
        let prev_seq = seq.saturating_sub(1);
        let path = segment_path(&self.dir, seq);
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|e| format!("failed to create segment '{}': {e}", path.display()))?;
        let hdr = SegmentHeader {
            epoch: self.manifest.epoch,
            seq,
            prev_seq,
            relations: active_relations.to_vec(),
        };
        let encoded = hdr.encode();
        file.write_all(&encoded)
            .map_err(|e| format!("failed to write segment header: {e}"))?;
        self.tail = TailState::StagingNewSegment {
            seq,
            prev_seq,
            path,
            file,
            written_size: encoded.len() as u64,
        };
        Ok(())
    }

    fn rollback_uncommitted(&mut self) -> Result<(), String> {
        match &mut self.tail {
            TailState::Closed => Ok(()),
            TailState::ActiveSegment {
                file,
                committed_size,
                written_size,
                ..
            } => {
                if *written_size > *committed_size {
                    file.set_len(*committed_size)
                        .map_err(|e| format!("failed to truncate aborted tx chunks: {e}"))?;
                    file.sync_data()
                        .map_err(|e| format!("failed to fsync truncated segment: {e}"))?;
                    file.seek(SeekFrom::Start(*committed_size))
                        .map_err(|e| format!("failed to seek after aborting tx chunks: {e}"))?;
                    *written_size = *committed_size;
                }
                Ok(())
            }
            TailState::StagingNewSegment { .. } => {
                let TailState::StagingNewSegment { path, .. } =
                    std::mem::replace(&mut self.tail, TailState::Closed)
                else {
                    unreachable!()
                };
                remove_file_if_exists(&path)
            }
        }
    }
}

impl JournalWriter for SegmentedJournalWriter {
    fn flushed_lsn(&self) -> Lsn {
        if self.corrupt_reason.is_some() {
            return Lsn::ZERO;
        }
        self.manifest.durable_commit_lsn
    }

    fn append_batch(
        &mut self,
        active_relations: &[Vec<u8>],
        txs: &[JournalTxRecord],
    ) -> Result<Lsn, String> {
        self.ensure_healthy()?;
        if txs.is_empty() {
            return Ok(self.manifest.durable_commit_lsn);
        }
        let mut check_lsn = self.manifest.durable_commit_lsn;
        for tx in txs {
            if tx.commit_lsn <= check_lsn {
                return Err(format!(
                    "non-monotonic journal commit batch ({} <= {})",
                    tx.commit_lsn, check_lsn
                ));
            }
            check_lsn = tx.commit_lsn;
        }

        if !self.tail.has_uncommitted_chunks() && self.tail.needs_rotation(self.segment_bytes) {
            self.stage_new_segment(active_relations)?;
        }

        let mut buf = Vec::new();
        for tx in txs {
            buf.extend_from_slice(&tx.encode());
        }
        let first_lsn = txs[0].commit_lsn;
        let last_lsn = txs.last().expect("checked non-empty").commit_lsn;
        let tx_added = txs.len() as u64;

        let new_written = match &mut self.tail {
            TailState::ActiveSegment {
                file, written_size, ..
            }
            | TailState::StagingNewSegment {
                file, written_size, ..
            } => {
                file.write_all(&buf)
                    .map_err(|e| format!("failed to append journal batch: {e}"))?;
                file.sync_data()
                    .map_err(|e| format!("failed to fsync journal batch: {e}"))?;
                *written_size + buf.len() as u64
            }
            TailState::Closed => unreachable!("stage_new_segment opens tail when Closed"),
        };

        let lock = acquire_journal_lock(&self.dir)?;
        let mut disk_manifest = self.load_disk_manifest_for_update()?;
        match std::mem::replace(&mut self.tail, TailState::Closed) {
            TailState::ActiveSegment {
                seq, path, file, ..
            } => {
                let Some(last_meta) = disk_manifest.segments.last_mut().filter(|m| m.seq == seq) else {
                    return Err(format!("active tail segment seq={seq} missing from manifest"));
                };
                last_meta.last_commit_lsn = last_lsn;
                last_meta.committed_bytes = new_written;
                last_meta.tx_count += tx_added;
                self.tail = TailState::ActiveSegment {
                    seq,
                    path,
                    file,
                    committed_size: new_written,
                    written_size: new_written,
                };
            }
            TailState::StagingNewSegment {
                seq,
                prev_seq,
                path,
                file,
                ..
            } => {
                if let Some(prev_tail) = disk_manifest.segments.last_mut() {
                    prev_tail.sealed = true;
                }
                disk_manifest.segments.push(SegmentMeta {
                    seq,
                    prev_seq,
                    first_commit_lsn: first_lsn,
                    last_commit_lsn: last_lsn,
                    committed_bytes: new_written,
                    tx_count: tx_added,
                    sealed: false,
                });
                disk_manifest.next_seq = seq + 1;
                self.tail = TailState::ActiveSegment {
                    seq,
                    path,
                    file,
                    committed_size: new_written,
                    written_size: new_written,
                };
            }
            TailState::Closed => unreachable!(),
        }
        disk_manifest.durable_commit_lsn = last_lsn;
        disk_manifest.acked_safe_lsn = disk_manifest.acked_safe_lsn.max(last_lsn);
        write_manifest_locked(&self.dir, &lock, &disk_manifest)?;
        self.manifest = disk_manifest;
        Ok(last_lsn)
    }

    fn append_tx_chunk(
        &mut self,
        _begin_lsn: Lsn,
        active_relations: &[Vec<u8>],
        chunk: &JournalTxChunk,
    ) -> Result<(), String> {
        self.ensure_healthy()?;
        if !self.tail.has_uncommitted_chunks() && self.tail.needs_rotation(self.segment_bytes) {
            self.stage_new_segment(active_relations)?;
        }
        let encoded = chunk.encode();
        match &mut self.tail {
            TailState::ActiveSegment {
                file, written_size, ..
            }
            | TailState::StagingNewSegment {
                file, written_size, ..
            } => {
                file.write_all(&encoded)
                    .map_err(|e| format!("failed to append journal tx chunk: {e}"))?;
                *written_size += encoded.len() as u64;
                Ok(())
            }
            TailState::Closed => unreachable!("stage_new_segment opens tail when Closed"),
        }
    }

    fn abort_tx_chunks(&mut self) -> Result<(), String> {
        self.rollback_uncommitted()
    }

    fn record_idle_ack(&mut self, safe_lsn: Lsn) -> Result<(), String> {
        self.ensure_healthy()?;
        if safe_lsn <= self.proven_safe_lsn() {
            return Ok(());
        }
        let lock = acquire_journal_lock(&self.dir)?;
        let mut disk_manifest = self.load_disk_manifest_for_update()?;
        if safe_lsn > disk_manifest.acked_safe_lsn {
            disk_manifest.acked_safe_lsn = safe_lsn;
            write_manifest_locked(&self.dir, &lock, &disk_manifest)?;
        }
        self.manifest = disk_manifest;
        Ok(())
    }

    fn reconcile_acked_lsn(&mut self, acked_lsn: Lsn) -> Result<bool, String> {
        self.rollback_uncommitted()?;
        if self.corrupt_reason.is_none()
            && let ManifestRead::Loaded(disk_m) = read_manifest(&self.dir)?
            && disk_m.epoch == self.manifest.epoch
            && disk_m.acked_safe_lsn >= acked_lsn
            && disk_m
                .segments
                .iter()
                .all(|s| segment_path(&self.dir, s.seq).is_file())
        {
            self.manifest = disk_m;
            return Ok(false);
        }
        self.corrupt_reason = None;
        self.reset_to_origin(acked_lsn)?;
        Ok(true)
    }

    fn reset_to_origin(&mut self, origin_lsn: Lsn) -> Result<(), String> {
        self.tail = TailState::Closed;
        self.corrupt_reason = None;
        let lock = acquire_journal_lock(&self.dir)?;
        let prev_epoch = match read_manifest(&self.dir)? {
            ManifestRead::Loaded(m) => m.epoch.max(self.manifest.epoch),
            _ => self.manifest.epoch,
        };
        let next_epoch = prev_epoch.saturating_add(1).max(1);
        let fresh = JournalManifest::at_origin(next_epoch, origin_lsn);
        write_manifest_locked(&self.dir, &lock, &fresh)?;
        sweep_unlisted_files(&self.dir, &[])?;
        self.manifest = fresh;
        Ok(())
    }
}
