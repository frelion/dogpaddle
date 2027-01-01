//! Pure-Rust append-only segmented journal writer and manifest-driven crash recovery.
//!
//! The writer's in-memory view of the journal is a *cache* of the authoritative
//! `journal_manifest`, never an independent source of truth:
//! - every successful mutation publishes the manifest first and only then
//!   advances the in-memory state;
//! - any failed mutation moves the writer to [`WriterState::Poisoned`], which
//!   refuses all writes until [`SegmentedJournalWriter::recover`] re-derives the
//!   state from disk (truncating bytes beyond `committed_bytes` and sweeping
//!   unlisted files);
//! - every decoder session starts with recovery, so no session ever inherits
//!   file offsets or tail state from a previous, possibly failed, session.

use std::io::{Seek, SeekFrom, Write};
use std::path::PathBuf;

use crate::ports::{DurableFs, JournalWriter, OpenMode};
use crate::types::Lsn;
use crate::wire::{
    JournalManifest, JournalTxChunk, JournalTxRecord, SegmentHeader, SegmentMeta,
};

use super::verify::{VerifiedTail, verify_one_segment};
use super::{
    ManifestRead, acquire_journal_lock, has_non_lock_files, io_err, read_manifest,
    remove_file_if_exists, segment_path, sweep_unlisted_files, write_manifest_locked,
};

/// Recovery diagnostics returned when opening or recovering a [`SegmentedJournalWriter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalOpenReport {
    pub flushed_lsn: Lsn,
    /// `(segment_path, old_len, truncated_to)` when uncommitted tail bytes or staging files were trimmed.
    pub truncated_tail: Option<(PathBuf, u64, u64)>,
    /// Set if the manifest or any committed segment failed framing/CRC/chain validation.
    pub corrupt_reason: Option<String>,
}

/// Writer tail: which segment file receives the next bytes.
enum TailState<H> {
    Closed,
    ActiveSegment {
        seq: u64,
        path: PathBuf,
        file: H,
        committed_size: u64,
        written_size: u64,
    },
    StagingNewSegment {
        seq: u64,
        prev_seq: u64,
        path: PathBuf,
        file: H,
        written_size: u64,
    },
}

impl<H> TailState<H> {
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

/// Explicit writer state machine: writes are only expressible in `Healthy`.
enum WriterState<H> {
    /// In-memory manifest and tail are proven identical to disk.
    Healthy {
        manifest: JournalManifest,
        tail: TailState<H>,
    },
    /// Disk state unknown relative to memory (failed write, corrupt journal, or
    /// not yet recovered). Only `recover()` / `reset_to_origin()` leave this state.
    Poisoned { reason: String },
}

/// Append-only disk journal writer owned exclusively by the single Decoder worker.
pub struct SegmentedJournalWriter<F: DurableFs> {
    fs: F,
    dir: PathBuf,
    segment_bytes: u64,
    /// Highest manifest epoch ever observed; epochs never go backwards.
    epoch_floor: u64,
    state: WriterState<F::File>,
}

impl<F: DurableFs> SegmentedJournalWriter<F> {
    /// Open or initialize the journal directory via [`Self::recover`].
    pub fn open(fs: F, dir: PathBuf, segment_bytes: u64) -> Result<(Self, JournalOpenReport), String> {
        let mut writer = Self {
            fs,
            dir,
            segment_bytes: segment_bytes.max(64),
            epoch_floor: 0,
            state: WriterState::Poisoned {
                reason: "journal not recovered yet".to_string(),
            },
        };
        let report = writer.recover()?;
        Ok((writer, report))
    }

    /// Re-derive all in-memory state from the authoritative manifest: verify
    /// every committed segment, truncate uncommitted tail bytes, sweep unlisted files.
    pub fn recover(&mut self) -> Result<JournalOpenReport, String> {
        self.state = WriterState::Poisoned {
            reason: "journal recovery in progress".to_string(),
        };
        let lock = acquire_journal_lock(&self.fs, &self.dir)?;
        let manifest = match read_manifest(&self.fs, &self.dir)? {
            ManifestRead::Loaded(m) => m,
            ManifestRead::Missing if !has_non_lock_files(&self.fs, &self.dir)? => {
                let init = JournalManifest::initial();
                write_manifest_locked(&self.fs, &self.dir, &lock, &init)?;
                init
            }
            ManifestRead::Missing => {
                return Ok(self.corrupt("journal_manifest missing in non-empty journal directory".to_string()));
            }
            ManifestRead::Corrupt(reason) => return Ok(self.corrupt(reason)),
        };
        // The manifest just read may be a rename that never became durable (its
        // directory fsync failed). Make it durable before trusting it as the basis
        // for any slot acknowledgement.
        self.fs
            .sync_dir(&self.dir)
            .map_err(|e| io_err("fsync journal dir", &self.dir, &e))?;
        self.epoch_floor = self.epoch_floor.max(manifest.epoch);

        let mut prev_lsn = manifest.retained_after_lsn;
        let mut scratch = Vec::new();
        let mut tail = TailState::Closed;
        let mut truncated_tail = None;
        for (idx, meta) in manifest.segments.iter().enumerate() {
            let is_tail = idx + 1 == manifest.segments.len();
            match verify_one_segment(&self.fs, &self.dir, manifest.epoch, meta, is_tail, &mut prev_lsn, &mut scratch)? {
                VerifiedTail::Corrupt(reason) => return Ok(self.corrupt(reason)),
                VerifiedTail::Clean(opened, trunc) => {
                    truncated_tail = truncated_tail.or(trunc);
                    if let Some((file, sz)) = opened {
                        tail = TailState::ActiveSegment {
                            seq: meta.seq,
                            path: segment_path(&self.dir, meta.seq),
                            file,
                            committed_size: sz,
                            written_size: sz,
                        };
                    }
                }
            }
        }
        let keep: Vec<u64> = manifest.segments.iter().map(|s| s.seq).collect();
        let swept = sweep_unlisted_files(&self.fs, &self.dir, &keep)?;
        let report = JournalOpenReport {
            flushed_lsn: manifest.durable_commit_lsn,
            truncated_tail: truncated_tail.or(swept),
            corrupt_reason: None,
        };
        self.state = WriterState::Healthy { manifest, tail };
        Ok(report)
    }

    fn corrupt(&mut self, reason: String) -> JournalOpenReport {
        self.state = WriterState::Poisoned {
            reason: reason.clone(),
        };
        JournalOpenReport {
            flushed_lsn: Lsn::ZERO,
            truncated_tail: None,
            corrupt_reason: Some(reason),
        }
    }

    pub fn set_segment_bytes(&mut self, bytes: u64) {
        self.segment_bytes = bytes.max(64);
    }

    const fn manifest(&self) -> Option<&JournalManifest> {
        match &self.state {
            WriterState::Healthy { manifest, .. } => Some(manifest),
            WriterState::Poisoned { .. } => None,
        }
    }

    /// Highest WAL LSN proven to be losslessly covered by the local journal.
    pub fn proven_safe_lsn(&self) -> Lsn {
        self.manifest().map_or(Lsn::ZERO, |m| m.acked_safe_lsn)
    }

    fn healthy(&mut self) -> Result<(&mut JournalManifest, &mut TailState<F::File>), String> {
        match &mut self.state {
            WriterState::Healthy { manifest, tail } => Ok((manifest, tail)),
            WriterState::Poisoned { reason } => Err(format!(
                "journal writer poisoned ({reason}); refusing writes until recovery from journal_manifest"
            )),
        }
    }

    /// Run a mutation; any error poisons the writer so stale offsets are never reused.
    fn guarded<R>(&mut self, op: impl FnOnce(&mut Self) -> Result<R, String>) -> Result<R, String> {
        let out = op(self);
        if let Err(reason) = &out {
            self.state = WriterState::Poisoned {
                reason: reason.clone(),
            };
        }
        out
    }

    fn load_disk_manifest_for_update(&self, epoch: u64) -> Result<JournalManifest, String> {
        match read_manifest(&self.fs, &self.dir)? {
            ManifestRead::Loaded(m) if m.epoch == epoch => Ok(m),
            ManifestRead::Loaded(m) => Err(format!(
                "journal_manifest epoch changed unexpectedly ({} != {epoch})",
                m.epoch
            )),
            ManifestRead::Missing => Err("journal_manifest vanished during active write".to_string()),
            ManifestRead::Corrupt(reason) => Err(reason),
        }
    }

    fn ensure_tail_open(&mut self, active_relations: &[Vec<u8>]) -> Result<(), String> {
        let segment_bytes = self.segment_bytes;
        let (manifest, tail) = self.healthy()?;
        if tail.has_uncommitted_chunks() || !tail.needs_rotation(segment_bytes) {
            return Ok(());
        }
        let (epoch, seq) = (manifest.epoch, manifest.next_seq);
        let prev_seq = seq.saturating_sub(1);
        let path = segment_path(&self.dir, seq);
        let mut file = self
            .fs
            .open(&path, OpenMode::CreateTruncate)
            .map_err(|e| io_err("create segment", &path, &e))?;
        let encoded = SegmentHeader {
            epoch,
            seq,
            prev_seq,
            relations: active_relations.to_vec(),
        }
        .encode();
        file.write_all(&encoded)
            .map_err(|e| io_err("write segment header", &path, &e))?;
        *self.healthy()?.1 = TailState::StagingNewSegment {
            seq,
            prev_seq,
            path,
            file,
            written_size: encoded.len() as u64,
        };
        Ok(())
    }

    fn append_bytes(&mut self, bytes: &[u8], sync: bool) -> Result<u64, String> {
        let fs = self.fs.clone();
        match self.healthy()?.1 {
            TailState::ActiveSegment { file, written_size, path, .. }
            | TailState::StagingNewSegment { file, written_size, path, .. } => {
                file.write_all(bytes).map_err(|e| io_err("append journal bytes to", path, &e))?;
                if sync {
                    fs.sync_file(file).map_err(|e| io_err("fsync", path, &e))?;
                }
                *written_size += bytes.len() as u64;
                Ok(*written_size)
            }
            TailState::Closed => Err("journal tail not open".to_string()),
        }
    }

    fn append_batch_inner(&mut self, active_relations: &[Vec<u8>], txs: &[JournalTxRecord]) -> Result<Lsn, String> {
        let durable = self.healthy()?.0.durable_commit_lsn;
        let Some(last) = txs.last() else {
            return Ok(durable);
        };
        let mut check_lsn = durable;
        for tx in txs {
            if tx.commit_lsn <= check_lsn {
                return Err(format!(
                    "non-monotonic journal commit batch ({} <= {check_lsn})",
                    tx.commit_lsn
                ));
            }
            check_lsn = tx.commit_lsn;
        }
        let (first_lsn, last_lsn, tx_added) = (txs[0].commit_lsn, last.commit_lsn, txs.len() as u64);
        self.ensure_tail_open(active_relations)?;
        let buf: Vec<u8> = txs.iter().flat_map(JournalTxRecord::encode).collect();
        let new_written = self.append_bytes(&buf, true)?;

        let lock = acquire_journal_lock(&self.fs, &self.dir)?;
        let epoch = self.healthy()?.0.epoch;
        let mut next = self.load_disk_manifest_for_update(epoch)?;
        match self.healthy()?.1 {
            TailState::ActiveSegment { seq, .. } => {
                let seq = *seq;
                let Some(meta) = next.segments.last_mut().filter(|m| m.seq == seq) else {
                    return Err(format!("active tail segment seq={seq} missing from manifest"));
                };
                meta.last_commit_lsn = last_lsn;
                meta.committed_bytes = new_written;
                meta.tx_count += tx_added;
            }
            TailState::StagingNewSegment { seq, prev_seq, .. } => {
                if let Some(prev_tail) = next.segments.last_mut() {
                    prev_tail.sealed = true;
                }
                next.segments.push(SegmentMeta {
                    seq: *seq,
                    prev_seq: *prev_seq,
                    first_commit_lsn: first_lsn,
                    last_commit_lsn: last_lsn,
                    committed_bytes: new_written,
                    tx_count: tx_added,
                    sealed: false,
                });
                next.next_seq = *seq + 1;
            }
            TailState::Closed => return Err("journal tail not open".to_string()),
        }
        next.durable_commit_lsn = last_lsn;
        next.acked_safe_lsn = next.acked_safe_lsn.max(last_lsn);
        write_manifest_locked(&self.fs, &self.dir, &lock, &next)?;

        // Manifest published: only now advance the in-memory cache.
        let (manifest, tail) = self.healthy()?;
        *manifest = next;
        *tail = match std::mem::replace(tail, TailState::Closed) {
            TailState::ActiveSegment { seq, path, file, .. }
            | TailState::StagingNewSegment { seq, path, file, .. } => TailState::ActiveSegment {
                seq,
                path,
                file,
                committed_size: new_written,
                written_size: new_written,
            },
            TailState::Closed => TailState::Closed,
        };
        Ok(last_lsn)
    }

    fn rollback_uncommitted(&mut self) -> Result<(), String> {
        let fs = self.fs.clone();
        let tail = match &mut self.state {
            WriterState::Healthy { tail, .. } => tail,
            // Recovery truncates everything beyond the manifest anyway.
            WriterState::Poisoned { .. } => return Ok(()),
        };
        match tail {
            TailState::Closed => Ok(()),
            TailState::ActiveSegment { file, committed_size, written_size, path, .. } => {
                if *written_size > *committed_size {
                    fs.set_len(file, *committed_size)
                        .map_err(|e| io_err("truncate aborted tx chunks in", path, &e))?;
                    fs.sync_file(file).map_err(|e| io_err("fsync", path, &e))?;
                    file.seek(SeekFrom::Start(*committed_size))
                        .map_err(|e| io_err("seek", path, &e))?;
                    *written_size = *committed_size;
                }
                Ok(())
            }
            TailState::StagingNewSegment { path, .. } => {
                let path = path.clone();
                *tail = TailState::Closed;
                remove_file_if_exists(&fs, &path)
            }
        }
    }

    fn record_idle_ack_inner(&mut self, safe_lsn: Lsn) -> Result<(), String> {
        let (manifest, _) = self.healthy()?;
        if safe_lsn <= manifest.acked_safe_lsn {
            return Ok(());
        }
        let epoch = manifest.epoch;
        let lock = acquire_journal_lock(&self.fs, &self.dir)?;
        let mut next = self.load_disk_manifest_for_update(epoch)?;
        if safe_lsn > next.acked_safe_lsn {
            next.acked_safe_lsn = safe_lsn;
            write_manifest_locked(&self.fs, &self.dir, &lock, &next)?;
        }
        *self.healthy()?.0 = next;
        Ok(())
    }

    fn reset_to_origin_inner(&mut self, origin_lsn: Lsn) -> Result<(), String> {
        let lock = acquire_journal_lock(&self.fs, &self.dir)?;
        if let ManifestRead::Loaded(m) = read_manifest(&self.fs, &self.dir)? {
            self.epoch_floor = self.epoch_floor.max(m.epoch);
        }
        let fresh = JournalManifest::at_origin(self.epoch_floor.saturating_add(1).max(1), origin_lsn);
        write_manifest_locked(&self.fs, &self.dir, &lock, &fresh)?;
        self.epoch_floor = fresh.epoch;
        sweep_unlisted_files(&self.fs, &self.dir, &[])?;
        self.state = WriterState::Healthy {
            manifest: fresh,
            tail: TailState::Closed,
        };
        Ok(())
    }
}

impl<F: DurableFs> JournalWriter for SegmentedJournalWriter<F> {
    fn flushed_lsn(&self) -> Lsn {
        self.manifest().map_or(Lsn::ZERO, |m| m.durable_commit_lsn)
    }

    fn append_batch(&mut self, active_relations: &[Vec<u8>], txs: &[JournalTxRecord]) -> Result<Lsn, String> {
        self.guarded(|w| w.append_batch_inner(active_relations, txs))
    }

    fn append_tx_chunk(
        &mut self,
        _begin_lsn: Lsn,
        active_relations: &[Vec<u8>],
        chunk: &JournalTxChunk,
    ) -> Result<(), String> {
        self.guarded(|w| {
            w.ensure_tail_open(active_relations)?;
            w.append_bytes(&chunk.encode(), false).map(|_| ())
        })
    }

    fn abort_tx_chunks(&mut self) -> Result<(), String> {
        self.guarded(Self::rollback_uncommitted)
    }

    fn record_idle_ack(&mut self, safe_lsn: Lsn) -> Result<(), String> {
        self.guarded(|w| w.record_idle_ack_inner(safe_lsn))
    }

    fn reconcile_acked_lsn(&mut self, acked_lsn: Lsn) -> Result<bool, String> {
        self.recover()?;
        if self.proven_safe_lsn() >= acked_lsn {
            return Ok(false);
        }
        self.reset_to_origin(acked_lsn)?;
        Ok(true)
    }

    fn reset_to_origin(&mut self, origin_lsn: Lsn) -> Result<(), String> {
        self.guarded(|w| w.reset_to_origin_inner(origin_lsn))
    }
}
