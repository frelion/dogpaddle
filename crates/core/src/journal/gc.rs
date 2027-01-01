//! Pure-Rust manifest-driven rolling FIFO garbage collector for local Change Journal segments.

use std::collections::VecDeque;
use std::io::ErrorKind;
use std::path::PathBuf;

use crate::ports::{DurableFs, JournalAdmin, JournalGcReport};
use crate::types::Lsn;
use crate::wire::{JournalManifest, SegmentMeta};

use super::{
    ManifestRead, acquire_journal_lock, has_non_lock_files, io_err, read_manifest,
    remove_file_if_exists, segment_path, write_manifest_locked,
};

/// Filesystem GC adapter for the segmented Change Journal.
#[derive(Debug, Clone)]
pub struct SegmentedJournalAdmin<F> {
    fs: F,
    dir: PathBuf,
}

impl<F: DurableFs> SegmentedJournalAdmin<F> {
    pub fn new(fs: F, dir: PathBuf) -> Self {
        Self { fs, dir }
    }
}

/// Outcome of the pure manifest GC planning step (zero filesystem side effects).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcPlan {
    pub doomed: Vec<SegmentMeta>,
    pub remaining: Vec<SegmentMeta>,
    pub new_retained_after_lsn: Option<Lsn>,
    pub remaining_bytes: u64,
    pub earliest_lsn: Option<Lsn>,
}

/// Compute which `sealed` prefix segments can be safely trimmed without ever
/// touching the active tail segment (`!sealed`) or uncommitted staging files.
pub fn plan_gc(
    manifest: &JournalManifest,
    min_retained_lsn: Option<Lsn>,
    max_bytes: u64,
) -> GcPlan {
    let mut total_bytes: u64 = manifest.segments.iter().map(|s| s.committed_bytes).sum();
    let mut remaining = VecDeque::from(manifest.segments.clone());
    let mut doomed = Vec::new();
    let mut new_retained_after_lsn = None;

    // Pass 1: sealed segments whose last committed tx is already <= `min_retained_lsn`.
    if let Some(min_lsn) = min_retained_lsn {
        while remaining.len() > 1 && remaining[0].sealed && remaining[0].last_commit_lsn <= min_lsn
        {
            let oldest = remaining.pop_front().expect("len > 1");
            total_bytes = total_bytes.saturating_sub(oldest.committed_bytes);
            new_retained_after_lsn = Some(oldest.last_commit_lsn);
            doomed.push(oldest);
        }
    }

    // Pass 2: FIFO rolling disk budget cap across sealed prefix segments.
    while remaining.len() > 1 && remaining[0].sealed && total_bytes > max_bytes {
        let oldest = remaining.pop_front().expect("len > 1");
        total_bytes = total_bytes.saturating_sub(oldest.committed_bytes);
        new_retained_after_lsn = Some(oldest.last_commit_lsn);
        doomed.push(oldest);
    }

    let earliest_lsn = remaining.front().map(|s| s.first_commit_lsn);
    GcPlan {
        doomed,
        remaining: Vec::from(remaining),
        new_retained_after_lsn,
        remaining_bytes: total_bytes,
        earliest_lsn,
    }
}

impl<F: DurableFs> JournalAdmin for SegmentedJournalAdmin<F> {
    fn gc_segments(
        &self,
        min_retained_lsn: Option<Lsn>,
        max_journal_bytes: u64,
    ) -> Result<JournalGcReport, String> {
        if !self.fs.exists(&self.dir) {
            return Ok(JournalGcReport::default());
        }
        let lock = acquire_journal_lock(&self.fs, &self.dir)?;
        let mut manifest = match read_manifest(&self.fs, &self.dir)? {
            ManifestRead::Loaded(m) => m,
            ManifestRead::Missing => {
                if !has_non_lock_files(&self.fs, &self.dir)? {
                    return Ok(JournalGcReport::default());
                }
                return Err("cannot GC journal: journal_manifest missing while files exist".to_string());
            }
            ManifestRead::Corrupt(reason) => {
                return Err(format!("cannot GC corrupt journal_manifest: {reason}"));
            }
        };

        let plan = plan_gc(&manifest, min_retained_lsn, max_journal_bytes);
        if let Some(new_bound) = plan.new_retained_after_lsn {
            manifest.retained_after_lsn = new_bound;
            manifest.segments = plan.remaining;
            // Persist updated `journal_manifest` BEFORE unlinking trimmed segments so
            // readers never observe a missing segment before `retained_after_lsn` advances.
            write_manifest_locked(&self.fs, &self.dir, &lock, &manifest)?;
            for seg in &plan.doomed {
                remove_file_if_exists(&self.fs, &segment_path(&self.dir, seg.seq))?;
            }
        }

        Ok(JournalGcReport {
            removed_segments: plan.doomed.len(),
            remaining_bytes: plan.remaining_bytes,
            earliest_lsn: plan.earliest_lsn,
        })
    }

    fn remove_all(&self) -> Result<(), String> {
        match self.fs.remove_dir_all(&self.dir) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(io_err("remove journal dir", &self.dir, &e)),
        }
    }
}
