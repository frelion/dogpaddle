//! Pure-Rust rolling FIFO garbage collector for local Change Journal segments.

use std::collections::VecDeque;
use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;

use crate::ports::{JournalAdmin, JournalGcReport};
use crate::types::Lsn;

use super::{SegmentFile, list_segments, remove_segment_files, write_trimmed_lsn};

/// Filesystem GC adapter for the segmented Change Journal.
#[derive(Debug, Clone)]
pub struct SegmentedJournalAdmin {
    dir: PathBuf,
}

impl SegmentedJournalAdmin {
    pub fn new(dir: PathBuf) -> Self {
        Self { dir }
    }
}

/// Outcome of the pure GC planning step (no filesystem side effects).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcPlan {
    pub doomed: Vec<SegmentFile>,
    pub new_trimmed_lsn: Option<Lsn>,
    pub remaining_bytes: u64,
    pub earliest_lsn: Option<Lsn>,
}

pub fn plan_gc(segs: Vec<SegmentFile>, min_retained_lsn: Option<Lsn>, max_bytes: u64) -> GcPlan {
    let mut total_bytes: u64 = segs.iter().map(|s| s.size).sum();
    let mut remaining = VecDeque::from(segs);
    let mut doomed = Vec::new();
    let mut new_trimmed_lsn = None;

    // Pass 1: segments strictly older than `min_retained_lsn`.
    if let Some(min_lsn) = min_retained_lsn {
        while remaining.len() > 1 && remaining[1].first_lsn <= min_lsn {
            let oldest = remaining.pop_front().expect("len > 1");
            total_bytes = total_bytes.saturating_sub(oldest.size);
            new_trimmed_lsn = Some(remaining[0].first_lsn);
            doomed.push(oldest);
        }
    }

    // Pass 2: FIFO rolling disk budget cap.
    while remaining.len() > 1 && total_bytes > max_bytes {
        let oldest = remaining.pop_front().expect("len > 1");
        total_bytes = total_bytes.saturating_sub(oldest.size);
        new_trimmed_lsn = Some(remaining[0].first_lsn);
        doomed.push(oldest);
    }

    GcPlan {
        doomed,
        new_trimmed_lsn,
        remaining_bytes: total_bytes,
        earliest_lsn: remaining.front().map(|s| s.first_lsn),
    }
}

impl JournalAdmin for SegmentedJournalAdmin {
    fn gc_segments(
        &self,
        min_retained_lsn: Option<Lsn>,
        max_journal_bytes: u64,
    ) -> Result<JournalGcReport, String> {
        let plan = plan_gc(list_segments(&self.dir)?, min_retained_lsn, max_journal_bytes);

        // Persist `trimmed_lsn` BEFORE unlinking segments so lagging readers never
        // observe a silent gap if a crash occurs mid-GC.
        if let Some(trimmed) = plan.new_trimmed_lsn {
            write_trimmed_lsn(&self.dir, trimmed)?;
        }
        remove_segment_files(&plan.doomed)?;

        Ok(JournalGcReport {
            removed_segments: plan.doomed.len(),
            remaining_bytes: plan.remaining_bytes,
            earliest_lsn: plan.earliest_lsn,
        })
    }

    fn remove_all(&self) -> Result<(), String> {
        match fs::remove_dir_all(&self.dir) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(format!(
                "failed to remove journal dir '{}': {e}",
                self.dir.display()
            )),
        }
    }
}
