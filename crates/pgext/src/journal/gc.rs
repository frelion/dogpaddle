//! Rolling FIFO garbage collector for local Change Journal segments.

use std::collections::VecDeque;
use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;

use dogpaddle_core::ports::{JournalAdmin, JournalGcReport};
use dogpaddle_core::types::Lsn;

use crate::kernel::shmem;

use super::{SegmentFile, list_segments, write_trimmed_lsn};

#[derive(Debug, Clone)]
pub struct FsJournalAdmin {
    dir: PathBuf,
}

impl FsJournalAdmin {
    pub fn new(dir: PathBuf) -> Self {
        Self { dir }
    }
}

/// Outcome of the pure GC planning step (no filesystem side effects).
pub(super) struct GcPlan {
    /// Oldest-first segments to delete.
    pub(super) doomed: Vec<SegmentFile>,
    /// Set only when FIFO eviction may drop frames a lagging view still needs.
    pub(super) new_trimmed_lsn: Option<Lsn>,
    remaining_bytes: u64,
    pub(super) earliest_lsn: Option<Lsn>,
}

pub(super) fn plan_gc(segs: Vec<SegmentFile>, min_retained_lsn: Option<Lsn>, max_bytes: u64) -> GcPlan {
    let mut total_bytes: u64 = segs.iter().map(|s| s.size).sum();
    let mut remaining = VecDeque::from(segs);
    let mut doomed = Vec::new();

    // Pass 1: segments strictly older than `min_retained_lsn`. Since segments are
    // sorted, every frame in `remaining[0]` has `commit_lsn < remaining[1].first_lsn`.
    if let Some(min_lsn) = min_retained_lsn {
        while remaining.len() > 1 && remaining[1].first_lsn <= min_lsn {
            let oldest = remaining.pop_front().expect("len > 1");
            total_bytes = total_bytes.saturating_sub(oldest.size);
            doomed.push(oldest);
        }
    }

    // Pass 2: Kafka-style FIFO rolling cap.
    let mut new_trimmed_lsn = None;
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

impl JournalAdmin for FsJournalAdmin {
    fn gc_segments(
        &self,
        min_retained_lsn: Option<Lsn>,
        max_journal_bytes: u64,
    ) -> Result<JournalGcReport, String> {
        let plan = plan_gc(list_segments(&self.dir)?, min_retained_lsn, max_journal_bytes);

        // Durability order matters: publish the new `trimmed_lsn` BEFORE deleting any
        // file. A crash in between leaves extra segments (harmless); the reverse order
        // would leave a gap that lagging readers could not distinguish from valid data.
        if let Some(trimmed) = plan.new_trimmed_lsn {
            write_trimmed_lsn(&self.dir, trimmed)?;
        }
        for seg in &plan.doomed {
            match fs::remove_file(&seg.path) {
                Ok(()) => {}
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(format!(
                        "failed to remove journal segment '{}': {e}",
                        seg.path.display()
                    ));
                }
            }
        }

        Ok(JournalGcReport {
            removed_segments: plan.doomed.len(),
            remaining_bytes: plan.remaining_bytes,
            earliest_lsn: plan.earliest_lsn,
        })
    }

    fn remove_all(&self) -> Result<(), String> {
        shmem::reset_journal_flushed_lsn();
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
