//! Filesystem-backed local segmented Change Journal (`seg_<first_lsn>.dpj`).
//!
//! Layout under `<storage_dir>/journal/`:
//! - `seg_<16-hex first_lsn>.dpj`: append-only segment file starting with a
//!   self-contained `SegmentHeader` (active `pgoutput` `'R'` snapshots),
//!   followed by CRC32-protected `JournalTxChunk` (`DPJC`, uncommitted) and
//!   `JournalTxRecord` (`DPJF`, committed) frames.
//! - `trimmed_lsn`: optional 8-byte little-endian LSN written atomically (and
//!   parent-dir fsynced) **before** FIFO rolling GC deletes older segments, so
//!   lagging readers reliably detect eviction and trigger cold-start resync.

mod gc;
mod reader;
mod writer;

pub use gc::FsJournalAdmin;
pub use reader::FsJournalReaderFactory;
#[cfg(any(test, feature = "pg_test"))]
use reader::FsJournalReader;
pub use writer::FsJournalWriter;

#[cfg(any(test, feature = "pg_test"))]
use gc::plan_gc;

use std::fs::{self, File};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};

use dogpaddle_core::types::Lsn;
use dogpaddle_core::wire::{CHUNK_MAGIC, FRAME_MAGIC, JournalFrame, SegmentHeader};

pub(super) const TRIMMED_LSN_FILE: &str = "trimmed_lsn";
pub(super) const READER_BATCH_BYTES: usize = 8 * 1024 * 1024;
pub(super) const SEG_HEADER_PREFIX_LEN: usize = 13;
pub(super) const FRAME_PREFIX_LEN: usize = 12;

#[derive(Debug, Clone)]
pub(super) struct SegmentFile {
    pub(super) first_lsn: Lsn,
    pub(super) path: PathBuf,
    pub(super) size: u64,
}

pub(super) fn list_segments(dir: &Path) -> Result<Vec<SegmentFile>, String> {
    let entries = match fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(format!("failed to read journal dir '{}': {e}", dir.display())),
    };
    let mut segs = Vec::new();
    for entry in entries {
        let Ok(entry) = entry else { continue };
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if let Some(hex) = name_str
            .strip_prefix("seg_")
            .and_then(|s| s.strip_suffix(".dpj"))
            && let Ok(first_lsn) = u64::from_str_radix(hex, 16)
        {
            let size = entry.metadata().map(|m| m.len()).unwrap_or(0);
            segs.push(SegmentFile {
                first_lsn: Lsn(first_lsn),
                path: entry.path(),
                size,
            });
        }
    }
    segs.sort_by_key(|s| s.first_lsn);
    Ok(segs)
}

/// Return total on-disk bytes occupied by `.dpj` segment files in `dir`.
pub fn journal_dir_bytes(dir: &Path) -> u64 {
    list_segments(dir)
        .map(|segs| segs.iter().map(|s| s.size).sum())
        .unwrap_or(0)
}

pub(super) fn remove_segment_files(segs: &[SegmentFile]) -> Result<(), String> {
    for seg in segs {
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
    Ok(())
}

pub(super) fn segment_path(dir: &Path, first_lsn: Lsn) -> PathBuf {
    dir.join(format!("seg_{:016x}.dpj", first_lsn.0))
}

pub(super) fn read_trimmed_lsn(dir: &Path) -> Lsn {
    let p = dir.join(TRIMMED_LSN_FILE);
    match fs::read(&p) {
        Ok(bytes) if bytes.len() == 8 => Lsn(u64::from_le_bytes(bytes.try_into().unwrap())),
        _ => Lsn(0),
    }
}

pub(super) fn write_trimmed_lsn(dir: &Path, lsn: Lsn) -> Result<(), String> {
    let prev = read_trimmed_lsn(dir);
    if lsn <= prev {
        return Ok(());
    }
    let tmp = dir.join("trimmed_lsn.tmp");
    let dst = dir.join(TRIMMED_LSN_FILE);
    {
        let mut f = File::create(&tmp)
            .map_err(|e| format!("failed to create '{}': {e}", tmp.display()))?;
        f.write_all(&lsn.0.to_le_bytes())
            .map_err(|e| format!("failed to write '{}': {e}", tmp.display()))?;
        f.sync_all()
            .map_err(|e| format!("failed to fsync '{}': {e}", tmp.display()))?;
    }
    fs::rename(&tmp, &dst)
        .map_err(|e| format!("failed to rename '{}' -> '{}': {e}", tmp.display(), dst.display()))?;
    if let Ok(d) = File::open(dir) {
        let _ = d.sync_all(); // best-effort dir fsync after atomic rename
    }
    Ok(())
}

/// Read exactly `buf.len()` bytes; returns `Ok(false)` on clean EOF or short trailing read.
pub(super) fn read_exact_or_eof(file: &mut File, buf: &mut [u8]) -> Result<bool, String> {
    let mut filled = 0;
    while filled < buf.len() {
        match file.read(&mut buf[filled..]) {
            Ok(0) => return Ok(false),
            Ok(n) => filled += n,
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(format!("journal read error: {e}")),
        }
    }
    Ok(true)
}

pub(super) fn read_segment_header(
    file: &mut File,
    scratch: &mut Vec<u8>,
) -> Result<Option<(SegmentHeader, u64)>, String> {
    let mut prefix = [0u8; SEG_HEADER_PREFIX_LEN];
    if !read_exact_or_eof(file, &mut prefix)? {
        return Ok(None);
    }
    let body_len = u32::from_le_bytes(prefix[5..9].try_into().unwrap()) as usize;
    let Some(total) = SEG_HEADER_PREFIX_LEN.checked_add(body_len) else {
        return Ok(None);
    };
    scratch.clear();
    scratch.resize(total, 0);
    scratch[..SEG_HEADER_PREFIX_LEN].copy_from_slice(&prefix);
    if !read_exact_or_eof(file, &mut scratch[SEG_HEADER_PREFIX_LEN..total])? {
        return Ok(None);
    }
    let Ok((hdr, consumed)) = SegmentHeader::decode(scratch) else {
        return Ok(None);
    };
    Ok(Some((hdr, consumed as u64)))
}

pub(super) fn read_next_frame(
    file: &mut File,
    scratch: &mut Vec<u8>,
) -> Result<Option<(JournalFrame, u64)>, String> {
    let mut prefix = [0u8; FRAME_PREFIX_LEN];
    if !read_exact_or_eof(file, &mut prefix)? {
        return Ok(None);
    }
    let magic: [u8; 4] = prefix[0..4].try_into().unwrap();
    if magic != CHUNK_MAGIC && magic != FRAME_MAGIC {
        return Ok(None);
    }
    let body_len = u32::from_le_bytes(prefix[4..8].try_into().unwrap()) as usize;
    let Some(total) = FRAME_PREFIX_LEN.checked_add(body_len) else {
        return Ok(None);
    };
    scratch.clear();
    scratch.resize(total, 0);
    scratch[..FRAME_PREFIX_LEN].copy_from_slice(&prefix);
    if !read_exact_or_eof(file, &mut scratch[FRAME_PREFIX_LEN..total])? {
        return Ok(None);
    }
    let Ok((frame, consumed)) = JournalFrame::decode(scratch) else {
        return Ok(None);
    };
    Ok(Some((frame, consumed as u64)))
}

#[cfg(any(test, feature = "pg_test"))]
#[path = "tests.rs"]
mod journal_tests;
