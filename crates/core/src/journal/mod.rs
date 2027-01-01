//! Pure-Rust filesystem-backed segmented Change Journal (`seg_<first_lsn>.dpj`).
//!
//! Enforces the five core journal invariants without any PostgreSQL dependency:
//! 1. **Durable LSN**: `flushed_lsn` advances strictly on `fsync`ed `Commit` frames
//!    (never from speculative segment headers or uncommitted chunks).
//! 2. **Reader continuity**: hitting `max_txs`, the byte budget, or a chunk boundary
//!    pauses inside the current segment and never skips remaining segment frames.
//! 3. **Transaction atomicity**: streamed `DPJC` chunks stay invisible until their
//!    terminating `DPJF` commit frame is durable, and abort cleanly on interruption.
//! 4. **Recovery**: `reconcile_acked_lsn` verifies continuity up to PostgreSQL's
//!    `confirmed_flush_lsn`; any unrecoverable gap advances `trimmed_lsn` to force
//!    deterministic cold-start resyncs.
//! 5. **ACK discipline**: idle WAL advances past `flushed_lsn` are persisted in
//!    `journal_watermark` before acknowledging PostgreSQL.

mod gc;
mod reader;
mod writer;

pub use gc::{SegmentedJournalAdmin, plan_gc};
pub use reader::{DEFAULT_READER_BATCH_BYTES, SegmentedJournalReader};
pub use writer::{JournalOpenReport, SegmentedJournalWriter};

use std::fs::{self, File};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};

use crate::types::Lsn;
use crate::wire::{
    CHUNK_MAGIC, FRAME_MAGIC, JOURNAL_VERSION, JournalFrame, SEGMENT_MAGIC, SegmentHeader, crc32,
};

pub(super) const TRIMMED_LSN_FILE: &str = "trimmed_lsn";
pub(super) const WATERMARK_FILE: &str = "journal_watermark";
pub(super) const SEG_HEADER_PREFIX_LEN: usize = 13;
pub(super) const FRAME_PREFIX_LEN: usize = 12;

/// Metadata for one on-disk `.dpj` segment file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentFile {
    pub first_lsn: Lsn,
    pub path: PathBuf,
    pub size: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct JournalWatermark {
    pub(super) commit_lsn: Lsn,
    pub(super) safe_lsn: Lsn,
}

pub(super) enum HeaderRead {
    Header(SegmentHeader, u64),
    CleanEof,
    Corrupt(String),
}

pub(super) enum FrameRead {
    Frame(JournalFrame, u64),
    CleanEof { partial_bytes: usize },
    Corrupt(String),
}

pub fn list_segments(dir: &Path) -> Result<Vec<SegmentFile>, String> {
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

pub fn segment_path(dir: &Path, first_lsn: Lsn) -> PathBuf {
    dir.join(format!("seg_{:016x}.dpj", first_lsn.0))
}

fn atomic_write_file(dir: &Path, tmp_name: &str, dst_name: &str, data: &[u8]) -> Result<(), String> {
    fs::create_dir_all(dir)
        .map_err(|e| format!("failed to create journal dir '{}': {e}", dir.display()))?;
    let tmp = dir.join(tmp_name);
    let dst = dir.join(dst_name);
    {
        let mut f = File::create(&tmp)
            .map_err(|e| format!("failed to create '{}': {e}", tmp.display()))?;
        f.write_all(data)
            .map_err(|e| format!("failed to write '{}': {e}", tmp.display()))?;
        f.sync_all()
            .map_err(|e| format!("failed to fsync '{}': {e}", tmp.display()))?;
    }
    fs::rename(&tmp, &dst)
        .map_err(|e| format!("failed to rename '{}' -> '{}': {e}", tmp.display(), dst.display()))?;
    if let Ok(d) = File::open(dir) {
        let _ = d.sync_all(); // best-effort parent directory fsync after atomic rename
    }
    Ok(())
}

pub fn read_trimmed_lsn(dir: &Path) -> Lsn {
    let p = dir.join(TRIMMED_LSN_FILE);
    match fs::read(&p) {
        Ok(bytes) if bytes.len() == 8 => Lsn(u64::from_le_bytes(bytes.try_into().unwrap())),
        _ => Lsn::ZERO,
    }
}

pub(super) fn write_trimmed_lsn(dir: &Path, lsn: Lsn) -> Result<(), String> {
    let prev = read_trimmed_lsn(dir);
    if lsn <= prev {
        return Ok(());
    }
    atomic_write_file(dir, "trimmed_lsn.tmp", TRIMMED_LSN_FILE, &lsn.0.to_le_bytes())
}

pub(super) fn read_watermark(dir: &Path) -> Option<JournalWatermark> {
    let bytes = fs::read(dir.join(WATERMARK_FILE)).ok()?;
    if bytes.len() != 20 {
        return None;
    }
    let expected_crc = u32::from_le_bytes(bytes[16..20].try_into().unwrap());
    if crc32(&bytes[..16]) != expected_crc {
        return None;
    }
    Some(JournalWatermark {
        commit_lsn: Lsn(u64::from_le_bytes(bytes[0..8].try_into().unwrap())),
        safe_lsn: Lsn(u64::from_le_bytes(bytes[8..16].try_into().unwrap())),
    })
}

pub(super) fn write_watermark(dir: &Path, wm: JournalWatermark) -> Result<(), String> {
    let mut buf = [0u8; 20];
    buf[0..8].copy_from_slice(&wm.commit_lsn.0.to_le_bytes());
    buf[8..16].copy_from_slice(&wm.safe_lsn.0.to_le_bytes());
    let checksum = crc32(&buf[..16]);
    buf[16..20].copy_from_slice(&checksum.to_le_bytes());
    atomic_write_file(dir, "journal_watermark.tmp", WATERMARK_FILE, &buf)
}

/// Fill up to `buf.len()` bytes until EOF, returning the exact byte count read.
pub(super) fn read_up_to_eof(file: &mut File, buf: &mut [u8]) -> Result<usize, String> {
    let mut filled = 0;
    while filled < buf.len() {
        match file.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(format!("journal read error: {e}")),
        }
    }
    Ok(filled)
}

pub(super) fn read_segment_header(
    file: &mut File,
    scratch: &mut Vec<u8>,
) -> Result<HeaderRead, String> {
    let mut prefix = [0u8; SEG_HEADER_PREFIX_LEN];
    let n = read_up_to_eof(file, &mut prefix)?;
    if n == 0 {
        return Ok(HeaderRead::CleanEof);
    }
    let mlen = n.min(4);
    if prefix[..mlen] != SEGMENT_MAGIC[..mlen] {
        return Ok(HeaderRead::Corrupt("invalid segment header magic".to_string()));
    }
    if n < SEG_HEADER_PREFIX_LEN {
        return Ok(HeaderRead::CleanEof);
    }
    if prefix[4] != JOURNAL_VERSION {
        return Ok(HeaderRead::Corrupt(format!(
            "unsupported journal segment version {}",
            prefix[4]
        )));
    }
    let body_len = u32::from_le_bytes(prefix[5..9].try_into().unwrap()) as usize;
    let Some(total) = SEG_HEADER_PREFIX_LEN.checked_add(body_len) else {
        return Ok(HeaderRead::Corrupt("segment header length overflow".to_string()));
    };
    scratch.clear();
    scratch.resize(total, 0);
    scratch[..SEG_HEADER_PREFIX_LEN].copy_from_slice(&prefix);
    let body_read = read_up_to_eof(file, &mut scratch[SEG_HEADER_PREFIX_LEN..total])?;
    if body_read < body_len {
        return Ok(HeaderRead::CleanEof);
    }
    match SegmentHeader::decode(scratch) {
        Ok((hdr, consumed)) => Ok(HeaderRead::Header(hdr, consumed as u64)),
        Err(e) => Ok(HeaderRead::Corrupt(e.to_string())),
    }
}

pub(super) fn read_next_frame(
    file: &mut File,
    scratch: &mut Vec<u8>,
) -> Result<FrameRead, String> {
    let mut prefix = [0u8; FRAME_PREFIX_LEN];
    let n = read_up_to_eof(file, &mut prefix)?;
    if n == 0 {
        return Ok(FrameRead::CleanEof { partial_bytes: 0 });
    }
    let mlen = n.min(4);
    if prefix[..mlen] != CHUNK_MAGIC[..mlen] && prefix[..mlen] != FRAME_MAGIC[..mlen] {
        return Ok(FrameRead::Corrupt("invalid journal frame magic".to_string()));
    }
    if n < FRAME_PREFIX_LEN {
        return Ok(FrameRead::CleanEof { partial_bytes: n });
    }
    let body_len = u32::from_le_bytes(prefix[4..8].try_into().unwrap()) as usize;
    let Some(total) = FRAME_PREFIX_LEN.checked_add(body_len) else {
        return Ok(FrameRead::Corrupt("journal frame length overflow".to_string()));
    };
    scratch.clear();
    scratch.resize(total, 0);
    scratch[..FRAME_PREFIX_LEN].copy_from_slice(&prefix);
    let body_read = read_up_to_eof(file, &mut scratch[FRAME_PREFIX_LEN..total])?;
    if body_read < body_len {
        return Ok(FrameRead::CleanEof {
            partial_bytes: FRAME_PREFIX_LEN + body_read,
        });
    }
    match JournalFrame::decode(scratch) {
        Ok((frame, consumed)) => Ok(FrameRead::Frame(frame, consumed as u64)),
        Err(e) => Ok(FrameRead::Corrupt(e.to_string())),
    }
}

#[cfg(test)]
mod tests;
