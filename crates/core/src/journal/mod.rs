//! Pure-Rust filesystem-backed segmented Change Journal (`journal_manifest` + `seg_<seq:016x>.dpj`).
//!
//! Enforces a single authoritative persistence model via [`JournalManifest`]:
//! 1. **Single source of truth**: `journal_manifest` (`DPJM` + CRC32, updated via
//!    locked atomic RMW + rename) owns the epoch, `retained_after_lsn`,
//!    `durable_commit_lsn`, `acked_safe_lsn`, and the gap-free `SegmentMeta` chain.
//! 2. **Proof-based continuity**: given any checkpoint `after_lsn`, continuity up
//!    to `durable_commit_lsn` holds iff `journal_manifest` is valid,
//!    `after_lsn >= retained_after_lsn`, and every required segment in the
//!    `(epoch, seq, prev_seq)` chain passes header + bounded frame CRC32 checks.
//! 3. **Uncommitted isolation**: readers and GC strictly bound segment access to
//!    `[0..meta.committed_bytes)`; uncommitted `DPJC` chunks and staging segments
//!    outside `journal_manifest` remain invisible and roll back deterministically.
//! 4. **Lock-serialized GC**: rolling GC trims only `sealed` prefix segments under
//!    `journal.lock`, advancing `retained_after_lsn` to `doomed.last().last_commit_lsn`
//!    before unlinking files so retained segments always satisfy `first_commit_lsn > retained_after_lsn`.

mod gc;
mod reader;
mod verify;
mod writer;

pub use gc::{GcPlan, SegmentedJournalAdmin, plan_gc};
pub use reader::{DEFAULT_READER_BATCH_BYTES, SegmentedJournalReader};
pub use writer::{JournalOpenReport, SegmentedJournalWriter};

use std::io::{self, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};

use crate::ports::{DurableFs, OpenMode};
use crate::types::Lsn;
use crate::wire::{
    CHUNK_MAGIC, FRAME_MAGIC, JOURNAL_VERSION, JournalFrame, JournalManifest, SEGMENT_MAGIC,
    SegmentHeader, SegmentMeta,
};

pub(super) const MANIFEST_FILE: &str = "journal_manifest";
pub(super) const MANIFEST_TMP_FILE: &str = "journal_manifest.tmp";
pub(super) const LOCK_FILE: &str = "journal.lock";
pub(super) const SEG_HEADER_PREFIX_LEN: usize = 13;
pub(super) const FRAME_PREFIX_LEN: usize = 12;

pub(super) enum ManifestRead {
    Loaded(JournalManifest),
    Missing,
    Corrupt(String),
}

pub(super) enum VerifiedHeader {
    Ok(SegmentHeader, u64),
    Corrupt(String),
}

pub(super) enum BoundedFrameRead {
    Frame(JournalFrame, u64),
    CommittedEof,
    Corrupt(String),
}

pub fn segment_path(dir: &Path, seq: u64) -> PathBuf {
    dir.join(format!("seg_{seq:016x}.dpj"))
}

pub(super) fn io_err(action: &str, path: &Path, e: &io::Error) -> String {
    format!("failed to {action} '{}': {e}", path.display())
}

pub(super) fn acquire_journal_lock<F: DurableFs>(fs: &F, dir: &Path) -> Result<F::Lock, String> {
    fs.create_dir_all(dir)
        .map_err(|e| io_err("create journal dir", dir, &e))?;
    let lock_path = dir.join(LOCK_FILE);
    fs.lock_exclusive(&lock_path)
        .map_err(|e| io_err("acquire journal lock", &lock_path, &e))
}

pub(super) fn read_manifest<F: DurableFs>(fs: &F, dir: &Path) -> Result<ManifestRead, String> {
    let path = dir.join(MANIFEST_FILE);
    let bytes = match fs.read_all(&path) {
        Ok(b) => b,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(ManifestRead::Missing),
        Err(e) => return Err(io_err("read", &path, &e)),
    };
    match JournalManifest::decode(&bytes) {
        Ok((m, consumed)) if consumed == bytes.len() => Ok(ManifestRead::Loaded(m)),
        Ok(_) => Ok(ManifestRead::Corrupt(
            "trailing bytes after journal_manifest payload".to_string(),
        )),
        Err(e) => Ok(ManifestRead::Corrupt(format!("journal_manifest corrupt: {e}"))),
    }
}

/// Read `retained_after_lsn` from `journal_manifest`, returning `None` if missing or corrupt.
pub fn read_retained_after_lsn<F: DurableFs>(fs: &F, dir: &Path) -> Option<Lsn> {
    match read_manifest(fs, dir) {
        Ok(ManifestRead::Loaded(m)) => Some(m.retained_after_lsn),
        _ => None,
    }
}

/// Atomically publish `manifest`: write + fsync temp file, rename, then fsync the
/// parent directory. Every step is mandatory; a failure leaves the on-disk
/// manifest in either its previous or its new state, never a torn one.
pub(super) fn write_manifest_locked<F: DurableFs>(
    fs: &F,
    dir: &Path,
    _lock: &F::Lock,
    manifest: &JournalManifest,
) -> Result<(), String> {
    manifest
        .validate()
        .map_err(|e| format!("refusing to write invalid journal_manifest: {e}"))?;
    let data = manifest.encode();
    let tmp = dir.join(MANIFEST_TMP_FILE);
    let dst = dir.join(MANIFEST_FILE);
    {
        let mut f = fs
            .open(&tmp, OpenMode::CreateTruncate)
            .map_err(|e| io_err("create", &tmp, &e))?;
        f.write_all(&data).map_err(|e| io_err("write", &tmp, &e))?;
        fs.sync_file(&mut f).map_err(|e| io_err("fsync", &tmp, &e))?;
    }
    fs.rename(&tmp, &dst)
        .map_err(|e| io_err("rename journal_manifest into", &dst, &e))?;
    fs.sync_dir(dir).map_err(|e| io_err("fsync journal dir", dir, &e))
}

fn read_dir_entries<F: DurableFs>(fs: &F, dir: &Path) -> Result<Vec<(String, u64)>, String> {
    match fs.list_dir(dir) {
        Ok(v) => Ok(v),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(io_err("read journal dir", dir, &e)),
    }
}

pub(super) fn has_non_lock_files<F: DurableFs>(fs: &F, dir: &Path) -> Result<bool, String> {
    Ok(read_dir_entries(fs, dir)?
        .iter()
        .any(|(s, _)| s != LOCK_FILE && s != MANIFEST_TMP_FILE))
}

pub(super) fn parse_segment_seq(name: &str) -> Option<u64> {
    let hex = name.strip_prefix("seg_")?.strip_suffix(".dpj")?;
    if hex.len() != 16 {
        return None;
    }
    u64::from_str_radix(hex, 16).ok()
}

/// Return total bytes occupied by `.dpj` segment files and `journal_manifest` in `dir`.
pub fn journal_dir_bytes<F: DurableFs>(fs: &F, dir: &Path) -> u64 {
    read_dir_entries(fs, dir)
        .map(|v| {
            v.iter()
                .filter(|(s, _)| s.ends_with(".dpj") || s == MANIFEST_FILE)
                .map(|(_, sz)| *sz)
                .sum()
        })
        .unwrap_or(0)
}

pub(super) fn remove_file_if_exists<F: DurableFs>(fs: &F, path: &Path) -> Result<(), String> {
    match fs.remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(io_err("remove", path, &e)),
    }
}

pub(super) fn sweep_unlisted_files<F: DurableFs>(
    fs: &F,
    dir: &Path,
    keep_seqs: &[u64],
) -> Result<Option<(PathBuf, u64, u64)>, String> {
    let mut removed_staging = None;
    for (s, size) in read_dir_entries(fs, dir)? {
        if s == LOCK_FILE || s == MANIFEST_FILE {
            continue;
        }
        if parse_segment_seq(&s).is_some_and(|seq| keep_seqs.contains(&seq)) {
            continue;
        }
        let path = dir.join(&s);
        remove_file_if_exists(fs, &path)?;
        if s.ends_with(".dpj") && size > 0 && removed_staging.is_none() {
            removed_staging = Some((path, size, 0));
        }
    }
    Ok(removed_staging)
}

pub(super) fn read_up_to_eof(file: &mut impl Read, buf: &mut [u8]) -> Result<usize, String> {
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

pub(super) fn read_verified_header(
    file: &mut impl Read,
    expected_epoch: u64,
    meta: &SegmentMeta,
    scratch: &mut Vec<u8>,
) -> Result<VerifiedHeader, String> {
    if meta.committed_bytes < SEG_HEADER_PREFIX_LEN as u64 {
        return Ok(VerifiedHeader::Corrupt("segment committed_bytes smaller than header".to_string()));
    }
    let mut prefix = [0u8; SEG_HEADER_PREFIX_LEN];
    let n = read_up_to_eof(file, &mut prefix)?;
    if n < SEG_HEADER_PREFIX_LEN {
        return Ok(VerifiedHeader::Corrupt("truncated segment header prefix".to_string()));
    }
    if prefix[..4] != SEGMENT_MAGIC {
        return Ok(VerifiedHeader::Corrupt("invalid segment header magic".to_string()));
    }
    if prefix[4] != JOURNAL_VERSION {
        return Ok(VerifiedHeader::Corrupt(format!("unsupported segment version {}", prefix[4])));
    }
    let body_len = u32::from_le_bytes(prefix[5..9].try_into().unwrap()) as usize;
    let Some(total) = SEG_HEADER_PREFIX_LEN.checked_add(body_len) else {
        return Ok(VerifiedHeader::Corrupt("segment header length overflow".to_string()));
    };
    if total as u64 > meta.committed_bytes {
        return Ok(VerifiedHeader::Corrupt("segment header exceeds committed_bytes".to_string()));
    }
    scratch.clear();
    scratch.resize(total, 0);
    scratch[..SEG_HEADER_PREFIX_LEN].copy_from_slice(&prefix);
    if read_up_to_eof(file, &mut scratch[SEG_HEADER_PREFIX_LEN..total])? < body_len {
        return Ok(VerifiedHeader::Corrupt("truncated segment header body".to_string()));
    }
    let (hdr, consumed) = match SegmentHeader::decode(scratch) {
        Ok(pair) => pair,
        Err(e) => return Ok(VerifiedHeader::Corrupt(e.to_string())),
    };
    if hdr.epoch != expected_epoch || hdr.seq != meta.seq || hdr.prev_seq != meta.prev_seq {
        return Ok(VerifiedHeader::Corrupt(format!(
            "segment chain mismatch: header (epoch={}, seq={}, prev={}) != manifest (epoch={}, seq={}, prev={})",
            hdr.epoch, hdr.seq, hdr.prev_seq, expected_epoch, meta.seq, meta.prev_seq
        )));
    }
    Ok(VerifiedHeader::Ok(hdr, consumed as u64))
}

pub(super) fn read_next_frame_bounded(
    file: &mut impl Read,
    pos: u64,
    committed_bytes: u64,
    scratch: &mut Vec<u8>,
) -> Result<BoundedFrameRead, String> {
    if pos == committed_bytes {
        return Ok(BoundedFrameRead::CommittedEof);
    }
    if pos > committed_bytes {
        return Ok(BoundedFrameRead::Corrupt("offset exceeded committed_bytes".to_string()));
    }
    let rem = committed_bytes - pos;
    if rem < FRAME_PREFIX_LEN as u64 {
        return Ok(BoundedFrameRead::Corrupt(format!("truncated committed frame prefix ({rem} bytes)")));
    }
    let mut prefix = [0u8; FRAME_PREFIX_LEN];
    if read_up_to_eof(file, &mut prefix)? < FRAME_PREFIX_LEN {
        return Ok(BoundedFrameRead::Corrupt("segment truncated below manifest committed_bytes".to_string()));
    }
    if prefix[..4] != CHUNK_MAGIC && prefix[..4] != FRAME_MAGIC {
        return Ok(BoundedFrameRead::Corrupt("invalid journal frame magic".to_string()));
    }
    let body_len = u32::from_le_bytes(prefix[4..8].try_into().unwrap()) as usize;
    let Some(total) = FRAME_PREFIX_LEN.checked_add(body_len) else {
        return Ok(BoundedFrameRead::Corrupt("journal frame length overflow".to_string()));
    };
    if total as u64 > rem {
        return Ok(BoundedFrameRead::Corrupt("committed frame extends past manifest committed_bytes".to_string()));
    }
    scratch.clear();
    scratch.resize(total, 0);
    scratch[..FRAME_PREFIX_LEN].copy_from_slice(&prefix);
    if read_up_to_eof(file, &mut scratch[FRAME_PREFIX_LEN..total])? < body_len {
        return Ok(BoundedFrameRead::Corrupt("segment truncated mid-frame below committed_bytes".to_string()));
    }
    match JournalFrame::decode(scratch) {
        Ok((frame, consumed)) => Ok(BoundedFrameRead::Frame(frame, consumed as u64)),
        Err(e) => Ok(BoundedFrameRead::Corrupt(e.to_string())),
    }
}

#[cfg(test)]
mod tests;
