//! On-disk segment header and bounded committed-frame verification during journal recovery.

use std::io::{ErrorKind, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use crate::ports::{DurableFs, OpenMode};
use crate::types::Lsn;
use crate::wire::{JournalFrame, SegmentMeta};

use super::{
    BoundedFrameRead, VerifiedHeader, io_err, read_next_frame_bounded, read_verified_header,
    segment_path,
};

pub(super) enum VerifiedTail<H> {
    Clean(Option<(H, u64)>, Option<(PathBuf, u64, u64)>),
    Corrupt(String),
}

fn verify_committed_frames(
    file: &mut impl Read,
    hdr_end: u64,
    meta: &SegmentMeta,
    prev_lsn: &mut Lsn,
    scratch: &mut Vec<u8>,
) -> Result<Option<String>, String> {
    let mut pos = hdr_end;
    let mut commits = 0u64;
    let mut first_seen: Option<Lsn> = None;
    let mut pending_chunks = false;

    loop {
        match read_next_frame_bounded(file, pos, meta.committed_bytes, scratch)? {
            BoundedFrameRead::CommittedEof => break,
            BoundedFrameRead::Corrupt(reason) => return Ok(Some(reason)),
            BoundedFrameRead::Frame(JournalFrame::Chunk(_), consumed) => {
                pos += consumed;
                pending_chunks = true;
            }
            BoundedFrameRead::Frame(JournalFrame::Commit(rec), consumed) => {
                pos += consumed;
                if rec.commit_lsn <= *prev_lsn {
                    return Ok(Some(format!(
                        "non-monotonic commit_lsn {} <= {} in seq={}",
                        rec.commit_lsn, *prev_lsn, meta.seq
                    )));
                }
                if first_seen.is_none() {
                    first_seen = Some(rec.commit_lsn);
                }
                *prev_lsn = rec.commit_lsn;
                commits += 1;
                pending_chunks = false;
            }
        }
    }

    if pending_chunks || commits != meta.tx_count {
        return Ok(Some(format!(
            "segment seq={} commit count/chunk mismatch (commits={commits}, expected={}, pending_chunks={pending_chunks})",
            meta.seq, meta.tx_count
        )));
    }
    if first_seen != Some(meta.first_commit_lsn) || *prev_lsn != meta.last_commit_lsn {
        return Ok(Some(format!(
            "segment seq={} commit LSN bounds ({:?}..={}) != manifest ({}..={})",
            meta.seq, first_seen, *prev_lsn, meta.first_commit_lsn, meta.last_commit_lsn
        )));
    }
    Ok(None)
}

pub(super) fn verify_one_segment<F: DurableFs>(
    fs: &F,
    dir: &Path,
    epoch: u64,
    meta: &SegmentMeta,
    is_tail: bool,
    prev_lsn: &mut Lsn,
    scratch: &mut Vec<u8>,
) -> Result<VerifiedTail<F::File>, String> {
    let path = segment_path(dir, meta.seq);
    let mode = if !meta.sealed && is_tail { OpenMode::ReadWrite } else { OpenMode::Read };
    let mut file = match fs.open(&path, mode) {
        Ok(f) => f,
        Err(e) if e.kind() == ErrorKind::NotFound => {
            return Ok(VerifiedTail::Corrupt(format!(
                "missing segment seq={} ('{}') referenced by journal_manifest",
                meta.seq,
                path.display()
            )));
        }
        Err(e) => return Err(io_err("open", &path, &e)),
    };
    let file_len = fs.file_len(&mut file).map_err(|e| io_err("stat", &path, &e))?;
    if file_len < meta.committed_bytes {
        return Ok(VerifiedTail::Corrupt(format!(
            "segment seq={} truncated ({file_len} < {})",
            meta.seq, meta.committed_bytes
        )));
    }
    if meta.sealed && file_len != meta.committed_bytes {
        return Ok(VerifiedTail::Corrupt(format!(
            "sealed segment seq={} size mismatch ({file_len} != {})",
            meta.seq, meta.committed_bytes
        )));
    }
    let hdr_end = match read_verified_header(&mut file, epoch, meta, scratch)? {
        VerifiedHeader::Ok(_, end) => end,
        VerifiedHeader::Corrupt(reason) => return Ok(VerifiedTail::Corrupt(reason)),
    };
    if let Some(reason) = verify_committed_frames(&mut file, hdr_end, meta, prev_lsn, scratch)? {
        return Ok(VerifiedTail::Corrupt(reason));
    }
    if meta.sealed || !is_tail {
        return Ok(VerifiedTail::Clean(None, None));
    }

    let mut trunc = None;
    if file_len > meta.committed_bytes {
        fs.set_len(&mut file, meta.committed_bytes)
            .map_err(|e| io_err("truncate tail segment", &path, &e))?;
        fs.sync_file(&mut file)
            .map_err(|e| io_err("fsync truncated tail segment", &path, &e))?;
        trunc = Some((path, file_len, meta.committed_bytes));
    }
    file.seek(SeekFrom::Start(meta.committed_bytes))
        .map_err(|e| format!("failed to seek tail segment: {e}"))?;
    Ok(VerifiedTail::Clean(Some((file, meta.committed_bytes)), trunc))
}
