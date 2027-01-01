//! Pure-Rust manifest-driven segmented journal reader enforcing gap-free LSN continuity.

use std::io::{ErrorKind, Read, Seek, SeekFrom};
use std::path::PathBuf;

use crate::ports::{DurableFs, JournalRead, JournalReader, OpenMode};
use crate::types::Lsn;
use crate::wire::{JournalFrame, JournalTxChunk, JournalTxRecord, SegmentMeta};

use super::{
    BoundedFrameRead, ManifestRead, VerifiedHeader, io_err, read_manifest,
    read_next_frame_bounded, read_verified_header, segment_path,
};

/// Default per-`read_after` payload budget (8 MiB).
pub const DEFAULT_READER_BATCH_BYTES: usize = 8 * 1024 * 1024;

enum PeekCommit {
    Committed(Lsn),
    Corrupt(String),
}

/// Verify CRC32 of all chunks and the terminating `DPJF` commit frame starting
/// at `tx_start` within `[tx_start..committed_bytes)`, rewinding `file` to `tx_start`.
fn peek_committed_tx_lsn(
    file: &mut (impl Read + Seek),
    tx_start: u64,
    committed_bytes: u64,
    scratch: &mut Vec<u8>,
) -> Result<PeekCommit, String> {
    file.seek(SeekFrom::Start(tx_start))
        .map_err(|e| format!("failed to seek journal segment: {e}"))?;
    let mut pos = tx_start;
    let outcome = loop {
        match read_next_frame_bounded(file, pos, committed_bytes, scratch)? {
            BoundedFrameRead::Frame(JournalFrame::Chunk(_), consumed) => pos += consumed,
            BoundedFrameRead::Frame(JournalFrame::Commit(rec), _) => {
                break PeekCommit::Committed(rec.commit_lsn);
            }
            BoundedFrameRead::CommittedEof => {
                break PeekCommit::Corrupt(
                    "uncommitted chunked transaction inside manifest committed_bytes".to_string(),
                );
            }
            BoundedFrameRead::Corrupt(err) => break PeekCommit::Corrupt(err),
        }
    };
    file.seek(SeekFrom::Start(tx_start))
        .map_err(|e| format!("failed to rewind journal segment: {e}"))?;
    Ok(outcome)
}

fn push_relation_payloads(payloads: Vec<Vec<u8>>, relations: &mut Vec<Vec<u8>>) {
    relations.extend(payloads.into_iter().filter(|r| r.first() == Some(&b'R')));
}

fn skip_chunks_through_commit(
    file: &mut (impl Read + Seek),
    start_pos: u64,
    committed_bytes: u64,
    scratch: &mut Vec<u8>,
    relations: &mut Vec<Vec<u8>>,
) -> Result<Option<u64>, String> {
    file.seek(SeekFrom::Start(start_pos))
        .map_err(|e| format!("failed to seek journal segment: {e}"))?;
    let mut pos = start_pos;
    while let BoundedFrameRead::Frame(frame, consumed) =
        read_next_frame_bounded(file, pos, committed_bytes, scratch)?
    {
        pos += consumed;
        match frame {
            JournalFrame::Chunk(chunk) => push_relation_payloads(chunk.payloads, relations),
            JournalFrame::Commit(rec) => {
                push_relation_payloads(rec.payloads, relations);
                return Ok(Some(pos));
            }
        }
    }
    Ok(None)
}

enum SegmentStop {
    EndOfSegment { offset: u64 },
    PausedAt { offset: u64 },
    FirstChunk {
        offset: u64,
        commit_lsn: Lsn,
        chunk: JournalTxChunk,
    },
    Corrupt { reason: String },
}

enum ChunkAction {
    Stop(SegmentStop),
    SkippedTo(u64),
}

#[allow(clippy::too_many_arguments)]
fn handle_chunk_frame(
    file: &mut (impl Read + Seek),
    frame_start: u64,
    pos: u64,
    committed_bytes: u64,
    after_lsn: Lsn,
    chunk: JournalTxChunk,
    has_prior_txs: bool,
    scratch: &mut Vec<u8>,
    relations: &mut Vec<Vec<u8>>,
) -> Result<ChunkAction, String> {
    if has_prior_txs {
        return Ok(ChunkAction::Stop(SegmentStop::PausedAt { offset: frame_start }));
    }
    match peek_committed_tx_lsn(file, frame_start, committed_bytes, scratch)? {
        PeekCommit::Corrupt(reason) => Ok(ChunkAction::Stop(SegmentStop::Corrupt { reason })),
        PeekCommit::Committed(commit_lsn) if commit_lsn <= after_lsn => {
            let Some(after_commit) =
                skip_chunks_through_commit(file, frame_start, committed_bytes, scratch, relations)?
            else {
                return Ok(ChunkAction::Stop(SegmentStop::Corrupt {
                    reason: "committed chunked tx vanished during skip".to_string(),
                }));
            };
            Ok(ChunkAction::SkippedTo(after_commit))
        }
        PeekCommit::Committed(commit_lsn) => {
            file.seek(SeekFrom::Start(pos))
                .map_err(|e| format!("failed to seek past first chunk: {e}"))?;
            Ok(ChunkAction::Stop(SegmentStop::FirstChunk {
                offset: pos,
                commit_lsn,
                chunk,
            }))
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn read_frames_bounded(
    file: &mut (impl Read + Seek),
    start_offset: u64,
    meta: &SegmentMeta,
    after_lsn: Lsn,
    max_txs: usize,
    byte_budget: usize,
    batch_bytes: &mut usize,
    scratch: &mut Vec<u8>,
    relations: &mut Vec<Vec<u8>>,
    txs: &mut Vec<JournalTxRecord>,
) -> Result<SegmentStop, String> {
    file.seek(SeekFrom::Start(start_offset))
        .map_err(|e| format!("failed to seek journal segment: {e}"))?;

    let mut pos = start_offset;
    let mut committed_offset = start_offset;
    let mut prev_lsn = Lsn::ZERO;

    while txs.len() < max_txs && *batch_bytes < byte_budget {
        let frame_start = pos;
        let (frame, consumed) = match read_next_frame_bounded(file, pos, meta.committed_bytes, scratch)? {
            BoundedFrameRead::CommittedEof => {
                return Ok(SegmentStop::EndOfSegment {
                    offset: committed_offset,
                });
            }
            BoundedFrameRead::Corrupt(reason) => return Ok(SegmentStop::Corrupt { reason }),
            BoundedFrameRead::Frame(f, c) => (f, c),
        };
        pos += consumed;
        match frame {
            JournalFrame::Chunk(chunk) => {
                match handle_chunk_frame(
                    file,
                    frame_start,
                    pos,
                    meta.committed_bytes,
                    after_lsn,
                    chunk,
                    !txs.is_empty(),
                    scratch,
                    relations,
                )? {
                    ChunkAction::Stop(stop) => return Ok(stop),
                    ChunkAction::SkippedTo(after_commit) => {
                        pos = after_commit;
                        committed_offset = after_commit;
                    }
                }
            }
            JournalFrame::Commit(rec) => {
                if rec.commit_lsn <= prev_lsn
                    || rec.commit_lsn < meta.first_commit_lsn
                    || rec.commit_lsn > meta.last_commit_lsn
                {
                    return Ok(SegmentStop::Corrupt {
                        reason: format!(
                            "commit_lsn {} violates segment seq={} bounds ({}..={})",
                            rec.commit_lsn, meta.seq, meta.first_commit_lsn, meta.last_commit_lsn
                        ),
                    });
                }
                prev_lsn = rec.commit_lsn;
                committed_offset = pos;
                if rec.commit_lsn <= after_lsn {
                    push_relation_payloads(rec.payloads, relations);
                    continue;
                }
                *batch_bytes += consumed as usize;
                txs.push(rec);
                if txs.len() >= max_txs || *batch_bytes >= byte_budget {
                    return Ok(SegmentStop::PausedAt {
                        offset: committed_offset,
                    });
                }
            }
        }
    }

    Ok(SegmentStop::PausedAt {
        offset: committed_offset,
    })
}

struct ActiveSegment<H> {
    epoch: u64,
    seq: u64,
    file: H,
    offset: u64,
}

/// Cursor-based local journal reader used independently per mounted streaming table.
pub struct SegmentedJournalReader<F: DurableFs> {
    fs: F,
    dir: PathBuf,
    byte_budget: usize,
    active_seg: Option<ActiveSegment<F::File>>,
    active_chunk_tx: Option<Lsn>,
    last_returned_lsn: Lsn,
    read_buf: Vec<u8>,
}

enum OpenedSeg<H> {
    Ready(H, u64),
    Early(JournalRead),
}

impl<F: DurableFs> SegmentedJournalReader<F> {
    pub fn new(fs: F, dir: PathBuf) -> Self {
        Self::with_byte_budget(fs, dir, DEFAULT_READER_BATCH_BYTES)
    }

    pub fn with_byte_budget(fs: F, dir: PathBuf, byte_budget: usize) -> Self {
        Self {
            fs,
            dir,
            byte_budget: byte_budget.max(1),
            active_seg: None,
            active_chunk_tx: None,
            last_returned_lsn: Lsn::ZERO,
            read_buf: Vec::new(),
        }
    }

    pub fn reset_cursor(&mut self) {
        self.active_seg = None;
        self.active_chunk_tx = None;
    }

    fn read_next_chunk_frame(
        &mut self,
        commit_lsn: Lsn,
        committed_bytes: u64,
    ) -> Result<JournalRead, String> {
        let Some(mut seg) = self.active_seg.take() else {
            self.active_chunk_tx = None;
            return Ok(JournalRead::Corrupt {
                reason: "chunked tx cursor lost active segment".to_string(),
            });
        };
        seg.file
            .seek(SeekFrom::Start(seg.offset))
            .map_err(|e| format!("failed to seek active chunk segment: {e}"))?;
        match read_next_frame_bounded(&mut seg.file, seg.offset, committed_bytes, &mut self.read_buf)? {
            BoundedFrameRead::CommittedEof => {
                self.reset_cursor();
                Ok(JournalRead::Corrupt {
                    reason: format!(
                        "unexpected EOF mid-chunked transaction (commit_lsn={commit_lsn})"
                    ),
                })
            }
            BoundedFrameRead::Corrupt(reason) => {
                self.reset_cursor();
                Ok(JournalRead::Corrupt { reason })
            }
            BoundedFrameRead::Frame(JournalFrame::Chunk(chunk), consumed) => {
                seg.offset += consumed;
                self.active_seg = Some(seg);
                Ok(JournalRead::TxChunk {
                    relations: Vec::new(),
                    commit_lsn,
                    chunk,
                })
            }
            BoundedFrameRead::Frame(JournalFrame::Commit(rec), consumed) => {
                if rec.commit_lsn != commit_lsn {
                    self.reset_cursor();
                    return Ok(JournalRead::Corrupt {
                        reason: format!(
                            "chunked tx commit_lsn mismatch ({} != {commit_lsn})",
                            rec.commit_lsn
                        ),
                    });
                }
                seg.offset += consumed;
                self.active_seg = Some(seg);
                self.active_chunk_tx = None;
                self.last_returned_lsn = rec.commit_lsn;
                Ok(JournalRead::Batch {
                    relations: Vec::new(),
                    txs: vec![rec],
                })
            }
        }
    }

    fn open_verified_segment(
        &mut self,
        epoch: u64,
        meta: &SegmentMeta,
        after_lsn: Lsn,
        relations: &mut Vec<Vec<u8>>,
    ) -> Result<OpenedSeg<F::File>, String> {
        let path = segment_path(&self.dir, meta.seq);
        let mut file = match self.fs.open(&path, OpenMode::Read) {
            Ok(f) => f,
            Err(e) if e.kind() == ErrorKind::NotFound => {
                self.reset_cursor();
                if let ManifestRead::Loaded(m2) = read_manifest(&self.fs, &self.dir)?
                    && after_lsn < m2.retained_after_lsn
                {
                    return Ok(OpenedSeg::Early(JournalRead::Trimmed {
                        earliest_lsn: m2.retained_after_lsn,
                    }));
                }
                return Ok(OpenedSeg::Early(JournalRead::Corrupt {
                    reason: format!(
                        "missing journal segment seq={} ('{}') referenced by journal_manifest",
                        meta.seq,
                        path.display()
                    ),
                }));
            }
            Err(e) => return Err(io_err("open", &path, &e)),
        };
        match read_verified_header(&mut file, epoch, meta, &mut self.read_buf)? {
            VerifiedHeader::Ok(hdr, hdr_end) => {
                relations.extend(hdr.relations);
                Ok(OpenedSeg::Ready(file, hdr_end))
            }
            VerifiedHeader::Corrupt(reason) => {
                self.reset_cursor();
                Ok(OpenedSeg::Early(JournalRead::Corrupt { reason }))
            }
        }
    }

    /// Read committed frames strictly after `after_lsn` up to `max_txs` and `self.byte_budget`.
    pub fn read_after_disk(&mut self, after_lsn: Lsn, max_txs: usize) -> Result<JournalRead, String> {
        let manifest = match read_manifest(&self.fs, &self.dir)? {
            ManifestRead::Loaded(m) => m,
            ManifestRead::Missing => {
                self.reset_cursor();
                return Ok(JournalRead::Corrupt {
                    reason: "journal_manifest missing".to_string(),
                });
            }
            ManifestRead::Corrupt(reason) => {
                self.reset_cursor();
                return Ok(JournalRead::Corrupt { reason });
            }
        };
        if after_lsn < manifest.retained_after_lsn {
            self.reset_cursor();
            return Ok(JournalRead::Trimmed {
                earliest_lsn: manifest.retained_after_lsn,
            });
        }
        if max_txs == 0 {
            return Ok(JournalRead::Empty);
        }

        if self.last_returned_lsn != after_lsn {
            self.reset_cursor();
        }
        let cached_pos = self.active_seg.as_ref().and_then(|seg| {
            (seg.epoch == manifest.epoch)
                .then(|| manifest.segments.iter().position(|m| m.seq == seg.seq))
                .flatten()
        });
        if cached_pos.is_none() {
            self.reset_cursor();
        }

        if let (Some(commit_lsn), Some(idx)) = (self.active_chunk_tx, cached_pos) {
            return self.read_next_chunk_frame(commit_lsn, manifest.segments[idx].committed_bytes);
        }
        if after_lsn >= manifest.durable_commit_lsn {
            self.last_returned_lsn = after_lsn;
            return Ok(JournalRead::Empty);
        }

        let mut resumed = cached_pos.and_then(|idx| {
            self.active_seg
                .take()
                .map(|seg| (idx, seg.file, seg.offset))
        });
        let start_idx = resumed
            .as_ref()
            .map_or_else(|| manifest.segments.partition_point(|m| m.last_commit_lsn <= after_lsn), |(idx, _, _)| *idx);

        let mut relations = Vec::new();
        let mut txs = Vec::new();
        let mut batch_bytes = 0usize;
        let mut next_active: Option<ActiveSegment<F::File>> = None;

        for (rel_idx, meta) in manifest.segments[start_idx..].iter().enumerate() {
            let cur_idx = start_idx + rel_idx;
            let (mut file, start_offset) = match resumed.take() {
                Some((idx, f, off)) if idx == cur_idx => (f, off),
                _ => match self.open_verified_segment(manifest.epoch, meta, after_lsn, &mut relations)? {
                    OpenedSeg::Ready(f, off) => (f, off),
                    OpenedSeg::Early(early) => return Ok(early),
                },
            };

            match read_frames_bounded(
                &mut file, start_offset, meta, after_lsn, max_txs,
                self.byte_budget, &mut batch_bytes, &mut self.read_buf, &mut relations, &mut txs,
            )? {
                SegmentStop::Corrupt { reason } => {
                    self.reset_cursor();
                    return Ok(JournalRead::Corrupt { reason });
                }
                SegmentStop::FirstChunk { offset, commit_lsn, chunk } => {
                    self.active_seg = Some(ActiveSegment { epoch: manifest.epoch, seq: meta.seq, file, offset });
                    self.active_chunk_tx = Some(commit_lsn);
                    self.last_returned_lsn = after_lsn;
                    return Ok(JournalRead::TxChunk { relations, commit_lsn, chunk });
                }
                SegmentStop::PausedAt { offset } => {
                    next_active = Some(ActiveSegment { epoch: manifest.epoch, seq: meta.seq, file, offset });
                    break;
                }
                SegmentStop::EndOfSegment { offset } => {
                    next_active = Some(ActiveSegment { epoch: manifest.epoch, seq: meta.seq, file, offset });
                }
            }

            if txs.len() >= max_txs || batch_bytes >= self.byte_budget {
                break;
            }
        }

        self.active_seg = next_active;
        self.active_chunk_tx = None;
        if let Some(last) = txs.last() {
            self.last_returned_lsn = last.commit_lsn;
            Ok(JournalRead::Batch { relations, txs })
        } else {
            self.last_returned_lsn = after_lsn;
            Ok(JournalRead::Empty)
        }
    }
}

impl<F: DurableFs> JournalReader for SegmentedJournalReader<F> {
    fn read_after(&mut self, after_lsn: Lsn, max_txs: usize) -> Result<JournalRead, String> {
        self.read_after_disk(after_lsn, max_txs)
    }

    fn wait_for_data_or_shutdown(&self, _known_lsn: Lsn, _timeout_ms: i64) -> bool {
        true
    }
}
