//! Pure-Rust cursor-based segmented journal reader enforcing strict LSN continuity.

use std::fs::File;
use std::io::{ErrorKind, Seek, SeekFrom};
use std::path::PathBuf;

use crate::ports::{JournalRead, JournalReader};
use crate::types::Lsn;
use crate::wire::{JournalFrame, JournalTxChunk, JournalTxRecord};

use super::{
    FrameRead, HeaderRead, list_segments, read_next_frame, read_segment_header, read_trimmed_lsn,
};

/// Default per-`read_after` payload budget (8 MiB).
pub const DEFAULT_READER_BATCH_BYTES: usize = 8 * 1024 * 1024;

enum PeekCommit {
    Committed(Lsn),
    InFlight,
    Corrupt(String),
}

/// Verify CRC32 of all chunks and the terminating `DPJF` commit frame starting
/// at `tx_start`, returning its `commit_lsn` and rewinding `file` to `tx_start`.
fn peek_committed_tx_lsn(
    file: &mut File,
    tx_start: u64,
    is_final_seg: bool,
    scratch: &mut Vec<u8>,
) -> Result<PeekCommit, String> {
    file.seek(SeekFrom::Start(tx_start))
        .map_err(|e| format!("failed to seek journal segment: {e}"))?;
    let outcome = loop {
        match read_next_frame(file, scratch)? {
            FrameRead::Frame(JournalFrame::Chunk(_), _) => continue,
            FrameRead::Frame(JournalFrame::Commit(rec), _) => {
                break PeekCommit::Committed(rec.commit_lsn);
            }
            FrameRead::CleanEof { .. } => {
                if is_final_seg {
                    break PeekCommit::InFlight;
                }
                break PeekCommit::Corrupt(
                    "uncommitted chunked transaction in closed journal segment".to_string(),
                );
            }
            FrameRead::Corrupt(err) => break PeekCommit::Corrupt(err),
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
    file: &mut File,
    start_pos: u64,
    scratch: &mut Vec<u8>,
    relations: &mut Vec<Vec<u8>>,
) -> Result<Option<u64>, String> {
    file.seek(SeekFrom::Start(start_pos))
        .map_err(|e| format!("failed to seek journal segment: {e}"))?;
    let mut pos = start_pos;
    while let FrameRead::Frame(frame, consumed) = read_next_frame(file, scratch)? {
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
    /// Reached clean EOF of this segment; caller may proceed to the next segment.
    EndOfSegment { offset: u64 },
    /// Stopped mid-segment (hit `max_txs`, `byte_budget`, chunk boundary, or in-flight tail);
    /// caller MUST NOT advance to subsequent segments in this `read_after` call.
    PausedAt { offset: u64 },
    /// First chunk of a verified committed large transaction (`txs` is empty).
    FirstChunk {
        offset: u64,
        commit_lsn: Lsn,
        chunk: JournalTxChunk,
    },
    /// Detected framing or CRC32 corruption on disk.
    Corrupt { reason: String },
}

enum ChunkAction {
    Stop(SegmentStop),
    SkippedTo(u64),
}

#[allow(clippy::too_many_arguments)]
fn handle_chunk_frame(
    file: &mut File,
    frame_start: u64,
    pos: u64,
    is_final_seg: bool,
    after_lsn: Lsn,
    chunk: JournalTxChunk,
    has_prior_txs: bool,
    scratch: &mut Vec<u8>,
    relations: &mut Vec<Vec<u8>>,
) -> Result<ChunkAction, String> {
    if has_prior_txs {
        return Ok(ChunkAction::Stop(SegmentStop::PausedAt { offset: frame_start }));
    }
    match peek_committed_tx_lsn(file, frame_start, is_final_seg, scratch)? {
        PeekCommit::InFlight => Ok(ChunkAction::Stop(SegmentStop::PausedAt { offset: frame_start })),
        PeekCommit::Corrupt(reason) => Ok(ChunkAction::Stop(SegmentStop::Corrupt { reason })),
        PeekCommit::Committed(commit_lsn) if commit_lsn <= after_lsn => {
            let Some(after_commit) = skip_chunks_through_commit(file, frame_start, scratch, relations)? else {
                return Ok(ChunkAction::Stop(SegmentStop::Corrupt {
                    reason: "committed chunked tx vanished during skip".to_string(),
                }));
            };
            Ok(ChunkAction::SkippedTo(after_commit))
        }
        PeekCommit::Committed(commit_lsn) => {
            file.seek(SeekFrom::Start(pos))
                .map_err(|e| format!("failed to seek past first chunk: {e}"))?;
            Ok(ChunkAction::Stop(SegmentStop::FirstChunk { offset: pos, commit_lsn, chunk }))
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn read_frames_from_file(
    file: &mut File,
    start_offset: u64,
    is_final_seg: bool,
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

    while txs.len() < max_txs && *batch_bytes < byte_budget {
        let frame_start = pos;
        let (frame, consumed) = match read_next_frame(file, scratch)? {
            FrameRead::CleanEof { partial_bytes } if !is_final_seg && partial_bytes > 0 => {
                return Ok(SegmentStop::Corrupt {
                    reason: format!("truncated trailing frame ({partial_bytes} bytes) in closed segment"),
                });
            }
            FrameRead::CleanEof { .. } => return Ok(SegmentStop::EndOfSegment { offset: committed_offset }),
            FrameRead::Corrupt(reason) => return Ok(SegmentStop::Corrupt { reason }),
            FrameRead::Frame(f, c) => (f, c),
        };
        pos += consumed;
        match frame {
            JournalFrame::Chunk(chunk) => {
                match handle_chunk_frame(
                    file, frame_start, pos, is_final_seg, after_lsn, chunk, !txs.is_empty(), scratch, relations,
                )? {
                    ChunkAction::Stop(stop) => return Ok(stop),
                    ChunkAction::SkippedTo(after_commit) => {
                        pos = after_commit;
                        committed_offset = after_commit;
                    }
                }
            }
            JournalFrame::Commit(rec) => {
                committed_offset = pos;
                if rec.commit_lsn <= after_lsn {
                    push_relation_payloads(rec.payloads, relations);
                    continue;
                }
                *batch_bytes += consumed as usize;
                txs.push(rec);
                if txs.len() >= max_txs || *batch_bytes >= byte_budget {
                    return Ok(SegmentStop::PausedAt { offset: committed_offset });
                }
            }
        }
    }

    Ok(SegmentStop::PausedAt { offset: committed_offset })
}

struct ActiveSegment {
    first_lsn: Lsn,
    file: File,
    offset: u64,
}

/// Cursor-based local journal reader used independently per mounted streaming table.
pub struct SegmentedJournalReader {
    dir: PathBuf,
    byte_budget: usize,
    active_seg: Option<ActiveSegment>,
    active_chunk_tx: Option<Lsn>,
    last_returned_lsn: Lsn,
    read_buf: Vec<u8>,
}

impl SegmentedJournalReader {
    pub fn new(dir: PathBuf) -> Self {
        Self::with_byte_budget(dir, DEFAULT_READER_BATCH_BYTES)
    }

    pub fn with_byte_budget(dir: PathBuf, byte_budget: usize) -> Self {
        Self {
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

    fn read_next_chunk_frame(&mut self, commit_lsn: Lsn) -> Result<Option<JournalRead>, String> {
        let Some(mut seg) = self.active_seg.take() else {
            self.active_chunk_tx = None;
            return Ok(None);
        };
        seg.file
            .seek(SeekFrom::Start(seg.offset))
            .map_err(|e| format!("failed to seek active chunk segment: {e}"))?;
        match read_next_frame(&mut seg.file, &mut self.read_buf)? {
            FrameRead::CleanEof { .. } => {
                self.reset_cursor();
                Ok(Some(JournalRead::Corrupt {
                    reason: format!(
                        "unexpected EOF mid-chunked transaction (commit_lsn={commit_lsn})"
                    ),
                }))
            }
            FrameRead::Corrupt(reason) => {
                self.reset_cursor();
                Ok(Some(JournalRead::Corrupt { reason }))
            }
            FrameRead::Frame(frame, consumed) => {
                seg.offset += consumed;
                self.active_seg = Some(seg);
                match frame {
                    JournalFrame::Chunk(chunk) => Ok(Some(JournalRead::TxChunk {
                        relations: Vec::new(),
                        commit_lsn,
                        chunk,
                    })),
                    JournalFrame::Commit(rec) => {
                        self.active_chunk_tx = None;
                        self.last_returned_lsn = rec.commit_lsn;
                        Ok(Some(JournalRead::Batch {
                            relations: Vec::new(),
                            txs: vec![rec],
                        }))
                    }
                }
            }
        }
    }

    fn read_active_tail(
        &mut self,
        after_lsn: Lsn,
        max_txs: usize,
    ) -> Result<Option<JournalRead>, String> {
        if self.last_returned_lsn != after_lsn {
            self.active_chunk_tx = None;
            return Ok(None);
        }
        if let Some(commit_lsn) = self.active_chunk_tx {
            return self.read_next_chunk_frame(commit_lsn);
        }
        let Some(mut seg) = self.active_seg.take() else {
            return Ok(None);
        };
        let segs = list_segments(&self.dir)?;
        let has_newer = segs.iter().any(|s| s.first_lsn > seg.first_lsn);
        let mut relations = Vec::new();
        let mut txs = Vec::new();
        let mut batch_bytes = 0usize;
        match read_frames_from_file(
            &mut seg.file, seg.offset, !has_newer, after_lsn, max_txs,
            self.byte_budget, &mut batch_bytes, &mut self.read_buf, &mut relations, &mut txs,
        )? {
            SegmentStop::Corrupt { reason } => {
                self.reset_cursor();
                return Ok(Some(JournalRead::Corrupt { reason }));
            }
            SegmentStop::FirstChunk { offset, commit_lsn, chunk } => {
                seg.offset = offset;
                self.active_seg = Some(seg);
                self.active_chunk_tx = Some(commit_lsn);
                return Ok(Some(JournalRead::TxChunk { relations, commit_lsn, chunk }));
            }
            SegmentStop::PausedAt { offset } => {
                seg.offset = offset;
                self.active_seg = Some(seg);
                if let Some(last) = txs.last() {
                    self.last_returned_lsn = last.commit_lsn;
                    return Ok(Some(JournalRead::Batch { relations, txs }));
                }
                return Ok(Some(JournalRead::Empty));
            }
            SegmentStop::EndOfSegment { offset } => seg.offset = offset,
        }
        if let Some(last) = txs.last() {
            self.last_returned_lsn = last.commit_lsn;
            self.active_seg = Some(seg);
            return Ok(Some(JournalRead::Batch { relations, txs }));
        }
        let segs_after = list_segments(&self.dir)?;
        if !segs_after.iter().any(|s| s.first_lsn > seg.first_lsn) {
            self.active_seg = Some(seg);
            return Ok(Some(JournalRead::Empty));
        }
        Ok(None)
    }

    /// Read committed frames strictly after `after_lsn` up to `max_txs` and `self.byte_budget`.
    pub fn read_after_disk(&mut self, after_lsn: Lsn, max_txs: usize) -> Result<JournalRead, String> {
        let trimmed = read_trimmed_lsn(&self.dir);
        if trimmed > after_lsn {
            self.reset_cursor();
            return Ok(JournalRead::Trimmed { earliest_lsn: trimmed });
        }
        if max_txs == 0 {
            return Ok(JournalRead::Empty);
        }
        if let Some(res) = self.read_active_tail(after_lsn, max_txs)? {
            return Ok(res);
        }
        let segs = list_segments(&self.dir)?;
        if segs.is_empty() {
            self.reset_cursor();
            return Ok(JournalRead::Empty);
        }
        let trimmed = read_trimmed_lsn(&self.dir);
        if trimmed > after_lsn {
            self.reset_cursor();
            return Ok(JournalRead::Trimmed { earliest_lsn: trimmed });
        }
        let start_idx = segs.partition_point(|s| s.first_lsn <= after_lsn).saturating_sub(1);
        let mut relations = Vec::new();
        let mut txs = Vec::new();
        let mut batch_bytes = 0usize;
        let mut next_active: Option<ActiveSegment> = None;

        for (rel_idx, seg) in segs[start_idx..].iter().enumerate() {
            let is_final_seg = start_idx + rel_idx + 1 == segs.len();
            let mut file = match File::open(&seg.path) {
                Ok(f) => f,
                Err(e) if e.kind() == ErrorKind::NotFound => {
                    self.reset_cursor();
                    let t = read_trimmed_lsn(&self.dir).max(seg.first_lsn);
                    return Ok(JournalRead::Trimmed { earliest_lsn: t });
                }
                Err(e) => return Err(format!("failed to open '{}': {e}", seg.path.display())),
            };
            let (hdr, hdr_end) = match read_segment_header(&mut file, &mut self.read_buf)? {
                HeaderRead::Header(hdr, hdr_end) => (hdr, hdr_end),
                HeaderRead::CleanEof if is_final_seg => break,
                HeaderRead::CleanEof => {
                    self.reset_cursor();
                    return Ok(JournalRead::Corrupt {
                        reason: format!("truncated header in closed segment '{}'", seg.path.display()),
                    });
                }
                HeaderRead::Corrupt(reason) => {
                    self.reset_cursor();
                    return Ok(JournalRead::Corrupt { reason });
                }
            };
            relations.extend(hdr.relations);

            match read_frames_from_file(
                &mut file, hdr_end, is_final_seg, after_lsn, max_txs,
                self.byte_budget, &mut batch_bytes, &mut self.read_buf, &mut relations, &mut txs,
            )? {
                SegmentStop::Corrupt { reason } => {
                    self.reset_cursor();
                    return Ok(JournalRead::Corrupt { reason });
                }
                SegmentStop::FirstChunk { offset, commit_lsn, chunk } => {
                    self.active_seg = Some(ActiveSegment { first_lsn: seg.first_lsn, file, offset });
                    self.active_chunk_tx = Some(commit_lsn);
                    self.last_returned_lsn = after_lsn;
                    return Ok(JournalRead::TxChunk { relations, commit_lsn, chunk });
                }
                SegmentStop::PausedAt { offset } => {
                    next_active = Some(ActiveSegment { first_lsn: seg.first_lsn, file, offset });
                    break;
                }
                SegmentStop::EndOfSegment { offset } => {
                    next_active = Some(ActiveSegment { first_lsn: seg.first_lsn, file, offset });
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

impl JournalReader for SegmentedJournalReader {
    fn read_after(&mut self, after_lsn: Lsn, max_txs: usize) -> Result<JournalRead, String> {
        self.read_after_disk(after_lsn, max_txs)
    }

    fn wait_for_data_or_shutdown(&self, _known_lsn: Lsn, _timeout_ms: i64) -> bool {
        true
    }
}
