//! Cursor-based local journal reader used independently by each Pool Worker BGW.

use std::fs::File;
use std::io::{ErrorKind, Seek, SeekFrom};
use std::path::PathBuf;
use std::time::Duration;

use dogpaddle_core::ports::{JournalRead, JournalReader, JournalReaderFactory};
use dogpaddle_core::types::Lsn;
use dogpaddle_core::wire::{CHUNK_MAGIC, FRAME_MAGIC, JournalFrame, JournalTxChunk, JournalTxRecord};
use pgrx::bgworkers::BackgroundWorker;

use crate::kernel::shmem;

use super::{
    FRAME_PREFIX_LEN, READER_BATCH_BYTES, list_segments, read_exact_or_eof, read_next_frame,
    read_segment_header, read_trimmed_lsn,
};

/// Header-only lookahead: starting at a `DPJC` chunk frame, walk 12-byte frame
/// prefixes until the terminating `DPJF` commit frame and return its `commit_lsn`.
/// Always seeks back to `tx_start` before returning.
fn peek_committed_tx_lsn(file: &mut File, tx_start: u64) -> Result<Option<Lsn>, String> {
    let file_len = file
        .metadata()
        .map_err(|e| format!("failed to stat journal segment: {e}"))?
        .len();
    let mut pos = tx_start;
    let mut result = None;
    file.seek(SeekFrom::Start(pos))
        .map_err(|e| format!("failed to seek journal segment: {e}"))?;

    while pos + (FRAME_PREFIX_LEN as u64) <= file_len {
        let mut prefix = [0u8; FRAME_PREFIX_LEN];
        if !read_exact_or_eof(file, &mut prefix)? {
            break;
        }
        let magic: [u8; 4] = prefix[0..4].try_into().unwrap();
        let body_len = u32::from_le_bytes(prefix[4..8].try_into().unwrap()) as u64;
        let Some(frame_end) = pos
            .checked_add(FRAME_PREFIX_LEN as u64)
            .and_then(|v| v.checked_add(body_len))
        else {
            break;
        };
        if frame_end > file_len {
            break;
        }
        if magic == CHUNK_MAGIC {
            file.seek(SeekFrom::Start(frame_end))
                .map_err(|e| format!("failed to seek past journal chunk: {e}"))?;
            pos = frame_end;
            continue;
        }
        if magic == FRAME_MAGIC && body_len >= 8 {
            let mut lsn_bytes = [0u8; 8];
            if read_exact_or_eof(file, &mut lsn_bytes)? {
                result = Some(Lsn(u64::from_le_bytes(lsn_bytes)));
            }
        }
        break;
    }

    file.seek(SeekFrom::Start(tx_start))
        .map_err(|e| format!("failed to rewind journal segment: {e}"))?;
    Ok(result)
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
    while let Some((frame, consumed)) = read_next_frame(file, scratch)? {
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

enum FramesOutcome {
    Done {
        offset: u64,
    },
    FirstChunk {
        offset: u64,
        commit_lsn: Lsn,
        chunk: JournalTxChunk,
    },
}

enum ChunkStep {
    Return(FramesOutcome),
    SkippedTo(u64),
}

fn handle_chunk_frame(
    file: &mut File,
    frame_start: u64,
    pos: u64,
    after_lsn: Lsn,
    chunk: JournalTxChunk,
    scratch: &mut Vec<u8>,
    relations: &mut Vec<Vec<u8>>,
) -> Result<ChunkStep, String> {
    let Some(commit_lsn) = peek_committed_tx_lsn(file, frame_start)? else {
        // Uncommitted in-flight chunks remain invisible.
        return Ok(ChunkStep::Return(FramesOutcome::Done {
            offset: frame_start,
        }));
    };
    if commit_lsn <= after_lsn {
        let Some(after_commit) =
            skip_chunks_through_commit(file, frame_start, scratch, relations)?
        else {
            return Ok(ChunkStep::Return(FramesOutcome::Done {
                offset: frame_start,
            }));
        };
        return Ok(ChunkStep::SkippedTo(after_commit));
    }
    Ok(ChunkStep::Return(FramesOutcome::FirstChunk {
        offset: pos,
        commit_lsn,
        chunk,
    }))
}

#[allow(clippy::too_many_arguments)]
fn read_frames_from_file(
    file: &mut File,
    start_offset: u64,
    after_lsn: Lsn,
    max_txs: usize,
    scratch: &mut Vec<u8>,
    relations: &mut Vec<Vec<u8>>,
    txs: &mut Vec<JournalTxRecord>,
) -> Result<FramesOutcome, String> {
    file.seek(SeekFrom::Start(start_offset))
        .map_err(|e| format!("failed to seek journal segment: {e}"))?;

    let mut pos = start_offset;
    let mut committed_offset = start_offset;
    let mut batch_bytes = 0usize;

    while txs.len() < max_txs {
        let frame_start = pos;
        let Some((frame, consumed)) = read_next_frame(file, scratch)? else {
            break;
        };
        pos += consumed;
        match frame {
            JournalFrame::Chunk(chunk) => {
                if !txs.is_empty() {
                    // Flush normal batch first so the next call begins on this chunked tx.
                    return Ok(FramesOutcome::Done {
                        offset: frame_start,
                    });
                }
                match handle_chunk_frame(
                    file,
                    frame_start,
                    pos,
                    after_lsn,
                    chunk,
                    scratch,
                    relations,
                )? {
                    ChunkStep::Return(outcome) => return Ok(outcome),
                    ChunkStep::SkippedTo(after_commit) => {
                        pos = after_commit;
                        committed_offset = after_commit;
                    }
                }
            }
            JournalFrame::Commit(rec) => {
                committed_offset = pos;
                batch_bytes += consumed as usize;
                if rec.commit_lsn <= after_lsn {
                    push_relation_payloads(rec.payloads, relations);
                    continue;
                }
                txs.push(rec);
                if batch_bytes >= READER_BATCH_BYTES {
                    break;
                }
            }
        }
    }

    Ok(FramesOutcome::Done {
        offset: committed_offset,
    })
}

struct ActiveSegment {
    first_lsn: Lsn,
    file: File,
    offset: u64,
}

/// Cursor-based local journal reader used independently by each View Worker BGW.
///
/// Keeps the active segment `File` open so steady-state polling reads only newly
/// appended frames within a bounded memory budget, short-circuiting completely
/// via shared memory when no new commit has been flushed.
pub struct FsJournalReader {
    dir: PathBuf,
    active_seg: Option<ActiveSegment>,
    active_chunk_tx: Option<Lsn>,
    last_returned_lsn: Lsn,
    read_buf: Vec<u8>,
}

impl FsJournalReader {
    pub fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            active_seg: None,
            active_chunk_tx: None,
            last_returned_lsn: Lsn::ZERO,
            read_buf: Vec::new(),
        }
    }

    fn reset_cursor(&mut self) {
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
        let Some((frame, consumed)) = read_next_frame(&mut seg.file, &mut self.read_buf)? else {
            self.active_chunk_tx = None;
            return Ok(None);
        };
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
        let mut relations = Vec::new();
        let mut txs = Vec::new();
        match read_frames_from_file(
            &mut seg.file,
            seg.offset,
            after_lsn,
            max_txs,
            &mut self.read_buf,
            &mut relations,
            &mut txs,
        )? {
            FramesOutcome::FirstChunk {
                offset,
                commit_lsn,
                chunk,
            } => {
                seg.offset = offset;
                self.active_seg = Some(seg);
                self.active_chunk_tx = Some(commit_lsn);
                return Ok(Some(JournalRead::TxChunk {
                    relations,
                    commit_lsn,
                    chunk,
                }));
            }
            FramesOutcome::Done { offset } => {
                seg.offset = offset;
            }
        }
        if !txs.is_empty() {
            self.last_returned_lsn = txs.last().unwrap().commit_lsn;
            self.active_seg = Some(seg);
            return Ok(Some(JournalRead::Batch { relations, txs }));
        }
        let segs = list_segments(&self.dir)?;
        if !segs.iter().any(|s| s.first_lsn > seg.first_lsn) {
            self.active_seg = Some(seg);
            return Ok(Some(JournalRead::Empty));
        }
        Ok(None)
    }
}

impl JournalReader for FsJournalReader {
    fn read_after(&mut self, after_lsn: Lsn, max_txs: usize) -> Result<JournalRead, String> {
        if max_txs == 0 {
            return Ok(JournalRead::Empty);
        }

        // Zero-syscall fast path when Decoder has not flushed beyond `after_lsn`.
        let flushed = Lsn(shmem::journal_flushed_lsn());
        if flushed > Lsn::ZERO && flushed <= after_lsn {
            return Ok(JournalRead::Empty);
        }

        let trimmed = read_trimmed_lsn(&self.dir);
        if trimmed > after_lsn {
            self.reset_cursor();
            return Ok(JournalRead::Trimmed {
                earliest_lsn: trimmed,
            });
        }

        if let Some(res) = self.read_active_tail(after_lsn, max_txs)? {
            return Ok(res);
        }

        let segs = list_segments(&self.dir)?;
        if segs.is_empty() {
            self.reset_cursor();
            return Ok(JournalRead::Empty);
        }

        // Re-check trim watermark before opening segments in case GC raced with us.
        let trimmed = read_trimmed_lsn(&self.dir);
        if trimmed > after_lsn {
            self.reset_cursor();
            return Ok(JournalRead::Trimmed {
                earliest_lsn: trimmed,
            });
        }

        let start_idx = match segs.partition_point(|s| s.first_lsn <= after_lsn) {
            0 => 0,
            i => i - 1,
        };

        let mut relations = Vec::new();
        let mut txs = Vec::new();
        let mut next_active: Option<ActiveSegment> = None;

        for seg in &segs[start_idx..] {
            let mut file = match File::open(&seg.path) {
                Ok(f) => f,
                Err(e) if e.kind() == ErrorKind::NotFound => {
                    self.reset_cursor();
                    let t = read_trimmed_lsn(&self.dir).max(seg.first_lsn);
                    return Ok(JournalRead::Trimmed { earliest_lsn: t });
                }
                Err(e) => return Err(format!("failed to open '{}': {e}", seg.path.display())),
            };

            let Some((hdr, hdr_end)) = read_segment_header(&mut file, &mut self.read_buf)? else {
                break;
            };
            relations.extend(hdr.relations);

            let pos = match read_frames_from_file(
                &mut file,
                hdr_end,
                after_lsn,
                max_txs,
                &mut self.read_buf,
                &mut relations,
                &mut txs,
            )? {
                FramesOutcome::FirstChunk {
                    offset,
                    commit_lsn,
                    chunk,
                } => {
                    self.active_seg = Some(ActiveSegment {
                        first_lsn: seg.first_lsn,
                        file,
                        offset,
                    });
                    self.active_chunk_tx = Some(commit_lsn);
                    self.last_returned_lsn = after_lsn;
                    return Ok(JournalRead::TxChunk {
                        relations,
                        commit_lsn,
                        chunk,
                    });
                }
                FramesOutcome::Done { offset } => offset,
            };

            next_active = Some(ActiveSegment {
                first_lsn: seg.first_lsn,
                file,
                offset: pos,
            });

            if txs.len() >= max_txs {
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

    fn wait_for_data_or_shutdown(&self, known_lsn: Lsn, timeout_ms: i64) -> bool {
        if shmem::journal_flushed_lsn() > known_lsn.0 {
            return !BackgroundWorker::sigterm_received();
        }
        let ms = timeout_ms.clamp(10, 500) as u64;
        BackgroundWorker::wait_latch(Some(Duration::from_millis(ms)))
    }
}

/// Factory opening independent [`FsJournalReader`] cursors inside a Pool Worker.
#[derive(Debug, Clone)]
pub struct FsJournalReaderFactory {
    dir: PathBuf,
}

impl FsJournalReaderFactory {
    pub fn new(dir: PathBuf) -> Self {
        Self { dir }
    }
}

impl JournalReaderFactory for FsJournalReaderFactory {
    type Reader = FsJournalReader;

    fn open_reader(&self) -> Self::Reader {
        FsJournalReader::new(self.dir.clone())
    }

    fn wait_for_data_or_shutdown(&self, min_known_lsn: Lsn, timeout_ms: i64) -> bool {
        if shmem::journal_flushed_lsn() > min_known_lsn.0 {
            return !BackgroundWorker::sigterm_received();
        }
        let ms = timeout_ms.clamp(10, 500) as u64;
        BackgroundWorker::wait_latch(Some(Duration::from_millis(ms)))
    }
}

