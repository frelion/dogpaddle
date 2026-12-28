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

use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use dogpaddle_core::ports::{
    JournalAdmin, JournalGcReport, JournalRead, JournalReader, JournalReaderFactory, JournalWriter,
};
use dogpaddle_core::types::Lsn;
use dogpaddle_core::wire::{
    CHUNK_MAGIC, FRAME_MAGIC, JournalFrame, JournalTxChunk, JournalTxRecord, SegmentHeader,
};
use pgrx::bgworkers::BackgroundWorker;

use crate::kernel::shmem;

const TRIMMED_LSN_FILE: &str = "trimmed_lsn";
const READER_BATCH_BYTES: usize = 8 * 1024 * 1024;
const SEG_HEADER_PREFIX_LEN: usize = 13;
const FRAME_PREFIX_LEN: usize = 12;

#[derive(Debug, Clone)]
struct SegmentFile {
    first_lsn: Lsn,
    path: PathBuf,
    size: u64,
}

fn list_segments(dir: &Path) -> Result<Vec<SegmentFile>, String> {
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

fn segment_path(dir: &Path, first_lsn: Lsn) -> PathBuf {
    dir.join(format!("seg_{:016x}.dpj", first_lsn.0))
}

fn read_trimmed_lsn(dir: &Path) -> Lsn {
    let p = dir.join(TRIMMED_LSN_FILE);
    match fs::read(&p) {
        Ok(bytes) if bytes.len() == 8 => Lsn(u64::from_le_bytes(bytes.try_into().unwrap())),
        _ => Lsn(0),
    }
}

fn write_trimmed_lsn(dir: &Path, lsn: Lsn) -> Result<(), String> {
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
fn read_exact_or_eof(file: &mut File, buf: &mut [u8]) -> Result<bool, String> {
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

fn read_segment_header(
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

fn read_next_frame(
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

fn merge_chunks_into_commit(chunks: &mut Vec<JournalTxChunk>, rec: &mut JournalTxRecord) {
    if chunks.is_empty() {
        return;
    }
    let mut merged_ids: Vec<u32> = Vec::new();
    let mut merged_payloads: Vec<Vec<u8>> = Vec::new();
    for chunk in chunks.drain(..) {
        merged_ids.extend(chunk.rel_ids);
        merged_payloads.extend(chunk.payloads);
    }
    merged_ids.append(&mut rec.rel_ids);
    merged_ids.sort_unstable();
    merged_ids.dedup();
    merged_payloads.append(&mut rec.payloads);
    rec.rel_ids = merged_ids;
    rec.payloads = merged_payloads;
}

fn read_frames_from_file(
    file: &mut File,
    start_offset: u64,
    after_lsn: Lsn,
    max_txs: usize,
    scratch: &mut Vec<u8>,
    relations: &mut Vec<Vec<u8>>,
    txs: &mut Vec<JournalTxRecord>,
) -> Result<u64, String> {
    file.seek(SeekFrom::Start(start_offset))
        .map_err(|e| format!("failed to seek journal segment: {e}"))?;

    let mut pos = start_offset;
    let mut committed_offset = start_offset;
    let mut batch_bytes = 0usize;
    let mut pending_chunks: Vec<JournalTxChunk> = Vec::new();

    while txs.len() < max_txs {
        let Some((frame, consumed)) = read_next_frame(file, scratch)? else {
            break;
        };
        pos += consumed;
        match frame {
            JournalFrame::Chunk(chunk) => {
                batch_bytes += consumed as usize;
                pending_chunks.push(chunk);
            }
            JournalFrame::Commit(mut rec) => {
                committed_offset = pos;
                batch_bytes += consumed as usize;
                if rec.commit_lsn <= after_lsn {
                    for chunk in pending_chunks.drain(..) {
                        relations.extend(
                            chunk.payloads.into_iter().filter(|r| r.first() == Some(&b'R')),
                        );
                    }
                    relations.extend(
                        rec.payloads.into_iter().filter(|r| r.first() == Some(&b'R')),
                    );
                    continue;
                }
                merge_chunks_into_commit(&mut pending_chunks, &mut rec);
                txs.push(rec);
                if batch_bytes >= READER_BATCH_BYTES {
                    break;
                }
            }
        }
    }

    Ok(committed_offset)
}

/// Append-only disk journal writer owned by the single Decoder BGW.
pub struct FsJournalWriter {
    dir: PathBuf,
    segment_bytes: u64,
    flushed_lsn: Lsn,
    current_file: Option<File>,
    current_size: u64,
    committed_size: u64,
    in_streamed_tx: bool,
}

impl FsJournalWriter {
    fn recover_tail_segment(
        path: &Path,
        flushed_lsn: &mut Lsn,
    ) -> Result<Option<(File, u64)>, String> {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .map_err(|e| format!("failed to reopen '{}': {e}", path.display()))?;
        let file_len = f
            .metadata()
            .map_err(|e| format!("failed to stat '{}': {e}", path.display()))?
            .len();

        let mut scratch = Vec::new();
        let Some((hdr, mut pos)) = read_segment_header(&mut f, &mut scratch)? else {
            // Unreadable/empty tail header from crash during rotation: remove it.
            let _ = fs::remove_file(path); // best-effort cleanup of corrupt empty tail
            return Ok(None);
        };
        *flushed_lsn = (*flushed_lsn).max(hdr.first_lsn);

        let mut last_committed_pos = pos;
        while let Some((frame, consumed)) = read_next_frame(&mut f, &mut scratch)? {
            pos += consumed;
            if let JournalFrame::Commit(rec) = frame {
                *flushed_lsn = (*flushed_lsn).max(rec.commit_lsn);
                last_committed_pos = pos;
            }
        }

        if last_committed_pos < file_len {
            pgrx::log!(
                "dogpaddle[journal]: truncating uncommitted/torn tail of '{}' from {file_len} to {last_committed_pos} bytes",
                path.display()
            );
            f.set_len(last_committed_pos)
                .map_err(|e| format!("failed to truncate tail segment: {e}"))?;
            f.sync_all()
                .map_err(|e| format!("failed to fsync truncated segment: {e}"))?;
        }
        f.seek(SeekFrom::Start(last_committed_pos))
            .map_err(|e| format!("failed to seek tail segment: {e}"))?;
        Ok(Some((f, last_committed_pos)))
    }

    /// Open or create the journal directory and recover the tail segment by
    /// validating CRC32 frames and truncating any torn or uncommitted trailing chunks.
    pub fn open(dir: PathBuf, segment_bytes: u64) -> Result<Self, String> {
        fs::create_dir_all(&dir)
            .map_err(|e| format!("failed to create journal dir '{}': {e}", dir.display()))?;
        let segs = list_segments(&dir)?;
        let mut flushed_lsn = read_trimmed_lsn(&dir);
        let (current_file, current_size) = match segs.last() {
            Some(last) => match Self::recover_tail_segment(&last.path, &mut flushed_lsn)? {
                Some((f, sz)) => (Some(f), sz),
                None => (None, 0),
            },
            None => (None, 0),
        };

        shmem::set_journal_flushed_lsn(flushed_lsn.0);
        Ok(Self {
            dir,
            segment_bytes: segment_bytes.max(4096),
            flushed_lsn,
            current_file,
            current_size,
            committed_size: current_size,
            in_streamed_tx: false,
        })
    }

    pub fn set_segment_bytes(&mut self, bytes: u64) {
        self.segment_bytes = bytes.max(4096);
    }

    fn rotate_segment(&mut self, first_lsn: Lsn, active_relations: &[Vec<u8>]) -> Result<(), String> {
        let path = segment_path(&self.dir, first_lsn);
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|e| format!("failed to create segment '{}': {e}", path.display()))?;
        let hdr = SegmentHeader {
            first_lsn,
            relations: active_relations.to_vec(),
        };
        let encoded = hdr.encode();
        file.write_all(&encoded)
            .map_err(|e| format!("failed to write segment header: {e}"))?;
        self.current_size = encoded.len() as u64;
        self.committed_size = self.current_size;
        self.current_file = Some(file);
        Ok(())
    }
}

impl JournalWriter for FsJournalWriter {
    fn flushed_lsn(&self) -> Lsn {
        self.flushed_lsn
    }

    fn append_batch(
        &mut self,
        active_relations: &[Vec<u8>],
        txs: &[JournalTxRecord],
    ) -> Result<Lsn, String> {
        if txs.is_empty() {
            return Ok(self.flushed_lsn);
        }

        if !self.in_streamed_tx && (self.current_file.is_none() || self.current_size >= self.segment_bytes) {
            self.rotate_segment(txs[0].commit_lsn, active_relations)?;
        }

        let mut buf = Vec::new();
        for tx in txs {
            buf.extend_from_slice(&tx.encode());
        }

        let file = self.current_file.as_mut().expect("segment file must be open");
        file.write_all(&buf)
            .map_err(|e| format!("failed to append journal batch: {e}"))?;
        file.sync_data()
            .map_err(|e| format!("failed to fsync journal batch: {e}"))?;

        self.current_size += buf.len() as u64;
        self.committed_size = self.current_size;
        self.in_streamed_tx = false;
        self.flushed_lsn = txs.last().unwrap().commit_lsn;
        shmem::set_journal_flushed_lsn(self.flushed_lsn.0);
        Ok(self.flushed_lsn)
    }

    fn append_tx_chunk(
        &mut self,
        begin_lsn: Lsn,
        active_relations: &[Vec<u8>],
        chunk: &JournalTxChunk,
    ) -> Result<(), String> {
        if !self.in_streamed_tx && (self.current_file.is_none() || self.current_size >= self.segment_bytes) {
            let seg_lsn = begin_lsn.max(Lsn(self.flushed_lsn.0.saturating_add(1)));
            self.rotate_segment(seg_lsn, active_relations)?;
        }

        let encoded = chunk.encode();
        let file = self.current_file.as_mut().expect("segment file must be open");
        file.write_all(&encoded)
            .map_err(|e| format!("failed to append journal tx chunk: {e}"))?;
        self.current_size += encoded.len() as u64;
        self.in_streamed_tx = true;
        Ok(())
    }

    fn abort_tx_chunks(&mut self) -> Result<(), String> {
        if !self.in_streamed_tx {
            return Ok(());
        }
        if let Some(file) = self.current_file.as_mut() {
            file.set_len(self.committed_size)
                .map_err(|e| format!("failed to truncate aborted tx chunks: {e}"))?;
            file.seek(SeekFrom::Start(self.committed_size))
                .map_err(|e| format!("failed to seek after aborting tx chunks: {e}"))?;
        }
        self.current_size = self.committed_size;
        self.in_streamed_tx = false;
        Ok(())
    }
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
    last_returned_lsn: Lsn,
    read_buf: Vec<u8>,
}

impl FsJournalReader {
    pub fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            active_seg: None,
            last_returned_lsn: Lsn::ZERO,
            read_buf: Vec::new(),
        }
    }

    fn read_active_tail(
        &mut self,
        after_lsn: Lsn,
        max_txs: usize,
    ) -> Result<Option<JournalRead>, String> {
        if self.last_returned_lsn != after_lsn {
            return Ok(None);
        }
        let Some(mut seg) = self.active_seg.take() else {
            return Ok(None);
        };
        let mut relations = Vec::new();
        let mut txs = Vec::new();
        let next_offset = read_frames_from_file(
            &mut seg.file,
            seg.offset,
            after_lsn,
            max_txs,
            &mut self.read_buf,
            &mut relations,
            &mut txs,
        )?;
        seg.offset = next_offset;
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
            self.active_seg = None;
            return Ok(JournalRead::Trimmed {
                earliest_lsn: trimmed,
            });
        }

        if let Some(res) = self.read_active_tail(after_lsn, max_txs)? {
            return Ok(res);
        }

        let segs = list_segments(&self.dir)?;
        if segs.is_empty() {
            self.active_seg = None;
            return Ok(JournalRead::Empty);
        }

        // Re-check trim watermark before opening segments in case GC raced with us.
        let trimmed = read_trimmed_lsn(&self.dir);
        if trimmed > after_lsn {
            self.active_seg = None;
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
                    self.active_seg = None;
                    let t = read_trimmed_lsn(&self.dir).max(seg.first_lsn);
                    return Ok(JournalRead::Trimmed { earliest_lsn: t });
                }
                Err(e) => return Err(format!("failed to open '{}': {e}", seg.path.display())),
            };

            let Some((hdr, hdr_end)) = read_segment_header(&mut file, &mut self.read_buf)? else {
                break;
            };
            relations.extend(hdr.relations);

            let pos = read_frames_from_file(
                &mut file,
                hdr_end,
                after_lsn,
                max_txs,
                &mut self.read_buf,
                &mut relations,
                &mut txs,
            )?;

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
        let ms = timeout_ms.clamp(10, 50) as u64;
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
        let ms = timeout_ms.clamp(10, 50) as u64;
        BackgroundWorker::wait_latch(Some(Duration::from_millis(ms)))
    }
}

/// Rolling FIFO garbage collector used by the Supervisor.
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
struct GcPlan {
    /// Oldest-first segments to delete.
    doomed: Vec<SegmentFile>,
    /// Set only when FIFO eviction may drop frames a lagging view still needs.
    new_trimmed_lsn: Option<Lsn>,
    remaining_bytes: u64,
    earliest_lsn: Option<Lsn>,
}

fn plan_gc(segs: Vec<SegmentFile>, min_retained_lsn: Option<Lsn>, max_bytes: u64) -> GcPlan {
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

#[cfg(any(test, feature = "pg_test"))]
#[path = "tests.rs"]
mod journal_tests;
