//! Disk-backed segmented Change Journal adapter implementing
//! `JournalWriter`, `JournalReader`, and `JournalAdmin` from `dogpaddle-core`.
//!
//! Layout under `<storage_dir>/journal/`:
//! - `seg_<first_lsn_hex_16>.dpj`: segment header (with active `Relation` snapshot)
//!   followed by CRC32-protected `JournalTxRecord` frames.
//! - `trimmed_lsn`: optional 8-byte little-endian LSN written atomically whenever
//!   rolling FIFO GC deletes an older segment, enabling exact `JournalRead::Trimmed`
//!   detection with zero false positives on cold start.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use dogpaddle_core::ports::{
    JournalAdmin, JournalGcReport, JournalRead, JournalReader, JournalReaderFactory, JournalWriter,
};
use dogpaddle_core::protocol::Lsn;
use dogpaddle_core::wire::{JournalTxRecord, SegmentHeader};
use pgrx::bgworkers::BackgroundWorker;

use crate::kernel::shmem;

const TRIMMED_LSN_FILE: &str = "trimmed_lsn";

#[derive(Debug, Clone)]
struct SegmentFile {
    first_lsn: Lsn,
    path: PathBuf,
    size: u64,
}

fn list_segments(dir: &Path) -> Result<Vec<SegmentFile>, String> {
    let entries = match fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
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
        .map_err(|e| format!("failed to rename '{}' -> '{}': {e}", tmp.display(), dst.display()))
}

/// Append-only disk journal writer owned by the single Decoder BGW.
pub struct FsJournalWriter {
    dir: PathBuf,
    segment_bytes: u64,
    flushed_lsn: Lsn,
    current_file: Option<File>,
    current_size: u64,
}

impl FsJournalWriter {
    /// Open or create the journal directory and recover the tail segment by
    /// validating CRC32 frames and truncating any torn trailing write.
    pub fn open(dir: PathBuf, segment_bytes: u64) -> Result<Self, String> {
        fs::create_dir_all(&dir)
            .map_err(|e| format!("failed to create journal dir '{}': {e}", dir.display()))?;
        let segs = list_segments(&dir)?;
        let mut flushed_lsn = read_trimmed_lsn(&dir);
        let mut current_file = None;
        let mut current_size = 0u64;

        if let Some(last) = segs.last() {
            let data = fs::read(&last.path)
                .map_err(|e| format!("failed to read tail segment '{}': {e}", last.path.display()))?;
            match SegmentHeader::decode(&data) {
                Ok((hdr, mut pos)) => {
                    flushed_lsn = flushed_lsn.max(hdr.first_lsn);
                    while pos < data.len() {
                        match JournalTxRecord::decode(&data[pos..]) {
                            Ok((rec, consumed)) => {
                                flushed_lsn = flushed_lsn.max(rec.commit_lsn);
                                pos += consumed;
                            }
                            Err(_) => break,
                        }
                    }
                    let mut f = OpenOptions::new()
                        .read(true)
                        .write(true)
                        .open(&last.path)
                        .map_err(|e| format!("failed to reopen '{}': {e}", last.path.display()))?;
                    if (pos as u64) < (data.len() as u64) {
                        pgrx::log!(
                            "dogpaddle[journal]: truncating torn tail of '{}' from {} to {} bytes",
                            last.path.display(),
                            data.len(),
                            pos
                        );
                        f.set_len(pos as u64)
                            .map_err(|e| format!("failed to truncate tail segment: {e}"))?;
                        f.sync_all()
                            .map_err(|e| format!("failed to fsync truncated segment: {e}"))?;
                    }
                    f.seek(SeekFrom::End(0))
                        .map_err(|e| format!("failed to seek tail segment: {e}"))?;
                    current_file = Some(f);
                    current_size = pos as u64;
                }
                Err(_) => {
                    // Unreadable/empty tail header from crash during rotation: remove it.
                    let _ = fs::remove_file(&last.path);
                }
            }
        }

        shmem::set_journal_flushed_lsn(flushed_lsn.0);
        Ok(Self {
            dir,
            segment_bytes: segment_bytes.max(4096),
            flushed_lsn,
            current_file,
            current_size,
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

        if self.current_file.is_none() || self.current_size >= self.segment_bytes {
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
        self.flushed_lsn = txs.last().unwrap().commit_lsn;
        shmem::set_journal_flushed_lsn(self.flushed_lsn.0);
        Ok(self.flushed_lsn)
    }
}

/// Cursor-based local journal reader used independently by each View Worker BGW.
pub struct FsJournalReader {
    dir: PathBuf,
    cached_seg_lsn: Option<Lsn>,
    cached_offset: usize,
    cached_after_lsn: Lsn,
}

impl FsJournalReader {
    pub fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            cached_seg_lsn: None,
            cached_offset: 0,
            cached_after_lsn: Lsn(0),
        }
    }
}

impl JournalReader for FsJournalReader {
    fn read_after(&mut self, after_lsn: Lsn, max_txs: usize) -> Result<JournalRead, String> {
        let trimmed = read_trimmed_lsn(&self.dir);
        if trimmed > after_lsn {
            return Ok(JournalRead::Trimmed {
                earliest_lsn: trimmed,
            });
        }
        if max_txs == 0 {
            return Ok(JournalRead::Empty);
        }

        let segs = list_segments(&self.dir)?;
        if segs.is_empty() {
            return Ok(JournalRead::Empty);
        }

        // Find the first segment that may contain commits > `after_lsn`.
        let start_idx = match segs.partition_point(|s| s.first_lsn <= after_lsn) {
            0 => 0,
            i => i - 1,
        };

        let mut relations = Vec::new();
        let mut txs = Vec::new();

        for seg in &segs[start_idx..] {
            let mut file = match File::open(&seg.path) {
                Ok(f) => f,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    // Segment was just trimmed concurrently by rolling GC.
                    let t = read_trimmed_lsn(&self.dir).max(seg.first_lsn);
                    return Ok(JournalRead::Trimmed { earliest_lsn: t });
                }
                Err(e) => return Err(format!("failed to open '{}': {e}", seg.path.display())),
            };

            let mut data = Vec::new();
            file.read_to_end(&mut data)
                .map_err(|e| format!("failed to read '{}': {e}", seg.path.display()))?;

            let mut pos = if self.cached_seg_lsn == Some(seg.first_lsn)
                && self.cached_after_lsn == after_lsn
                && self.cached_offset <= data.len()
            {
                self.cached_offset
            } else {
                let (hdr, hdr_end) = match SegmentHeader::decode(&data) {
                    Ok(h) => h,
                    Err(_) => break,
                };
                relations.extend(hdr.relations);
                hdr_end
            };

            while pos < data.len() && txs.len() < max_txs {
                match JournalTxRecord::decode(&data[pos..]) {
                    Ok((rec, consumed)) => {
                        pos += consumed;
                        if rec.commit_lsn > after_lsn {
                            txs.push(rec);
                        } else {
                            for raw in rec.payloads {
                                if raw.first() == Some(&b'R') {
                                    relations.push(raw);
                                }
                            }
                        }
                    }
                    Err(_) => {
                        // Decoder may be mid-write at EOF; stop at last valid frame.
                        break;
                    }
                }
            }

            if let Some(last) = txs.last() {
                self.cached_seg_lsn = Some(seg.first_lsn);
                self.cached_offset = pos;
                self.cached_after_lsn = last.commit_lsn;
            }
            if txs.len() >= max_txs {
                break;
            }
        }

        if txs.is_empty() {
            Ok(JournalRead::Empty)
        } else {
            Ok(JournalRead::Batch { relations, txs })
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

impl JournalAdmin for FsJournalAdmin {
    fn gc_segments(
        &self,
        min_retained_lsn: Option<Lsn>,
        max_journal_bytes: u64,
    ) -> Result<JournalGcReport, String> {
        let mut segs = list_segments(&self.dir)?;
        if segs.len() <= 1 {
            return Ok(JournalGcReport {
                removed_segments: 0,
                remaining_bytes: segs.first().map(|s| s.size).unwrap_or(0),
                earliest_lsn: segs.first().map(|s| s.first_lsn),
            });
        }

        let mut removed = 0usize;
        let mut total_bytes: u64 = segs.iter().map(|s| s.size).sum();

        // Pass 1: delete completed segments strictly older than `min_retained_lsn`.
        // Since `segs` is sorted by `first_lsn`, every frame in `segs[0]` has
        // `commit_lsn < segs[1].first_lsn`.
        if let Some(min_lsn) = min_retained_lsn {
            while segs.len() > 1 && segs[1].first_lsn <= min_lsn {
                let oldest = segs.remove(0);
                let _ = fs::remove_file(&oldest.path);
                total_bytes = total_bytes.saturating_sub(oldest.size);
                removed += 1;
            }
        }

        // Pass 2: Kafka-style FIFO rolling cap if total size still exceeds `max_journal_bytes`.
        let mut new_trimmed_lsn: Option<Lsn> = None;
        while segs.len() > 1 && total_bytes > max_journal_bytes {
            let oldest = segs.remove(0);
            let next_first = segs[0].first_lsn;
            let _ = fs::remove_file(&oldest.path);
            total_bytes = total_bytes.saturating_sub(oldest.size);
            new_trimmed_lsn = Some(next_first);
            removed += 1;
        }
        if let Some(trimmed) = new_trimmed_lsn {
            write_trimmed_lsn(&self.dir, trimmed)?;
        }

        Ok(JournalGcReport {
            removed_segments: removed,
            remaining_bytes: total_bytes,
            earliest_lsn: segs.first().map(|s| s.first_lsn),
        })
    }

    fn remove_all(&self) -> Result<(), String> {
        shmem::reset_journal_flushed_lsn();
        match fs::remove_dir_all(&self.dir) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(format!(
                "failed to remove journal dir '{}': {e}",
                self.dir.display()
            )),
        }
    }
}
