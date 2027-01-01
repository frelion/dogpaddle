//! Pure-Rust binary framing and CRC32 integrity checks for the local segmented
//! Change Journal (`seg_<seq:016x>.dpj`).
//!
//! Each segment starts with a self-contained [`SegmentHeader`] recording its
//! `(epoch, seq, prev_seq)` chain link and a snapshot of all active `pgoutput`
//! `Relation` (`'R'`) messages so any View Worker can start reading from any
//! segment without scanning older segments.
//!
//! Large in-flight transactions may emit zero or more uncommitted
//! [`JournalTxChunk`] (`"DPJC"`) frames before their final committing
//! [`JournalTxRecord`] (`"DPJF"`) frame carrying `commit_lsn`. Committed ranges
//! are sealed and tracked authoritatively in [`super::JournalManifest`].

use thiserror::Error;

use crate::types::Lsn;

/// Segment header magic (`"DPJS"`).
pub const SEGMENT_MAGIC: [u8; 4] = *b"DPJS";
/// Transaction commit frame magic (`"DPJF"`).
pub const FRAME_MAGIC: [u8; 4] = *b"DPJF";
/// Uncommitted intermediate transaction chunk magic (`"DPJC"`).
pub const CHUNK_MAGIC: [u8; 4] = *b"DPJC";
/// Current journal binary format version.
pub const JOURNAL_VERSION: u8 = 2;

/// Framing / integrity errors when decoding journal files.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum JournalWireError {
    #[error("truncated journal data while reading {0}")]
    Truncated(&'static str),
    #[error("invalid journal magic bytes")]
    BadMagic,
    #[error("unsupported journal version {0}")]
    UnsupportedVersion(u8),
    #[error("journal CRC32 mismatch (expected 0x{expected:08x}, got 0x{actual:08x})")]
    CrcMismatch { expected: u32, actual: u32 },
    #[error("invalid journal manifest: {0}")]
    InvalidManifest(String),
}

/// Self-contained header written at byte 0 of every journal segment file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentHeader {
    pub epoch: u64,
    pub seq: u64,
    pub prev_seq: u64,
    /// Raw `pgoutput` `'R'` payloads for all relations known when this segment opened.
    pub relations: Vec<Vec<u8>>,
}

/// Uncommitted intermediate chunk of a large in-flight transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalTxChunk {
    /// Sorted, deduplicated relation OIDs touched by messages in this chunk.
    pub rel_ids: Vec<u32>,
    /// Raw `pgoutput` payloads (`Relation`/`Insert`/`Update`/`Delete`/`Truncate`).
    pub payloads: Vec<Vec<u8>>,
}

/// One committed PostgreSQL transaction (or tail of a chunked transaction)
/// stored in the local Change Journal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalTxRecord {
    pub commit_lsn: Lsn,
    /// Sorted, deduplicated relation OIDs touched by DML/TRUNCATE in this tx.
    /// Empty for barrier / non-DML commits (still stored so views advance `applied_lsn`).
    pub rel_ids: Vec<u32>,
    /// Raw `pgoutput` payloads (`Relation`/`Insert`/`Update`/`Delete`/`Truncate`).
    pub payloads: Vec<Vec<u8>>,
}

/// A decoded journal record frame (`DPJC` or `DPJF`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JournalFrame {
    Chunk(JournalTxChunk),
    Commit(JournalTxRecord),
}

impl SegmentHeader {
    /// Encode as `[DPJS][ver:1][body_len:4][crc32:4][epoch:8][seq:8][prev_seq:8][rel_count:4]([len:4][bytes])...`.
    pub fn encode(&self) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&self.epoch.to_le_bytes());
        body.extend_from_slice(&self.seq.to_le_bytes());
        body.extend_from_slice(&self.prev_seq.to_le_bytes());
        body.extend_from_slice(&(self.relations.len() as u32).to_le_bytes());
        for rel in &self.relations {
            body.extend_from_slice(&(rel.len() as u32).to_le_bytes());
            body.extend_from_slice(rel);
        }
        wrap_versioned_frame(SEGMENT_MAGIC, &body)
    }

    /// Decode a segment header from the start of `buf`, returning `(header, bytes_consumed)`.
    pub fn decode(buf: &[u8]) -> Result<(Self, usize), JournalWireError> {
        let (body, total) = unwrap_versioned_frame(buf, SEGMENT_MAGIC)?;
        let mut pos = 0usize;
        let epoch = read_u64(body, &mut pos, "epoch")?;
        let seq = read_u64(body, &mut pos, "seq")?;
        let prev_seq = read_u64(body, &mut pos, "prev_seq")?;
        let rel_count = read_u32(body, &mut pos, "rel_count")? as usize;
        let mut relations = Vec::with_capacity(rel_count);
        for _ in 0..rel_count {
            let len = read_u32(body, &mut pos, "relation payload len")? as usize;
            let bytes = read_bytes(body, &mut pos, len, "relation payload")?;
            relations.push(bytes.to_vec());
        }
        Ok((
            Self {
                epoch,
                seq,
                prev_seq,
                relations,
            },
            total,
        ))
    }
}

pub(super) fn wrap_versioned_frame(magic: [u8; 4], body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(13 + body.len());
    out.extend_from_slice(&magic);
    out.push(JOURNAL_VERSION);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&crc32(body).to_le_bytes());
    out.extend_from_slice(body);
    out
}

pub(super) fn unwrap_versioned_frame(
    buf: &[u8],
    expected_magic: [u8; 4],
) -> Result<(&[u8], usize), JournalWireError> {
    if buf.len() < 13 {
        return Err(JournalWireError::Truncated("versioned header prefix"));
    }
    if buf[0..4] != expected_magic {
        return Err(JournalWireError::BadMagic);
    }
    if buf[4] != JOURNAL_VERSION {
        return Err(JournalWireError::UnsupportedVersion(buf[4]));
    }
    let body_len = u32::from_le_bytes(buf[5..9].try_into().unwrap()) as usize;
    let expected_crc = u32::from_le_bytes(buf[9..13].try_into().unwrap());
    let total = 13usize
        .checked_add(body_len)
        .ok_or(JournalWireError::Truncated("versioned header length overflow"))?;
    if buf.len() < total {
        return Err(JournalWireError::Truncated("versioned header body"));
    }
    let body = &buf[13..total];
    verify_crc(body, expected_crc)?;
    Ok((body, total))
}

impl JournalTxChunk {
    /// Encode as `[DPJC][body_len:4][crc32:4][rel_count:4][rel_ids...][msg_count:4]([len:4][bytes])...`.
    pub fn encode(&self) -> Vec<u8> {
        let mut body = Vec::new();
        encode_rel_payloads(&mut body, &self.rel_ids, &self.payloads);
        wrap_frame(CHUNK_MAGIC, &body)
    }

    /// Decode one chunk frame from the start of `buf`, returning `(chunk, bytes_consumed)`.
    pub fn decode(buf: &[u8]) -> Result<(Self, usize), JournalWireError> {
        let (body, total) = unwrap_frame(buf, CHUNK_MAGIC)?;
        let mut pos = 0usize;
        let (rel_ids, payloads) = decode_rel_payloads(body, &mut pos)?;
        Ok((Self { rel_ids, payloads }, total))
    }
}

impl JournalTxRecord {
    /// Encode as `[DPJF][body_len:4][crc32:4][commit_lsn:8][rel_count:4][rel_ids...][msg_count:4]([len:4][bytes])...`.
    pub fn encode(&self) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&self.commit_lsn.0.to_le_bytes());
        encode_rel_payloads(&mut body, &self.rel_ids, &self.payloads);
        wrap_frame(FRAME_MAGIC, &body)
    }

    /// Decode one transaction commit frame from the start of `buf`, returning `(record, bytes_consumed)`.
    pub fn decode(buf: &[u8]) -> Result<(Self, usize), JournalWireError> {
        let (body, total) = unwrap_frame(buf, FRAME_MAGIC)?;
        let mut pos = 0usize;
        let commit_lsn = Lsn(read_u64(body, &mut pos, "commit_lsn")?);
        let (rel_ids, payloads) = decode_rel_payloads(body, &mut pos)?;
        Ok((
            Self {
                commit_lsn,
                rel_ids,
                payloads,
            },
            total,
        ))
    }
}

impl JournalFrame {
    /// Decode either a [`JournalTxChunk`] (`DPJC`) or [`JournalTxRecord`] (`DPJF`).
    pub fn decode(buf: &[u8]) -> Result<(Self, usize), JournalWireError> {
        if buf.len() < 4 {
            return Err(JournalWireError::Truncated("frame magic"));
        }
        let magic: [u8; 4] = buf[0..4].try_into().unwrap();
        match magic {
            CHUNK_MAGIC => {
                let (chunk, consumed) = JournalTxChunk::decode(buf)?;
                Ok((Self::Chunk(chunk), consumed))
            }
            FRAME_MAGIC => {
                let (rec, consumed) = JournalTxRecord::decode(buf)?;
                Ok((Self::Commit(rec), consumed))
            }
            _ => Err(JournalWireError::BadMagic),
        }
    }
}

fn wrap_frame(magic: [u8; 4], body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(12 + body.len());
    out.extend_from_slice(&magic);
    out.extend_from_slice(&(body.len() as u32).to_le_bytes());
    out.extend_from_slice(&crc32(body).to_le_bytes());
    out.extend_from_slice(body);
    out
}

fn unwrap_frame(buf: &[u8], expected_magic: [u8; 4]) -> Result<(&[u8], usize), JournalWireError> {
    if buf.len() < 12 {
        return Err(JournalWireError::Truncated("frame prefix"));
    }
    if buf[0..4] != expected_magic {
        return Err(JournalWireError::BadMagic);
    }
    let body_len = u32::from_le_bytes(buf[4..8].try_into().unwrap()) as usize;
    let expected_crc = u32::from_le_bytes(buf[8..12].try_into().unwrap());
    let total = 12usize
        .checked_add(body_len)
        .ok_or(JournalWireError::Truncated("frame length overflow"))?;
    if buf.len() < total {
        return Err(JournalWireError::Truncated("frame body"));
    }
    let body = &buf[12..total];
    verify_crc(body, expected_crc)?;
    Ok((body, total))
}

pub(super) fn verify_crc(body: &[u8], expected_crc: u32) -> Result<(), JournalWireError> {
    let actual_crc = crc32(body);
    if actual_crc != expected_crc {
        return Err(JournalWireError::CrcMismatch {
            expected: expected_crc,
            actual: actual_crc,
        });
    }
    Ok(())
}

fn encode_rel_payloads(body: &mut Vec<u8>, rel_ids: &[u32], payloads: &[Vec<u8>]) {
    body.extend_from_slice(&(rel_ids.len() as u32).to_le_bytes());
    for &rid in rel_ids {
        body.extend_from_slice(&rid.to_le_bytes());
    }
    body.extend_from_slice(&(payloads.len() as u32).to_le_bytes());
    for p in payloads {
        body.extend_from_slice(&(p.len() as u32).to_le_bytes());
        body.extend_from_slice(p);
    }
}

fn decode_rel_payloads(
    body: &[u8],
    pos: &mut usize,
) -> Result<(Vec<u32>, Vec<Vec<u8>>), JournalWireError> {
    let rel_count = read_u32(body, pos, "rel_count")? as usize;
    let mut rel_ids = Vec::with_capacity(rel_count);
    for _ in 0..rel_count {
        rel_ids.push(read_u32(body, pos, "rel_id")?);
    }
    let msg_count = read_u32(body, pos, "msg_count")? as usize;
    let mut payloads = Vec::with_capacity(msg_count);
    for _ in 0..msg_count {
        let len = read_u32(body, pos, "payload len")? as usize;
        let bytes = read_bytes(body, pos, len, "payload bytes")?;
        payloads.push(bytes.to_vec());
    }
    Ok((rel_ids, payloads))
}

pub(super) fn read_u32(
    buf: &[u8],
    pos: &mut usize,
    field: &'static str,
) -> Result<u32, JournalWireError> {
    let bytes = read_bytes(buf, pos, 4, field)?;
    Ok(u32::from_le_bytes(bytes.try_into().unwrap()))
}

pub(super) fn read_u64(
    buf: &[u8],
    pos: &mut usize,
    field: &'static str,
) -> Result<u64, JournalWireError> {
    let bytes = read_bytes(buf, pos, 8, field)?;
    Ok(u64::from_le_bytes(bytes.try_into().unwrap()))
}

pub(super) fn read_bytes<'a>(
    buf: &'a [u8],
    pos: &mut usize,
    len: usize,
    field: &'static str,
) -> Result<&'a [u8], JournalWireError> {
    let end = pos
        .checked_add(len)
        .ok_or(JournalWireError::Truncated(field))?;
    if end > buf.len() {
        return Err(JournalWireError::Truncated(field));
    }
    let slice = &buf[*pos..end];
    *pos = end;
    Ok(slice)
}

const fn build_crc32_table() -> [u32; 256] {
    const POLY: u32 = 0xEDB8_8320;
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut j = 0;
        while j < 8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (POLY & mask);
            j += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}

const CRC32_TABLE: [u32; 256] = build_crc32_table();

/// Streaming table-driven IEEE CRC32 hasher (zero external dependencies).
#[derive(Debug, Clone, Copy)]
pub struct Crc32Hasher(u32);

impl Default for Crc32Hasher {
    fn default() -> Self {
        Self::new()
    }
}

impl Crc32Hasher {
    pub const fn new() -> Self {
        Self(0xFFFF_FFFF)
    }

    pub fn update(&mut self, data: &[u8]) {
        let mut crc = self.0;
        for &byte in data {
            let idx = ((crc ^ u32::from(byte)) & 0xFF) as usize;
            crc = (crc >> 8) ^ CRC32_TABLE[idx];
        }
        self.0 = crc;
    }

    pub const fn finalize(self) -> u32 {
        !self.0
    }
}

/// Fast table-driven IEEE CRC32 checksum (zero external dependencies).
pub fn crc32(data: &[u8]) -> u32 {
    let mut hasher = Crc32Hasher::new();
    hasher.update(data);
    hasher.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32_matches_standard_vector() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        let mut h = Crc32Hasher::new();
        h.update(b"1234");
        h.update(b"56789");
        assert_eq!(h.finalize(), 0xCBF4_3926);
    }

    #[test]
    fn segment_header_and_tx_frame_roundtrip() {
        let hdr = SegmentHeader {
            epoch: 2,
            seq: 5,
            prev_seq: 4,
            relations: vec![b"R_rel1".to_vec(), b"R_rel2".to_vec()],
        };
        let encoded_hdr = hdr.encode();
        let (decoded_hdr, consumed) = SegmentHeader::decode(&encoded_hdr).unwrap();
        assert_eq!(consumed, encoded_hdr.len());
        assert_eq!(decoded_hdr, hdr);

        let tx = JournalTxRecord {
            commit_lsn: Lsn(0x16B3_7500),
            rel_ids: vec![16384, 16385],
            payloads: vec![b"I_payload".to_vec(), b"U_payload".to_vec()],
        };
        let encoded_tx = tx.encode();
        let (decoded_tx, tx_consumed) = JournalTxRecord::decode(&encoded_tx).unwrap();
        assert_eq!(tx_consumed, encoded_tx.len());
        assert_eq!(decoded_tx, tx);
    }

    #[test]
    fn journal_frame_decodes_chunk_and_commit_and_detects_corruption() {
        let chunk = JournalTxChunk {
            rel_ids: vec![10, 20],
            payloads: vec![b"I_chunk".to_vec()],
        };
        let commit = JournalTxRecord {
            commit_lsn: Lsn(42),
            rel_ids: vec![20],
            payloads: vec![b"I_tail".to_vec()],
        };
        let chunk_bytes = chunk.encode();
        let commit_bytes = commit.encode();

        let (f1, n1) = JournalFrame::decode(&chunk_bytes).unwrap();
        assert_eq!(n1, chunk_bytes.len());
        assert_eq!(f1, JournalFrame::Chunk(chunk));

        let (f2, n2) = JournalFrame::decode(&commit_bytes).unwrap();
        assert_eq!(n2, commit_bytes.len());
        assert_eq!(f2, JournalFrame::Commit(commit));

        let mut bad_chunk = chunk_bytes;
        let last = bad_chunk.len() - 1;
        bad_chunk[last] ^= 0xFF;
        assert!(matches!(
            JournalFrame::decode(&bad_chunk),
            Err(JournalWireError::CrcMismatch { .. })
        ));
        assert!(matches!(
            JournalFrame::decode(b"XXXX00000000"),
            Err(JournalWireError::BadMagic)
        ));
    }

    #[test]
    fn detects_crc_corruption_and_truncation() {
        let tx = JournalTxRecord {
            commit_lsn: Lsn(42),
            rel_ids: vec![7],
            payloads: vec![b"hello".to_vec()],
        };
        let mut bytes = tx.encode();
        assert!(matches!(
            JournalTxRecord::decode(&bytes[..bytes.len() - 2]),
            Err(JournalWireError::Truncated(_))
        ));
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        assert!(matches!(
            JournalTxRecord::decode(&bytes),
            Err(JournalWireError::CrcMismatch { .. })
        ));
    }
}
