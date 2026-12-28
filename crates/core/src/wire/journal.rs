//! Pure-Rust binary framing and CRC32 integrity checks for the local segmented
//! Change Journal (`seg_<first_lsn>.dpj`).
//!
//! Each segment starts with a self-contained [`SegmentHeader`] holding a snapshot
//! of all active `pgoutput` `Relation` (`'R'`) messages so any View Worker can
//! start reading from any segment without scanning older segments.
//!
//! Each committed PostgreSQL transaction is stored as a [`JournalTxRecord`] frame
//! carrying `commit_lsn`, sorted `rel_ids` (for zero-decode skipping of unrelated
//! transactions), and the raw `pgoutput` message payloads.

use thiserror::Error;

use crate::protocol::Lsn;

/// Segment header magic (`"DPJS"`).
pub const SEGMENT_MAGIC: [u8; 4] = *b"DPJS";
/// Transaction frame magic (`"DPJF"`).
pub const FRAME_MAGIC: [u8; 4] = *b"DPJF";
/// Current journal binary format version.
pub const JOURNAL_VERSION: u8 = 1;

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
}

/// Self-contained header written at byte 0 of every journal segment file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentHeader {
    pub first_lsn: Lsn,
    /// Raw `pgoutput` `'R'` payloads for all relations known when this segment opened.
    pub relations: Vec<Vec<u8>>,
}

/// One committed PostgreSQL transaction stored in the local Change Journal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalTxRecord {
    pub commit_lsn: Lsn,
    /// Sorted, deduplicated relation OIDs touched by DML/TRUNCATE in this tx.
    /// Empty for barrier / non-DML commits (still stored so views advance `applied_lsn`).
    pub rel_ids: Vec<u32>,
    /// Raw `pgoutput` payloads (`Relation`/`Insert`/`Update`/`Delete`/`Truncate`).
    pub payloads: Vec<Vec<u8>>,
}

impl SegmentHeader {
    /// Encode as `[DPJS][ver:1][body_len:4][crc32:4][first_lsn:8][rel_count:4]([len:4][bytes])...`.
    pub fn encode(&self) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&self.first_lsn.0.to_le_bytes());
        body.extend_from_slice(&(self.relations.len() as u32).to_le_bytes());
        for rel in &self.relations {
            body.extend_from_slice(&(rel.len() as u32).to_le_bytes());
            body.extend_from_slice(rel);
        }
        let mut out = Vec::with_capacity(13 + body.len());
        out.extend_from_slice(&SEGMENT_MAGIC);
        out.push(JOURNAL_VERSION);
        out.extend_from_slice(&(body.len() as u32).to_le_bytes());
        out.extend_from_slice(&crc32(&body).to_le_bytes());
        out.extend_from_slice(&body);
        out
    }

    /// Decode a segment header from the start of `buf`, returning `(header, bytes_consumed)`.
    pub fn decode(buf: &[u8]) -> Result<(Self, usize), JournalWireError> {
        if buf.len() < 13 {
            return Err(JournalWireError::Truncated("segment header prefix"));
        }
        if buf[0..4] != SEGMENT_MAGIC {
            return Err(JournalWireError::BadMagic);
        }
        if buf[4] != JOURNAL_VERSION {
            return Err(JournalWireError::UnsupportedVersion(buf[4]));
        }
        let body_len = u32::from_le_bytes(buf[5..9].try_into().unwrap()) as usize;
        let expected_crc = u32::from_le_bytes(buf[9..13].try_into().unwrap());
        let total = 13usize
            .checked_add(body_len)
            .ok_or(JournalWireError::Truncated("segment header length overflow"))?;
        if buf.len() < total {
            return Err(JournalWireError::Truncated("segment header body"));
        }
        let body = &buf[13..total];
        let actual_crc = crc32(body);
        if actual_crc != expected_crc {
            return Err(JournalWireError::CrcMismatch {
                expected: expected_crc,
                actual: actual_crc,
            });
        }

        let mut pos = 0usize;
        let first_lsn = Lsn(read_u64(body, &mut pos, "first_lsn")?);
        let rel_count = read_u32(body, &mut pos, "rel_count")? as usize;
        let mut relations = Vec::with_capacity(rel_count);
        for _ in 0..rel_count {
            let len = read_u32(body, &mut pos, "relation payload len")? as usize;
            let bytes = read_bytes(body, &mut pos, len, "relation payload")?;
            relations.push(bytes.to_vec());
        }
        Ok((
            Self {
                first_lsn,
                relations,
            },
            total,
        ))
    }
}

impl JournalTxRecord {
    /// Encode as `[DPJF][body_len:4][crc32:4][commit_lsn:8][rel_count:4][rel_ids...][msg_count:4]([len:4][bytes])...`.
    pub fn encode(&self) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&self.commit_lsn.0.to_le_bytes());
        body.extend_from_slice(&(self.rel_ids.len() as u32).to_le_bytes());
        for &rid in &self.rel_ids {
            body.extend_from_slice(&rid.to_le_bytes());
        }
        body.extend_from_slice(&(self.payloads.len() as u32).to_le_bytes());
        for p in &self.payloads {
            body.extend_from_slice(&(p.len() as u32).to_le_bytes());
            body.extend_from_slice(p);
        }
        let mut out = Vec::with_capacity(12 + body.len());
        out.extend_from_slice(&FRAME_MAGIC);
        out.extend_from_slice(&(body.len() as u32).to_le_bytes());
        out.extend_from_slice(&crc32(&body).to_le_bytes());
        out.extend_from_slice(&body);
        out
    }

    /// Decode one transaction frame from the start of `buf`, returning `(record, bytes_consumed)`.
    pub fn decode(buf: &[u8]) -> Result<(Self, usize), JournalWireError> {
        if buf.len() < 12 {
            return Err(JournalWireError::Truncated("frame prefix"));
        }
        if buf[0..4] != FRAME_MAGIC {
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
        let actual_crc = crc32(body);
        if actual_crc != expected_crc {
            return Err(JournalWireError::CrcMismatch {
                expected: expected_crc,
                actual: actual_crc,
            });
        }

        let mut pos = 0usize;
        let commit_lsn = Lsn(read_u64(body, &mut pos, "commit_lsn")?);
        let rel_count = read_u32(body, &mut pos, "rel_count")? as usize;
        let mut rel_ids = Vec::with_capacity(rel_count);
        for _ in 0..rel_count {
            rel_ids.push(read_u32(body, &mut pos, "rel_id")?);
        }
        let msg_count = read_u32(body, &mut pos, "msg_count")? as usize;
        let mut payloads = Vec::with_capacity(msg_count);
        for _ in 0..msg_count {
            let len = read_u32(body, &mut pos, "payload len")? as usize;
            let bytes = read_bytes(body, &mut pos, len, "payload bytes")?;
            payloads.push(bytes.to_vec());
        }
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

fn read_u32(buf: &[u8], pos: &mut usize, field: &'static str) -> Result<u32, JournalWireError> {
    let bytes = read_bytes(buf, pos, 4, field)?;
    Ok(u32::from_le_bytes(bytes.try_into().unwrap()))
}

fn read_u64(buf: &[u8], pos: &mut usize, field: &'static str) -> Result<u64, JournalWireError> {
    let bytes = read_bytes(buf, pos, 8, field)?;
    Ok(u64::from_le_bytes(bytes.try_into().unwrap()))
}

fn read_bytes<'a>(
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

/// Pure-Rust IEEE CRC32 checksum (zero external dependencies).
pub fn crc32(data: &[u8]) -> u32 {
    const POLY: u32 = 0xEDB8_8320;
    let mut crc = 0xFFFF_FFFFu32;
    for &byte in data {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (POLY & mask);
        }
    }
    !crc
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segment_header_and_tx_frame_roundtrip() {
        let hdr = SegmentHeader {
            first_lsn: Lsn(0x16B3_7480),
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
