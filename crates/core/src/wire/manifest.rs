//! CRC32-authenticated `JournalManifest` (`DPJM`) and gap-free segment chain metadata.
//!
//! Answers the core persistence proof question deterministically:
//! given any checkpoint `C`, can the journal prove that every committed
//! transaction in `(C, acked_safe_lsn]` exists on disk continuously, completely,
//! and within a single monotonic epoch?

use crate::types::Lsn;

use super::journal::{
    JournalWireError, read_bytes, read_u32, read_u64, unwrap_versioned_frame, wrap_versioned_frame,
};

/// Journal manifest magic (`"DPJM"`).
pub const MANIFEST_MAGIC: [u8; 4] = *b"DPJM";

const MANIFEST_PREFIX_LEN: usize = 13;
const SEG_META_ENCODED_LEN: usize = 49;

/// Committed metadata for one `.dpj` segment inside [`JournalManifest`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentMeta {
    pub seq: u64,
    pub prev_seq: u64,
    pub first_commit_lsn: Lsn,
    pub last_commit_lsn: Lsn,
    /// End offset of the last durably committed `DPJF` frame in this segment.
    /// Any trailing bytes past `committed_bytes` are uncommitted staging bytes.
    pub committed_bytes: u64,
    pub tx_count: u64,
    /// Sealed segments are immutable and eligible for rolling prefix GC.
    pub sealed: bool,
}

/// Authoritative single source of truth for the local Change Journal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalManifest {
    pub epoch: u64,
    pub origin_lsn: Lsn,
    /// Strict exclusive lower bound: every committed tx in
    /// `(retained_after_lsn, durable_commit_lsn]` is present in `segments`.
    pub retained_after_lsn: Lsn,
    pub durable_commit_lsn: Lsn,
    pub acked_safe_lsn: Lsn,
    pub next_seq: u64,
    pub segments: Vec<SegmentMeta>,
}

impl JournalManifest {
    /// Initial manifest for a freshly initialized journal directory at `origin_lsn`.
    pub fn at_origin(epoch: u64, origin_lsn: Lsn) -> Self {
        Self {
            epoch: epoch.max(1),
            origin_lsn,
            retained_after_lsn: origin_lsn,
            durable_commit_lsn: origin_lsn,
            acked_safe_lsn: origin_lsn,
            next_seq: 1,
            segments: Vec::new(),
        }
    }

    /// Initial manifest at `Lsn::ZERO`, epoch `1`.
    pub fn initial() -> Self {
        Self::at_origin(1, Lsn::ZERO)
    }

    /// Enforce all structural, monotonicity, and chain-continuity invariants.
    pub fn validate(&self) -> Result<(), JournalWireError> {
        let bad = |msg: &str| Err(JournalWireError::InvalidManifest(msg.to_string()));
        if self.epoch == 0 || self.next_seq == 0 {
            return bad("epoch and next_seq must be >= 1");
        }
        if self.origin_lsn > self.retained_after_lsn
            || self.retained_after_lsn > self.durable_commit_lsn
            || self.durable_commit_lsn > self.acked_safe_lsn
        {
            return bad("manifest LSN watermarks violate origin <= retained <= durable <= acked");
        }
        if self.segments.is_empty() {
            if self.durable_commit_lsn != self.retained_after_lsn {
                return bad("empty segment chain must have durable_commit_lsn == retained_after_lsn");
            }
            return Ok(());
        }

        let mut prev_last_lsn = self.retained_after_lsn;
        let mut expected_seq: Option<u64> = None;
        for (idx, seg) in self.segments.iter().enumerate() {
            if seg.seq == 0 || seg.prev_seq.checked_add(1) != Some(seg.seq) {
                return bad("segment seq/prev_seq link broken");
            }
            if expected_seq.is_some_and(|exp| seg.seq != exp) {
                return bad("gap detected in manifest segment sequence chain");
            }
            expected_seq = seg.seq.checked_add(1);
            if seg.tx_count == 0 || seg.committed_bytes <= MANIFEST_PREFIX_LEN as u64 {
                return bad("committed segment must contain at least one transaction");
            }
            if seg.first_commit_lsn <= prev_last_lsn || seg.first_commit_lsn > seg.last_commit_lsn {
                return bad("segment commit LSN range is non-monotonic");
            }
            if idx + 1 < self.segments.len() && !seg.sealed {
                return bad("non-tail segment must be sealed");
            }
            prev_last_lsn = seg.last_commit_lsn;
        }

        let last = self.segments.last().expect("checked non-empty");
        if last.last_commit_lsn != self.durable_commit_lsn {
            return bad("tail segment last_commit_lsn must match durable_commit_lsn");
        }
        if last.seq.checked_add(1) != Some(self.next_seq) {
            return bad("manifest next_seq must equal tail segment seq + 1");
        }
        Ok(())
    }

    /// Encode as `[DPJM][ver:1][body_len:4][crc32:4][watermarks:48][seg_count:4][SegmentMeta...]`.
    pub fn encode(&self) -> Vec<u8> {
        let mut body = Vec::with_capacity(52 + self.segments.len() * SEG_META_ENCODED_LEN);
        body.extend_from_slice(&self.epoch.to_le_bytes());
        body.extend_from_slice(&self.origin_lsn.0.to_le_bytes());
        body.extend_from_slice(&self.retained_after_lsn.0.to_le_bytes());
        body.extend_from_slice(&self.durable_commit_lsn.0.to_le_bytes());
        body.extend_from_slice(&self.acked_safe_lsn.0.to_le_bytes());
        body.extend_from_slice(&self.next_seq.to_le_bytes());
        body.extend_from_slice(&(self.segments.len() as u32).to_le_bytes());
        for seg in &self.segments {
            body.extend_from_slice(&seg.seq.to_le_bytes());
            body.extend_from_slice(&seg.prev_seq.to_le_bytes());
            body.extend_from_slice(&seg.first_commit_lsn.0.to_le_bytes());
            body.extend_from_slice(&seg.last_commit_lsn.0.to_le_bytes());
            body.extend_from_slice(&seg.committed_bytes.to_le_bytes());
            body.extend_from_slice(&seg.tx_count.to_le_bytes());
            body.push(u8::from(seg.sealed));
        }
        wrap_versioned_frame(MANIFEST_MAGIC, &body)
    }

    /// Decode and validate a [`JournalManifest`] from `buf`, returning `(manifest, bytes_consumed)`.
    pub fn decode(buf: &[u8]) -> Result<(Self, usize), JournalWireError> {
        let (body, total) = unwrap_versioned_frame(buf, MANIFEST_MAGIC)?;

        let mut pos = 0usize;
        let epoch = read_u64(body, &mut pos, "epoch")?;
        let origin_lsn = Lsn(read_u64(body, &mut pos, "origin_lsn")?);
        let retained_after_lsn = Lsn(read_u64(body, &mut pos, "retained_after_lsn")?);
        let durable_commit_lsn = Lsn(read_u64(body, &mut pos, "durable_commit_lsn")?);
        let acked_safe_lsn = Lsn(read_u64(body, &mut pos, "acked_safe_lsn")?);
        let next_seq = read_u64(body, &mut pos, "next_seq")?;
        let seg_count = read_u32(body, &mut pos, "seg_count")? as usize;
        let needed = seg_count
            .checked_mul(SEG_META_ENCODED_LEN)
            .ok_or(JournalWireError::Truncated("segment metadata count overflow"))?;
        if body.len().saturating_sub(pos) != needed {
            return Err(JournalWireError::InvalidManifest(
                "manifest body length does not match segment count".to_string(),
            ));
        }

        let mut segments = Vec::with_capacity(seg_count);
        for _ in 0..seg_count {
            let seq = read_u64(body, &mut pos, "seg.seq")?;
            let prev_seq = read_u64(body, &mut pos, "seg.prev_seq")?;
            let first_commit_lsn = Lsn(read_u64(body, &mut pos, "seg.first_commit_lsn")?);
            let last_commit_lsn = Lsn(read_u64(body, &mut pos, "seg.last_commit_lsn")?);
            let committed_bytes = read_u64(body, &mut pos, "seg.committed_bytes")?;
            let tx_count = read_u64(body, &mut pos, "seg.tx_count")?;
            let sealed_raw = read_bytes(body, &mut pos, 1, "seg.sealed")?[0];
            if sealed_raw > 1 {
                return Err(JournalWireError::InvalidManifest(format!(
                    "invalid segment sealed flag {sealed_raw}"
                )));
            }
            segments.push(SegmentMeta {
                seq,
                prev_seq,
                first_commit_lsn,
                last_commit_lsn,
                committed_bytes,
                tx_count,
                sealed: sealed_raw == 1,
            });
        }

        let manifest = Self {
            epoch,
            origin_lsn,
            retained_after_lsn,
            durable_commit_lsn,
            acked_safe_lsn,
            next_seq,
            segments,
        };
        manifest.validate()?;
        Ok((manifest, total))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_roundtrip_and_chain_invariants() {
        let m = JournalManifest {
            epoch: 3,
            origin_lsn: Lsn(100),
            retained_after_lsn: Lsn(150),
            durable_commit_lsn: Lsn(350),
            acked_safe_lsn: Lsn(400),
            next_seq: 4,
            segments: vec![
                SegmentMeta {
                    seq: 2,
                    prev_seq: 1,
                    first_commit_lsn: Lsn(200),
                    last_commit_lsn: Lsn(250),
                    committed_bytes: 512,
                    tx_count: 2,
                    sealed: true,
                },
                SegmentMeta {
                    seq: 3,
                    prev_seq: 2,
                    first_commit_lsn: Lsn(300),
                    last_commit_lsn: Lsn(350),
                    committed_bytes: 256,
                    tx_count: 1,
                    sealed: false,
                },
            ],
        };
        let bytes = m.encode();
        let (decoded, consumed) = JournalManifest::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, m);

        // Missing intermediate segment in sequence chain must fail validation.
        let mut gapped = m.clone();
        gapped.segments[1].seq = 4;
        gapped.segments[1].prev_seq = 3;
        gapped.next_seq = 5;
        assert!(matches!(
            gapped.validate(),
            Err(JournalWireError::InvalidManifest(_))
        ));

        // First retained segment <= retained_after_lsn must fail validation.
        let mut bad_bound = m;
        bad_bound.retained_after_lsn = Lsn(200);
        assert!(matches!(
            bad_bound.validate(),
            Err(JournalWireError::InvalidManifest(_))
        ));
    }
}
