//! Strong `Lsn` value type and [`LsnWatermark`] invariant guard.

use std::fmt;

/// PostgreSQL Write-Ahead Log position (`pg_lsn`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Lsn(pub u64);

impl Lsn {
    pub const ZERO: Self = Self(0);

    pub fn parse(raw: &str) -> Result<Self, String> {
        let s = raw.trim();
        let (hi, lo) = s
            .split_once('/')
            .ok_or_else(|| format!("invalid pg_lsn '{raw}': missing '/'"))?;
        let hi_val = u64::from_str_radix(hi, 16)
            .map_err(|e| format!("invalid pg_lsn high part '{hi}': {e}"))?;
        let lo_val = u64::from_str_radix(lo, 16)
            .map_err(|e| format!("invalid pg_lsn low part '{lo}': {e}"))?;
        Ok(Self((hi_val << 32) | lo_val))
    }

    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for Lsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:X}/{:X}", self.0 >> 32, self.0 & 0xffff_ffff)
    }
}

/// Watermark enforcing the invariant `checkpoint <= applied` at all times.
///
/// The replication slot `confirmed_flush_lsn` MUST never be acked above
/// [`Self::keepalive_ack`], guaranteeing that transactions in
/// `(checkpoint, applied]` remain available for silent replay on crash recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LsnWatermark {
    checkpoint: Lsn,
    applied: Lsn,
}

impl LsnWatermark {
    pub const fn new_aligned(lsn: Lsn) -> Self {
        Self {
            checkpoint: lsn,
            applied: lsn,
        }
    }

    pub fn from_persisted(checkpoint: Lsn, applied: Lsn) -> Result<Self, String> {
        if checkpoint > applied {
            return Err(format!(
                "inconsistent catalog LSNs: checkpoint_lsn ({checkpoint}) > applied_lsn ({applied})"
            ));
        }
        Ok(Self {
            checkpoint,
            applied,
        })
    }

    pub const fn checkpoint(self) -> Lsn {
        self.checkpoint
    }

    pub const fn applied(self) -> Lsn {
        self.applied
    }

    pub fn has_uncheckpointed(self) -> bool {
        self.applied > self.checkpoint
    }

    pub fn advance_applied(&mut self, end_lsn: Lsn) {
        debug_assert!(end_lsn > self.applied);
        self.applied = end_lsn;
    }

    pub fn advance_checkpoint(&mut self) {
        self.checkpoint = self.applied;
    }

    /// Safe `confirmed_flush_lsn` to report on a replication `Keepalive`.
    ///
    /// Advances past `checkpoint` ONLY when outside an open transaction AND
    /// there are zero uncheckpointed commits (`applied == checkpoint`).
    pub fn keepalive_ack(self, in_tx: bool, wal_end: Lsn) -> Lsn {
        if !in_tx && self.applied == self.checkpoint {
            self.checkpoint.max(wal_end)
        } else {
            self.checkpoint
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lsn_roundtrip_and_watermark_invariant() {
        let lsn = Lsn::parse("1A/0000B3F0").unwrap();
        assert_eq!(lsn.to_string(), "1A/B3F0");
        assert!(LsnWatermark::from_persisted(Lsn(20), Lsn(10)).is_err());

        let mut wm = LsnWatermark::new_aligned(Lsn(100));
        assert_eq!(wm.keepalive_ack(false, Lsn(200)), Lsn(200));
        assert_eq!(wm.keepalive_ack(true, Lsn(200)), Lsn(100));

        wm.advance_applied(Lsn(150));
        assert!(wm.has_uncheckpointed());
        // Must NEVER ack past checkpoint while uncheckpointed commits exist.
        assert_eq!(wm.keepalive_ack(false, Lsn(200)), Lsn(100));
        wm.advance_checkpoint();
        assert!(!wm.has_uncheckpointed());
        assert_eq!(wm.keepalive_ack(false, Lsn(200)), Lsn(200));
    }
}
