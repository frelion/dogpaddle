//! Arbitrary-precision PostgreSQL `NUMERIC` preserving display scale (`dscale`).
//!
//! Representation invariants:
//! - Zero: `sign == 0`, `msb_exp == 0`, `digits.is_empty()`, `dscale >= 0`.
//! - Non-zero: `sign` is `-1` or `+1`; `digits` holds decimal digits `0..=9`
//!   with `digits[0] != 0` and `*digits.last().unwrap() != 0`; `msb_exp` is
//!   the power of 10 of `digits[0]`, so
//!   `value = sign * int(digits) * 10^(msb_exp - (digits.len() - 1))`;
//!   `dscale >= canonical_scale() >= 0`.
//!
//! Storage identity (`Eq`/`Ord`/`Hash` and `ArchivedPgNumeric`) compares numeric
//! value first (`sign`, `msb_exp`, `digits`) and `dscale` as a deterministic
//! tie-breaker so DBSP `OrdZSet` distinguishes `1.0` from `1.00`.
//! SQL value comparisons MUST use [`PgNumeric::cmp_value`].

#[path = "numeric_ops.rs"]
mod ops;

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};

use num_bigint::{BigInt, Sign};
use num_traits::{Signed, Zero};
use rkyv::{Archive, Deserialize, Serialize};
use size_of::SizeOf;

use super::ValueError;

#[derive(
    Clone,
    Default,
    Debug,
    SizeOf,
    Archive,
    Serialize,
    Deserialize,
    serde::Serialize,
)]
pub struct PgNumeric {
    pub(super) sign: i8,
    pub(super) msb_exp: i32,
    pub(super) dscale: i32,
    pub(super) digits: Vec<u8>,
}

impl<'de> serde::Deserialize<'de> for PgNumeric {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        struct RawPgNumeric {
            sign: i8,
            msb_exp: i32,
            #[serde(default)]
            dscale: Option<i32>,
            digits: Vec<u8>,
        }
        let raw = <RawPgNumeric as serde::Deserialize>::deserialize(deserializer)?;
        let canonical_scale = if raw.sign == 0 || raw.digits.is_empty() {
            0
        } else {
            (raw.digits.len() as i32 - 1 - raw.msb_exp).max(0)
        };
        let dscale = raw.dscale.unwrap_or(canonical_scale).max(canonical_scale);
        Ok(Self {
            sign: raw.sign,
            msb_exp: raw.msb_exp,
            dscale,
            digits: raw.digits,
        })
    }
}

pub(super) fn cmp_canonical(
    a_sign: i8,
    a_msb: i32,
    a_digits: &[u8],
    b_sign: i8,
    b_msb: i32,
    b_digits: &[u8],
) -> Ordering {
    match a_sign.cmp(&b_sign) {
        Ordering::Equal => match a_sign {
            0 => Ordering::Equal,
            1 => a_msb.cmp(&b_msb).then_with(|| a_digits.cmp(b_digits)),
            -1 => b_msb.cmp(&a_msb).then_with(|| b_digits.cmp(a_digits)),
            _ => unreachable!("canonical sign must be -1, 0, or 1"),
        },
        other => other,
    }
}

impl ArchivedPgNumeric {
    /// Compare an archived `PgNumeric` directly against an unarchived `PgNumeric`
    /// without deserializing. Used by DBSP's `OrdRepr` bridge.
    pub fn cmp_unarchived(&self, other: &PgNumeric) -> Ordering {
        cmp_canonical(
            self.sign,
            self.msb_exp,
            self.digits.as_slice(),
            other.sign,
            other.msb_exp,
            &other.digits,
        )
        .then_with(|| self.dscale.cmp(&other.dscale))
    }
}

impl PartialEq for PgNumeric {
    fn eq(&self, other: &Self) -> bool {
        self.sign == other.sign
            && self.msb_exp == other.msb_exp
            && self.dscale == other.dscale
            && self.digits == other.digits
    }
}

impl Eq for PgNumeric {}

impl PartialOrd for PgNumeric {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PgNumeric {
    fn cmp(&self, other: &Self) -> Ordering {
        self.cmp_value(other)
            .then_with(|| self.dscale.cmp(&other.dscale))
    }
}

impl Hash for PgNumeric {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.hash_value(state);
        self.dscale.hash(state);
    }
}

impl PartialEq for ArchivedPgNumeric {
    fn eq(&self, other: &Self) -> bool {
        self.sign == other.sign
            && self.msb_exp == other.msb_exp
            && self.dscale == other.dscale
            && self.digits.as_slice() == other.digits.as_slice()
    }
}

impl Eq for ArchivedPgNumeric {}

impl PartialOrd for ArchivedPgNumeric {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ArchivedPgNumeric {
    fn cmp(&self, other: &Self) -> Ordering {
        cmp_canonical(
            self.sign,
            self.msb_exp,
            self.digits.as_slice(),
            other.sign,
            other.msb_exp,
            other.digits.as_slice(),
        )
        .then_with(|| self.dscale.cmp(&other.dscale))
    }
}

impl PgNumeric {
    pub fn zero() -> Self {
        Self::default()
    }

    pub fn zero_with_dscale(dscale: i32) -> Self {
        Self {
            sign: 0,
            msb_exp: 0,
            dscale: dscale.max(0),
            digits: Vec::new(),
        }
    }

    pub fn is_zero(&self) -> bool {
        self.sign == 0
    }

    pub fn dscale(&self) -> i32 {
        self.dscale
    }

    pub fn with_dscale(&self, dscale: i32) -> Self {
        Self {
            sign: self.sign,
            msb_exp: self.msb_exp,
            dscale: dscale.max(self.canonical_scale()).max(0),
            digits: self.digits.clone(),
        }
    }

    pub(super) fn strip_trailing_scale(&self) -> Self {
        Self {
            sign: self.sign,
            msb_exp: self.msb_exp,
            dscale: self.canonical_scale(),
            digits: self.digits.clone(),
        }
    }

    /// Compare SQL numeric value ignoring `dscale` (`1.0 == 1.00`, `0 == -0.00`).
    pub fn cmp_value(&self, other: &Self) -> Ordering {
        cmp_canonical(
            self.sign,
            self.msb_exp,
            &self.digits,
            other.sign,
            other.msb_exp,
            &other.digits,
        )
    }

    /// Hash SQL numeric value ignoring `dscale` (consistent with [`PgNumeric::cmp_value`]).
    pub fn hash_value<H: Hasher>(&self, state: &mut H) {
        self.sign.hash(state);
        self.msb_exp.hash(state);
        self.digits.hash(state);
    }

    /// Parse PostgreSQL text-format `NUMERIC` (e.g. `"0"`, `"-12.3400"`, `"1e-5"`).
    /// Preserves `dscale` including trailing zeros and rejects `NaN`/`Infinity` fail-closed.
    pub fn parse(raw: &str) -> Result<Self, ValueError> {
        let s = raw.trim();
        if s.is_empty() {
            return Err(ValueError::InvalidNumeric(raw.to_string()));
        }

        let lower = s.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "nan" | "inf" | "+inf" | "-inf" | "infinity" | "+infinity" | "-infinity"
        ) {
            return Err(ValueError::NonFiniteNumeric(raw.to_string()));
        }

        let (neg, rest) = if let Some(r) = s.strip_prefix('-') {
            (true, r)
        } else if let Some(r) = s.strip_prefix('+') {
            (false, r)
        } else {
            (false, s)
        };

        let (mantissa, exp_part) = match rest.find(['e', 'E']) {
            Some(idx) => (&rest[..idx], Some(&rest[idx + 1..])),
            None => (rest, None),
        };

        let explicit_exp: i64 = match exp_part {
            Some(ep) => ep
                .parse::<i64>()
                .map_err(|_| ValueError::InvalidNumeric(raw.to_string()))?,
            None => 0,
        };

        let (int_part, frac_part) = match mantissa.find('.') {
            Some(dot) => {
                let frac = &mantissa[dot + 1..];
                if frac.contains('.') {
                    return Err(ValueError::InvalidNumeric(raw.to_string()));
                }
                (&mantissa[..dot], frac)
            }
            None => (mantissa, ""),
        };

        if int_part.is_empty() && frac_part.is_empty() {
            return Err(ValueError::InvalidNumeric(raw.to_string()));
        }

        let mut raw_digits = Vec::with_capacity(int_part.len() + frac_part.len());
        for b in int_part.bytes().chain(frac_part.bytes()) {
            if !b.is_ascii_digit() {
                return Err(ValueError::InvalidNumeric(raw.to_string()));
            }
            raw_digits.push(b - b'0');
        }

        let dscale_i64 = (frac_part.len() as i64)
            .checked_sub(explicit_exp)
            .ok_or_else(|| ValueError::NumericExponentOverflow(raw.to_string()))?;
        let dscale = i32::try_from(dscale_i64.max(0))
            .map_err(|_| ValueError::NumericExponentOverflow(raw.to_string()))?;

        let first_nz = match raw_digits.iter().position(|&d| d != 0) {
            Some(pos) => pos,
            None => return Ok(Self::zero_with_dscale(dscale)),
        };
        let last_nz = raw_digits
            .iter()
            .rposition(|&d| d != 0)
            .expect("at least one non-zero digit");

        let digits = raw_digits[first_nz..=last_nz].to_vec();
        let msb_exp_i64 = (int_part.len() as i64) - 1 - (first_nz as i64) + explicit_exp;
        let msb_exp = i32::try_from(msb_exp_i64)
            .map_err(|_| ValueError::NumericExponentOverflow(raw.to_string()))?;
        let lsb_exp = msb_exp - ((digits.len() as i32) - 1);
        let canonical_scale = (-lsb_exp).max(0);

        Ok(Self {
            sign: if neg { -1 } else { 1 },
            msb_exp,
            dscale: dscale.max(canonical_scale),
            digits,
        })
    }

    pub fn from_i64(v: i64) -> Self {
        Self::from_bigint_and_lsb_exp_with_dscale(BigInt::from(v), 0, 0)
    }

    pub(super) fn to_bigint_and_lsb_exp(&self) -> (BigInt, i32) {
        if self.sign == 0 {
            return (BigInt::zero(), 0);
        }
        let mut mag = BigInt::zero();
        for &d in &self.digits {
            mag *= 10u8;
            mag += d;
        }
        let val = if self.sign < 0 { -mag } else { mag };
        let lsb_exp = self.msb_exp - ((self.digits.len() as i32) - 1);
        (val, lsb_exp)
    }

    pub(super) fn from_bigint_and_lsb_exp_with_dscale(
        val: BigInt,
        lsb_exp: i32,
        dscale: i32,
    ) -> Self {
        if val.is_zero() {
            return Self::zero_with_dscale(dscale);
        }
        let sign = if val.sign() == Sign::Minus { -1 } else { 1 };
        let s = val.abs().to_string();
        let mut digits: Vec<u8> = s.bytes().map(|b| b - b'0').collect();
        let mut trailing_zeros = 0i32;
        while digits.last() == Some(&0) {
            digits.pop();
            trailing_zeros += 1;
        }
        let new_lsb = lsb_exp + trailing_zeros;
        let msb_exp = new_lsb + (digits.len() as i32) - 1;
        let canonical_scale = (-new_lsb).max(0);
        Self {
            sign,
            msb_exp,
            dscale: dscale.max(canonical_scale).max(0),
            digits,
        }
    }

    /// Canonical display scale (`max(0, -lsb_exp)`).
    pub fn canonical_scale(&self) -> i32 {
        if self.sign == 0 {
            return 0;
        }
        let lsb_exp = self.msb_exp - ((self.digits.len() as i32) - 1);
        (-lsb_exp).max(0)
    }

    pub fn to_pg_string(&self) -> String {
        if self.sign == 0 {
            if self.dscale == 0 {
                return "0".to_string();
            }
            let mut out = String::with_capacity(2 + self.dscale as usize);
            out.push_str("0.");
            for _ in 0..self.dscale {
                out.push('0');
            }
            return out;
        }
        let mut out = String::new();
        if self.sign < 0 {
            out.push('-');
        }
        let len = self.digits.len() as i32;
        let lsb_exp = self.msb_exp - (len - 1);
        let frac_emitted = if lsb_exp >= 0 {
            for &d in &self.digits {
                out.push((b'0' + d) as char);
            }
            for _ in 0..lsb_exp {
                out.push('0');
            }
            0
        } else if self.msb_exp >= 0 {
            let int_len = (self.msb_exp + 1) as usize;
            for &d in &self.digits[..int_len] {
                out.push((b'0' + d) as char);
            }
            out.push('.');
            for &d in &self.digits[int_len..] {
                out.push((b'0' + d) as char);
            }
            (self.digits.len() - int_len) as i32
        } else {
            out.push_str("0.");
            let leading_zeros = -self.msb_exp - 1;
            for _ in 0..leading_zeros {
                out.push('0');
            }
            for &d in &self.digits {
                out.push((b'0' + d) as char);
            }
            leading_zeros + len
        };
        if self.dscale > frac_emitted {
            if frac_emitted == 0 {
                out.push('.');
            }
            for _ in 0..(self.dscale - frac_emitted) {
                out.push('0');
            }
        }
        out
    }
}

impl fmt::Display for PgNumeric {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_pg_string())
    }
}

#[cfg(test)]
#[path = "numeric_tests.rs"]
mod tests;
