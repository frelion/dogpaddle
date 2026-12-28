//! Arbitrary-precision canonical PostgreSQL `NUMERIC`.
//!
//! Representation invariants:
//! - Zero: `sign == 0`, `msb_exp == 0`, `digits.is_empty()`.
//! - Non-zero: `sign` is `-1` or `+1`; `digits` holds decimal digits `0..=9`
//!   with `digits[0] != 0` and `*digits.last().unwrap() != 0`; `msb_exp` is
//!   the power of 10 of `digits[0]`, so
//!   `value = sign * int(digits) * 10^(msb_exp - (digits.len() - 1))`.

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
    serde::Deserialize,
)]
pub struct PgNumeric {
    sign: i8,
    msb_exp: i32,
    digits: Vec<u8>,
}

fn cmp_canonical(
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
    }
}

impl PartialEq for PgNumeric {
    fn eq(&self, other: &Self) -> bool {
        self.sign == other.sign && self.msb_exp == other.msb_exp && self.digits == other.digits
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
        cmp_canonical(
            self.sign,
            self.msb_exp,
            &self.digits,
            other.sign,
            other.msb_exp,
            &other.digits,
        )
    }
}

impl Hash for PgNumeric {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.sign.hash(state);
        self.msb_exp.hash(state);
        self.digits.hash(state);
    }
}

impl PartialEq for ArchivedPgNumeric {
    fn eq(&self, other: &Self) -> bool {
        self.sign == other.sign
            && self.msb_exp == other.msb_exp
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
    }
}

impl PgNumeric {
    pub fn zero() -> Self {
        Self::default()
    }

    pub fn is_zero(&self) -> bool {
        self.sign == 0
    }

    /// Parse PostgreSQL text-format `NUMERIC` (e.g. `"0"`, `"-12.3400"`, `"1e-5"`).
    /// Rejects `NaN`, `Infinity`, and `-Infinity` fail-closed.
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

        let first_nz = match raw_digits.iter().position(|&d| d != 0) {
            Some(pos) => pos,
            None => return Ok(Self::zero()),
        };
        let last_nz = raw_digits
            .iter()
            .rposition(|&d| d != 0)
            .expect("at least one non-zero digit");

        let digits = raw_digits[first_nz..=last_nz].to_vec();
        let msb_exp_i64 = (int_part.len() as i64) - 1 - (first_nz as i64) + explicit_exp;
        let msb_exp = i32::try_from(msb_exp_i64)
            .map_err(|_| ValueError::NumericExponentOverflow(raw.to_string()))?;

        Ok(Self {
            sign: if neg { -1 } else { 1 },
            msb_exp,
            digits,
        })
    }

    pub fn from_i64(v: i64) -> Self {
        Self::from_bigint_and_lsb_exp(BigInt::from(v), 0)
    }

    fn to_bigint_and_lsb_exp(&self) -> (BigInt, i32) {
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

    fn from_bigint_and_lsb_exp(val: BigInt, lsb_exp: i32) -> Self {
        if val.is_zero() {
            return Self::zero();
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
        Self {
            sign,
            msb_exp,
            digits,
        }
    }

    pub fn checked_add(&self, other: &Self) -> Self {
        if self.is_zero() {
            return other.clone();
        }
        if other.is_zero() {
            return self.clone();
        }
        let (a_int, a_exp) = self.to_bigint_and_lsb_exp();
        let (b_int, b_exp) = other.to_bigint_and_lsb_exp();
        let common_exp = a_exp.min(b_exp);
        let a_scaled = if a_exp > common_exp {
            a_int * BigInt::from(10u8).pow((a_exp - common_exp) as u32)
        } else {
            a_int
        };
        let b_scaled = if b_exp > common_exp {
            b_int * BigInt::from(10u8).pow((b_exp - common_exp) as u32)
        } else {
            b_int
        };
        Self::from_bigint_and_lsb_exp(a_scaled + b_scaled, common_exp)
    }

    pub fn checked_sub(&self, other: &Self) -> Self {
        self.checked_add(&other.negate())
    }

    pub fn checked_mul(&self, other: &Self) -> Self {
        if self.is_zero() || other.is_zero() {
            return Self::zero();
        }
        let (a_int, a_exp) = self.to_bigint_and_lsb_exp();
        let (b_int, b_exp) = other.to_bigint_and_lsb_exp();
        Self::from_bigint_and_lsb_exp(a_int * b_int, a_exp + b_exp)
    }

    pub fn negate(&self) -> Self {
        if self.is_zero() {
            Self::zero()
        } else {
            Self {
                sign: -self.sign,
                msb_exp: self.msb_exp,
                digits: self.digits.clone(),
            }
        }
    }

    pub fn mul_i64(&self, weight: i64) -> Self {
        if self.is_zero() || weight == 0 {
            return Self::zero();
        }
        if weight == 1 {
            return self.clone();
        }
        if weight == -1 {
            return self.negate();
        }
        let (val, lsb_exp) = self.to_bigint_and_lsb_exp();
        Self::from_bigint_and_lsb_exp(val * BigInt::from(weight), lsb_exp)
    }

    /// Base-10000 `(weight, first_digit)` matching PostgreSQL `numeric.c::NumericVar`.
    fn pg_base10000_head(&self) -> (i32, i32) {
        if self.sign == 0 {
            return (0, 0);
        }
        let weight = self.msb_exp.div_euclid(4);
        let mut first_digit = 0i32;
        let group_start_exp = weight * 4 + 3;
        for offset in 0..4i32 {
            let exp = group_start_exp - offset;
            let d = if exp > self.msb_exp {
                0
            } else {
                let idx = (self.msb_exp - exp) as usize;
                self.digits.get(idx).copied().unwrap_or(0) as i32
            };
            first_digit = first_digit * 10 + d;
        }
        (weight, first_digit)
    }

    /// Canonical display scale (`max(0, -lsb_exp)`).
    pub fn canonical_scale(&self) -> i32 {
        if self.sign == 0 {
            return 0;
        }
        let lsb_exp = self.msb_exp - ((self.digits.len() as i32) - 1);
        (-lsb_exp).max(0)
    }

    /// PostgreSQL 18 `numeric_div` (`select_div_scale` + half-away-from-zero rounding).
    pub fn pg_div(&self, other: &Self, min_dscale: i32) -> Result<Self, ValueError> {
        if other.is_zero() {
            return Err(ValueError::InvalidNumeric("division by zero".to_string()));
        }
        if self.is_zero() {
            return Ok(Self::zero());
        }

        // Match PG 18 `src/include/utils/numeric.h` & `numeric.c::select_div_scale`.
        const NUMERIC_MIN_SIG_DIGITS: i32 = 16;
        const NUMERIC_MIN_DISPLAY_SCALE: i32 = 0;
        const DEC_DIGITS: i32 = 4;

        let (weight1, first1) = self.pg_base10000_head();
        let (weight2, first2) = other.pg_base10000_head();
        let mut qweight = weight1 - weight2;
        if first1 <= first2 {
            qweight -= 1;
        }
        let rscale = (NUMERIC_MIN_SIG_DIGITS - qweight * DEC_DIGITS)
            .max(self.canonical_scale())
            .max(other.canonical_scale())
            .max(min_dscale)
            .max(NUMERIC_MIN_DISPLAY_SCALE);

        let (a_int, a_exp) = self.to_bigint_and_lsb_exp();
        let (b_int, b_exp) = other.to_bigint_and_lsb_exp();
        let res_neg = (self.sign < 0) ^ (other.sign < 0);
        let mut num = a_int.abs();
        let mut den = b_int.abs();
        let shift = (a_exp - b_exp) + rscale;
        if shift >= 0 {
            num *= BigInt::from(10u8).pow(shift as u32);
        } else {
            den *= BigInt::from(10u8).pow((-shift) as u32);
        }

        let mut quot = &num / &den;
        let rem = &num % &den;
        if (&rem << 1) >= den {
            quot += 1u8;
        }
        let signed_quot = if res_neg { -quot } else { quot };
        Ok(Self::from_bigint_and_lsb_exp(signed_quot, -rscale))
    }

    pub fn to_pg_string(&self) -> String {
        if self.sign == 0 {
            return "0".to_string();
        }
        let mut out = String::new();
        if self.sign < 0 {
            out.push('-');
        }
        let len = self.digits.len() as i32;
        let lsb_exp = self.msb_exp - (len - 1);
        if lsb_exp >= 0 {
            for &d in &self.digits {
                out.push((b'0' + d) as char);
            }
            for _ in 0..lsb_exp {
                out.push('0');
            }
        } else if self.msb_exp >= 0 {
            let int_len = (self.msb_exp + 1) as usize;
            for &d in &self.digits[..int_len] {
                out.push((b'0' + d) as char);
            }
            out.push('.');
            for &d in &self.digits[int_len..] {
                out.push((b'0' + d) as char);
            }
        } else {
            out.push_str("0.");
            for _ in 0..(-self.msb_exp - 1) {
                out.push('0');
            }
            for &d in &self.digits {
                out.push((b'0' + d) as char);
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
mod tests {
    use super::*;

    #[test]
    fn numeric_canonical_equality_and_archived_ordering() {
        assert_eq!(
            PgNumeric::parse("0").unwrap(),
            PgNumeric::parse("-0.000").unwrap()
        );
        assert_eq!(
            PgNumeric::parse("1.0").unwrap(),
            PgNumeric::parse("1.0000").unwrap()
        );
        assert_eq!(
            PgNumeric::parse("0012.3400").unwrap(),
            PgNumeric::parse("12.34").unwrap()
        );
        assert_eq!(
            PgNumeric::parse("1.23e2").unwrap(),
            PgNumeric::parse("123").unwrap()
        );

        let mut vals: Vec<PgNumeric> = [
            "100",
            "-100",
            "-10.5",
            "-10.05",
            "-0.001",
            "0",
            "0.001",
            "0.01",
            "1.2",
            "1.23",
            "9.99",
            "10",
            "9999999999999999999999999999999999999999.1234567890123456789",
        ]
        .into_iter()
        .map(|s| PgNumeric::parse(s).unwrap())
        .collect();

        vals.sort();
        let archived_bytes: Vec<_> = vals
            .iter()
            .map(|v| rkyv::to_bytes::<_, 256>(v).unwrap())
            .collect();
        for i in 0..vals.len() {
            for j in 0..vals.len() {
                // SAFETY: bytes were just produced by `rkyv::to_bytes::<_, 256>` on `PgNumeric`.
                let ai = unsafe { rkyv::archived_root::<PgNumeric>(&archived_bytes[i]) };
                let aj = unsafe { rkyv::archived_root::<PgNumeric>(&archived_bytes[j]) };
                assert_eq!(vals[i].cmp(&vals[j]), ai.cmp(aj));
                assert_eq!(vals[i].cmp(&vals[j]), ai.cmp_unarchived(&vals[j]));
            }
        }
    }

    #[test]
    fn numeric_exact_arithmetic_and_non_finite_rejected() {
        let a = PgNumeric::parse("123456789012345678901234567890.000123456789").unwrap();
        let b = PgNumeric::parse("-123456789012345678901234567890.000123456788").unwrap();
        assert_eq!(a.checked_add(&b).to_pg_string(), "0.000000000001");

        let c = PgNumeric::parse("19.95").unwrap();
        assert_eq!(c.mul_i64(3).to_pg_string(), "59.85");
        assert_eq!(c.mul_i64(-3).checked_add(&c.mul_i64(3)), PgNumeric::zero());

        for bad in ["NaN", "nan", "Infinity", "-Infinity", "inf", "-inf"] {
            assert!(matches!(
                PgNumeric::parse(bad),
                Err(ValueError::NonFiniteNumeric(_))
            ));
        }
    }
}
