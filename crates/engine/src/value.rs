//! Dynamic SQL value and row model compatible with `dbsp::DBData`.
//!
//! All types here implement `Ord`, `Eq`, `Hash`, `SizeOf`, `rkyv` archiving
//! (with matching `Ord` on the archived representation for on-disk B-trees),
//! `IsNone`, and `SupportsRoaring`.
//!
//! Semantic contract:
//! - `Value::Null` compares equal to `Value::Null` and sorts before non-null
//!   values in internal DBSP storage/keys. This matches SQL `GROUP BY` and
//!   `DISTINCT` equivalence (`IS NOT DISTINCT FROM`).
//! - For SQL `JOIN` keys and `WHERE` predicates, callers MUST explicitly check
//!   `Value::is_null()` (e.g. drop `NULL` join keys before entering DBSP join)
//!   so SQL three-valued logic is preserved.
//! - `PgNumeric` stores arbitrary-precision finite decimals in canonical form
//!   (`1.0 == 1.00`, `-0.0 == 0.0`) and rejects `NaN`/`Infinity` fail-closed.

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};

use dbsp::dynamic::OrdRepr;
use num_bigint::{BigInt, Sign};
use num_traits::{Signed, Zero};
use rkyv::{Archive, Deserialize, Serialize};
use size_of::SizeOf;
use thiserror::Error;

/// Error returned when parsing or constructing a [`PgNumeric`] or [`Value`].
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ValueError {
    #[error("invalid PostgreSQL NUMERIC literal: {0}")]
    InvalidNumeric(String),
    #[error("non-finite PostgreSQL NUMERIC value ({0}) is not supported")]
    NonFiniteNumeric(String),
    #[error("PostgreSQL NUMERIC exponent out of supported range: {0}")]
    NumericExponentOverflow(String),
    #[error("invalid value for type {ty}: {detail}")]
    InvalidValue { ty: &'static str, detail: String },
}

/// Arbitrary-precision finite PostgreSQL `NUMERIC` stored in canonical form.
///
/// Representation invariants:
/// - Zero: `sign == 0`, `msb_exp == 0`, `digits.is_empty()`.
/// - Non-zero: `sign` is `-1` or `+1`; `digits` holds decimal digits `0..=9`
///   with `digits[0] != 0` and `*digits.last().unwrap() != 0`; `msb_exp` is
///   the power of 10 of `digits[0]` so:
///   `value = sign * int(digits) * 10^(msb_exp - (digits.len() - 1))`.
#[derive(
    Clone,
    Default,
    Debug,
    SizeOf,
    Archive,
    Serialize,
    Deserialize,
    feldera_macros::IsNone,
    serde::Serialize,
    serde::Deserialize,
)]
pub struct PgNumeric {
    sign: i8,
    msb_exp: i32,
    digits: Vec<u8>,
}

impl OrdRepr<PgNumeric> for ArchivedPgNumeric {
    fn ord_cmp(&self, other: &PgNumeric) -> Ordering {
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
    /// Exact zero (`0`).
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

    /// Construct from an `i64`.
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

    /// Exact addition: `self + other`.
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

    /// Exact subtraction: `self - other`.
    pub fn checked_sub(&self, other: &Self) -> Self {
        self.checked_add(&other.negate())
    }

    /// Exact multiplication: `self * other`.
    pub fn checked_mul(&self, other: &Self) -> Self {
        if self.is_zero() || other.is_zero() {
            return Self::zero();
        }
        let (a_int, a_exp) = self.to_bigint_and_lsb_exp();
        let (b_int, b_exp) = other.to_bigint_and_lsb_exp();
        Self::from_bigint_and_lsb_exp(a_int * b_int, a_exp + b_exp)
    }

    /// Exact negation: `-self`.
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

    /// Exact multiplication by an `i64` Z-set weight.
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

    /// Base-10000 `(weight, first_digit)` matching PostgreSQL `numeric.c` `NumericVar`.
    fn pg_base10000_head(&self) -> (i32, i32) {
        if self.sign == 0 {
            return (0, 0);
        }
        let weight = self.msb_exp.div_euclid(4);
        let pos_in_group = self.msb_exp.rem_euclid(4); // 0..=3 (3 = thousands, 0 = ones)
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
        let _ = pos_in_group;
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
    /// Returns `Err` on division by zero.
    pub fn pg_div(&self, other: &Self, min_dscale: i32) -> Result<Self, ValueError> {
        if other.is_zero() {
            return Err(ValueError::InvalidNumeric("division by zero".to_string()));
        }
        if self.is_zero() {
            return Ok(Self::zero());
        }

        // Match PG 18 `select_div_scale` from src/backend/utils/adt/numeric.c
        // and src/include/utils/numeric.h (`NUMERIC_MIN_DISPLAY_SCALE = 0`,
        // `NUMERIC_MIN_SIG_DIGITS = 16`).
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

        // Compute `round_half_away_from_zero((self / other) * 10^rscale)`.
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
        // Half-away-from-zero: if 2 * rem >= den, increment |quot|.
        if (&rem << 1) >= den {
            quot += 1u8;
        }
        let signed_quot = if res_neg { -quot } else { quot };
        Ok(Self::from_bigint_and_lsb_exp(signed_quot, -rscale))
    }

    /// Format as a standard PostgreSQL `NUMERIC` literal (never scientific
    /// notation for normal ranges, exact decimal value).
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

/// Supported PostgreSQL column types for Phase 1 dynamic encoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum PgType {
    Bool,
    Int2,
    Int4,
    Int8,
    Numeric,
    Text,
    Bytea,
}

impl PgType {
    /// Parse a PostgreSQL text-format value into a typed [`Value`].
    pub fn parse_text(self, text: &str) -> Result<Value, ValueError> {
        match self {
            PgType::Bool => match text {
                "t" | "true" | "TRUE" | "1" => Ok(Value::Bool(true)),
                "f" | "false" | "FALSE" | "0" => Ok(Value::Bool(false)),
                _ => Err(ValueError::InvalidValue {
                    ty: "bool",
                    detail: text.to_string(),
                }),
            },
            PgType::Int2 => text
                .trim()
                .parse::<i16>()
                .map(Value::Int16)
                .map_err(|e| ValueError::InvalidValue {
                    ty: "int2",
                    detail: format!("{text}: {e}"),
                }),
            PgType::Int4 => text
                .trim()
                .parse::<i32>()
                .map(Value::Int32)
                .map_err(|e| ValueError::InvalidValue {
                    ty: "int4",
                    detail: format!("{text}: {e}"),
                }),
            PgType::Int8 => text
                .trim()
                .parse::<i64>()
                .map(Value::Int64)
                .map_err(|e| ValueError::InvalidValue {
                    ty: "int8",
                    detail: format!("{text}: {e}"),
                }),
            PgType::Numeric => PgNumeric::parse(text).map(Value::Numeric),
            PgType::Text => Ok(Value::Text(text.to_string())),
            PgType::Bytea => parse_pg_bytea_text(text).map(Value::Bytea),
        }
    }
}

fn parse_pg_bytea_text(text: &str) -> Result<Vec<u8>, ValueError> {
    if let Some(hex) = text.strip_prefix("\\x") {
        if !hex.len().is_multiple_of(2) {
            return Err(ValueError::InvalidValue {
                ty: "bytea",
                detail: "odd-length hex bytea".to_string(),
            });
        }
        let mut out = Vec::with_capacity(hex.len() / 2);
        let bytes = hex.as_bytes();
        for i in (0..bytes.len()).step_by(2) {
            let hi = hex_nibble(bytes[i]).ok_or_else(|| ValueError::InvalidValue {
                ty: "bytea",
                detail: "invalid hex character".to_string(),
            })?;
            let lo = hex_nibble(bytes[i + 1]).ok_or_else(|| ValueError::InvalidValue {
                ty: "bytea",
                detail: "invalid hex character".to_string(),
            })?;
            out.push((hi << 4) | lo);
        }
        Ok(out)
    } else {
        Ok(text.as_bytes().to_vec())
    }
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Dynamic scalar value stored inside a [`Row`].
#[derive(
    Clone,
    Default,
    Debug,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
    Hash,
    SizeOf,
    Archive,
    Serialize,
    Deserialize,
    feldera_macros::IsNone,
    feldera_macros::OrdRepr,
    serde::Serialize,
    serde::Deserialize,
)]
#[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
pub enum Value {
    #[default]
    Null,
    Bool(bool),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    Numeric(PgNumeric),
    Text(String),
    Bytea(Vec<u8>),
}

impl Value {
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int64(v) => Some(*v),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Text(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn as_numeric(&self) -> Option<&PgNumeric> {
        match self {
            Value::Numeric(n) => Some(n),
            _ => None,
        }
    }
}

/// Dynamic tuple of [`Value`]s used as keys and payloads in DBSP streams.
#[derive(
    Clone,
    Default,
    Debug,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
    Hash,
    SizeOf,
    Archive,
    Serialize,
    Deserialize,
    feldera_macros::IsNone,
    feldera_macros::OrdRepr,
    serde::Serialize,
    serde::Deserialize,
)]
#[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
pub struct Row(pub Vec<Value>);

impl Row {
    pub fn new(values: Vec<Value>) -> Self {
        Self(values)
    }

    pub fn get(&self, idx: usize) -> &Value {
        &self.0[idx]
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// Column-wise patch for `dbsp::add_input_map` updates.
///
/// Each element is `Some(new_value)` when the column was present in the
/// `pgoutput` tuple, or `None` when PostgreSQL sent `'u'` (unchanged TOASTed
/// column) so the existing value stored in DBSP's input map is preserved.
#[derive(
    Clone,
    Default,
    Debug,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
    Hash,
    SizeOf,
    Archive,
    Serialize,
    Deserialize,
    feldera_macros::IsNone,
    feldera_macros::OrdRepr,
)]
#[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
pub struct RowPatch(pub Vec<Option<Value>>);

impl RowPatch {
    pub fn new(cols: Vec<Option<Value>>) -> Self {
        Self(cols)
    }

    /// Apply this patch in-place onto an existing stored [`Row`].
    pub fn apply_to(&self, target: &mut Row) {
        if target.0.len() != self.0.len() {
            // Replace shape completely if row arity was initialized as Default::default().
            target.0 = self
                .0
                .iter()
                .map(|c| c.clone().unwrap_or(Value::Null))
                .collect();
            return;
        }
        for (slot, patch_col) in target.0.iter_mut().zip(self.0.iter()) {
            if let Some(val) = patch_col {
                *slot = val.clone();
            }
        }
    }

    /// Try to materialize a full [`Row`] (fails if any column is `'u'` / `None`).
    pub fn into_full_row(self) -> Option<Row> {
        let mut out = Vec::with_capacity(self.0.len());
        for col in self.0 {
            out.push(col?);
        }
        Some(Row(out))
    }

    /// Whether any column is an unchanged TOAST placeholder (`None`).
    pub fn has_unchanged_toast(&self) -> bool {
        self.0.iter().any(Option::is_none)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_canonical_equality_and_ordering() {
        assert_eq!(PgNumeric::parse("0").unwrap(), PgNumeric::parse("-0.000").unwrap());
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

        let expected = vec![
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
            "100",
            "9999999999999999999999999999999999999999.1234567890123456789",
        ];
        vals.sort();
        let got: Vec<String> = vals.iter().map(PgNumeric::to_pg_string).collect();
        assert_eq!(got, expected);

        // Verify ArchivedPgNumeric::cmp and OrdRepr::ord_cmp match PgNumeric::cmp for every pair.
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
                assert_eq!(vals[i].cmp(&vals[j]), ai.ord_cmp(&vals[j]));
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

    #[test]
    fn row_patch_preserves_unchanged_toast() {
        let mut row = Row::new(vec![
            Value::Int64(1),
            Value::Text("huge-toast-payload".to_string()),
            Value::Text("gold".to_string()),
        ]);
        let patch = RowPatch::new(vec![
            Some(Value::Int64(1)),
            None, // 'u' unchanged TOAST
            Some(Value::Text("platinum".to_string())),
        ]);
        patch.apply_to(&mut row);
        assert_eq!(
            row,
            Row::new(vec![
                Value::Int64(1),
                Value::Text("huge-toast-payload".to_string()),
                Value::Text("platinum".to_string()),
            ])
        );
    }
}
