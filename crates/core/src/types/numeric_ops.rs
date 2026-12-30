//! Arithmetic, PostgreSQL 18 `select_div_scale` division, rounding, typmod, and integer casts.

use num_bigint::BigInt;
use num_traits::Signed;

use super::{PgNumeric, ValueError};

impl PgNumeric {
    pub fn checked_add(&self, other: &Self) -> Self {
        let res_dscale = self.dscale.max(other.dscale);
        if self.is_zero() {
            return other.with_dscale(res_dscale);
        }
        if other.is_zero() {
            return self.with_dscale(res_dscale);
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
        Self::from_bigint_and_lsb_exp_with_dscale(a_scaled + b_scaled, common_exp, res_dscale)
    }

    pub fn checked_sub(&self, other: &Self) -> Self {
        self.checked_add(&other.negate())
    }

    pub fn checked_mul(&self, other: &Self) -> Self {
        let res_dscale = self.dscale.saturating_add(other.dscale);
        if self.is_zero() || other.is_zero() {
            return Self::zero_with_dscale(res_dscale);
        }
        let (a_int, a_exp) = self.to_bigint_and_lsb_exp();
        let (b_int, b_exp) = other.to_bigint_and_lsb_exp();
        Self::from_bigint_and_lsb_exp_with_dscale(a_int * b_int, a_exp + b_exp, res_dscale)
    }

    pub fn negate(&self) -> Self {
        if self.is_zero() {
            Self::zero_with_dscale(self.dscale)
        } else {
            Self {
                sign: -self.sign,
                msb_exp: self.msb_exp,
                dscale: self.dscale,
                digits: self.digits.clone(),
            }
        }
    }

    pub fn mul_i64(&self, weight: i64) -> Self {
        if self.is_zero() || weight == 0 {
            return Self::zero_with_dscale(self.dscale);
        }
        if weight == 1 {
            return self.clone();
        }
        if weight == -1 {
            return self.negate();
        }
        let (val, lsb_exp) = self.to_bigint_and_lsb_exp();
        Self::from_bigint_and_lsb_exp_with_dscale(val * BigInt::from(weight), lsb_exp, self.dscale)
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

    /// PostgreSQL 18 `numeric_div` (`select_div_scale` + half-away-from-zero rounding).
    pub fn pg_div(&self, other: &Self, min_dscale: i32) -> Result<Self, ValueError> {
        if other.is_zero() {
            return Err(ValueError::InvalidNumeric("division by zero".to_string()));
        }

        // Match PG 18 `src/include/utils/numeric.h` & `numeric.c::select_div_scale`.
        const NUMERIC_MIN_SIG_DIGITS: i32 = 16;
        const NUMERIC_MIN_DISPLAY_SCALE: i32 = 0;
        const DEC_DIGITS: i32 = 4;

        let (weight1, first1) = self.pg_base10000_head();
        let (weight2, first2) = other.pg_base10000_head();
        let qweight = weight1 - weight2 - i32::from(first1 <= first2);
        let rscale = (NUMERIC_MIN_SIG_DIGITS - qweight * DEC_DIGITS)
            .max(self.dscale)
            .max(other.dscale)
            .max(min_dscale)
            .max(NUMERIC_MIN_DISPLAY_SCALE);

        if self.is_zero() {
            return Ok(Self::zero_with_dscale(rscale));
        }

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
        Ok(Self::from_bigint_and_lsb_exp_with_dscale(
            signed_quot,
            -rscale,
            rscale,
        ))
    }

    /// Round half-away-from-zero to `10^(-scale)` (supports negative `scale`).
    pub fn round_to_scale(&self, scale: i32) -> Self {
        let out_dscale = scale.max(0);
        if self.is_zero() {
            return Self::zero_with_dscale(out_dscale);
        }
        let (val, lsb_exp) = self.to_bigint_and_lsb_exp();
        let shift = lsb_exp + scale;
        if shift >= 0 {
            return Self::from_bigint_and_lsb_exp_with_dscale(val, lsb_exp, out_dscale);
        }
        let factor = BigInt::from(10u8).pow((-shift) as u32);
        let mag = val.abs();
        let mut quot = &mag / &factor;
        let rem = &mag % &factor;
        if (&rem << 1) >= factor {
            quot += 1u8;
        }
        let signed = if self.sign < 0 { -quot } else { quot };
        Self::from_bigint_and_lsb_exp_with_dscale(signed, -scale, out_dscale)
    }

    /// Apply PostgreSQL `NUMERIC(precision, scale)` typmod coercion.
    pub fn apply_typmod(&self, precision: i32, scale: i32) -> Result<Self, ValueError> {
        let rounded = self.round_to_scale(scale);
        if !rounded.is_zero() && rounded.msb_exp >= precision - scale {
            return Err(ValueError::InvalidNumeric(format!(
                "numeric field overflow for NUMERIC({precision}, {scale})"
            )));
        }
        Ok(rounded)
    }

    pub fn to_i64(&self) -> Result<i64, ValueError> {
        let rounded = self.round_to_scale(0);
        if rounded.is_zero() {
            return Ok(0);
        }
        if rounded.msb_exp > 19 {
            return Err(ValueError::InvalidNumeric(
                "bigint out of range".to_string(),
            ));
        }
        let (val, lsb_exp) = rounded.to_bigint_and_lsb_exp();
        let scaled = if lsb_exp > 0 {
            val * BigInt::from(10u8).pow(lsb_exp as u32)
        } else {
            val
        };
        i64::try_from(&scaled)
            .map_err(|_| ValueError::InvalidNumeric("bigint out of range".to_string()))
    }

    pub fn to_i32(&self) -> Result<i32, ValueError> {
        let v = self.to_i64()?;
        i32::try_from(v).map_err(|_| ValueError::InvalidNumeric("integer out of range".to_string()))
    }

    pub fn to_i16(&self) -> Result<i16, ValueError> {
        let v = self.to_i64()?;
        i16::try_from(v)
            .map_err(|_| ValueError::InvalidNumeric("smallint out of range".to_string()))
    }
}
