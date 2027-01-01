//! Exact integer, arbitrary-precision `NUMERIC` arithmetic, and lossless casts.

use crate::plan::BinaryOp;
use crate::types::{PgNumeric, PgType, Value};

use super::EvalError;

pub(super) fn is_int(v: &Value) -> bool {
    matches!(v, Value::Int16(_) | Value::Int32(_) | Value::Int64(_))
}

pub(super) fn to_i64(v: &Value) -> i64 {
    match v {
        Value::Int16(x) => i64::from(*x),
        Value::Int32(x) => i64::from(*x),
        Value::Int64(x) => *x,
        _ => unreachable!(),
    }
}

pub(super) fn eval_arith(op: BinaryOp, lv: Value, rv: Value) -> Result<Value, EvalError> {
    match (lv, rv) {
        (Value::Int16(a), Value::Int16(b)) => {
            let res = match op {
                BinaryOp::Add => a.checked_add(b).ok_or(EvalError::IntOverflow("int2 + int2"))?,
                BinaryOp::Sub => a.checked_sub(b).ok_or(EvalError::IntOverflow("int2 - int2"))?,
                BinaryOp::Mul => a.checked_mul(b).ok_or(EvalError::IntOverflow("int2 * int2"))?,
                BinaryOp::Div => {
                    if b == 0 {
                        return Err(EvalError::DivisionByZero);
                    }
                    a.checked_div(b).ok_or(EvalError::IntOverflow("int2 / int2"))?
                }
                _ => unreachable!(),
            };
            Ok(Value::Int16(res))
        }
        (Value::Int32(a), Value::Int32(b)) => {
            let res = match op {
                BinaryOp::Add => a.checked_add(b).ok_or(EvalError::IntOverflow("int4 + int4"))?,
                BinaryOp::Sub => a.checked_sub(b).ok_or(EvalError::IntOverflow("int4 - int4"))?,
                BinaryOp::Mul => a.checked_mul(b).ok_or(EvalError::IntOverflow("int4 * int4"))?,
                BinaryOp::Div => {
                    if b == 0 {
                        return Err(EvalError::DivisionByZero);
                    }
                    a.checked_div(b).ok_or(EvalError::IntOverflow("int4 / int4"))?
                }
                _ => unreachable!(),
            };
            Ok(Value::Int32(res))
        }
        (Value::Int64(a), Value::Int64(b)) => {
            let res = match op {
                BinaryOp::Add => a.checked_add(b).ok_or(EvalError::IntOverflow("int8 + int8"))?,
                BinaryOp::Sub => a.checked_sub(b).ok_or(EvalError::IntOverflow("int8 - int8"))?,
                BinaryOp::Mul => a.checked_mul(b).ok_or(EvalError::IntOverflow("int8 * int8"))?,
                BinaryOp::Div => {
                    if b == 0 {
                        return Err(EvalError::DivisionByZero);
                    }
                    a.checked_div(b).ok_or(EvalError::IntOverflow("int8 / int8"))?
                }
                _ => unreachable!(),
            };
            Ok(Value::Int64(res))
        }
        (Value::Numeric(a), Value::Numeric(b)) => {
            let res = match op {
                BinaryOp::Add => a.checked_add(&b),
                BinaryOp::Sub => a.checked_sub(&b),
                BinaryOp::Mul => a.checked_mul(&b),
                BinaryOp::Div => a.pg_div(&b, 0).map_err(|_| EvalError::DivisionByZero)?,
                _ => unreachable!(),
            };
            Ok(Value::Numeric(res))
        }
        (a, b) if is_int(&a) && is_int(&b) => {
            let target_64 = matches!(a, Value::Int64(_)) || matches!(b, Value::Int64(_));
            if target_64 {
                eval_arith(op, Value::Int64(to_i64(&a)), Value::Int64(to_i64(&b)))
            } else {
                eval_arith(
                    op,
                    Value::Int32(to_i64(&a) as i32),
                    Value::Int32(to_i64(&b) as i32),
                )
            }
        }
        (a, Value::Numeric(b)) if is_int(&a) => eval_arith(
            op,
            Value::Numeric(PgNumeric::from_i64(to_i64(&a))),
            Value::Numeric(b),
        ),
        (Value::Numeric(a), b) if is_int(&b) => eval_arith(
            op,
            Value::Numeric(a),
            Value::Numeric(PgNumeric::from_i64(to_i64(&b))),
        ),
        (l, r) => Err(EvalError::TypeMismatch {
            op: "ARITH",
            detail: format!("cannot apply {op:?} to {l:?} and {r:?}"),
        }),
    }
}

/// Evaluate casts between supported PostgreSQL types.
pub fn eval_cast(v: Value, target: PgType) -> Result<Value, EvalError> {
    if v.is_null() {
        return Ok(Value::Null);
    }
    match (v, target) {
        (Value::Bool(b), PgType::Bool) => Ok(Value::Bool(b)),
        (Value::Int16(x), PgType::Int2) => Ok(Value::Int16(x)),
        (Value::Int16(x), PgType::Int4) => Ok(Value::Int32(i32::from(x))),
        (Value::Int16(x), PgType::Int8) => Ok(Value::Int64(i64::from(x))),
        (Value::Int16(x), PgType::Numeric) => Ok(Value::Numeric(PgNumeric::from_i64(i64::from(x)))),
        (Value::Int32(x), PgType::Int2) => i16::try_from(x)
            .map(Value::Int16)
            .map_err(|_| EvalError::IntOverflow("int4::int2")),
        (Value::Int32(x), PgType::Int4) => Ok(Value::Int32(x)),
        (Value::Int32(x), PgType::Int8) => Ok(Value::Int64(i64::from(x))),
        (Value::Int32(x), PgType::Numeric) => Ok(Value::Numeric(PgNumeric::from_i64(i64::from(x)))),
        (Value::Int64(x), PgType::Int2) => i16::try_from(x)
            .map(Value::Int16)
            .map_err(|_| EvalError::IntOverflow("int8::int2")),
        (Value::Int64(x), PgType::Int4) => i32::try_from(x)
            .map(Value::Int32)
            .map_err(|_| EvalError::IntOverflow("int8::int4")),
        (Value::Int64(x), PgType::Int8) => Ok(Value::Int64(x)),
        (Value::Int64(x), PgType::Numeric) => Ok(Value::Numeric(PgNumeric::from_i64(x))),
        (Value::Numeric(n), PgType::Int2) => n
            .to_i16()
            .map(Value::Int16)
            .map_err(|_| EvalError::IntOverflow("numeric::int2")),
        (Value::Numeric(n), PgType::Int4) => n
            .to_i32()
            .map(Value::Int32)
            .map_err(|_| EvalError::IntOverflow("numeric::int4")),
        (Value::Numeric(n), PgType::Int8) => n
            .to_i64()
            .map(Value::Int64)
            .map_err(|_| EvalError::IntOverflow("numeric::int8")),
        (Value::Numeric(n), PgType::Numeric) => Ok(Value::Numeric(n)),
        (Value::Text(s), PgType::Text) => Ok(Value::Text(s)),
        (Value::Bytea(b), PgType::Bytea) => Ok(Value::Bytea(b)),
        (Value::Date(d), PgType::Date) => Ok(Value::Date(d)),
        (Value::Date(d), PgType::Timestamp) => {
            Ok(Value::Timestamp(i64::from(d) * crate::types::datetime::US_PER_DAY))
        }
        (Value::Timestamp(us), PgType::Timestamp) => Ok(Value::Timestamp(us)),
        (Value::Timestamp(us), PgType::Date) => i32::try_from(
            us.div_euclid(crate::types::datetime::US_PER_DAY),
        )
        .map(Value::Date)
        .map_err(|_| EvalError::IntOverflow("timestamp::date")),
        (Value::Timestamptz(us), PgType::Timestamptz) => Ok(Value::Timestamptz(us)),
        (Value::Uuid(u), PgType::Uuid) => Ok(Value::Uuid(u)),
        (Value::Bool(b), PgType::Text) => {
            Ok(Value::Text(if b { "true" } else { "false" }.to_string()))
        }
        (Value::Int16(x), PgType::Text) => Ok(Value::Text(x.to_string())),
        (Value::Int32(x), PgType::Text) => Ok(Value::Text(x.to_string())),
        (Value::Int64(x), PgType::Text) => Ok(Value::Text(x.to_string())),
        (Value::Numeric(n), PgType::Text) => Ok(Value::Text(n.to_pg_string())),
        (Value::Text(s), other) => other.parse_text(&s).map_err(|e| EvalError::TypeMismatch {
            op: "CAST",
            detail: e.to_string(),
        }),
        (Value::Jsonb(j), target) => super::jsonb::eval_jsonb_cast(j, target),
        (other, target) => Err(EvalError::TypeMismatch {
            op: "CAST",
            detail: format!("unsupported cast from {other:?} to {target:?}"),
        }),
    }
}
