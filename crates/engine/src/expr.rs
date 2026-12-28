//! Deterministic PostgreSQL-semantic scalar expression evaluator.
//!
//! Strictly implements SQL three-valued logic (`NULL` propagation, `AND`/`OR`
//! Kleene truth tables, `IS [NOT] DISTINCT FROM`, `CASE WHEN`, `COALESCE`) and
//! exact integer / arbitrary-precision [`PgNumeric`] arithmetic.

use std::cmp::Ordering;

use thiserror::Error;

use crate::plan::{BinaryOp, Expr, UnaryOp};
use crate::value::{PgNumeric, PgType, Row, Value};

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum EvalError {
    #[error("column index {0} out of bounds (row len {1})")]
    ColumnOutOfBounds(usize, usize),
    #[error("integer overflow in {0}")]
    IntOverflow(&'static str),
    #[error("division by zero")]
    DivisionByZero,
    #[error("type mismatch in {op}: {detail}")]
    TypeMismatch { op: &'static str, detail: String },
}

/// Evaluate `expr` against `row`, returning a typed [`Value`].
pub fn eval_expr(expr: &Expr, row: &Row) -> Result<Value, EvalError> {
    match expr {
        Expr::Column(idx) => row
            .0
            .get(*idx)
            .cloned()
            .ok_or(EvalError::ColumnOutOfBounds(*idx, row.len())),
        Expr::Literal(v) => Ok(v.clone()),
        Expr::Unary { op, expr } => {
            let v = eval_expr(expr, row)?;
            eval_unary(*op, v)
        }
        Expr::Binary { op, left, right } => match op {
            // SQL three-valued AND / OR with short-circuiting matching PG semantics.
            BinaryOp::And => {
                let lv = eval_expr(left, row)?;
                match lv {
                    Value::Bool(false) => Ok(Value::Bool(false)),
                    Value::Bool(true) => match eval_expr(right, row)? {
                        Value::Bool(b) => Ok(Value::Bool(b)),
                        Value::Null => Ok(Value::Null),
                        other => Err(EvalError::TypeMismatch {
                            op: "AND",
                            detail: format!("non-boolean rhs {other:?}"),
                        }),
                    },
                    Value::Null => match eval_expr(right, row)? {
                        Value::Bool(false) => Ok(Value::Bool(false)),
                        Value::Bool(true) | Value::Null => Ok(Value::Null),
                        other => Err(EvalError::TypeMismatch {
                            op: "AND",
                            detail: format!("non-boolean rhs {other:?}"),
                        }),
                    },
                    other => Err(EvalError::TypeMismatch {
                        op: "AND",
                        detail: format!("non-boolean lhs {other:?}"),
                    }),
                }
            }
            BinaryOp::Or => {
                let lv = eval_expr(left, row)?;
                match lv {
                    Value::Bool(true) => Ok(Value::Bool(true)),
                    Value::Bool(false) => match eval_expr(right, row)? {
                        Value::Bool(b) => Ok(Value::Bool(b)),
                        Value::Null => Ok(Value::Null),
                        other => Err(EvalError::TypeMismatch {
                            op: "OR",
                            detail: format!("non-boolean rhs {other:?}"),
                        }),
                    },
                    Value::Null => match eval_expr(right, row)? {
                        Value::Bool(true) => Ok(Value::Bool(true)),
                        Value::Bool(false) | Value::Null => Ok(Value::Null),
                        other => Err(EvalError::TypeMismatch {
                            op: "OR",
                            detail: format!("non-boolean rhs {other:?}"),
                        }),
                    },
                    other => Err(EvalError::TypeMismatch {
                        op: "OR",
                        detail: format!("non-boolean lhs {other:?}"),
                    }),
                }
            }
            _ => {
                let lv = eval_expr(left, row)?;
                let rv = eval_expr(right, row)?;
                eval_binary(*op, lv, rv)
            }
        },
        Expr::Case {
            when_then,
            else_expr,
        } => {
            for (cond, result) in when_then {
                if matches!(eval_expr(cond, row)?, Value::Bool(true)) {
                    return eval_expr(result, row);
                }
            }
            match else_expr {
                Some(e) => eval_expr(e, row),
                None => Ok(Value::Null),
            }
        }
        Expr::Coalesce(args) => {
            for arg in args {
                let v = eval_expr(arg, row)?;
                if !v.is_null() {
                    return Ok(v);
                }
            }
            Ok(Value::Null)
        }
        Expr::Cast { expr, target } => {
            let v = eval_expr(expr, row)?;
            eval_cast(v, *target)
        }
    }
}

/// Evaluate a boolean predicate for `WHERE` filtering (`true` passes; `false` and `NULL` fail).
pub fn eval_predicate(expr: &Expr, row: &Row) -> Result<bool, EvalError> {
    match eval_expr(expr, row)? {
        Value::Bool(b) => Ok(b),
        Value::Null => Ok(false),
        other => Err(EvalError::TypeMismatch {
            op: "WHERE",
            detail: format!("expected boolean predicate, got {other:?}"),
        }),
    }
}

/// Evaluate a list of expressions into a [`Row`].
pub fn eval_row(exprs: &[Expr], row: &Row) -> Result<Row, EvalError> {
    let mut out = Vec::with_capacity(exprs.len());
    for e in exprs {
        out.push(eval_expr(e, row)?);
    }
    Ok(Row::new(out))
}

fn eval_unary(op: UnaryOp, v: Value) -> Result<Value, EvalError> {
    match op {
        UnaryOp::IsNull => Ok(Value::Bool(v.is_null())),
        UnaryOp::IsNotNull => Ok(Value::Bool(!v.is_null())),
        UnaryOp::IsTrue => Ok(Value::Bool(matches!(v, Value::Bool(true)))),
        UnaryOp::IsNotTrue => Ok(Value::Bool(!matches!(v, Value::Bool(true)))),
        UnaryOp::IsFalse => Ok(Value::Bool(matches!(v, Value::Bool(false)))),
        UnaryOp::IsNotFalse => Ok(Value::Bool(!matches!(v, Value::Bool(false)))),
        UnaryOp::Not => match v {
            Value::Null => Ok(Value::Null),
            Value::Bool(b) => Ok(Value::Bool(!b)),
            other => Err(EvalError::TypeMismatch {
                op: "NOT",
                detail: format!("{other:?}"),
            }),
        },
        UnaryOp::Neg => match v {
            Value::Null => Ok(Value::Null),
            Value::Int16(x) => x
                .checked_neg()
                .map(Value::Int16)
                .ok_or(EvalError::IntOverflow("neg(int2)")),
            Value::Int32(x) => x
                .checked_neg()
                .map(Value::Int32)
                .ok_or(EvalError::IntOverflow("neg(int4)")),
            Value::Int64(x) => x
                .checked_neg()
                .map(Value::Int64)
                .ok_or(EvalError::IntOverflow("neg(int8)")),
            Value::Numeric(n) => Ok(Value::Numeric(n.negate())),
            other => Err(EvalError::TypeMismatch {
                op: "NEG",
                detail: format!("{other:?}"),
            }),
        },
    }
}

fn eval_binary(op: BinaryOp, lv: Value, rv: Value) -> Result<Value, EvalError> {
    match op {
        BinaryOp::IsDistinctFrom => {
            if lv.is_null() && rv.is_null() {
                return Ok(Value::Bool(false));
            }
            if lv.is_null() || rv.is_null() {
                return Ok(Value::Bool(true));
            }
            let ord = cmp_non_null(&lv, &rv)?;
            Ok(Value::Bool(ord != Ordering::Equal))
        }
        BinaryOp::IsNotDistinctFrom => {
            if lv.is_null() && rv.is_null() {
                return Ok(Value::Bool(true));
            }
            if lv.is_null() || rv.is_null() {
                return Ok(Value::Bool(false));
            }
            let ord = cmp_non_null(&lv, &rv)?;
            Ok(Value::Bool(ord == Ordering::Equal))
        }
        BinaryOp::Eq | BinaryOp::Neq | BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge => {
            if lv.is_null() || rv.is_null() {
                return Ok(Value::Null);
            }
            let ord = cmp_non_null(&lv, &rv)?;
            let b = match op {
                BinaryOp::Eq => ord == Ordering::Equal,
                BinaryOp::Neq => ord != Ordering::Equal,
                BinaryOp::Lt => ord == Ordering::Less,
                BinaryOp::Le => ord != Ordering::Greater,
                BinaryOp::Gt => ord == Ordering::Greater,
                BinaryOp::Ge => ord != Ordering::Less,
                _ => unreachable!(),
            };
            Ok(Value::Bool(b))
        }
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div => {
            if lv.is_null() || rv.is_null() {
                return Ok(Value::Null);
            }
            eval_arith(op, lv, rv)
        }
        BinaryOp::Concat => {
            if lv.is_null() || rv.is_null() {
                return Ok(Value::Null);
            }
            match (lv, rv) {
                (Value::Text(mut a), Value::Text(b)) => {
                    a.push_str(&b);
                    Ok(Value::Text(a))
                }
                (l, r) => Err(EvalError::TypeMismatch {
                    op: "||",
                    detail: format!("{l:?} || {r:?}"),
                }),
            }
        }
        BinaryOp::And | BinaryOp::Or => unreachable!("handled above"),
    }
}

/// Compare two non-null SQL values, promoting mixed integer/numeric operands
/// exactly like PostgreSQL cross-type numeric comparison operators.
pub fn cmp_non_null(lv: &Value, rv: &Value) -> Result<Ordering, EvalError> {
    match (lv, rv) {
        (Value::Bool(a), Value::Bool(b)) => Ok(a.cmp(b)),
        (Value::Int16(a), Value::Int16(b)) => Ok(a.cmp(b)),
        (Value::Int32(a), Value::Int32(b)) => Ok(a.cmp(b)),
        (Value::Int64(a), Value::Int64(b)) => Ok(a.cmp(b)),
        (Value::Numeric(a), Value::Numeric(b)) => Ok(a.cmp(b)),
        (Value::Text(a), Value::Text(b)) => Ok(a.cmp(b)),
        (Value::Bytea(a), Value::Bytea(b)) => Ok(a.cmp(b)),
        // Cross-width integer comparisons
        (a, b) if is_int(a) && is_int(b) => Ok(to_i64(a).cmp(&to_i64(b))),
        // Integer vs Numeric comparisons
        (a, Value::Numeric(b)) if is_int(a) => Ok(PgNumeric::from_i64(to_i64(a)).cmp(b)),
        (Value::Numeric(a), b) if is_int(b) => Ok(a.cmp(&PgNumeric::from_i64(to_i64(b)))),
        _ => Err(EvalError::TypeMismatch {
            op: "CMP",
            detail: format!("cannot compare {lv:?} and {rv:?}"),
        }),
    }
}

fn is_int(v: &Value) -> bool {
    matches!(v, Value::Int16(_) | Value::Int32(_) | Value::Int64(_))
}

fn to_i64(v: &Value) -> i64 {
    match v {
        Value::Int16(x) => i64::from(*x),
        Value::Int32(x) => i64::from(*x),
        Value::Int64(x) => *x,
        _ => unreachable!(),
    }
}

fn eval_arith(op: BinaryOp, lv: Value, rv: Value) -> Result<Value, EvalError> {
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
        // Mixed integer width arithmetic promoted to wider operand (matching PG)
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
        (a, Value::Numeric(b)) if is_int(&a) => {
            eval_arith(op, Value::Numeric(PgNumeric::from_i64(to_i64(&a))), Value::Numeric(b))
        }
        (Value::Numeric(a), b) if is_int(&b) => {
            eval_arith(op, Value::Numeric(a), Value::Numeric(PgNumeric::from_i64(to_i64(&b))))
        }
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
        (Value::Numeric(n), PgType::Numeric) => Ok(Value::Numeric(n)),
        (Value::Text(s), PgType::Text) => Ok(Value::Text(s)),
        (Value::Bytea(b), PgType::Bytea) => Ok(Value::Bytea(b)),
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
        (other, target) => Err(EvalError::TypeMismatch {
            op: "CAST",
            detail: format!("unsupported cast from {other:?} to {target:?}"),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kleene_three_valued_logic() {
        let row = Row::new(vec![Value::Null, Value::Bool(true), Value::Bool(false)]);
        // NULL AND false => false
        assert_eq!(
            eval_expr(
                &Expr::Binary {
                    op: BinaryOp::And,
                    left: Box::new(Expr::Column(0)),
                    right: Box::new(Expr::Column(2)),
                },
                &row
            )
            .unwrap(),
            Value::Bool(false)
        );
        // NULL AND true => NULL
        assert_eq!(
            eval_expr(
                &Expr::Binary {
                    op: BinaryOp::And,
                    left: Box::new(Expr::Column(0)),
                    right: Box::new(Expr::Column(1)),
                },
                &row
            )
            .unwrap(),
            Value::Null
        );
        // NULL OR true => true
        assert_eq!(
            eval_expr(
                &Expr::Binary {
                    op: BinaryOp::Or,
                    left: Box::new(Expr::Column(0)),
                    right: Box::new(Expr::Column(1)),
                },
                &row
            )
            .unwrap(),
            Value::Bool(true)
        );
        // NULL IS NOT DISTINCT FROM NULL => true
        assert_eq!(
            eval_expr(
                &Expr::Binary {
                    op: BinaryOp::IsNotDistinctFrom,
                    left: Box::new(Expr::Column(0)),
                    right: Box::new(Expr::Literal(Value::Null)),
                },
                &row
            )
            .unwrap(),
            Value::Bool(true)
        );
    }

    #[test]
    fn pg_exact_numeric_division_matches_pg18_select_div_scale() {
        // PG 18: SELECT 4::numeric / 3::numeric -> 1.3333333333333333 (16 decimal places)
        let q1 = PgNumeric::from_i64(4)
            .pg_div(&PgNumeric::from_i64(3), 0)
            .unwrap();
        assert_eq!(q1.to_pg_string(), "1.3333333333333333");

        // PG 18: SELECT 2::numeric / 3::numeric -> 0.6666666666666667 (20? Wait: check!)
        // weight1=0, first1=2; weight2=0, first2=3 -> first1 <= first2 -> qweight = -1
        // rscale = 16 - (-1)*4 = 20! PG 18 returns 0.66666666666666666667!
        let q2 = PgNumeric::from_i64(2)
            .pg_div(&PgNumeric::from_i64(3), 0)
            .unwrap();
        assert_eq!(q2.to_pg_string(), "0.66666666666666666667");

        // Exact terminating: 3 / 2 -> 1.5
        let q3 = PgNumeric::from_i64(3)
            .pg_div(&PgNumeric::from_i64(2), 0)
            .unwrap();
        assert_eq!(q3.to_pg_string(), "1.5");

        // Large 30-digit NUMERIC: PG 18 select_div_scale produces rscale = max(16 - 5*4, 6, 0) = 6,
        // rounding .2246912 -> .224691 (not 16 decimal places!).
        let huge = PgNumeric::parse("123456789012345678902381.123456").unwrap();
        let q4 = huge.pg_div(&PgNumeric::from_i64(5), 0).unwrap();
        assert_eq!(q4.to_pg_string(), "24691357802469135780476.224691");
    }
}
