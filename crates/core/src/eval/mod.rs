//! Pure SQL expression evaluator with strict three-valued logic (`NULL`).

mod arith;
mod func;
mod jsonb;

use std::cmp::Ordering;

use thiserror::Error;

use crate::plan::{BinaryOp, Expr, UnaryOp};
use crate::types::{PgNumeric, Row, Value};

use arith::{eval_arith, is_int, to_i64};
pub use arith::eval_cast;
use func::{eval_like, eval_scalar_func};

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum EvalError {
    #[error("column index {0} out of bounds for row of length {1}")]
    ColumnOutOfBounds(usize, usize),
    #[error("type mismatch in {op}: {detail}")]
    TypeMismatch { op: &'static str, detail: String },
    #[error("division by zero")]
    DivisionByZero,
    #[error("integer overflow in {0}")]
    IntOverflow(&'static str),
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
}

/// Evaluate a scalar [`Expr`] against a [`Row`].
pub fn eval_expr(expr: &Expr, row: &Row) -> Result<Value, EvalError> {
    match expr {
        Expr::Column(idx) => row
            .0
            .get(*idx)
            .cloned()
            .ok_or(EvalError::ColumnOutOfBounds(*idx, row.0.len())),
        Expr::Literal(val) => Ok(val.clone()),
        Expr::Unary { op, expr } => eval_unary(*op, eval_expr(expr, row)?),
        Expr::Binary { op, left, right } => match op {
            BinaryOp::And => eval_and(left, right, row),
            BinaryOp::Or => eval_or(left, right, row),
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
        Expr::Cast { expr, target } => eval_cast(eval_expr(expr, row)?, *target),
        Expr::NumericTypmod {
            expr,
            precision,
            scale,
        } => match eval_expr(expr, row)? {
            Value::Null => Ok(Value::Null),
            Value::Numeric(n) => n
                .apply_typmod(*precision, *scale)
                .map(Value::Numeric)
                .map_err(|e| EvalError::InvalidArgument(e.to_string())),
            other => Err(EvalError::TypeMismatch {
                op: "NUMERIC(p,s)",
                detail: format!("expected numeric, got {other:?}"),
            }),
        },
        Expr::Func { func, args } => {
            let mut vals = Vec::with_capacity(args.len());
            for a in args {
                vals.push(eval_expr(a, row)?);
            }
            eval_scalar_func(*func, vals)
        }
    }
}

fn eval_and(left: &Expr, right: &Expr, row: &Row) -> Result<Value, EvalError> {
    match eval_expr(left, row)? {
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

fn eval_or(left: &Expr, right: &Expr, row: &Row) -> Result<Value, EvalError> {
    match eval_expr(left, row)? {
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

/// Evaluate a boolean predicate for `WHERE` filtering (`true` passes; `false`/`NULL` fail).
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
            Ok(Value::Bool(cmp_non_null(&lv, &rv)? != Ordering::Equal))
        }
        BinaryOp::IsNotDistinctFrom => {
            if lv.is_null() && rv.is_null() {
                return Ok(Value::Bool(true));
            }
            if lv.is_null() || rv.is_null() {
                return Ok(Value::Bool(false));
            }
            Ok(Value::Bool(cmp_non_null(&lv, &rv)? == Ordering::Equal))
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
                (Value::Jsonb(a), Value::Jsonb(b)) => Ok(jsonb::eval_jsonb_concat(a, b)),
                (l, r) => Err(EvalError::TypeMismatch {
                    op: "||",
                    detail: format!("{l:?} || {r:?}"),
                }),
            }
        }
        BinaryOp::JsonbGet
        | BinaryOp::JsonbGetText
        | BinaryOp::JsonbContains
        | BinaryOp::JsonbContainedBy
        | BinaryOp::JsonbExists
        | BinaryOp::JsonbDelete => {
            if lv.is_null() || rv.is_null() {
                return Ok(Value::Null);
            }
            match op {
                BinaryOp::JsonbGet => jsonb::eval_jsonb_get(lv, rv, false),
                BinaryOp::JsonbGetText => jsonb::eval_jsonb_get(lv, rv, true),
                BinaryOp::JsonbContains => jsonb::eval_jsonb_contains(lv, rv, false),
                BinaryOp::JsonbContainedBy => jsonb::eval_jsonb_contains(lv, rv, true),
                BinaryOp::JsonbExists => jsonb::eval_jsonb_exists(lv, rv),
                BinaryOp::JsonbDelete => jsonb::eval_jsonb_delete(lv, rv),
                _ => unreachable!(),
            }
        }
        BinaryOp::Like => {
            if lv.is_null() || rv.is_null() {
                return Ok(Value::Null);
            }
            match (lv, rv) {
                (Value::Text(t), Value::Text(p)) => Ok(Value::Bool(eval_like(&t, &p))),
                (l, r) => Err(EvalError::TypeMismatch {
                    op: "LIKE",
                    detail: format!("{l:?} LIKE {r:?}"),
                }),
            }
        }
        BinaryOp::And | BinaryOp::Or => unreachable!("handled above"),
    }
}

/// Compare two non-null SQL values, promoting mixed integer/numeric operands.
pub fn cmp_non_null(lv: &Value, rv: &Value) -> Result<Ordering, EvalError> {
    match (lv, rv) {
        (Value::Bool(a), Value::Bool(b)) => Ok(a.cmp(b)),
        (Value::Int16(a), Value::Int16(b)) => Ok(a.cmp(b)),
        (Value::Int32(a), Value::Int32(b)) => Ok(a.cmp(b)),
        (Value::Int64(a), Value::Int64(b)) => Ok(a.cmp(b)),
        (Value::Numeric(a), Value::Numeric(b)) => Ok(a.cmp_value(b)),
        (Value::Text(a), Value::Text(b)) => Ok(a.cmp(b)),
        (Value::Bytea(a), Value::Bytea(b)) => Ok(a.cmp(b)),
        (Value::Date(a), Value::Date(b)) => Ok(a.cmp(b)),
        (Value::Timestamp(a), Value::Timestamp(b)) => Ok(a.cmp(b)),
        (Value::Timestamptz(a), Value::Timestamptz(b)) => Ok(a.cmp(b)),
        (Value::Uuid(a), Value::Uuid(b)) => Ok(a.cmp(b)),
        (Value::Jsonb(a), Value::Jsonb(b)) => Ok(a.cmp_pg(b)),
        (Value::Date(d), Value::Timestamp(t)) => {
            Ok((i64::from(*d) * crate::types::datetime::US_PER_DAY).cmp(t))
        }
        (Value::Timestamp(t), Value::Date(d)) => {
            Ok(t.cmp(&(i64::from(*d) * crate::types::datetime::US_PER_DAY)))
        }
        (a, b) if is_int(a) && is_int(b) => Ok(to_i64(a).cmp(&to_i64(b))),
        (a, Value::Numeric(b)) if is_int(a) => Ok(PgNumeric::from_i64(to_i64(a)).cmp_value(b)),
        (Value::Numeric(a), b) if is_int(b) => Ok(a.cmp_value(&PgNumeric::from_i64(to_i64(b)))),
        _ => Err(EvalError::TypeMismatch {
            op: "CMP",
            detail: format!("cannot compare {lv:?} and {rv:?}"),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kleene_three_valued_logic() {
        let row = Row::new(vec![Value::Null, Value::Bool(true), Value::Bool(false)]);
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
        assert_eq!(
            PgNumeric::from_i64(4)
                .pg_div(&PgNumeric::from_i64(3), 0)
                .unwrap()
                .to_pg_string(),
            "1.3333333333333333"
        );
        assert_eq!(
            PgNumeric::from_i64(2)
                .pg_div(&PgNumeric::from_i64(3), 0)
                .unwrap()
                .to_pg_string(),
            "0.66666666666666666667"
        );
        assert_eq!(
            PgNumeric::from_i64(3)
                .pg_div(&PgNumeric::from_i64(2), 0)
                .unwrap()
                .to_pg_string(),
            "1.5000000000000000"
        );
        let huge = PgNumeric::parse("123456789012345678902381.123456").unwrap();
        assert_eq!(
            huge.pg_div(&PgNumeric::from_i64(5), 0).unwrap().to_pg_string(),
            "24691357802469135780476.224691"
        );
    }
}
