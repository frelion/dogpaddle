//! Lowering helpers for immutable scalar functions, array ops, casts, and binary operators.

use dogpaddle_core::plan::{BinaryOp, Expr, ScalarFunc, UnaryOp};
use dogpaddle_core::types::{PgType, Value};

use crate::kernel::pg_ast::{PgBoolOp, PgFuncInfo, PgOpInfo};

use super::catalog_meta::pg_oid_to_type;
use super::validate::{validate_function, validate_operator};

fn is_text_oid(oid: u32) -> bool {
    matches!(oid, 25 | 1042 | 1043)
}

pub(super) fn require_c_collation(label: &str, is_c: bool) -> Result<(), String> {
    if !is_c {
        return Err(format!(
            "{label} with non-C collation is rejected for deterministic IVM"
        ));
    }
    Ok(())
}

pub(super) fn lower_func_call(f: &PgFuncInfo, mut args: Vec<Expr>) -> Result<Expr, String> {
    validate_function(f)?;
    if f.is_cast && args.len() == 1 {
        let target = pg_oid_to_type(f.result_type_oid)?;
        return Ok(Expr::Cast {
            expr: Box::new(args.pop().unwrap()),
            target,
        });
    }
    if f.name == "numeric"
        && f.result_type_oid == 1700
        && f.arg_type_oids.as_slice() == [1700, 23]
        && args.len() == 2
    {
        let typmod_expr = args.pop().unwrap();
        let val_expr = args.pop().unwrap();
        let typmod = match typmod_expr {
            Expr::Literal(Value::Int32(tm)) => tm,
            _ => return Err("dynamic NUMERIC typmod is not supported".to_string()),
        };
        if typmod == -1 {
            return Ok(val_expr);
        }
        if typmod < 4 {
            return Err(format!("invalid NUMERIC typmod {typmod}"));
        }
        let raw = typmod - 4;
        let precision = (raw >> 16) & 0xFFFF;
        // PG 18 stores scale as an 11-bit signed two's-complement integer (-1000..=1000).
        let scale = ((raw & 0x7FF) ^ 0x400) - 0x400;
        if precision < 1 {
            return Err(format!("invalid NUMERIC precision {precision}"));
        }
        return Ok(Expr::NumericTypmod {
            expr: Box::new(val_expr),
            precision,
            scale,
        });
    }
    let tys = &f.arg_type_oids;
    let func = match (f.name.as_str(), tys.as_slice()) {
        ("lower", &[t]) if is_text_oid(t) => {
            require_c_collation("LOWER()", f.input_collation_is_c)?;
            ScalarFunc::Lower
        }
        ("upper", &[t]) if is_text_oid(t) => {
            require_c_collation("UPPER()", f.input_collation_is_c)?;
            ScalarFunc::Upper
        }
        ("length" | "char_length", &[t]) if is_text_oid(t) => ScalarFunc::CharLength,
        ("substr" | "substring", &[t, 23]) | ("substr" | "substring", &[t, 23, 23])
            if is_text_oid(t) =>
        {
            ScalarFunc::Substring
        }
        ("date_trunc", &[25, 1114]) => ScalarFunc::DateTrunc,
        ("extract", &[25, 1082 | 1114]) => ScalarFunc::Extract,
        ("round", &[1700]) | ("round", &[1700, 23]) => ScalarFunc::Round,
        ("abs", &[21 | 23 | 20 | 1700]) => ScalarFunc::Abs,
        ("btrim", &[t]) if is_text_oid(t) => ScalarFunc::Btrim,
        ("btrim", &[t, t2]) if is_text_oid(t) && is_text_oid(t2) => ScalarFunc::Btrim,
        ("ltrim", &[t]) if is_text_oid(t) => ScalarFunc::Ltrim,
        ("ltrim", &[t, t2]) if is_text_oid(t) && is_text_oid(t2) => ScalarFunc::Ltrim,
        ("rtrim", &[t]) if is_text_oid(t) => ScalarFunc::Rtrim,
        ("rtrim", &[t, t2]) if is_text_oid(t) && is_text_oid(t2) => ScalarFunc::Rtrim,
        ("concat_ws", tys)
            if tys.len() >= 2
                && is_text_oid(tys[0])
                && tys[1..].iter().all(|&oid| is_deterministic_concat_ws_oid(oid)) =>
        {
            ScalarFunc::ConcatWs
        }
        ("jsonb_typeof", &[3802]) => ScalarFunc::JsonbTypeof,
        ("jsonb_array_length", &[3802]) => ScalarFunc::JsonbArrayLength,
        ("jsonb_strip_nulls", &[3802]) => ScalarFunc::JsonbStripNulls,
        ("to_jsonb", &[oid]) if super::validate::is_deterministic_to_jsonb_oid(oid) => {
            ScalarFunc::ToJsonb
        }
        _ => {
            return Err(format!(
                "function '{}' is not supported in streaming tables",
                f.name
            ));
        }
    };
    Ok(Expr::Func { func, args })
}

pub(super) fn jsonb_array_op_func(op: &PgOpInfo) -> Option<ScalarFunc> {
    if op.left_input_type_oid != 3802 {
        return None;
    }
    match (op.name.as_str(), op.right_input_type_oid) {
        ("#>", 1009) => Some(ScalarFunc::JsonbExtractPath),
        ("#>>", 1009) => Some(ScalarFunc::JsonbExtractPathText),
        ("?|", 1009) => Some(ScalarFunc::JsonbExistsAny),
        ("?&", 1009) => Some(ScalarFunc::JsonbExistsAll),
        ("#-", 1009) => Some(ScalarFunc::JsonbDeletePath),
        ("-", 1009) => Some(ScalarFunc::JsonbDeleteKeys),
        _ => None,
    }
}

pub(super) fn jsonb_extract_path_fn(f: &PgFuncInfo) -> Option<ScalarFunc> {
    if f.args.len() != 2 || f.arg_type_oids.as_slice() != [3802, 1009] {
        return None;
    }
    match f.name.as_str() {
        "jsonb_extract_path" => Some(ScalarFunc::JsonbExtractPath),
        "jsonb_extract_path_text" => Some(ScalarFunc::JsonbExtractPathText),
        _ => None,
    }
}

pub(super) fn is_deterministic_concat_ws_oid(oid: u32) -> bool {
    matches!(oid, 16 | 20 | 21 | 23 | 25 | 705 | 1042 | 1043 | 1700 | 2950)
}

pub(super) fn lower_minmax(
    is_greatest: bool,
    result_type_oid: u32,
    input_collation_is_c: bool,
    args: Vec<Expr>,
) -> Result<Expr, String> {
    let label = if is_greatest { "GREATEST()" } else { "LEAST()" };
    pg_oid_to_type(result_type_oid)?;
    if is_text_oid(result_type_oid) {
        require_c_collation(label, input_collation_is_c)?;
    }
    if args.is_empty() {
        return Err(format!("{label} requires at least 1 argument"));
    }
    Ok(Expr::Func {
        func: if is_greatest {
            ScalarFunc::Greatest
        } else {
            ScalarFunc::Least
        },
        args,
    })
}

pub(super) fn lower_bool_test(
    kind: crate::kernel::pg_ast::PgBoolTest,
    arg: Expr,
) -> Result<Expr, String> {
    use crate::kernel::pg_ast::PgBoolTest;
    let op = match kind {
        PgBoolTest::IsTrue => UnaryOp::IsTrue,
        PgBoolTest::IsNotTrue => UnaryOp::IsNotTrue,
        PgBoolTest::IsFalse => UnaryOp::IsFalse,
        PgBoolTest::IsNotFalse => UnaryOp::IsNotFalse,
        PgBoolTest::IsUnknown => UnaryOp::IsNull,
        PgBoolTest::IsNotUnknown => UnaryOp::IsNotNull,
        PgBoolTest::Unsupported => return Err("unsupported BoolTestType".to_string()),
    };
    Ok(Expr::Unary {
        op,
        expr: Box::new(arg),
    })
}

pub(super) fn lower_scalar_array_op(
    op_name: &str,
    volatile: u8,
    input_collation_is_c: bool,
    left_type_oid: u32,
    use_or: bool,
    lhs: Expr,
    elements: Vec<Expr>,
) -> Result<Expr, String> {
    let op_info = PgOpInfo {
        name: op_name.to_string(),
        is_distinct: false,
        is_nullif: false,
        volatile,
        returns_set: false,
        result_type_oid: 16,
        left_input_type_oid: left_type_oid,
        right_input_type_oid: left_type_oid,
        input_collation_is_c,
        args: Vec::new(),
    };
    validate_operator(&op_info)?;
    if elements.is_empty() {
        return Ok(Expr::Literal(Value::Bool(!use_or)));
    }
    let mut checks = Vec::with_capacity(elements.len());
    for elem in elements {
        checks.push(build_op_expr(&op_info, vec![lhs.clone(), elem])?);
    }
    fold_binary(if use_or { BinaryOp::Or } else { BinaryOp::And }, checks)
}

pub(super) fn maybe_cast(inner: Expr, src: PgType, target: PgType) -> Expr {
    if src == target {
        inner
    } else {
        Expr::Cast {
            expr: Box::new(inner),
            target,
        }
    }
}

pub(super) fn build_bool_expr(op: PgBoolOp, mut args: Vec<Expr>) -> Result<Expr, String> {
    match op {
        PgBoolOp::Not => {
            if args.len() != 1 {
                return Err("NOT expects exactly 1 argument".to_string());
            }
            Ok(Expr::Unary {
                op: UnaryOp::Not,
                expr: Box::new(args.pop().unwrap()),
            })
        }
        PgBoolOp::And => fold_binary(BinaryOp::And, args),
        PgBoolOp::Or => fold_binary(BinaryOp::Or, args),
        PgBoolOp::Unsupported => Err("unsupported BoolExprType".to_string()),
    }
}

pub(super) fn build_op_expr(op: &PgOpInfo, mut args: Vec<Expr>) -> Result<Expr, String> {
    if op.is_nullif {
        if op.name != "=" || args.len() != 2 {
            return Err(format!("unexpected NullIfExpr operator '{}'", op.name));
        }
        return Ok(Expr::Func {
            func: ScalarFunc::NullIf,
            args,
        });
    }
    if op.is_distinct {
        if op.name != "=" || args.len() != 2 {
            return Err(format!("unexpected DistinctExpr operator '{}'", op.name));
        }
        let right = args.pop().unwrap();
        let left = args.pop().unwrap();
        return Ok(Expr::Binary {
            op: BinaryOp::IsDistinctFrom,
            left: Box::new(left),
            right: Box::new(right),
        });
    }
    if args.len() == 1 && op.name == "-" {
        return Ok(Expr::Unary {
            op: UnaryOp::Neg,
            expr: Box::new(args.pop().unwrap()),
        });
    }
    if args.len() != 2 {
        return Err(format!(
            "unsupported operator '{}' with {} arguments",
            op.name,
            args.len()
        ));
    }
    let (l, r) = (op.left_input_type_oid, op.right_input_type_oid);
    let (negated, bin_op) = match op.name.as_str() {
        "=" => (false, BinaryOp::Eq),
        "<>" => (false, BinaryOp::Neq),
        "<" => (false, BinaryOp::Lt),
        "<=" => (false, BinaryOp::Le),
        ">" => (false, BinaryOp::Gt),
        ">=" => (false, BinaryOp::Ge),
        "+" => (false, BinaryOp::Add),
        "->" if l == 3802 && matches!(r, 23 | 25) => (false, BinaryOp::JsonbGet),
        "->>" if l == 3802 && matches!(r, 23 | 25) => (false, BinaryOp::JsonbGetText),
        "@>" if l == 3802 && r == 3802 => (false, BinaryOp::JsonbContains),
        "<@" if l == 3802 && r == 3802 => (false, BinaryOp::JsonbContainedBy),
        "?" if l == 3802 && r == 25 => (false, BinaryOp::JsonbExists),
        "-" if l == 3802 && matches!(r, 23 | 25) => (false, BinaryOp::JsonbDelete),
        "-" => (false, BinaryOp::Sub),
        "*" => (false, BinaryOp::Mul),
        "/" => (false, BinaryOp::Div),
        "~~" => (false, BinaryOp::Like),
        "!~~" => (true, BinaryOp::Like),
        "||" => {
            if op.result_type_oid != 25 && !(op.result_type_oid == 3802 && l == 3802 && r == 3802) {
                return Err(
                    "operator '||' is only supported for TEXT or JSONB concatenation".to_string(),
                );
            }
            (false, BinaryOp::Concat)
        }
        other => return Err(format!("unsupported SQL operator '{other}'")),
    };
    let right = args.pop().unwrap();
    let left = args.pop().unwrap();
    let expr = Expr::Binary {
        op: bin_op,
        left: Box::new(left),
        right: Box::new(right),
    };
    if negated {
        Ok(Expr::Unary {
            op: UnaryOp::Not,
            expr: Box::new(expr),
        })
    } else {
        Ok(expr)
    }
}

fn fold_binary(op: BinaryOp, args: Vec<Expr>) -> Result<Expr, String> {
    let mut iter = args.into_iter();
    let first = iter
        .next()
        .ok_or_else(|| format!("BoolExpr {op:?} has no arguments"))?;
    Ok(iter.fold(first, |acc, rhs| Expr::Binary {
        op,
        left: Box::new(acc),
        right: Box::new(rhs),
    }))
}
