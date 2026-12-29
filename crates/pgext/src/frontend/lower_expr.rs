//! Safe Rust expression lowering (`PgExpr` -> `dogpaddle_core::plan::Expr`)
//! for both pre-aggregation and post-aggregation (`GROUP BY` / global agg) scopes.

use dogpaddle_core::plan::{AggSpec, BinaryOp, Expr, ScalarFunc, UnaryOp};
use dogpaddle_core::types::{PgType, Value};

use crate::kernel::pg_ast::{PgBoolOp, PgBoolTest, PgExpr, PgFuncInfo, PgNullTest, PgOpInfo};

use super::catalog_meta::pg_oid_to_type;
use super::scope::RowScope;
use super::validate::{validate_aggregate, validate_function, validate_operator};

fn contains_agg(expr: &PgExpr) -> bool {
    match expr {
        PgExpr::Agg(_) => true,
        PgExpr::Relabel { arg, .. }
        | PgExpr::NullTest { arg, .. }
        | PgExpr::BoolTest { arg, .. } => contains_agg(arg),
        PgExpr::Op(op) => op.args.iter().any(contains_agg),
        PgExpr::Bool { args, .. } | PgExpr::Coalesce { args, .. } => args.iter().any(contains_agg),
        PgExpr::Func(f) => f.args.iter().any(contains_agg),
        PgExpr::ScalarArrayOp { lhs, elements, .. } => {
            contains_agg(lhs) || elements.iter().any(contains_agg)
        }
        PgExpr::Case {
            arg,
            when_then,
            def_result,
            ..
        } => {
            arg.as_deref().is_some_and(contains_agg)
                || def_result.as_deref().is_some_and(contains_agg)
                || when_then
                    .iter()
                    .any(|(w, t)| contains_agg(w) || contains_agg(t))
        }
        _ => false,
    }
}

pub(super) fn lower_expr(
    expr: &PgExpr,
    scope: &RowScope,
    case_arg: Option<&Expr>,
) -> Result<Expr, String> {
    match expr {
        PgExpr::Var {
            rtindex,
            attnum,
            type_oid,
        } => {
            let _ = pg_oid_to_type(*type_oid)?;
            let idx = scope.cols.get(&(*rtindex, *attnum)).copied().ok_or_else(|| {
                format!("internal planner error: Var({rtindex}, {attnum}) not found in scope")
            })?;
            Ok(Expr::Column(idx))
        }
        PgExpr::Const { type_oid, text } => {
            let ty = pg_oid_to_type(*type_oid)?;
            match text {
                None => Ok(Expr::Literal(Value::Null)),
                Some(t) => Ok(Expr::Literal(ty.parse_text(t).map_err(|e| {
                    format!("failed to convert SQL constant '{t}' as {ty:?}: {e}")
                })?)),
            }
        }
        PgExpr::Relabel {
            arg,
            src_type_oid,
            result_type_oid,
        } => {
            let target = pg_oid_to_type(*result_type_oid)?;
            let inner = lower_expr(arg, scope, case_arg)?;
            let src = pg_oid_to_type(*src_type_oid)?;
            Ok(maybe_cast(inner, src, target))
        }
        PgExpr::CaseTest => case_arg
            .cloned()
            .ok_or_else(|| "unexpected CaseTestExpr outside CASE".to_string()),
        PgExpr::Op(op) => {
            validate_operator(op)?;
            let mut args = Vec::with_capacity(op.args.len());
            for a in &op.args {
                args.push(lower_expr(a, scope, case_arg)?);
            }
            build_op_expr(op, args)
        }
        PgExpr::Bool { op, args } => {
            let mut lowered = Vec::with_capacity(args.len());
            for a in args {
                lowered.push(lower_expr(a, scope, case_arg)?);
            }
            build_bool_expr(*op, lowered)
        }
        PgExpr::NullTest {
            kind,
            arg_is_row,
            arg,
        } => {
            if *arg_is_row {
                return Err("row-type IS [NOT] NULL is not supported".to_string());
            }
            let op = match kind {
                PgNullTest::IsNull => UnaryOp::IsNull,
                PgNullTest::IsNotNull => UnaryOp::IsNotNull,
                PgNullTest::Unsupported => return Err("unsupported NullTestType".to_string()),
            };
            Ok(Expr::Unary {
                op,
                expr: Box::new(lower_expr(arg, scope, case_arg)?),
            })
        }
        PgExpr::BoolTest { kind, arg } => {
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
                expr: Box::new(lower_expr(arg, scope, case_arg)?),
            })
        }
        PgExpr::Case {
            result_type_oid,
            arg,
            when_then,
            def_result,
        } => {
            let _ = pg_oid_to_type(*result_type_oid)?;
            let arg_expr = match arg {
                Some(a) => Some(lower_expr(a, scope, case_arg)?),
                None => None,
            };
            let mut branches = Vec::with_capacity(when_then.len());
            for (w, t) in when_then {
                branches.push((
                    lower_expr(w, scope, arg_expr.as_ref().or(case_arg))?,
                    lower_expr(t, scope, case_arg)?,
                ));
            }
            let else_expr = match def_result {
                Some(d) => Some(Box::new(lower_expr(d, scope, case_arg)?)),
                None => None,
            };
            Ok(Expr::Case {
                when_then: branches,
                else_expr,
            })
        }
        PgExpr::Coalesce {
            result_type_oid,
            args,
        } => {
            let _ = pg_oid_to_type(*result_type_oid)?;
            let mut lowered = Vec::with_capacity(args.len());
            for a in args {
                lowered.push(lower_expr(a, scope, case_arg)?);
            }
            Ok(Expr::Coalesce(lowered))
        }
        PgExpr::Func(f) => {
            let mut lowered = Vec::with_capacity(f.args.len());
            for a in &f.args {
                lowered.push(lower_expr(a, scope, case_arg)?);
            }
            lower_func_call(f, lowered)
        }
        PgExpr::ScalarArrayOp {
            op_name,
            volatile,
            input_collation_is_c,
            left_type_oid,
            use_or,
            lhs,
            elements,
        } => {
            let lhs_expr = lower_expr(lhs, scope, case_arg)?;
            let mut elem_exprs = Vec::with_capacity(elements.len());
            for e in elements {
                elem_exprs.push(lower_expr(e, scope, case_arg)?);
            }
            lower_scalar_array_op(
                op_name,
                *volatile,
                *input_collation_is_c,
                *left_type_oid,
                *use_or,
                lhs_expr,
                elem_exprs,
            )
        }
        PgExpr::Agg(_) => {
            Err("aggregate functions are not allowed in WHERE or JOIN ON clauses".to_string())
        }
        PgExpr::Unsupported(tag) => Err(format!("unsupported SQL expression node: {tag}")),
    }
}

pub(super) fn lower_post_agg_expr(
    expr: &PgExpr,
    scope: &RowScope,
    group_by: &[Expr],
    aggs: &mut Vec<AggSpec>,
) -> Result<Expr, String> {
    if !contains_agg(expr)
        && let Ok(pre) = lower_expr(expr, scope, None)
        && let Some(g_idx) = group_by.iter().position(|g| g == &pre)
    {
        return Ok(Expr::Column(g_idx));
    }

    match expr {
        PgExpr::Agg(agg) => {
            let (func, output_type, input_type) = validate_aggregate(agg)?;
            let arg = if agg.is_star {
                None
            } else {
                Some(lower_expr(&agg.args[0].0, scope, None)?)
            };
            let spec = AggSpec {
                func,
                arg,
                input_type,
                output_type,
                distinct: if agg.is_star { false } else { agg.is_distinct },
            };
            let idx = aggs.iter().position(|a| a == &spec).unwrap_or_else(|| {
                let i = aggs.len();
                aggs.push(spec);
                i
            });
            Ok(Expr::Column(group_by.len() + idx))
        }
        PgExpr::Const { .. } => lower_expr(expr, scope, None),
        PgExpr::Var { .. } => Err("unaggregated column must appear in GROUP BY clause".to_string()),
        PgExpr::Relabel {
            arg,
            src_type_oid,
            result_type_oid,
        } => {
            let target = pg_oid_to_type(*result_type_oid)?;
            let inner = lower_post_agg_expr(arg, scope, group_by, aggs)?;
            let src = pg_oid_to_type(*src_type_oid)?;
            Ok(maybe_cast(inner, src, target))
        }
        PgExpr::Op(op) => {
            validate_operator(op)?;
            let mut args = Vec::with_capacity(op.args.len());
            for a in &op.args {
                args.push(lower_post_agg_expr(a, scope, group_by, aggs)?);
            }
            build_op_expr(op, args)
        }
        PgExpr::Bool { op, args } => {
            let mut lowered = Vec::with_capacity(args.len());
            for a in args {
                lowered.push(lower_post_agg_expr(a, scope, group_by, aggs)?);
            }
            build_bool_expr(*op, lowered)
        }
        PgExpr::NullTest { kind, arg, .. } => {
            let op = match kind {
                PgNullTest::IsNull => UnaryOp::IsNull,
                PgNullTest::IsNotNull => UnaryOp::IsNotNull,
                PgNullTest::Unsupported => return Err("unsupported NullTestType".to_string()),
            };
            Ok(Expr::Unary {
                op,
                expr: Box::new(lower_post_agg_expr(arg, scope, group_by, aggs)?),
            })
        }
        PgExpr::Coalesce {
            result_type_oid,
            args,
        } => {
            let _ = pg_oid_to_type(*result_type_oid)?;
            let mut lowered = Vec::with_capacity(args.len());
            for a in args {
                lowered.push(lower_post_agg_expr(a, scope, group_by, aggs)?);
            }
            Ok(Expr::Coalesce(lowered))
        }
        PgExpr::Case {
            result_type_oid,
            arg,
            when_then,
            def_result,
        } => {
            let _ = pg_oid_to_type(*result_type_oid)?;
            if arg.is_some() {
                return Err(
                    "simple CASE over aggregates is not supported; use searched CASE WHEN"
                        .to_string(),
                );
            }
            let mut branches = Vec::with_capacity(when_then.len());
            for (w, t) in when_then {
                branches.push((
                    lower_post_agg_expr(w, scope, group_by, aggs)?,
                    lower_post_agg_expr(t, scope, group_by, aggs)?,
                ));
            }
            let else_expr = match def_result {
                Some(d) => Some(Box::new(lower_post_agg_expr(d, scope, group_by, aggs)?)),
                None => None,
            };
            Ok(Expr::Case {
                when_then: branches,
                else_expr,
            })
        }
        PgExpr::Func(f) => {
            let mut lowered = Vec::with_capacity(f.args.len());
            for a in &f.args {
                lowered.push(lower_post_agg_expr(a, scope, group_by, aggs)?);
            }
            lower_func_call(f, lowered)
        }
        PgExpr::ScalarArrayOp {
            op_name,
            volatile,
            input_collation_is_c,
            left_type_oid,
            use_or,
            lhs,
            elements,
        } => {
            let lhs_expr = lower_post_agg_expr(lhs, scope, group_by, aggs)?;
            let mut elem_exprs = Vec::with_capacity(elements.len());
            for e in elements {
                elem_exprs.push(lower_post_agg_expr(e, scope, group_by, aggs)?);
            }
            lower_scalar_array_op(
                op_name,
                *volatile,
                *input_collation_is_c,
                *left_type_oid,
                *use_or,
                lhs_expr,
                elem_exprs,
            )
        }
        other => Err(format!(
            "unsupported expression node {other:?} in aggregate SELECT list"
        )),
    }
}

fn is_text_oid(oid: u32) -> bool {
    matches!(oid, 25 | 1042 | 1043)
}

fn require_c_collation(label: &str, is_c: bool) -> Result<(), String> {
    if !is_c {
        return Err(format!(
            "{label} with non-C collation is rejected for deterministic IVM"
        ));
    }
    Ok(())
}

fn lower_func_call(f: &PgFuncInfo, mut args: Vec<Expr>) -> Result<Expr, String> {
    validate_function(f)?;
    if f.is_cast && args.len() == 1 {
        let target = pg_oid_to_type(f.result_type_oid)?;
        return Ok(Expr::Cast {
            expr: Box::new(args.pop().unwrap()),
            target,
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
        _ => {
            return Err(format!(
                "function '{}' is not supported in streaming tables",
                f.name
            ));
        }
    };
    Ok(Expr::Func { func, args })
}

fn lower_scalar_array_op(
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
        volatile,
        returns_set: false,
        result_type_oid: 16,
        left_input_type_oid: left_type_oid,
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

fn maybe_cast(inner: Expr, src: PgType, target: PgType) -> Expr {
    if src == target {
        inner
    } else {
        Expr::Cast {
            expr: Box::new(inner),
            target,
        }
    }
}

fn build_bool_expr(op: PgBoolOp, mut args: Vec<Expr>) -> Result<Expr, String> {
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

fn build_op_expr(op: &PgOpInfo, mut args: Vec<Expr>) -> Result<Expr, String> {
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
    let (negated, bin_op) = match op.name.as_str() {
        "=" => (false, BinaryOp::Eq),
        "<>" => (false, BinaryOp::Neq),
        "<" => (false, BinaryOp::Lt),
        "<=" => (false, BinaryOp::Le),
        ">" => (false, BinaryOp::Gt),
        ">=" => (false, BinaryOp::Ge),
        "+" => (false, BinaryOp::Add),
        "-" => (false, BinaryOp::Sub),
        "*" => (false, BinaryOp::Mul),
        "/" => (false, BinaryOp::Div),
        "~~" => (false, BinaryOp::Like),
        "!~~" => (true, BinaryOp::Like),
        "||" => {
            if op.result_type_oid != 25 {
                return Err("operator '||' is only supported for TEXT concatenation".to_string());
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
