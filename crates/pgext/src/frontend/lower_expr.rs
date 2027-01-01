//! Safe Rust expression lowering (`PgExpr` -> `dogpaddle_core::plan::Expr`)
//! for both pre-aggregation and post-aggregation (`GROUP BY` / global agg) scopes.

use dogpaddle_core::plan::{AggSpec, Expr, UnaryOp};
use dogpaddle_core::types::Value;

use crate::kernel::pg_ast::{PgExpr, PgFuncInfo, PgNullTest, PgOpInfo};

use super::catalog_meta::pg_oid_to_type;
use super::lower_ops::{
    build_bool_expr, build_op_expr, jsonb_array_op_func, jsonb_extract_path_fn, lower_bool_test,
    lower_func_call, lower_minmax, lower_scalar_array_op, maybe_cast,
};
use super::lower_window::contains_window_func;
use super::scope::RowScope;
use super::validate::{validate_aggregate, validate_function, validate_operator};

fn lower_jsonb_text_array_call(
    func: dogpaddle_core::plan::ScalarFunc,
    lhs: Expr,
    rhs: &PgExpr,
    mut lower_elem: impl FnMut(&PgExpr) -> Result<Expr, String>,
) -> Result<Expr, String> {
    if matches!(rhs, PgExpr::Const { type_oid: 1009, text: None }) {
        return Ok(Expr::Literal(Value::Null));
    }
    let PgExpr::Array { elem_type_oid, elements } = rhs else {
        return Err(
            "JSONB path/key operator requires a TEXT[] literal or ARRAY[...] expression"
                .to_string(),
        );
    };
    if !matches!(*elem_type_oid, 25 | 1042 | 1043) {
        return Err(format!("JSONB path/key array must be TEXT[], got element oid={elem_type_oid}"));
    }
    let mut args = Vec::with_capacity(1 + elements.len());
    args.push(lhs);
    for elem in elements {
        args.push(lower_elem(elem)?);
    }
    Ok(Expr::Func { func, args })
}

fn lower_op_shared(
    op: &PgOpInfo,
    mut lower_arg: impl FnMut(&PgExpr) -> Result<Expr, String>,
) -> Result<Expr, String> {
    validate_operator(op)?;
    if let Some(func) = jsonb_array_op_func(op) && op.args.len() == 2 {
        let lhs = lower_arg(&op.args[0])?;
        return lower_jsonb_text_array_call(func, lhs, &op.args[1], lower_arg);
    }
    let args = op.args.iter().map(lower_arg).collect::<Result<Vec<_>, _>>()?;
    build_op_expr(op, args)
}

fn lower_func_shared(
    f: &PgFuncInfo,
    mut lower_arg: impl FnMut(&PgExpr) -> Result<Expr, String>,
) -> Result<Expr, String> {
    validate_function(f)?;
    if let Some(func) = jsonb_extract_path_fn(f) {
        let lhs = lower_arg(&f.args[0])?;
        return lower_jsonb_text_array_call(func, lhs, &f.args[1], lower_arg);
    }
    let args = f.args.iter().map(lower_arg).collect::<Result<Vec<_>, _>>()?;
    lower_func_call(f, args)
}

fn contains_agg(expr: &PgExpr) -> bool {
    match expr {
        PgExpr::Agg(_) => true,
        PgExpr::Relabel { arg, .. }
        | PgExpr::NullTest { arg, .. }
        | PgExpr::BoolTest { arg, .. } => contains_agg(arg),
        PgExpr::Op(op) => op.args.iter().any(contains_agg),
        PgExpr::Bool { args, .. } | PgExpr::Coalesce { args, .. } | PgExpr::MinMax { args, .. } => {
            args.iter().any(contains_agg)
        }
        PgExpr::Func(f) => f.args.iter().any(contains_agg),
        PgExpr::ScalarArrayOp { lhs, elements, .. } => {
            contains_agg(lhs) || elements.iter().any(contains_agg)
        }
        PgExpr::Case { arg, when_then, def_result, .. } => {
            arg.as_deref().is_some_and(contains_agg)
                || def_result.as_deref().is_some_and(contains_agg)
                || when_then.iter().any(|(w, t)| contains_agg(w) || contains_agg(t))
        }
        PgExpr::WindowFunc(w) => {
            w.args.iter().any(|(e, _)| contains_agg(e))
                || w.filter.as_deref().is_some_and(contains_agg)
        }
        _ => false,
    }
}

fn next_win_col(
    win_cols: Option<&mut std::vec::IntoIter<usize>>,
    name: &str,
) -> Result<Expr, String> {
    match win_cols {
        Some(iter) => iter
            .next()
            .map(Expr::Column)
            .ok_or_else(|| "internal planner error: window column iterator exhausted".to_string()),
        None => Err(format!("window function '{name}()' is not allowed in this clause")),
    }
}

pub(super) fn lower_expr(expr: &PgExpr, scope: &RowScope, case_arg: Option<&Expr>) -> Result<Expr, String> {
    lower_expr_inner(expr, scope, case_arg, None)
}

pub(super) fn lower_expr_with_windows(
    expr: &PgExpr,
    scope: &RowScope,
    win_cols: &mut std::vec::IntoIter<usize>,
) -> Result<Expr, String> {
    lower_expr_inner(expr, scope, None, Some(win_cols))
}

fn lower_vec(
    args: &[PgExpr],
    mut f: impl FnMut(&PgExpr) -> Result<Expr, String>,
) -> Result<Vec<Expr>, String> {
    args.iter().map(&mut f).collect()
}

fn lower_expr_inner(
    expr: &PgExpr,
    scope: &RowScope,
    case_arg: Option<&Expr>,
    mut win_cols: Option<&mut std::vec::IntoIter<usize>>,
) -> Result<Expr, String> {
    match expr {
        PgExpr::Var { rtindex, attnum, type_oid } => {
            let _ = pg_oid_to_type(*type_oid)?;
            let idx = scope.cols.get(&(*rtindex, *attnum)).copied().ok_or_else(|| {
                format!("internal planner error: Var({rtindex}, {attnum}) not found in scope")
            })?;
            Ok(Expr::Column(idx))
        }
        PgExpr::Const { type_oid, text } => {
            if *type_oid == 705 && text.is_none() {
                return Ok(Expr::Literal(Value::Null));
            }
            let ty = pg_oid_to_type(*type_oid)?;
            match text {
                None => Ok(Expr::Literal(Value::Null)),
                Some(t) => Ok(Expr::Literal(ty.parse_text(t).map_err(|e| {
                    format!("failed to convert SQL constant '{t}' as {ty:?}: {e}")
                })?)),
            }
        }
        PgExpr::Relabel { arg, src_type_oid, result_type_oid } => {
            let target = pg_oid_to_type(*result_type_oid)?;
            let inner = lower_expr_inner(arg, scope, case_arg, win_cols.as_deref_mut())?;
            Ok(maybe_cast(inner, pg_oid_to_type(*src_type_oid)?, target))
        }
        PgExpr::CaseTest => case_arg
            .cloned()
            .ok_or_else(|| "unexpected CaseTestExpr outside CASE".to_string()),
        PgExpr::Op(op) => lower_op_shared(op, |a| lower_expr_inner(a, scope, case_arg, win_cols.as_deref_mut())),
        PgExpr::Bool { op, args } => {
            let lowered = lower_vec(args, |a| lower_expr_inner(a, scope, case_arg, win_cols.as_deref_mut()))?;
            build_bool_expr(*op, lowered)
        }
        PgExpr::NullTest { kind, arg_is_row, arg } => {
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
                expr: Box::new(lower_expr_inner(arg, scope, case_arg, win_cols.as_deref_mut())?),
            })
        }
        PgExpr::BoolTest { kind, arg } => {
            lower_bool_test(*kind, lower_expr_inner(arg, scope, case_arg, win_cols.as_deref_mut())?)
        }
        PgExpr::Case { result_type_oid, arg, when_then, def_result } => {
            let _ = pg_oid_to_type(*result_type_oid)?;
            let arg_expr = arg
                .as_deref()
                .map(|a| lower_expr_inner(a, scope, case_arg, win_cols.as_deref_mut()))
                .transpose()?;
            let mut branches = Vec::with_capacity(when_then.len());
            for (w, t) in when_then {
                branches.push((
                    lower_expr_inner(w, scope, arg_expr.as_ref().or(case_arg), win_cols.as_deref_mut())?,
                    lower_expr_inner(t, scope, case_arg, win_cols.as_deref_mut())?,
                ));
            }
            let else_expr = def_result
                .as_deref()
                .map(|d| lower_expr_inner(d, scope, case_arg, win_cols.as_deref_mut()).map(Box::new))
                .transpose()?;
            Ok(Expr::Case { when_then: branches, else_expr })
        }
        PgExpr::Coalesce { result_type_oid, args } => {
            let _ = pg_oid_to_type(*result_type_oid)?;
            Ok(Expr::Coalesce(lower_vec(args, |a| {
                lower_expr_inner(a, scope, case_arg, win_cols.as_deref_mut())
            })?))
        }
        PgExpr::MinMax { is_greatest, result_type_oid, input_collation_is_c, args } => {
            let lowered = lower_vec(args, |a| lower_expr_inner(a, scope, case_arg, win_cols.as_deref_mut()))?;
            lower_minmax(*is_greatest, *result_type_oid, *input_collation_is_c, lowered)
        }
        PgExpr::Func(f) => lower_func_shared(f, |a| lower_expr_inner(a, scope, case_arg, win_cols.as_deref_mut())),
        PgExpr::Array { .. } => {
            Err("ARRAY expressions are only supported in IN / ANY / ALL and JSONB path/key operators".to_string())
        }
        PgExpr::ScalarArrayOp {
            op_name, volatile, input_collation_is_c, left_type_oid, use_or, lhs, elements,
        } => {
            let lhs_expr = lower_expr_inner(lhs, scope, case_arg, win_cols.as_deref_mut())?;
            let elem_exprs = lower_vec(elements, |e| lower_expr_inner(e, scope, case_arg, win_cols.as_deref_mut()))?;
            lower_scalar_array_op(op_name, *volatile, *input_collation_is_c, *left_type_oid, *use_or, lhs_expr, elem_exprs)
        }
        PgExpr::Agg(_) => Err("aggregate functions are not allowed in WHERE or JOIN ON clauses".to_string()),
        PgExpr::WindowFunc(w) => next_win_col(win_cols, &w.name),
        PgExpr::Unsupported(tag) => Err(format!("unsupported SQL expression node: {tag}")),
    }
}

pub(super) fn lower_post_agg_expr(
    expr: &PgExpr,
    scope: &RowScope,
    group_by: &[Expr],
    aggs: &mut Vec<AggSpec>,
) -> Result<Expr, String> {
    lower_post_agg_inner(expr, scope, group_by, aggs, None)
}

pub(super) fn lower_post_agg_with_windows(
    expr: &PgExpr,
    scope: &RowScope,
    group_by: &[Expr],
    aggs: &mut Vec<AggSpec>,
    win_cols: &mut std::vec::IntoIter<usize>,
) -> Result<Expr, String> {
    lower_post_agg_inner(expr, scope, group_by, aggs, Some(win_cols))
}

fn lower_post_agg_inner(
    expr: &PgExpr,
    scope: &RowScope,
    group_by: &[Expr],
    aggs: &mut Vec<AggSpec>,
    mut win_cols: Option<&mut std::vec::IntoIter<usize>>,
) -> Result<Expr, String> {
    if !contains_agg(expr)
        && !contains_window_func(expr)
        && let Ok(pre) = lower_expr(expr, scope, None)
        && let Some(g_idx) = group_by.iter().position(|g| g == &pre)
    {
        return Ok(Expr::Column(g_idx));
    }

    match expr {
        PgExpr::Agg(agg) => {
            let (func, output_type, input_type) = validate_aggregate(agg)?;
            let arg = (!agg.is_star)
                .then(|| lower_expr(&agg.args[0].0, scope, None))
                .transpose()?;
            let filter = match &agg.filter {
                Some(f) => {
                    if contains_agg(f) {
                        return Err("nested aggregates inside FILTER (WHERE ...) are not supported".to_string());
                    }
                    Some(lower_expr(f, scope, None)?)
                }
                None => None,
            };
            let spec = AggSpec {
                func,
                arg,
                input_type,
                output_type,
                distinct: if agg.is_star { false } else { agg.is_distinct },
                filter,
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
        PgExpr::Relabel { arg, src_type_oid, result_type_oid } => {
            let target = pg_oid_to_type(*result_type_oid)?;
            let inner = lower_post_agg_inner(arg, scope, group_by, aggs, win_cols.as_deref_mut())?;
            Ok(maybe_cast(inner, pg_oid_to_type(*src_type_oid)?, target))
        }
        PgExpr::Op(op) => lower_op_shared(op, |a| lower_post_agg_inner(a, scope, group_by, aggs, win_cols.as_deref_mut())),
        PgExpr::Bool { op, args } => {
            let lowered = lower_vec(args, |a| lower_post_agg_inner(a, scope, group_by, aggs, win_cols.as_deref_mut()))?;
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
                expr: Box::new(lower_post_agg_inner(arg, scope, group_by, aggs, win_cols.as_deref_mut())?),
            })
        }
        PgExpr::BoolTest { kind, arg } => {
            lower_bool_test(*kind, lower_post_agg_inner(arg, scope, group_by, aggs, win_cols.as_deref_mut())?)
        }
        PgExpr::Coalesce { result_type_oid, args } => {
            let _ = pg_oid_to_type(*result_type_oid)?;
            Ok(Expr::Coalesce(lower_vec(args, |a| {
                lower_post_agg_inner(a, scope, group_by, aggs, win_cols.as_deref_mut())
            })?))
        }
        PgExpr::MinMax { is_greatest, result_type_oid, input_collation_is_c, args } => {
            let lowered = lower_vec(args, |a| lower_post_agg_inner(a, scope, group_by, aggs, win_cols.as_deref_mut()))?;
            lower_minmax(*is_greatest, *result_type_oid, *input_collation_is_c, lowered)
        }
        PgExpr::Case { result_type_oid, arg, when_then, def_result } => {
            let _ = pg_oid_to_type(*result_type_oid)?;
            if arg.is_some() {
                return Err("simple CASE over aggregates is not supported; use searched CASE WHEN".to_string());
            }
            let mut branches = Vec::with_capacity(when_then.len());
            for (w, t) in when_then {
                branches.push((
                    lower_post_agg_inner(w, scope, group_by, aggs, win_cols.as_deref_mut())?,
                    lower_post_agg_inner(t, scope, group_by, aggs, win_cols.as_deref_mut())?,
                ));
            }
            let else_expr = def_result
                .as_deref()
                .map(|d| lower_post_agg_inner(d, scope, group_by, aggs, win_cols.as_deref_mut()).map(Box::new))
                .transpose()?;
            Ok(Expr::Case { when_then: branches, else_expr })
        }
        PgExpr::Func(f) => lower_func_shared(f, |a| lower_post_agg_inner(a, scope, group_by, aggs, win_cols.as_deref_mut())),
        PgExpr::ScalarArrayOp {
            op_name, volatile, input_collation_is_c, left_type_oid, use_or, lhs, elements,
        } => {
            let lhs_expr = lower_post_agg_inner(lhs, scope, group_by, aggs, win_cols.as_deref_mut())?;
            let elem_exprs = lower_vec(elements, |e| lower_post_agg_inner(e, scope, group_by, aggs, win_cols.as_deref_mut()))?;
            lower_scalar_array_op(op_name, *volatile, *input_collation_is_c, *left_type_oid, *use_or, lhs_expr, elem_exprs)
        }
        PgExpr::WindowFunc(w) => next_win_col(win_cols, &w.name),
        other => Err(format!("unsupported expression node {other:?} in aggregate SELECT list")),
    }
}
