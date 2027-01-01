//! Helper utilities for output column naming and equi-join predicate extraction.

use std::collections::{HashMap, HashSet};

use dogpaddle_core::plan::{ColumnSpec, Expr};
use dogpaddle_core::types::PgType;

use crate::kernel::pg_ast::{PgBoolOp, PgExpr, PgFromNode, PgOpInfo, PgTargetEntry};

use super::catalog_meta::pg_oid_to_type;
use super::lower_expr::lower_expr;
use super::scope::{RowScope, collect_vars_expr, collect_vars_from};

pub(super) fn find_ref_tle<'a>(
    target_list: &'a [PgTargetEntry],
    sgref: u32,
    label: &str,
) -> Result<&'a PgTargetEntry, String> {
    target_list
        .iter()
        .find(|t| t.ressortgroupref == sgref)
        .ok_or_else(|| format!("missing TargetEntry for {label} ressortgroupref={sgref}"))
}

pub(super) fn collect_select_needed(
    from: &PgFromNode,
    where_qual: Option<&PgExpr>,
    having_qual: Option<&PgExpr>,
    target_list: &[PgTargetEntry],
) -> HashMap<i32, HashSet<i16>> {
    let mut needed: HashMap<i32, HashSet<i16>> = HashMap::new();
    collect_vars_from(from, &mut needed);
    if let Some(wq) = where_qual {
        collect_vars_expr(wq, &mut needed);
    }
    if let Some(hq) = having_qual {
        collect_vars_expr(hq, &mut needed);
    }
    for tle in target_list {
        collect_vars_expr(&tle.expr, &mut needed);
    }
    needed
}

pub(super) fn lower_group_by_clause(
    group_clause: &[u32],
    target_list: &[PgTargetEntry],
    scope: &RowScope,
) -> Result<(Vec<Expr>, HashMap<u32, usize>), String> {
    let mut group_by = Vec::with_capacity(group_clause.len());
    let mut sgref_to_idx = HashMap::with_capacity(group_clause.len());
    for &sgref in group_clause {
        let tle = find_ref_tle(target_list, sgref, "GROUP BY")?;
        sgref_to_idx.insert(sgref, group_by.len());
        group_by.push(lower_expr(&tle.expr, scope, None)?);
    }
    Ok((group_by, sgref_to_idx))
}

pub(super) fn build_output_col(tle: &PgTargetEntry, seen: &mut HashSet<String>) -> Result<ColumnSpec, String> {
    let name = tle
        .resname
        .clone()
        .unwrap_or_else(|| format!("col_{}", tle.resno));
    if !seen.insert(name.clone()) {
        return Err(format!(
            "duplicate output column name '{name}' in SELECT list; add explicit column aliases"
        ));
    }
    Ok(ColumnSpec {
        name,
        pg_type: pg_oid_to_type(tle.expr_type_oid)?,
    })
}

pub(super) fn flatten_and<'a>(expr: &'a PgExpr, out: &mut Vec<&'a PgExpr>) {
    if let PgExpr::Bool {
        op: PgBoolOp::And,
        args,
    } = expr
    {
        for a in args {
            flatten_and(a, out);
        }
    } else {
        out.push(expr);
    }
}

pub(super) fn try_extract_equi_pair(
    qual: &PgExpr,
    left_scope: &RowScope,
    right_scope: &RowScope,
) -> Result<Option<(Expr, Expr)>, String> {
    let PgExpr::Op(op) = qual else {
        return Ok(None);
    };
    if op.is_distinct || op.name != "=" || op.args.len() != 2 {
        return Ok(None);
    }
    let (lhs, rhs) = (&op.args[0], &op.args[1]);
    let mut lhs_vars = HashMap::new();
    let mut rhs_vars = HashMap::new();
    collect_vars_expr(lhs, &mut lhs_vars);
    collect_vars_expr(rhs, &mut rhs_vars);
    let lhs_rts: HashSet<i32> = lhs_vars.keys().copied().collect();
    let rhs_rts: HashSet<i32> = rhs_vars.keys().copied().collect();

    let (l_node, r_node) = if !lhs_rts.is_empty()
        && lhs_rts.is_subset(&left_scope.rtindices)
        && !rhs_rts.is_empty()
        && rhs_rts.is_subset(&right_scope.rtindices)
    {
        (lhs, rhs)
    } else if !lhs_rts.is_empty()
        && lhs_rts.is_subset(&right_scope.rtindices)
        && !rhs_rts.is_empty()
        && rhs_rts.is_subset(&left_scope.rtindices)
    {
        (rhs, lhs)
    } else {
        return Ok(None);
    };

    let l_ty = pg_oid_to_type(expr_type_oid_of(l_node)?)?;
    let r_ty = pg_oid_to_type(expr_type_oid_of(r_node)?)?;
    let mut l_expr = lower_expr(l_node, left_scope, None)?;
    let mut r_expr = lower_expr(r_node, right_scope, None)?;
    if l_ty != r_ty {
        let common = PgType::common_numeric(l_ty, r_ty)
            .ok_or_else(|| format!("incompatible join key types {l_ty:?} and {r_ty:?}"))?;
        if l_ty != common {
            l_expr = Expr::Cast {
                expr: Box::new(l_expr),
                target: common,
            };
        }
        if r_ty != common {
            r_expr = Expr::Cast {
                expr: Box::new(r_expr),
                target: common,
            };
        }
    }
    Ok(Some((l_expr, r_expr)))
}

fn expr_type_oid_of(expr: &PgExpr) -> Result<u32, String> {
    match expr {
        PgExpr::Var { type_oid, .. }
        | PgExpr::Const { type_oid, .. }
        | PgExpr::Relabel {
            result_type_oid: type_oid,
            ..
        }
        | PgExpr::Op(PgOpInfo {
            result_type_oid: type_oid,
            ..
        })
        | PgExpr::Case {
            result_type_oid: type_oid,
            ..
        }
        | PgExpr::Coalesce {
            result_type_oid: type_oid,
            ..
        }
        | PgExpr::MinMax {
            result_type_oid: type_oid,
            ..
        } => Ok(*type_oid),
        PgExpr::Func(f) => Ok(f.result_type_oid),
        PgExpr::Agg(a) => Ok(a.result_type_oid),
        PgExpr::WindowFunc(w) => Ok(w.result_type_oid),
        PgExpr::Array { elem_type_oid, .. } if matches!(*elem_type_oid, 25 | 1042 | 1043) => {
            Ok(1009)
        }
        PgExpr::Bool { .. }
        | PgExpr::NullTest { .. }
        | PgExpr::BoolTest { .. }
        | PgExpr::ScalarArrayOp { .. } => Ok(16),
        other => Err(format!("cannot infer type of expression {other:?}")),
    }
}
