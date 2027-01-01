//! Lowering helpers for bounded `ROW_NUMBER() OVER ([PARTITION BY ...] ORDER BY ...)`
//! subqueries and CTEs compiled onto partitioned `PlanNode::TopK` (`emit_rank = true`).

use dogpaddle_core::plan::{Expr, PlanNode, SortKeySpec};

use crate::kernel::pg_ast::{
    PgExpr, PgQuery, PgQueryBody, PgSortItem, PgTargetEntry, PgWindowFuncInfo,
};

use super::catalog_meta::pg_oid_to_type;
use super::lower_helpers::flatten_and;
use super::lower_topk::validate_sort_item;
use super::validate::validate_query_flags_common;

pub(super) struct WindowedSubquerySpec<'a> {
    pub has_aggs: bool,
    pub from_list: &'a [crate::kernel::pg_ast::PgFromNode],
    pub where_qual: Option<&'a PgExpr>,
    pub target_list: &'a [PgTargetEntry],
    pub group_clause: &'a [u32],
    pub having_qual: Option<&'a PgExpr>,
    pub rank_vis_idx: usize,
    pub rank_attnum: i16,
    pub visible_len: usize,
    pub non_rank_visible: Vec<&'a PgTargetEntry>,
    pub partition_refs: &'a [u32],
    pub order_clause: &'a [PgSortItem],
}

pub(super) struct WindowTopKParts<'a> {
    pub extra_junk: Vec<&'a PgTargetEntry>,
    pub partition_cols: Vec<usize>,
    pub order_by: Vec<SortKeySpec>,
}

pub(super) fn contains_window_func(expr: &PgExpr) -> bool {
    match expr {
        PgExpr::WindowFunc(_) => true,
        PgExpr::Relabel { arg, .. }
        | PgExpr::NullTest { arg, .. }
        | PgExpr::BoolTest { arg, .. } => contains_window_func(arg),
        PgExpr::Op(op) => op.args.iter().any(contains_window_func),
        PgExpr::Bool { args, .. } | PgExpr::Coalesce { args, .. } | PgExpr::MinMax { args, .. } => {
            args.iter().any(contains_window_func)
        }
        PgExpr::Func(f) => f.args.iter().any(contains_window_func),
        PgExpr::Agg(a) => {
            a.args.iter().any(|(e, _)| contains_window_func(e))
                || a.filter.as_deref().is_some_and(contains_window_func)
        }
        PgExpr::ScalarArrayOp { lhs, elements, .. } => {
            contains_window_func(lhs) || elements.iter().any(contains_window_func)
        }
        PgExpr::Array { elements, .. } => elements.iter().any(contains_window_func),
        PgExpr::Case {
            arg,
            when_then,
            def_result,
            ..
        } => {
            arg.as_deref().is_some_and(contains_window_func)
                || def_result.as_deref().is_some_and(contains_window_func)
                || when_then
                    .iter()
                    .any(|(w, t)| contains_window_func(w) || contains_window_func(t))
        }
        PgExpr::Var { .. } | PgExpr::Const { .. } | PgExpr::CaseTest | PgExpr::Unsupported(_) => {
            false
        }
    }
}

fn validate_row_number_func(wf: &PgWindowFuncInfo) -> Result<(), String> {
    if wf.name != "row_number" || !wf.args.is_empty() || wf.filter.is_some() || wf.is_star || wf.is_agg {
        return Err(format!(
            "unsupported window function '{}()' (only ROW_NUMBER() with no arguments or FILTER is supported)",
            wf.name
        ));
    }
    Ok(())
}

pub(super) fn inspect_windowed_subquery(q: &PgQuery) -> Result<WindowedSubquerySpec<'_>, String> {
    validate_query_flags_common(q, true)?;
    if q.has_distinct || q.limit_count.is_some() || q.limit_offset.is_some() || !q.sort_clause.is_empty() {
        return Err(
            "DISTINCT / ORDER BY / LIMIT / OFFSET inside a ROW_NUMBER() subquery is not supported; put them on the outer query"
                .to_string(),
        );
    }
    let PgQueryBody::Select {
        from_list,
        where_qual,
        target_list,
        group_clause,
        having_qual,
    } = &q.body
    else {
        return Err("window functions on UNION/set-operation queries are not supported".to_string());
    };
    if where_qual.as_ref().is_some_and(contains_window_func)
        || having_qual.as_ref().is_some_and(contains_window_func)
    {
        return Err("window functions are not allowed in WHERE or HAVING".to_string());
    }

    let mut found: Option<(usize, i16, &PgWindowFuncInfo)> = None;
    let mut non_rank_visible = Vec::new();
    let mut visible_idx = 0usize;
    for tle in target_list {
        if tle.resjunk {
            if contains_window_func(&tle.expr) {
                return Err("window functions in ORDER BY / GROUP BY / hidden target entries are not supported".to_string());
            }
            continue;
        }
        if let PgExpr::WindowFunc(wf) = &tle.expr {
            if found.is_some() {
                return Err("at most one ROW_NUMBER() window function per subquery is supported".to_string());
            }
            found = Some((visible_idx, tle.resno, wf));
        } else {
            if contains_window_func(&tle.expr) {
                return Err(
                    "nested expressions wrapping ROW_NUMBER() inside the subquery are not supported; apply expressions in the outer SELECT"
                        .to_string(),
                );
            }
            non_rank_visible.push(tle);
        }
        visible_idx += 1;
    }

    let Some((rank_vis_idx, rank_attnum, wf)) = found else {
        return Err("query flagged with window functions but no direct ROW_NUMBER() column found".to_string());
    };
    validate_row_number_func(wf)?;
    let wc = q
        .window_clauses
        .iter()
        .find(|w| w.winref == wf.winref)
        .ok_or_else(|| format!("missing WindowClause for winref={}", wf.winref))?;
    if wc.has_custom_frame {
        return Err("custom window frame clauses (ROWS/RANGE/GROUPS) are not supported with ROW_NUMBER()".to_string());
    }
    if wc.order_clause.is_empty() {
        return Err("ROW_NUMBER() OVER (...) requires a non-empty ORDER BY clause".to_string());
    }
    for item in &wc.order_clause {
        validate_sort_item(item)?;
    }
    for &sgref in &wc.partition_refs {
        let tle = target_list
            .iter()
            .find(|t| t.ressortgroupref == sgref)
            .ok_or_else(|| format!("missing TargetEntry for PARTITION BY ressortgroupref={sgref}"))?;
        if matches!(tle.expr, PgExpr::WindowFunc(_)) {
            return Err("PARTITION BY cannot reference ROW_NUMBER()".to_string());
        }
        let _ = pg_oid_to_type(tle.expr_type_oid)?;
    }
    Ok(WindowedSubquerySpec {
        has_aggs: q.has_aggs,
        from_list,
        where_qual: where_qual.as_ref(),
        target_list,
        group_clause,
        having_qual: having_qual.as_ref(),
        rank_vis_idx,
        rank_attnum,
        visible_len: visible_idx,
        non_rank_visible,
        partition_refs: &wc.partition_refs,
        order_clause: &wc.order_clause,
    })
}

fn unwrap_int_casts(mut expr: &PgExpr) -> &PgExpr {
    loop {
        match expr {
            PgExpr::Relabel { arg, .. } => expr = arg,
            PgExpr::Func(f)
                if f.is_cast
                    && f.args.len() == 1
                    && matches!(f.result_type_oid, 20 | 21 | 23) =>
            {
                expr = &f.args[0];
            }
            _ => return expr,
        }
    }
}

fn is_rank_var(expr: &PgExpr, sub_rtindex: i32, rank_attnum: i16) -> bool {
    matches!(
        unwrap_int_casts(expr),
        PgExpr::Var { rtindex, attnum, .. } if *rtindex == sub_rtindex && *attnum == rank_attnum
    )
}

fn parse_const_i64(expr: &PgExpr) -> Option<i64> {
    let PgExpr::Const { type_oid, text } = unwrap_int_casts(expr) else {
        return None;
    };
    if !matches!(*type_oid, 20 | 21 | 23) {
        return None;
    }
    text.as_deref()?.parse::<i64>().ok()
}

fn flip_cmp(op: &str) -> Option<&'static str> {
    match op {
        "<" => Some(">"),
        "<=" => Some(">="),
        ">" => Some("<"),
        ">=" => Some("<="),
        "=" => Some("="),
        _ => None,
    }
}

fn match_rank_bound(expr: &PgExpr, sub_rtindex: i32, rank_attnum: i16) -> Option<(&'static str, i64)> {
    let PgExpr::Op(op) = expr else {
        return None;
    };
    if op.is_distinct || op.is_nullif || op.args.len() != 2 {
        return None;
    }
    let (lhs, rhs) = (&op.args[0], &op.args[1]);
    if is_rank_var(lhs, sub_rtindex, rank_attnum) {
        let val = parse_const_i64(rhs)?;
        let norm = match op.name.as_str() {
            "<" => "<",
            "<=" => "<=",
            ">" => ">",
            ">=" => ">=",
            "=" => "=",
            _ => return None,
        };
        return Some((norm, val));
    }
    if is_rank_var(rhs, sub_rtindex, rank_attnum) {
        let val = parse_const_i64(lhs)?;
        return Some((flip_cmp(&op.name)?, val));
    }
    None
}

fn apply_rank_bound(lower: &mut i64, upper: &mut Option<i64>, cmp: &str, val: i64) {
    let tighten_upper = |u: &mut Option<i64>, cand: i64| {
        *u = Some(u.map_or(cand, |prev| prev.min(cand)));
    };
    match cmp {
        "<=" => tighten_upper(upper, val),
        "<" => tighten_upper(upper, val.saturating_sub(1)),
        ">=" => *lower = (*lower).max(val),
        ">" => *lower = (*lower).max(val.saturating_add(1)),
        "=" => {
            *lower = (*lower).max(val);
            tighten_upper(upper, val);
        }
        _ => {}
    }
}

pub(super) fn extract_rank_bounds(
    where_qual: Option<&PgExpr>,
    sub_rtindex: i32,
    rank_attnum: i16,
) -> Result<(usize, usize, Vec<&PgExpr>), String> {
    let mut conjuncts = Vec::new();
    if let Some(wq) = where_qual {
        flatten_and(wq, &mut conjuncts);
    }
    let mut lower = 1i64;
    let mut upper: Option<i64> = None;
    let mut residuals = Vec::new();
    for conj in conjuncts {
        if let Some((cmp, val)) = match_rank_bound(conj, sub_rtindex, rank_attnum) {
            apply_rank_bound(&mut lower, &mut upper, cmp, val);
        } else {
            residuals.push(conj);
        }
    }
    let Some(hi) = upper else {
        return Err(
            "ROW_NUMBER() requires a constant upper bound in outer WHERE (e.g. WHERE rn <= K, rn < K, rn = K, or rn BETWEEN A AND B)"
                .to_string(),
        );
    };
    if hi < lower || hi < 1 {
        return Ok((0, 0, residuals));
    }
    let offset = usize::try_from(lower - 1).map_err(|_| "ROW_NUMBER() lower bound overflow".to_string())?;
    let limit = usize::try_from(hi - lower + 1).map_err(|_| "ROW_NUMBER() bound range overflow".to_string())?;
    offset
        .checked_add(limit)
        .ok_or_else(|| "ROW_NUMBER() bound overflow".to_string())?;
    Ok((limit, offset, residuals))
}

fn resolve_ref_idx<'a>(
    sgref: u32,
    non_rank_visible: &[&'a PgTargetEntry],
    all_tles: &'a [PgTargetEntry],
    extra_junk: &mut Vec<&'a PgTargetEntry>,
    label: &str,
) -> Result<usize, String> {
    if let Some(pos) = non_rank_visible.iter().position(|t| t.ressortgroupref == sgref) {
        return Ok(pos);
    }
    if let Some(jpos) = extra_junk.iter().position(|t| t.ressortgroupref == sgref) {
        return Ok(non_rank_visible.len() + jpos);
    }
    let tle = all_tles
        .iter()
        .find(|t| t.ressortgroupref == sgref)
        .ok_or_else(|| format!("missing TargetEntry for {label} ressortgroupref={sgref}"))?;
    let idx = non_rank_visible.len() + extra_junk.len();
    extra_junk.push(tle);
    Ok(idx)
}

pub(super) fn collect_window_junk<'a>(
    spec: &WindowedSubquerySpec<'a>,
) -> Result<WindowTopKParts<'a>, String> {
    let mut extra_junk = Vec::new();
    let mut partition_cols = Vec::with_capacity(spec.partition_refs.len());
    for &sgref in spec.partition_refs {
        partition_cols.push(resolve_ref_idx(
            sgref,
            &spec.non_rank_visible,
            spec.target_list,
            &mut extra_junk,
            "PARTITION BY",
        )?);
    }
    let mut order_by = Vec::with_capacity(spec.order_clause.len());
    for item in spec.order_clause {
        let idx = resolve_ref_idx(
            item.ressortgroupref,
            &spec.non_rank_visible,
            spec.target_list,
            &mut extra_junk,
            "window ORDER BY",
        )?;
        order_by.push(SortKeySpec {
            expr: Expr::Column(idx),
            desc: item.desc,
            nulls_first: item.nulls_first,
        });
    }
    Ok(WindowTopKParts {
        extra_junk,
        partition_cols,
        order_by,
    })
}

pub(super) fn wrap_window_topk(
    pre_plan: PlanNode,
    spec: &WindowedSubquerySpec<'_>,
    parts: WindowTopKParts<'_>,
    limit: usize,
    offset: usize,
) -> PlanNode {
    let pre_window_len = spec.non_rank_visible.len() + parts.extra_junk.len();
    let topk = PlanNode::TopK {
        input: Box::new(pre_plan),
        partition_by: parts.partition_cols.into_iter().map(Expr::Column).collect(),
        order_by: parts.order_by,
        limit,
        offset,
        emit_rank: true,
    };
    if spec.rank_vis_idx == spec.visible_len - 1 && pre_window_len == spec.visible_len - 1 {
        return topk;
    }
    let rank_col = pre_window_len;
    let exprs = (0..spec.visible_len)
        .map(|i| {
            if i < spec.rank_vis_idx {
                Expr::Column(i)
            } else if i == spec.rank_vis_idx {
                Expr::Column(rank_col)
            } else {
                Expr::Column(i - 1)
            }
        })
        .collect();
    PlanNode::Project {
        input: Box::new(topk),
        exprs,
    }
}
