//! Lowering for general incremental `PlanNode::Window` queries (`LAG`, `LEAD`,
//! `ROW_NUMBER`, `RANK`, `DENSE_RANK`, and running / sliding / full-partition
//! window aggregates under exact PG 18 `ROWS` and `RANGE` frame semantics).

use std::collections::{HashMap, HashSet};

use dogpaddle_core::plan::{
    AggSpec, ColumnSpec, Expr, PlanNode, SortKeySpec, WindowFrame, WindowFrameBound,
    WindowFrameMode, WindowFuncSpec,
};
use dogpaddle_core::types::PgType;

use crate::kernel::pg_ast::{
    FRAMEOPTION_END_CURRENT_ROW, FRAMEOPTION_END_OFFSET_FOLLOWING,
    FRAMEOPTION_END_OFFSET_PRECEDING, FRAMEOPTION_END_UNBOUNDED_FOLLOWING, FRAMEOPTION_EXCLUSION,
    FRAMEOPTION_GROUPS, FRAMEOPTION_NONDEFAULT, FRAMEOPTION_RANGE, FRAMEOPTION_ROWS,
    FRAMEOPTION_START_CURRENT_ROW, FRAMEOPTION_START_OFFSET_FOLLOWING,
    FRAMEOPTION_START_OFFSET_PRECEDING, FRAMEOPTION_START_UNBOUNDED_PRECEDING, PgExpr, PgQuery,
    PgQueryBody, PgTargetEntry, PgWindowClause, PgWindowFuncInfo,
};

use super::catalog_meta::pg_oid_to_type;
use super::lower::LowerCtx;
use super::lower_expr::{
    lower_expr, lower_expr_with_windows, lower_post_agg_expr, lower_post_agg_with_windows,
};
use super::lower_helpers::build_output_col;
use super::lower_topk::{parse_const_nonneg_usize, select_sort_entries, validate_sort_item, wrap_topk};
use super::lower_window::contains_window_func;
use super::scope::{RowScope, collect_vars_expr, collect_vars_from};
use super::validate::validate_agg_core;

fn for_each_expr_child<'a>(
    expr: &'a PgExpr,
    mut f: impl FnMut(&'a PgExpr) -> Result<(), String>,
) -> Result<(), String> {
    match expr {
        PgExpr::Relabel { arg, .. }
        | PgExpr::NullTest { arg, .. }
        | PgExpr::BoolTest { arg, .. } => f(arg),
        PgExpr::Op(op) => op.args.iter().try_for_each(&mut f),
        PgExpr::Bool { args, .. }
        | PgExpr::Coalesce { args, .. }
        | PgExpr::MinMax { args, .. } => args.iter().try_for_each(&mut f),
        PgExpr::Func(func) => func.args.iter().try_for_each(&mut f),
        PgExpr::Array { elements, .. } => elements.iter().try_for_each(&mut f),
        PgExpr::ScalarArrayOp { lhs, elements, .. } => {
            f(lhs)?;
            elements.iter().try_for_each(&mut f)
        }
        PgExpr::Case {
            arg,
            when_then,
            def_result,
            ..
        } => {
            arg.as_deref().map(&mut f).transpose()?;
            for (w, t) in when_then {
                f(w)?;
                f(t)?;
            }
            def_result.as_deref().map(&mut f).transpose()?;
            Ok(())
        }
        _ => Ok(()),
    }
}

fn collect_window_funcs_dfs<'a>(
    expr: &'a PgExpr,
    out: &mut Vec<&'a PgWindowFuncInfo>,
) -> Result<(), String> {
    match expr {
        PgExpr::WindowFunc(wf) => {
            if wf.args.iter().any(|(e, _)| contains_window_func(e))
                || wf.filter.as_deref().is_some_and(contains_window_func)
            {
                return Err(format!("nested window function inside '{}()' is not supported", wf.name));
            }
            out.push(wf);
            Ok(())
        }
        PgExpr::Agg(a) => {
            if a.args.iter().any(|(e, _)| contains_window_func(e))
                || a.filter.as_deref().is_some_and(contains_window_func)
            {
                return Err("window function inside aggregate call is not supported".to_string());
            }
            Ok(())
        }
        other => for_each_expr_child(other, |c| collect_window_funcs_dfs(c, out)),
    }
}

fn collect_non_win_aggs(
    expr: &PgExpr,
    scope: &RowScope,
    group_by: &[Expr],
    aggs: &mut Vec<AggSpec>,
) -> Result<(), String> {
    match expr {
        PgExpr::WindowFunc(_) => Ok(()),
        PgExpr::Agg(_) => {
            lower_post_agg_expr(expr, scope, group_by, aggs)?;
            Ok(())
        }
        other => for_each_expr_child(other, |c| collect_non_win_aggs(c, scope, group_by, aggs)),
    }
}

fn parse_frame_bound(
    mode: WindowFrameMode,
    opts: i32,
    offset: Option<&PgExpr>,
    is_end: bool,
) -> Result<WindowFrameBound, String> {
    let (unbounded, current, off_prec, off_foll, label) = if is_end {
        (
            FRAMEOPTION_END_UNBOUNDED_FOLLOWING,
            FRAMEOPTION_END_CURRENT_ROW,
            FRAMEOPTION_END_OFFSET_PRECEDING,
            FRAMEOPTION_END_OFFSET_FOLLOWING,
            "window frame end offset",
        )
    } else {
        (
            FRAMEOPTION_START_UNBOUNDED_PRECEDING,
            FRAMEOPTION_START_CURRENT_ROW,
            FRAMEOPTION_START_OFFSET_PRECEDING,
            FRAMEOPTION_START_OFFSET_FOLLOWING,
            "window frame start offset",
        )
    };
    if opts & unbounded != 0 {
        return Ok(if is_end {
            WindowFrameBound::UnboundedFollowing
        } else {
            WindowFrameBound::UnboundedPreceding
        });
    }
    if opts & current != 0 {
        return Ok(WindowFrameBound::CurrentRow);
    }
    let is_prec = opts & off_prec != 0;
    let is_foll = opts & off_foll != 0;
    if !is_prec && !is_foll {
        return Err(format!("unsupported window frame bound options=0x{opts:x}"));
    }
    if mode == WindowFrameMode::Range {
        return Err(
            "RANGE offset frame bounds are not supported (use ROWS or UNBOUNDED/CURRENT ROW)"
                .to_string(),
        );
    }
    let expr = offset.ok_or_else(|| format!("missing {label}"))?;
    let n = parse_const_nonneg_usize(expr, label)?;
    Ok(if is_prec {
        WindowFrameBound::Preceding(n)
    } else {
        WindowFrameBound::Following(n)
    })
}

fn parse_window_frame(wc: &PgWindowClause) -> Result<WindowFrame, String> {
    let opts = wc.frame_options;
    if opts & FRAMEOPTION_GROUPS != 0 {
        return Err("GROUPS window frame mode is not supported (use ROWS or RANGE)".to_string());
    }
    if opts & FRAMEOPTION_EXCLUSION != 0 {
        return Err("window frame EXCLUDE clause is not supported".to_string());
    }
    if opts & FRAMEOPTION_NONDEFAULT == 0 {
        return Ok(WindowFrame {
            mode: WindowFrameMode::Range,
            start: WindowFrameBound::UnboundedPreceding,
            end: WindowFrameBound::CurrentRow,
        });
    }
    let mode = if opts & FRAMEOPTION_ROWS != 0 {
        WindowFrameMode::Rows
    } else if opts & FRAMEOPTION_RANGE != 0 {
        WindowFrameMode::Range
    } else {
        return Err(format!("unsupported window frame mode options=0x{opts:x}"));
    };
    let start = parse_frame_bound(mode, opts, wc.start_offset.as_ref(), false)?;
    let end = parse_frame_bound(mode, opts, wc.end_offset.as_ref(), true)?;
    Ok(WindowFrame { mode, start, end })
}

fn lower_window_func(
    wf: &PgWindowFuncInfo,
    lower_sub: &mut impl FnMut(&PgExpr) -> Result<Expr, String>,
) -> Result<WindowFuncSpec, String> {
    let fname = wf.name.as_str();
    match fname {
        "row_number" | "rank" | "dense_rank" => {
            if !wf.args.is_empty() || wf.filter.is_some() || wf.is_star || wf.is_agg {
                return Err(format!("window function '{fname}()' does not accept arguments or FILTER"));
            }
            Ok(match fname {
                "row_number" => WindowFuncSpec::RowNumber,
                "rank" => WindowFuncSpec::Rank,
                _ => WindowFuncSpec::DenseRank,
            })
        }
        "lag" | "lead" => {
            if wf.is_star || wf.is_agg || wf.filter.is_some() || !(1..=3).contains(&wf.args.len()) {
                return Err(format!(
                    "window function '{fname}()' expects 1..=3 args and no '*' or FILTER"
                ));
            }
            pg_oid_to_type(wf.result_type_oid)?;
            pg_oid_to_type(wf.args[0].1)?;
            let expr = lower_sub(&wf.args[0].0)?;
            let offset = match wf.args.get(1) {
                Some((off_expr, off_oid)) => {
                    let off_ty = pg_oid_to_type(*off_oid)?;
                    if !matches!(off_ty, PgType::Int2 | PgType::Int4 | PgType::Int8) {
                        return Err(format!("window function '{fname}()' offset must be integer, got {off_ty:?}"));
                    }
                    Some(lower_sub(off_expr)?)
                }
                None => None,
            };
            let default = match wf.args.get(2) {
                Some((def_expr, def_oid)) => {
                    pg_oid_to_type(*def_oid)?;
                    Some(lower_sub(def_expr)?)
                }
                None => None,
            };
            Ok(if fname == "lag" {
                WindowFuncSpec::Lag { expr, offset, default }
            } else {
                WindowFuncSpec::Lead { expr, offset, default }
            })
        }
        other
            if wf.is_agg
                || matches!(
                    other,
                    "count" | "sum" | "avg" | "min" | "max" | "bool_or" | "bool_and" | "every"
                ) =>
        {
            let (func, output_type, input_type) = validate_agg_core(
                other,
                wf.is_star,
                wf.input_collation_is_c,
                wf.result_type_oid,
                &wf.args,
            )?;
            let arg = (!wf.is_star)
                .then(|| lower_sub(&wf.args[0].0))
                .transpose()?;
            let filter = wf.filter.as_deref().map(lower_sub).transpose()?;
            Ok(WindowFuncSpec::Agg(AggSpec {
                func,
                arg,
                input_type,
                output_type,
                distinct: false,
                filter,
            }))
        }
        other => Err(format!(
            "unsupported window function '{other}()' (supported: ROW_NUMBER, RANK, DENSE_RANK, LAG, LEAD, COUNT, SUM, AVG, MIN, MAX, BOOL_OR, BOOL_AND, EVERY)"
        )),
    }
}

struct LoweredWindowStage {
    partition_by: Vec<Expr>,
    order_by: Vec<SortKeySpec>,
    frame: WindowFrame,
    funcs: Vec<WindowFuncSpec>,
}

fn find_ref_tle<'a>(
    target_list: &'a [PgTargetEntry],
    sgref: u32,
    label: &str,
) -> Result<&'a PgTargetEntry, String> {
    let tle = target_list
        .iter()
        .find(|t| t.ressortgroupref == sgref)
        .ok_or_else(|| format!("missing TargetEntry for {label} ressortgroupref={sgref}"))?;
    if contains_window_func(&tle.expr) {
        return Err(format!("{label} cannot reference a window function"));
    }
    Ok(tle)
}

fn lower_window_stage(
    wc: &PgWindowClause,
    target_list: &[PgTargetEntry],
    wf_indices: &[(usize, &PgWindowFuncInfo)],
    occ_slots: &mut [(usize, usize)],
    stage_idx: usize,
    lower_sub: &mut impl FnMut(&PgExpr) -> Result<Expr, String>,
) -> Result<LoweredWindowStage, String> {
    let frame = parse_window_frame(wc)?;
    let full_part = frame.start == WindowFrameBound::UnboundedPreceding
        && frame.end == WindowFrameBound::UnboundedFollowing;
    if wc.order_clause.is_empty() && frame.mode == WindowFrameMode::Rows && !full_part {
        return Err("ROWS window frame without ORDER BY is non-deterministic (add ORDER BY or use BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)".to_string());
    }
    let mut partition_by = Vec::with_capacity(wc.partition_refs.len());
    for &sgref in &wc.partition_refs {
        let tle = find_ref_tle(target_list, sgref, "PARTITION BY")?;
        pg_oid_to_type(tle.expr_type_oid)?;
        partition_by.push(lower_sub(&tle.expr)?);
    }
    let mut order_by = Vec::with_capacity(wc.order_clause.len());
    for item in &wc.order_clause {
        validate_sort_item(item)?;
        let tle = find_ref_tle(target_list, item.ressortgroupref, "window ORDER BY")?;
        order_by.push(SortKeySpec { expr: lower_sub(&tle.expr)?, desc: item.desc, nulls_first: item.nulls_first });
    }
    let mut funcs = Vec::with_capacity(wf_indices.len());
    for (func_slot, &(occ_idx, wf)) in wf_indices.iter().enumerate() {
        let spec = lower_window_func(wf, lower_sub)?;
        if order_by.is_empty() && matches!(spec, WindowFuncSpec::RowNumber | WindowFuncSpec::Lag { .. } | WindowFuncSpec::Lead { .. }) {
            return Err("ROW_NUMBER()/LAG()/LEAD() require a non-empty ORDER BY clause for deterministic IVM".to_string());
        }
        funcs.push(spec);
        occ_slots[occ_idx] = (stage_idx, func_slot);
    }
    Ok(LoweredWindowStage { partition_by, order_by, frame, funcs })
}

pub(super) fn lower_windowed_select(
    ctx: &mut LowerCtx,
    q: &PgQuery,
    topk_bounds: Option<(usize, usize)>,
) -> Result<(PlanNode, Vec<ColumnSpec>), String> {
    let PgQueryBody::Select {
        from_list, where_qual, target_list, group_clause, having_qual,
    } = &q.body
    else {
        return Err("window functions on UNION/set-operation queries are not supported".to_string());
    };
    if where_qual.as_ref().is_some_and(contains_window_func)
        || having_qual.as_ref().is_some_and(contains_window_func)
    {
        return Err("window functions are not allowed in WHERE or HAVING".to_string());
    }
    if from_list.len() != 1 {
        return Err(
            "window queries require exactly one FROM item (use explicit JOIN ... ON instead of comma joins)"
                .to_string(),
        );
    }

    let (junk_tles, sort_refs) = if topk_bounds.is_some() {
        select_sort_entries(&q.sort_clause, target_list)?
    } else {
        (Vec::new(), Vec::new())
    };
    let visible_tles: Vec<&PgTargetEntry> = target_list.iter().filter(|t| !t.resjunk).collect();
    if visible_tles.is_empty() {
        return Err("SELECT must project at least one output column".to_string());
    }

    let mut needed: HashMap<i32, HashSet<i16>> = HashMap::new();
    collect_vars_from(&from_list[0], &mut needed);
    where_qual.iter().for_each(|wq| collect_vars_expr(wq, &mut needed));
    having_qual.iter().for_each(|hq| collect_vars_expr(hq, &mut needed));
    target_list.iter().for_each(|tle| collect_vars_expr(&tle.expr, &mut needed));

    let (mut plan, scope) = ctx.lower_from_with_where(&from_list[0], where_qual.as_ref(), &needed)?;

    let mut output_columns = Vec::with_capacity(visible_tles.len());
    let mut seen_names = HashSet::new();
    for tle in &visible_tles {
        output_columns.push(build_output_col(tle, &mut seen_names)?);
    }

    let mut occs: Vec<&PgWindowFuncInfo> = Vec::new();
    for tle in visible_tles.iter().copied().chain(junk_tles.iter().copied()) {
        collect_window_funcs_dfs(&tle.expr, &mut occs)?;
    }

    let is_agg = q.has_aggs || !group_clause.is_empty() || having_qual.is_some();
    let mut group_by = Vec::new();
    let mut aggs = Vec::new();
    let having = if is_agg {
        for &sgref in group_clause {
            let tle = target_list
                .iter()
                .find(|t| t.ressortgroupref == sgref)
                .ok_or_else(|| format!("missing TargetEntry for GROUP BY ressortgroupref={sgref}"))?;
            group_by.push(lower_expr(&tle.expr, &scope, None)?);
        }
        having_qual
            .as_ref()
            .map(|hq| lower_post_agg_expr(hq, &scope, &group_by, &mut aggs))
            .transpose()?
    } else {
        None
    };

    let mut occ_slots = vec![(0usize, 0usize); occs.len()];
    let mut stages = Vec::new();
    for wc in &q.window_clauses {
        let grouped: Vec<(usize, &PgWindowFuncInfo)> = occs
            .iter()
            .enumerate()
            .filter(|(_, wf)| wf.winref == wc.winref)
            .map(|(i, wf)| (i, *wf))
            .collect();
        if grouped.is_empty() {
            continue;
        }
        let stage_idx = stages.len();
        let stage = if is_agg {
            lower_window_stage(wc, target_list, &grouped, &mut occ_slots, stage_idx, &mut |e| {
                lower_post_agg_expr(e, &scope, &group_by, &mut aggs)
            })?
        } else {
            lower_window_stage(wc, target_list, &grouped, &mut occ_slots, stage_idx, &mut |e| {
                lower_expr(e, &scope, None)
            })?
        };
        stages.push(stage);
    }
    if occs.iter().any(|wf| !q.window_clauses.iter().any(|wc| wc.winref == wf.winref)) {
        return Err("missing WindowClause for window function call".to_string());
    }

    let pre_agg_len = aggs.len();
    let pre_arity = if is_agg {
        for tle in visible_tles.iter().copied().chain(junk_tles.iter().copied()) {
            collect_non_win_aggs(&tle.expr, &scope, &group_by, &mut aggs)?;
        }
        let total = group_by.len() + aggs.len();
        plan = PlanNode::Aggregate {
            input: Box::new(plan),
            group_by: group_by.clone(),
            aggs: aggs.clone(),
            output_exprs: (0..total).map(Expr::Column).collect(),
            having,
        };
        total
    } else {
        scope.arity
    };
    let locked_agg_len = if is_agg { aggs.len() } else { pre_agg_len };

    let mut stage_offsets = Vec::with_capacity(stages.len());
    let mut running = pre_arity;
    for stage in stages {
        stage_offsets.push(running);
        running += stage.funcs.len();
        plan = PlanNode::Window {
            input: Box::new(plan),
            partition_by: stage.partition_by,
            order_by: stage.order_by,
            frame: stage.frame,
            funcs: stage.funcs,
        };
    }

    let win_col_indices: Vec<usize> = occ_slots.into_iter().map(|(st, slot)| stage_offsets[st] + slot).collect();
    let mut win_iter = win_col_indices.into_iter();
    let mut proj_exprs = Vec::with_capacity(visible_tles.len() + junk_tles.len());
    for tle in visible_tles.iter().copied().chain(junk_tles.iter().copied()) {
        let e = if is_agg {
            lower_post_agg_with_windows(&tle.expr, &scope, &group_by, &mut aggs, &mut win_iter)?
        } else {
            lower_expr_with_windows(&tle.expr, &scope, &mut win_iter)?
        };
        proj_exprs.push(e);
    }
    if is_agg && aggs.len() != locked_agg_len {
        return Err("internal planner error: unexpected aggregate discovered after window planning".to_string());
    }
    plan = PlanNode::Project { input: Box::new(plan), exprs: proj_exprs };

    if q.has_distinct {
        if !junk_tles.is_empty() {
            return Err("SELECT DISTINCT with ORDER BY expression not in SELECT list is not supported".to_string());
        }
        plan = PlanNode::Distinct { input: Box::new(plan) };
    }
    if let Some((limit, offset)) = topk_bounds {
        let order_by = sort_refs
            .into_iter()
            .map(|(idx, desc, nulls_first)| SortKeySpec { expr: Expr::Column(idx), desc, nulls_first })
            .collect();
        plan = wrap_topk(plan, order_by, limit, offset, output_columns.len(), !junk_tles.is_empty());
    }
    Ok((plan, output_columns))
}
