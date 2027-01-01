//! Relational column scope tracking and referenced-column collection.

use std::collections::{HashMap, HashSet};

use crate::kernel::pg_ast::{PgExpr, PgFromNode, PgQuery, PgQueryBody, PgSetOp};

use super::validate::validate_query_flags;

pub(super) struct RowScope {
    pub cols: HashMap<(i32, i16), usize>,
    pub arity: usize,
    pub rtindices: HashSet<i32>,
}

impl RowScope {
    pub(super) fn single_relation(rtindex: i32, map: &HashMap<i16, usize>, arity: usize) -> Self {
        let cols = map.iter().map(|(&att, &idx)| ((rtindex, att), idx)).collect();
        Self {
            cols,
            arity,
            rtindices: HashSet::from([rtindex]),
        }
    }

    pub(super) fn single_subquery(rtindex: i32, arity: usize) -> Self {
        let cols = (0..arity)
            .map(|idx| ((rtindex, (idx + 1) as i16), idx))
            .collect();
        Self {
            cols,
            arity,
            rtindices: HashSet::from([rtindex]),
        }
    }

    pub(super) fn concat(left: &RowScope, right: &RowScope) -> Self {
        let mut cols = left.cols.clone();
        for (&(rt, att), &idx) in &right.cols {
            cols.insert((rt, att), left.arity + idx);
        }
        let mut rtindices = left.rtindices.clone();
        rtindices.extend(right.rtindices.iter().copied());
        Self {
            cols,
            arity: left.arity + right.arity,
            rtindices,
        }
    }
}

/// Phase-1 whole-AST scan: resolves every local `(rtindex, attnum)` reference per `PgQuery`
/// block to its global base-table `relid`, producing a complete immutable column set per table
/// before Phase-2 plan lowering begins.
pub(super) fn collect_query_source_attnums(
    q: &PgQuery,
    out_order: &mut Vec<u32>,
    out_cols: &mut HashMap<u32, HashSet<i16>>,
) -> Result<(), String> {
    validate_query_flags(q)?;
    let mut local_needed: HashMap<i32, HashSet<i16>> = HashMap::new();
    for wc in &q.window_clauses {
        if let Some(s) = &wc.start_offset {
            collect_vars_expr(s, &mut local_needed);
        }
        if let Some(e) = &wc.end_offset {
            collect_vars_expr(e, &mut local_needed);
        }
    }
    if let Some(lc) = &q.limit_count {
        collect_vars_expr(lc, &mut local_needed);
    }
    if let Some(lo) = &q.limit_offset {
        collect_vars_expr(lo, &mut local_needed);
    }
    match &q.body {
        PgQueryBody::SetOp { op, .. } => collect_setop_sources(op, out_order, out_cols),
        PgQueryBody::Select {
            from_list,
            where_qual,
            target_list,
            having_qual,
            ..
        } => {
            for from in from_list {
                collect_vars_from(from, &mut local_needed);
            }
            if let Some(wq) = where_qual {
                collect_vars_expr(wq, &mut local_needed);
            }
            if let Some(hq) = having_qual {
                collect_vars_expr(hq, &mut local_needed);
            }
            for tle in target_list {
                collect_vars_expr(&tle.expr, &mut local_needed);
            }
            for from in from_list {
                bind_from_sources(from, &local_needed, out_order, out_cols)?;
            }
            Ok(())
        }
    }
}

fn collect_setop_sources(
    node: &PgSetOp,
    out_order: &mut Vec<u32>,
    out_cols: &mut HashMap<u32, HashSet<i16>>,
) -> Result<(), String> {
    match node {
        PgSetOp::Leaf(subq) => collect_query_source_attnums(subq, out_order, out_cols),
        PgSetOp::Union { left, right, .. } => {
            collect_setop_sources(left, out_order, out_cols)?;
            collect_setop_sources(right, out_order, out_cols)
        }
        PgSetOp::Unsupported(_) => Ok(()),
    }
}

fn bind_from_sources(
    node: &PgFromNode,
    local_needed: &HashMap<i32, HashSet<i16>>,
    out_order: &mut Vec<u32>,
    out_cols: &mut HashMap<u32, HashSet<i16>>,
) -> Result<(), String> {
    match node {
        PgFromNode::Relation {
            rtindex,
            relid,
            has_tablesample,
        } => {
            if *has_tablesample {
                return Err("TABLESAMPLE is not supported".to_string());
            }
            if !out_cols.contains_key(relid) {
                out_order.push(*relid);
            }
            let entry = out_cols.entry(*relid).or_default();
            if let Some(atts) = local_needed.get(rtindex) {
                entry.extend(atts.iter().copied());
            }
            Ok(())
        }
        PgFromNode::Subquery { query, .. } => {
            collect_query_source_attnums(query, out_order, out_cols)
        }
        PgFromNode::Join { left, right, .. } => {
            bind_from_sources(left, local_needed, out_order, out_cols)?;
            bind_from_sources(right, local_needed, out_order, out_cols)
        }
        PgFromNode::Unsupported(_) => Ok(()),
    }
}

fn collect_vars_from(node: &PgFromNode, out: &mut HashMap<i32, HashSet<i16>>) {
    if let PgFromNode::Join {
        left, right, quals, ..
    } = node
    {
        collect_vars_from(left, out);
        collect_vars_from(right, out);
        if let Some(q) = quals {
            collect_vars_expr(q, out);
        }
    }
}

pub(super) fn collect_vars_expr(expr: &PgExpr, out: &mut HashMap<i32, HashSet<i16>>) {
    match expr {
        PgExpr::Var {
            rtindex, attnum, ..
        } => {
            out.entry(*rtindex).or_default().insert(*attnum);
        }
        PgExpr::Relabel { arg, .. }
        | PgExpr::NullTest { arg, .. }
        | PgExpr::BoolTest { arg, .. } => collect_vars_expr(arg, out),
        PgExpr::Op(op) => op.args.iter().for_each(|a| collect_vars_expr(a, out)),
        PgExpr::Bool { args, .. } | PgExpr::Coalesce { args, .. } | PgExpr::MinMax { args, .. } => {
            args.iter().for_each(|a| collect_vars_expr(a, out));
        }
        PgExpr::Func(f) => f.args.iter().for_each(|a| collect_vars_expr(a, out)),
        PgExpr::Agg(a) => {
            a.args.iter().for_each(|(e, _)| collect_vars_expr(e, out));
            if let Some(f) = &a.filter {
                collect_vars_expr(f, out);
            }
        }
        PgExpr::ScalarArrayOp { lhs, elements, .. } => {
            collect_vars_expr(lhs, out);
            elements.iter().for_each(|e| collect_vars_expr(e, out));
        }
        PgExpr::Array { elements, .. } => {
            elements.iter().for_each(|e| collect_vars_expr(e, out));
        }
        PgExpr::Case {
            arg,
            when_then,
            def_result,
            ..
        } => {
            if let Some(a) = arg {
                collect_vars_expr(a, out);
            }
            for (w, t) in when_then {
                collect_vars_expr(w, out);
                collect_vars_expr(t, out);
            }
            if let Some(d) = def_result {
                collect_vars_expr(d, out);
            }
        }
        PgExpr::WindowFunc(w) => {
            w.args.iter().for_each(|(e, _)| collect_vars_expr(e, out));
            if let Some(f) = &w.filter {
                collect_vars_expr(f, out);
            }
        }
        PgExpr::Const { .. }
        | PgExpr::CaseTest
        | PgExpr::Unsupported(_) => {}
    }
}
