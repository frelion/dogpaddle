//! Relational column scope tracking and referenced-column collection.

use std::collections::{HashMap, HashSet};

use crate::kernel::pg_ast::{PgExpr, PgFromNode};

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

pub(super) fn collect_vars_from(node: &PgFromNode, out: &mut HashMap<i32, HashSet<i16>>) {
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
