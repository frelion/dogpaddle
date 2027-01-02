//! Incremental `PlanNode::Window` compiler supporting `LAG`, `LEAD`,
//! `ROW_NUMBER`, `RANK`, `DENSE_RANK`, and running / sliding / full-partition
//! window aggregates under exact PG 18 `ROWS` and `RANGE` frame semantics.

use dbsp::algebra::Semigroup;
use dbsp::operator::Fold;
use dbsp::{OrdZSet, RootCircuit, Stream, ZWeight};
use dogpaddle_core::eval::{eval_expr, eval_predicate};
use dogpaddle_core::plan::{
    AggSpec, Expr, SortKeySpec, WindowFrame, WindowFrameBound, WindowFrameMode, WindowFuncSpec,
};
use dogpaddle_core::types::{Row, Value};
use rkyv::{Archive, Deserialize, Serialize};
use size_of::SizeOf;

use crate::types::DbspRow;

use super::agg_state::{finalize_agg_slot, init_agg_slot, step_agg_slot};
use super::repr::ConflictTracker;
use super::topk::{TopKItem, index_partition_and_sort, insert_weighted_item};

#[derive(
    Clone,
    Default,
    Debug,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
    Hash,
    SizeOf,
    Archive,
    Serialize,
    Deserialize,
    feldera_macros::IsNone,
    feldera_macros::OrdRepr,
)]
#[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
struct WindowPartitionAcc {
    items: Vec<(TopKItem, i64)>,
}

#[derive(
    Clone,
    Default,
    Debug,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
    Hash,
    SizeOf,
    Archive,
    Serialize,
    Deserialize,
    feldera_macros::IsNone,
    feldera_macros::OrdRepr,
)]
#[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
struct WindowOut(Vec<DbspRow>);

#[derive(Clone, Default)]
struct WindowPartitionSemigroup;

impl Semigroup<WindowPartitionAcc> for WindowPartitionSemigroup {
    fn combine(left: &WindowPartitionAcc, right: &WindowPartitionAcc) -> WindowPartitionAcc {
        let mut items = left.items.clone();
        for (item, w) in &right.items {
            insert_weighted_item(&mut items, item.clone(), *w);
        }
        WindowPartitionAcc { items }
    }
}

fn eval_offset_arg(expr: Option<&Expr>, row: &Row) -> Option<i64> {
    let Some(e) = expr else {
        return Some(1);
    };
    let v = eval_expr(e, row).unwrap_or_else(|err| panic!("window LAG/LEAD offset error: {err}"));
    match v {
        Value::Null => None,
        Value::Int16(x) => Some(i64::from(x)),
        Value::Int32(x) => Some(i64::from(x)),
        Value::Int64(x) => Some(x),
        other => panic!("expected integer LAG/LEAD offset, got {other:?}"),
    }
}

fn compute_lag_lead(
    rows: &[(&TopKItem, &Row)],
    expr: &Expr,
    offset: Option<&Expr>,
    default: Option<&Expr>,
    is_lead: bool,
) -> Vec<Value> {
    let vals: Vec<Value> = rows
        .iter()
        .map(|(_, r)| eval_expr(expr, r).unwrap_or_else(|e| panic!("LAG/LEAD expr error: {e}")))
        .collect();
    let n = rows.len() as i64;
    let mut out = Vec::with_capacity(rows.len());
    for (i, (_, r)) in rows.iter().enumerate() {
        let Some(off) = eval_offset_arg(offset, r) else {
            out.push(Value::Null);
            continue;
        };
        let target = if is_lead {
            (i as i64).saturating_add(off)
        } else {
            (i as i64).saturating_sub(off)
        };
        if target >= 0 && target < n {
            out.push(vals[target as usize].clone());
        } else if let Some(def) = default {
            out.push(eval_expr(def, r).unwrap_or_else(|e| panic!("LAG/LEAD default error: {e}")));
        } else {
            out.push(Value::Null);
        }
    }
    out
}

fn compute_first_last_value(
    rows: &[(&TopKItem, &Row)],
    peer_start: &[usize],
    peer_end: &[usize],
    frame: WindowFrame,
    expr: &Expr,
    is_last: bool,
) -> Vec<Value> {
    let vals: Vec<Value> = rows
        .iter()
        .map(|(_, r)| eval_expr(expr, r).unwrap_or_else(|e| panic!("FIRST/LAST_VALUE expr error: {e}")))
        .collect();
    let n = rows.len();
    (0..n)
        .map(|i| match frame_bounds(frame, i, peer_start, peer_end, n) {
            Some((lo, hi)) => vals[if is_last { hi } else { lo }].clone(),
            None => Value::Null,
        })
        .collect()
}

fn resolve_row_bound(
    bound: WindowFrameBound,
    i: usize,
    n: usize,
    is_end: bool,
) -> isize {
    match bound {
        WindowFrameBound::UnboundedPreceding => 0,
        WindowFrameBound::UnboundedFollowing => (n - 1) as isize,
        WindowFrameBound::CurrentRow => i as isize,
        WindowFrameBound::Preceding(k) => {
            let off = k.min(isize::MAX as usize) as isize;
            let raw = (i as isize).saturating_sub(off);
            if is_end { raw } else { raw.max(0) }
        }
        WindowFrameBound::Following(k) => {
            let off = k.min(isize::MAX as usize) as isize;
            let raw = (i as isize).saturating_add(off);
            if is_end { raw.min((n - 1) as isize) } else { raw }
        }
    }
}

fn frame_bounds(
    frame: WindowFrame,
    i: usize,
    peer_start: &[usize],
    peer_end: &[usize],
    n: usize,
) -> Option<(usize, usize)> {
    let (lo, hi) = match frame.mode {
        WindowFrameMode::Rows => (
            resolve_row_bound(frame.start, i, n, false),
            resolve_row_bound(frame.end, i, n, true),
        ),
        WindowFrameMode::Range => {
            let lo = match frame.start {
                WindowFrameBound::UnboundedPreceding => 0,
                WindowFrameBound::CurrentRow => peer_start[i] as isize,
                other => panic!("unsupported RANGE start bound: {other:?}"),
            };
            let hi = match frame.end {
                WindowFrameBound::UnboundedFollowing => (n - 1) as isize,
                WindowFrameBound::CurrentRow => peer_end[i] as isize,
                other => panic!("unsupported RANGE end bound: {other:?}"),
            };
            (lo, hi)
        }
    };
    if lo > hi || hi < 0 || lo >= n as isize {
        return None;
    }
    Some((lo.max(0) as usize, hi.min((n - 1) as isize) as usize))
}

fn precompute_agg_inputs(rows: &[(&TopKItem, &Row)], spec: &AggSpec) -> Vec<Option<Value>> {
    rows.iter()
        .map(|(_, r)| {
            if let Some(f) = &spec.filter
                && !eval_predicate(f, r)
                    .unwrap_or_else(|e| panic!("window FILTER eval error: {e}"))
            {
                return None;
            }
            let val = match &spec.arg {
                Some(e) => {
                    eval_expr(e, r).unwrap_or_else(|err| panic!("window agg arg error: {err}"))
                }
                None => Value::Null,
            };
            Some(val)
        })
        .collect()
}

fn compute_window_agg(
    rows: &[(&TopKItem, &Row)],
    peer_start: &[usize],
    peer_end: &[usize],
    frame: WindowFrame,
    spec: &AggSpec,
    conflict: &ConflictTracker,
) -> Vec<Value> {
    let n = rows.len();
    let inputs = precompute_agg_inputs(rows, spec);

    // O(N) fast path: full partition frame.
    if frame.start == WindowFrameBound::UnboundedPreceding
        && frame.end == WindowFrameBound::UnboundedFollowing
    {
        let mut slot = init_agg_slot(spec);
        for v in inputs.iter().flatten() {
            step_agg_slot(&mut slot, spec, v, 1);
        }
        return vec![finalize_agg_slot(slot, spec, conflict); n];
    }

    // O(N) fast path: running prefix (`UNBOUNDED PRECEDING` .. `CURRENT ROW`).
    if frame.start == WindowFrameBound::UnboundedPreceding
        && frame.end == WindowFrameBound::CurrentRow
    {
        let mut slot = init_agg_slot(spec);
        let mut out = Vec::with_capacity(n);
        let mut i = 0usize;
        while i < n {
            if frame.mode == WindowFrameMode::Rows {
                if let Some(v) = &inputs[i] {
                    step_agg_slot(&mut slot, spec, v, 1);
                }
                out.push(finalize_agg_slot(slot.clone(), spec, conflict));
                i += 1;
            } else {
                let end = peer_end[i];
                for v in inputs[i..=end].iter().flatten() {
                    step_agg_slot(&mut slot, spec, v, 1);
                }
                let val = finalize_agg_slot(slot.clone(), spec, conflict);
                out.resize(out.len() + (end - i + 1), val);
                i = end + 1;
            }
        }
        return out;
    }

    // General constant sliding frame or `RANGE CURRENT ROW ..`.
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let mut slot = init_agg_slot(spec);
        if let Some((lo, hi)) = frame_bounds(frame, i, peer_start, peer_end, n) {
            for v in inputs[lo..=hi].iter().flatten() {
                step_agg_slot(&mut slot, spec, v, 1);
            }
        }
        out.push(finalize_agg_slot(slot, spec, conflict));
    }
    out
}

fn eval_partition(
    items: &[(TopKItem, i64)],
    frame: WindowFrame,
    funcs: &[WindowFuncSpec],
    has_order: bool,
    conflict: &ConflictTracker,
) -> Vec<DbspRow> {
    let mut rows: Vec<(&TopKItem, &Row)> = Vec::new();
    for (item, cnt) in items {
        let copies = (*cnt).max(0) as usize;
        for _ in 0..copies {
            rows.push((item, &item.row.0));
        }
    }
    let n = rows.len();
    if n == 0 {
        return Vec::new();
    }

    let mut peer_start = vec![0usize; n];
    for i in 1..n {
        let same_peer = !has_order || rows[i - 1].0.keys == rows[i].0.keys;
        peer_start[i] = if same_peer { peer_start[i - 1] } else { i };
    }
    let mut peer_end = vec![n - 1; n];
    for i in (0..n - 1).rev() {
        let same_peer = !has_order || rows[i].0.keys == rows[i + 1].0.keys;
        peer_end[i] = if same_peer { peer_end[i + 1] } else { i };
    }

    let mut cols: Vec<Vec<Value>> = Vec::with_capacity(funcs.len());
    for func in funcs {
        let vals = match func {
            WindowFuncSpec::RowNumber => (1..=n).map(|r| Value::Int64(r as i64)).collect(),
            WindowFuncSpec::Rank => peer_start.iter().map(|&p| Value::Int64((p + 1) as i64)).collect(),
            WindowFuncSpec::DenseRank => {
                let mut rank = 0i64;
                (0..n)
                    .map(|i| {
                        if i == peer_start[i] {
                            rank += 1;
                        }
                        Value::Int64(rank)
                    })
                    .collect()
            }
            WindowFuncSpec::Lag { expr, offset, default } => {
                compute_lag_lead(&rows, expr, offset.as_ref(), default.as_ref(), false)
            }
            WindowFuncSpec::Lead { expr, offset, default } => {
                compute_lag_lead(&rows, expr, offset.as_ref(), default.as_ref(), true)
            }
            WindowFuncSpec::FirstValue { expr } => {
                compute_first_last_value(&rows, &peer_start, &peer_end, frame, expr, false)
            }
            WindowFuncSpec::LastValue { expr } => {
                compute_first_last_value(&rows, &peer_start, &peer_end, frame, expr, true)
            }
            WindowFuncSpec::Agg(spec) => {
                compute_window_agg(&rows, &peer_start, &peer_end, frame, spec, conflict)
            }
        };
        cols.push(vals);
    }

    let mut out = Vec::with_capacity(n);
    for (i, (_, r)) in rows.iter().enumerate() {
        let mut out_vals = Vec::with_capacity(r.0.len() + cols.len());
        out_vals.extend(r.0.iter().cloned());
        for col in &cols {
            out_vals.push(col[i].clone());
        }
        out.push(DbspRow::new(out_vals));
    }
    out
}

pub(super) fn build_window(
    _circuit: &mut RootCircuit,
    stream: Stream<RootCircuit, OrdZSet<DbspRow>>,
    partition_by: &[Expr],
    order_by: &[SortKeySpec],
    frame: WindowFrame,
    funcs: &[WindowFuncSpec],
    conflict: ConflictTracker,
) -> Result<Stream<RootCircuit, OrdZSet<DbspRow>>, String> {
    let has_order = !order_by.is_empty();
    let funcs_owned = funcs.to_vec();
    let indexed = index_partition_and_sort(stream, partition_by, order_by);
    let fold = Fold::<TopKItem, WindowPartitionAcc, WindowPartitionSemigroup, _, _>::with_output(
        WindowPartitionAcc { items: Vec::new() },
        move |acc: &mut WindowPartitionAcc, item: &TopKItem, weight: ZWeight| {
            insert_weighted_item(&mut acc.items, item.clone(), weight);
        },
        move |acc: WindowPartitionAcc| {
            WindowOut(eval_partition(&acc.items, frame, &funcs_owned, has_order, &conflict))
        },
    );
    Ok(indexed
        .aggregate(fold)
        .flat_map(|(_k, out)| out.0.clone()))
}
