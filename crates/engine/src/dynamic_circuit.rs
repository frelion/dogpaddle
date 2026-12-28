//! Dynamic runtime DBSP circuit builder for [`LogicalPlan`].
//!
//! Compiles any validated [`LogicalPlan`] into a live `dbsp::RootCircuit`:
//! - Primary-key source tables use `add_input_map` (default REPLICA IDENTITY + TOAST patching)
//! - Non-PK bag source tables use `add_input_zset` (explicit Z-set weights, requires FULL)
//! - `Filter` (`WHERE`), `Project`, multi-table `INNER JOIN` & `LEFT JOIN` (with strict SQL
//!   NULL join-key handling via `join` + `antijoin`), `GROUP BY` & global ungrouped
//!   `Aggregate` (`COUNT(*)`, `COUNT(x)`, `SUM`, `MIN`, `MAX`, `AVG`, including `DISTINCT`),
//!   `DISTINCT`, and `UNION ALL`.

use dbsp::algebra::Semigroup;
use dbsp::operator::{Fold, IncrementalConstantGenerator, Update};
use dbsp::typed_batch::SpineSnapshot;
use dbsp::utils::Tup2;
use dbsp::{
    Circuit, IndexedZSetReader, MapHandle, OrdIndexedZSet, OrdZSet, OutputHandle, RootCircuit,
    Stream, ZSetHandle, ZWeight,
};
use rkyv::{Archive, Deserialize, Serialize};
use size_of::SizeOf;

use crate::expr::{cmp_non_null, eval_expr, eval_predicate, eval_row};
use crate::plan::{AggFunc, AggSpec, JoinKind, LogicalPlan, PlanNode, SourceMutation};
use crate::value::{PgNumeric, PgType, Row, RowPatch, Value};

/// Per-source DBSP input handle (either PK-indexed map or bag Z-set).
pub enum SourceHandle {
    Map(MapHandle<Row, Row, RowPatch>),
    Bag(ZSetHandle<Row>),
}

/// Handles returned after compiling a [`LogicalPlan`] inside a `RootCircuit`.
pub struct DynamicCircuitHandles {
    sources: Vec<SourceHandle>,
    output: OutputHandle<SpineSnapshot<OrdZSet<Row>>>,
}

impl DynamicCircuitHandles {
    /// Push a batch of `(source_id, SourceMutation)` updates into the DBSP inputs.
    pub fn push_mutations(&mut self, mutations: Vec<(usize, SourceMutation)>) -> Result<(), String> {
        let n = self.sources.len();
        let mut map_batches: Vec<Vec<Tup2<Row, Update<Row, RowPatch>>>> =
            (0..n).map(|_| Vec::new()).collect();
        let mut bag_batches: Vec<Vec<Tup2<Row, ZWeight>>> = (0..n).map(|_| Vec::new()).collect();

        for (source_id, m) in mutations {
            let Some(handle) = self.sources.get(source_id) else {
                return Err(format!("unknown source_id {source_id}"));
            };
            match (handle, m) {
                (SourceHandle::Map(_), SourceMutation::MapInsert { pk, row }) => {
                    map_batches[source_id].push(Tup2(pk, Update::Insert(row)));
                }
                (SourceHandle::Map(_), SourceMutation::MapUpdate { pk, patch }) => {
                    map_batches[source_id].push(Tup2(pk, Update::Update(patch)));
                }
                (
                    SourceHandle::Map(_),
                    SourceMutation::MapReplaceKey {
                        old_pk,
                        new_pk,
                        row,
                    },
                ) => {
                    map_batches[source_id].push(Tup2(old_pk, Update::Delete));
                    map_batches[source_id].push(Tup2(new_pk, Update::Insert(row)));
                }
                (SourceHandle::Map(_), SourceMutation::MapDelete { pk }) => {
                    map_batches[source_id].push(Tup2(pk, Update::Delete));
                }
                (SourceHandle::Bag(_), SourceMutation::BagDelta { row, weight }) => {
                    if weight != 0 {
                        bag_batches[source_id].push(Tup2(row, weight));
                    }
                }
                (_, other) => {
                    return Err(format!(
                        "mutation kind {other:?} does not match source {source_id} input mode"
                    ));
                }
            }
        }

        for (idx, handle) in self.sources.iter_mut().enumerate() {
            match handle {
                SourceHandle::Map(h) if !map_batches[idx].is_empty() => {
                    h.append(&mut map_batches[idx]);
                }
                SourceHandle::Bag(h) if !bag_batches[idx].is_empty() => {
                    h.append(&mut bag_batches[idx]);
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Drain and consolidate the output Z-set deltas produced by the last DBSP step.
    pub fn take_output_deltas(&self) -> Vec<(Row, i64)> {
        let snapshot =
            SpineSnapshot::<OrdZSet<Row>>::concat(&self.output.take_from_all()).consolidate();
        snapshot.iter().map(|(row, (), w)| (row, w)).collect()
    }
}

/// Compile a validated [`LogicalPlan`] into a live `dbsp::RootCircuit`.
pub fn build_dynamic_circuit(
    circuit: &mut RootCircuit,
    plan: &LogicalPlan,
) -> Result<DynamicCircuitHandles, String> {
    let mut source_handles = Vec::with_capacity(plan.sources.len());
    let mut source_streams: Vec<Stream<RootCircuit, OrdZSet<Row>>> =
        Vec::with_capacity(plan.sources.len());

    for (expected_id, src) in plan.sources.iter().enumerate() {
        if src.source_id != expected_id {
            return Err(format!(
                "source_id mismatch: expected {expected_id}, got {}",
                src.source_id
            ));
        }
        if src.pk_col_indices.is_some() {
            let (indexed, handle) =
                circuit.add_input_map::<Row, Row, RowPatch, _>(|row, patch| patch.apply_to(row));
            let rows: Stream<RootCircuit, OrdZSet<Row>> = indexed.map(|(_pk, row)| row.clone());
            source_handles.push(SourceHandle::Map(handle));
            source_streams.push(rows);
        } else {
            let (rows, handle) = circuit.add_input_zset::<Row>();
            source_handles.push(SourceHandle::Bag(handle));
            source_streams.push(rows);
        }
    }

    let root_stream = compile_node(circuit, &plan.root, &source_streams)?;
    let output = root_stream.accumulate_output();

    Ok(DynamicCircuitHandles {
        sources: source_handles,
        output,
    })
}

fn compile_node(
    circuit: &mut RootCircuit,
    node: &PlanNode,
    sources: &[Stream<RootCircuit, OrdZSet<Row>>],
) -> Result<Stream<RootCircuit, OrdZSet<Row>>, String> {
    match node {
        PlanNode::Scan { source_id } => sources
            .get(*source_id)
            .cloned()
            .ok_or_else(|| format!("PlanNode::Scan references missing source_id {source_id}")),

        PlanNode::Filter { input, predicate } => {
            let stream = compile_node(circuit, input, sources)?;
            let pred = predicate.clone();
            Ok(stream.filter(move |row| {
                eval_predicate(&pred, row)
                    .unwrap_or_else(|e| panic!("runtime filter evaluation error: {e}"))
            }))
        }

        PlanNode::Project { input, exprs } => {
            let stream = compile_node(circuit, input, sources)?;
            let exprs = exprs.clone();
            Ok(stream.map(move |row| {
                eval_row(&exprs, row)
                    .unwrap_or_else(|e| panic!("runtime project evaluation error: {e}"))
            }))
        }

        PlanNode::Join {
            kind,
            left,
            right,
            left_keys,
            right_keys,
            right_arity,
        } => {
            if left_keys.is_empty() || left_keys.len() != right_keys.len() {
                return Err("Join requires non-empty equal-length left_keys and right_keys".into());
            }
            let left_stream = compile_node(circuit, left, sources)?;
            let right_stream = compile_node(circuit, right, sources)?;

            let lkeys_non_null = left_keys.clone();
            let left_indexed: Stream<RootCircuit, OrdIndexedZSet<Row, Row>> =
                left_stream.flat_map_index(move |row| {
                    let k = eval_row(&lkeys_non_null, row)
                        .unwrap_or_else(|e| panic!("join left key eval error: {e}"));
                    if k.0.iter().any(Value::is_null) {
                        None
                    } else {
                        Some((k, row.clone()))
                    }
                });

            let rkeys = right_keys.clone();
            let right_indexed: Stream<RootCircuit, OrdIndexedZSet<Row, Row>> =
                right_stream.flat_map_index(move |row| {
                    let k = eval_row(&rkeys, row)
                        .unwrap_or_else(|e| panic!("join right key eval error: {e}"));
                    if k.0.iter().any(Value::is_null) {
                        None
                    } else {
                        Some((k, row.clone()))
                    }
                });

            let matched: Stream<RootCircuit, OrdZSet<Row>> =
                left_indexed.join(&right_indexed, |_k, l, r| {
                    let mut out = Vec::with_capacity(l.len() + r.len());
                    out.extend_from_slice(&l.0);
                    out.extend_from_slice(&r.0);
                    Row::new(out)
                });

            match kind {
                JoinKind::Inner => Ok(matched),
                JoinKind::Left => {
                    let r_arity = *right_arity;
                    // 1. Left rows with non-NULL join keys that have NO match in right_indexed.
                    let unmatched_non_null: Stream<RootCircuit, OrdZSet<Row>> = left_indexed
                        .antijoin(&right_indexed)
                        .map(move |(_k, l)| {
                            let mut out = Vec::with_capacity(l.len() + r_arity);
                            out.extend_from_slice(&l.0);
                            out.resize(l.len() + r_arity, Value::Null);
                            Row::new(out)
                        });

                    // 2. Left rows where ANY join key is NULL (never match in SQL LEFT JOIN).
                    let lkeys_null = left_keys.clone();
                    let unmatched_null: Stream<RootCircuit, OrdZSet<Row>> =
                        left_stream.flat_map(move |row| {
                            let k = eval_row(&lkeys_null, row)
                                .unwrap_or_else(|e| panic!("left join null key eval error: {e}"));
                            if k.0.iter().any(Value::is_null) {
                                let mut out = Vec::with_capacity(row.len() + r_arity);
                                out.extend_from_slice(&row.0);
                                out.resize(row.len() + r_arity, Value::Null);
                                Some(Row::new(out))
                            } else {
                                None
                            }
                        });

                    Ok(matched.plus(&unmatched_non_null).plus(&unmatched_null))
                }
            }
        }

        PlanNode::Aggregate {
            input,
            group_by,
            aggs,
            output_exprs,
        } => {
            let stream = compile_node(circuit, input, sources)?;

            let gb_exprs = group_by.clone();
            let agg_arg_exprs: Vec<Option<crate::plan::Expr>> =
                aggs.iter().map(|a| a.arg.clone()).collect();

            // Index input stream by `group_key -> agg_arg_row`.
            let indexed: Stream<RootCircuit, OrdIndexedZSet<Row, Row>> =
                stream.map_index(move |row| {
                    let gk = eval_row(&gb_exprs, row)
                        .unwrap_or_else(|e| panic!("group by eval error: {e}"));
                    let mut args = Vec::with_capacity(agg_arg_exprs.len());
                    for arg_opt in &agg_arg_exprs {
                        match arg_opt {
                            Some(e) => args.push(
                                eval_expr(e, row)
                                    .unwrap_or_else(|err| panic!("agg arg eval error: {err}")),
                            ),
                            None => args.push(Value::Null),
                        }
                    }
                    (gk, Row::new(args))
                });

            let init_state = GroupAggState::empty(aggs);
            let specs_step = aggs.clone();
            let specs_out = aggs.clone();

            let fold = Fold::<Row, GroupAggState, GroupAggSemigroup, _, _>::with_output(
                init_state,
                move |acc: &mut GroupAggState, args: &Row, weight: ZWeight| {
                    acc.step(&specs_step, args, weight);
                },
                move |acc: GroupAggState| acc.finalize(&specs_out),
            );

            let aggregated: Stream<RootCircuit, OrdIndexedZSet<Row, Row>> =
                indexed.aggregate(fold);

            let out_exprs_non_empty = output_exprs.clone();
            let non_empty_rows: Stream<RootCircuit, OrdZSet<Row>> =
                aggregated.map(move |(gk, agg_vals)| {
                    let mut synth = Vec::with_capacity(gk.len() + agg_vals.len());
                    synth.extend_from_slice(&gk.0);
                    synth.extend_from_slice(&agg_vals.0);
                    eval_row(&out_exprs_non_empty, &Row::new(synth))
                        .unwrap_or_else(|e| panic!("aggregate output eval error: {e}"))
                });

            if group_by.is_empty() {
                // Global ungrouped aggregate: emit 1 default row when input is empty.
                let empty_agg_row = GroupAggState::empty(aggs).finalize(aggs);
                let empty_output_row = eval_row(output_exprs, &empty_agg_row)
                    .map_err(|e| format!("failed to compute empty global aggregate row: {e}"))?;

                let unit_batch: OrdIndexedZSet<Row, Row> = OrdIndexedZSet::from_tuples(
                    (),
                    vec![Tup2(Tup2(Row::new(vec![]), Row::new(vec![])), 1)],
                );
                let unit_stream: Stream<RootCircuit, OrdIndexedZSet<Row, Row>> =
                    circuit.add_source(IncrementalConstantGenerator::new(unit_batch));

                let empty_fallback: Stream<RootCircuit, OrdZSet<Row>> = unit_stream
                    .antijoin(&aggregated)
                    .map(move |(_k, _v)| empty_output_row.clone());

                Ok(non_empty_rows.plus(&empty_fallback))
            } else {
                Ok(non_empty_rows)
            }
        }

        PlanNode::Distinct { input } => {
            let stream = compile_node(circuit, input, sources)?;
            Ok(stream.distinct())
        }

        PlanNode::UnionAll { inputs } => {
            if inputs.is_empty() {
                return Err("UnionAll requires at least 1 input branch".into());
            }
            let mut acc = compile_node(circuit, &inputs[0], sources)?;
            for branch in &inputs[1..] {
                let next = compile_node(circuit, branch, sources)?;
                acc = acc.plus(&next);
            }
            Ok(acc)
        }
    }
}

/// Per-aggregate slot stored inside DBSP's [`Fold`] accumulator.
#[derive(
    Clone,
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
pub enum AggSlot {
    Count(i64),
    CountDistinct(Vec<Value>),
    SumInt { sum: i64, seen: bool },
    SumNumeric { sum: PgNumeric, non_null_cnt: i64 },
    SumDistinct(Vec<Value>),
    Min(Option<Value>),
    Max(Option<Value>),
    Avg { sum: PgNumeric, non_null_cnt: i64 },
    AvgDistinct(Vec<Value>),
}

impl Default for AggSlot {
    fn default() -> Self {
        Self::Count(0)
    }
}

/// Multi-aggregate state for a single group inside DBSP's [`Fold`].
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
pub struct GroupAggState(pub Vec<AggSlot>);

#[derive(Clone, Default)]
pub struct GroupAggSemigroup;

impl Semigroup<GroupAggState> for GroupAggSemigroup {
    fn combine(left: &GroupAggState, right: &GroupAggState) -> GroupAggState {
        let mut out = Vec::with_capacity(left.0.len());
        for (l, r) in left.0.iter().zip(right.0.iter()) {
            let merged = match (l, r) {
                (AggSlot::Count(a), AggSlot::Count(b)) => AggSlot::Count(a + b),
                (AggSlot::CountDistinct(a), AggSlot::CountDistinct(b)) => {
                    AggSlot::CountDistinct(merge_sorted_unique(a, b))
                }
                (
                    AggSlot::SumInt {
                        sum: sa,
                        seen: seen_a,
                    },
                    AggSlot::SumInt {
                        sum: sb,
                        seen: seen_b,
                    },
                ) => AggSlot::SumInt {
                    sum: sa + sb,
                    seen: *seen_a || *seen_b,
                },
                (
                    AggSlot::SumNumeric {
                        sum: sa,
                        non_null_cnt: ca,
                    },
                    AggSlot::SumNumeric {
                        sum: sb,
                        non_null_cnt: cb,
                    },
                ) => AggSlot::SumNumeric {
                    sum: sa.checked_add(sb),
                    non_null_cnt: ca + cb,
                },
                (AggSlot::SumDistinct(a), AggSlot::SumDistinct(b)) => {
                    AggSlot::SumDistinct(merge_sorted_unique(a, b))
                }
                (AggSlot::Min(a), AggSlot::Min(b)) => AggSlot::Min(merge_min(a, b)),
                (AggSlot::Max(a), AggSlot::Max(b)) => AggSlot::Max(merge_max(a, b)),
                (
                    AggSlot::Avg {
                        sum: sa,
                        non_null_cnt: ca,
                    },
                    AggSlot::Avg {
                        sum: sb,
                        non_null_cnt: cb,
                    },
                ) => AggSlot::Avg {
                    sum: sa.checked_add(sb),
                    non_null_cnt: ca + cb,
                },
                (AggSlot::AvgDistinct(a), AggSlot::AvgDistinct(b)) => {
                    AggSlot::AvgDistinct(merge_sorted_unique(a, b))
                }
                _ => panic!("mismatched AggSlot variants in GroupAggSemigroup::combine"),
            };
            out.push(merged);
        }
        GroupAggState(out)
    }
}

impl GroupAggState {
    pub fn empty(specs: &[AggSpec]) -> Self {
        let slots = specs
            .iter()
            .map(|spec| match (spec.func, spec.distinct, spec.output_type) {
                (AggFunc::CountStar, _, _) => AggSlot::Count(0),
                (AggFunc::Count, false, _) => AggSlot::Count(0),
                (AggFunc::Count, true, _) => AggSlot::CountDistinct(Vec::new()),
                (AggFunc::Sum, true, _) => AggSlot::SumDistinct(Vec::new()),
                (AggFunc::Sum, false, PgType::Int8) => AggSlot::SumInt {
                    sum: 0,
                    seen: false,
                },
                (AggFunc::Sum, false, PgType::Numeric) => AggSlot::SumNumeric {
                    sum: PgNumeric::zero(),
                    non_null_cnt: 0,
                },
                (AggFunc::Min, _, _) => AggSlot::Min(None),
                (AggFunc::Max, _, _) => AggSlot::Max(None),
                (AggFunc::Avg, false, _) => AggSlot::Avg {
                    sum: PgNumeric::zero(),
                    non_null_cnt: 0,
                },
                (AggFunc::Avg, true, _) => AggSlot::AvgDistinct(Vec::new()),
                other => panic!("unsupported AggSpec combination: {other:?}"),
            })
            .collect();
        Self(slots)
    }

    pub fn step(&mut self, specs: &[AggSpec], args: &Row, weight: ZWeight) {
        if weight <= 0 {
            return;
        }
        for ((slot, spec), val) in self.0.iter_mut().zip(specs.iter()).zip(args.0.iter()) {
            match (slot, spec.func) {
                (AggSlot::Count(c), AggFunc::CountStar) => {
                    *c += weight;
                }
                (AggSlot::Count(c), AggFunc::Count) => {
                    if !val.is_null() {
                        *c += weight;
                    }
                }
                (AggSlot::CountDistinct(set), AggFunc::Count)
                | (AggSlot::SumDistinct(set), AggFunc::Sum)
                | (AggSlot::AvgDistinct(set), AggFunc::Avg) => {
                    if !val.is_null() {
                        insert_sorted_unique(set, val.clone());
                    }
                }
                (AggSlot::SumInt { sum, seen }, AggFunc::Sum) => {
                    if !val.is_null() {
                        let v = value_to_i64(val);
                        *sum += v * weight;
                        *seen = true;
                    }
                }
                (AggSlot::SumNumeric { sum, non_null_cnt }, AggFunc::Sum)
                | (AggSlot::Avg { sum, non_null_cnt }, AggFunc::Avg) => {
                    if !val.is_null() {
                        let n = value_to_numeric(val);
                        *sum = sum.checked_add(&n.mul_i64(weight));
                        *non_null_cnt += weight;
                    }
                }
                (AggSlot::Min(cur), AggFunc::Min) => {
                    if !val.is_null() {
                        *cur = merge_min(cur, &Some(val.clone()));
                    }
                }
                (AggSlot::Max(cur), AggFunc::Max) => {
                    if !val.is_null() {
                        *cur = merge_max(cur, &Some(val.clone()));
                    }
                }
                _ => panic!("mismatched AggSlot / AggFunc in GroupAggState::step"),
            }
        }
    }

    pub fn finalize(self, specs: &[AggSpec]) -> Row {
        let mut out = Vec::with_capacity(self.0.len());
        for (slot, spec) in self.0.into_iter().zip(specs.iter()) {
            let val = match slot {
                AggSlot::Count(c) => Value::Int64(c),
                AggSlot::CountDistinct(set) => Value::Int64(set.len() as i64),
                AggSlot::SumInt { sum, seen } => {
                    if seen {
                        Value::Int64(sum)
                    } else {
                        Value::Null
                    }
                }
                AggSlot::SumNumeric { sum, non_null_cnt } => {
                    if non_null_cnt == 0 {
                        Value::Null
                    } else {
                        Value::Numeric(sum)
                    }
                }
                AggSlot::SumDistinct(set) => {
                    if set.is_empty() {
                        Value::Null
                    } else if spec.output_type == PgType::Int8 {
                        let sum: i64 = set.iter().map(value_to_i64).sum();
                        Value::Int64(sum)
                    } else {
                        let mut sum = PgNumeric::zero();
                        for v in &set {
                            sum = sum.checked_add(&value_to_numeric(v));
                        }
                        Value::Numeric(sum)
                    }
                }
                AggSlot::Min(v) | AggSlot::Max(v) => v.unwrap_or(Value::Null),
                AggSlot::Avg { sum, non_null_cnt } => {
                    if non_null_cnt == 0 {
                        Value::Null
                    } else {
                        let q = sum
                            .pg_div(&PgNumeric::from_i64(non_null_cnt), 0)
                            .expect("non_null_cnt > 0");
                        Value::Numeric(q)
                    }
                }
                AggSlot::AvgDistinct(set) => {
                    if set.is_empty() {
                        Value::Null
                    } else {
                        let mut sum = PgNumeric::zero();
                        for v in &set {
                            sum = sum.checked_add(&value_to_numeric(v));
                        }
                        let q = sum
                            .pg_div(&PgNumeric::from_i64(set.len() as i64), 0)
                            .expect("set is non-empty");
                        Value::Numeric(q)
                    }
                }
            };
            out.push(val);
        }
        Row::new(out)
    }
}

fn value_to_i64(v: &Value) -> i64 {
    match v {
        Value::Int16(x) => i64::from(*x),
        Value::Int32(x) => i64::from(*x),
        Value::Int64(x) => *x,
        other => panic!("expected integer value for int aggregate, got {other:?}"),
    }
}

fn value_to_numeric(v: &Value) -> PgNumeric {
    match v {
        Value::Int16(x) => PgNumeric::from_i64(i64::from(*x)),
        Value::Int32(x) => PgNumeric::from_i64(i64::from(*x)),
        Value::Int64(x) => PgNumeric::from_i64(*x),
        Value::Numeric(n) => n.clone(),
        other => panic!("expected numeric/int value for numeric aggregate, got {other:?}"),
    }
}

fn insert_sorted_unique(vec: &mut Vec<Value>, val: Value) {
    if let Err(pos) = vec.binary_search(&val) {
        vec.insert(pos, val);
    }
}

fn merge_sorted_unique(a: &[Value], b: &[Value]) -> Vec<Value> {
    let mut out = a.to_vec();
    for v in b {
        insert_sorted_unique(&mut out, v.clone());
    }
    out
}

fn merge_min(a: &Option<Value>, b: &Option<Value>) -> Option<Value> {
    match (a, b) {
        (None, x) | (x, None) => x.clone(),
        (Some(va), Some(vb)) => {
            if cmp_non_null(va, vb).unwrap() == std::cmp::Ordering::Less {
                Some(va.clone())
            } else {
                Some(vb.clone())
            }
        }
    }
}

fn merge_max(a: &Option<Value>, b: &Option<Value>) -> Option<Value> {
    match (a, b) {
        (None, x) | (x, None) => x.clone(),
        (Some(va), Some(vb)) => {
            if cmp_non_null(va, vb).unwrap() == std::cmp::Ordering::Greater {
                Some(va.clone())
            } else {
                Some(vb.clone())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use dbsp::Runtime;
    use dbsp::circuit::CircuitConfig;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};

    use super::*;
    use crate::plan::{BinaryOp, ColumnSpec, Expr, SourceTableSpec};

    fn apply_deltas(view: &mut BTreeMap<Row, i64>, deltas: Vec<(Row, i64)>) {
        for (row, w) in deltas {
            let e = view.entry(row.clone()).or_insert(0);
            *e += w;
            if *e == 0 {
                view.remove(&row);
            }
            assert!(
                *view.get(&row).unwrap_or(&0) >= 0,
                "negative multiplicity for {row:?}"
            );
        }
    }

    #[test]
    fn dynamic_left_join_with_null_keys_and_retractions() {
        // SELECT l.id, l.k, r.val FROM left_t l LEFT JOIN right_t r ON l.k = r.k
        let plan = LogicalPlan {
            sources: vec![
                SourceTableSpec {
                    source_id: 0,
                    relid: 1,
                    schema: "public".into(),
                    table: "left_t".into(),
                    columns: vec![
                        ColumnSpec {
                            name: "id".into(),
                            pg_type: PgType::Int8,
                        },
                        ColumnSpec {
                            name: "k".into(),
                            pg_type: PgType::Int8,
                        },
                    ],
                    pk_col_indices: Some(vec![0]),
                },
                SourceTableSpec {
                    source_id: 1,
                    relid: 2,
                    schema: "public".into(),
                    table: "right_t".into(),
                    columns: vec![
                        ColumnSpec {
                            name: "id".into(),
                            pg_type: PgType::Int8,
                        },
                        ColumnSpec {
                            name: "k".into(),
                            pg_type: PgType::Int8,
                        },
                        ColumnSpec {
                            name: "val".into(),
                            pg_type: PgType::Text,
                        },
                    ],
                    pk_col_indices: Some(vec![0]),
                },
            ],
            output_columns: vec![
                ColumnSpec {
                    name: "id".into(),
                    pg_type: PgType::Int8,
                },
                ColumnSpec {
                    name: "k".into(),
                    pg_type: PgType::Int8,
                },
                ColumnSpec {
                    name: "val".into(),
                    pg_type: PgType::Text,
                },
            ],
            root: PlanNode::Project {
                input: Box::new(PlanNode::Join {
                    kind: JoinKind::Left,
                    left: Box::new(PlanNode::Scan { source_id: 0 }),
                    right: Box::new(PlanNode::Scan { source_id: 1 }),
                    left_keys: vec![Expr::Column(1)],
                    right_keys: vec![Expr::Column(1)],
                    right_arity: 3,
                }),
                exprs: vec![Expr::Column(0), Expr::Column(1), Expr::Column(4)],
            },
        };

        let plan_clone = plan.clone();
        let (mut dbsp, mut handles) =
            Runtime::init_circuit(CircuitConfig::with_workers(1), move |circuit| {
                Ok(build_dynamic_circuit(circuit, &plan_clone).unwrap())
            })
            .unwrap();

        let mut rng = StdRng::seed_from_u64(0x5EED_1EF7);
        let mut left_tbl: BTreeMap<i64, Row> = BTreeMap::new();
        let mut right_tbl: BTreeMap<i64, Row> = BTreeMap::new();
        let mut mv: BTreeMap<Row, i64> = BTreeMap::new();

        for step in 0..250 {
            let mut batch = Vec::new();
            for _ in 0..rng.gen_range(1..=5) {
                match rng.gen_range(0..6) {
                    0..=1 => {
                        let id = rng.gen_range(1..=10);
                        let k = if rng.gen_bool(0.25) {
                            Value::Null
                        } else {
                            Value::Int64(rng.gen_range(1..=5))
                        };
                        let row = Row::new(vec![Value::Int64(id), k]);
                        left_tbl.insert(id, row.clone());
                        batch.push((
                            0,
                            SourceMutation::MapInsert {
                                pk: Row::new(vec![Value::Int64(id)]),
                                row,
                            },
                        ));
                    }
                    2 => {
                        let id = rng.gen_range(1..=10);
                        if left_tbl.remove(&id).is_some() {
                            batch.push((
                                0,
                                SourceMutation::MapDelete {
                                    pk: Row::new(vec![Value::Int64(id)]),
                                },
                            ));
                        }
                    }
                    3..=4 => {
                        let id = rng.gen_range(1..=12);
                        let k = if rng.gen_bool(0.25) {
                            Value::Null
                        } else {
                            Value::Int64(rng.gen_range(1..=5))
                        };
                        let val = if rng.gen_bool(0.2) {
                            Value::Null
                        } else {
                            Value::Text(format!("v{}", rng.gen_range(1..=4)))
                        };
                        let row = Row::new(vec![Value::Int64(id), k, val]);
                        right_tbl.insert(id, row.clone());
                        batch.push((
                            1,
                            SourceMutation::MapInsert {
                                pk: Row::new(vec![Value::Int64(id)]),
                                row,
                            },
                        ));
                    }
                    _ => {
                        let id = rng.gen_range(1..=12);
                        if right_tbl.remove(&id).is_some() {
                            batch.push((
                                1,
                                SourceMutation::MapDelete {
                                    pk: Row::new(vec![Value::Int64(id)]),
                                },
                            ));
                        }
                    }
                }
            }

            handles.push_mutations(batch).unwrap();
            dbsp.transaction().unwrap();
            apply_deltas(&mut mv, handles.take_output_deltas());

            // Reference LEFT JOIN
            let mut expected: BTreeMap<Row, i64> = BTreeMap::new();
            for l in left_tbl.values() {
                let mut matched_any = false;
                if !l.get(1).is_null() {
                    for r in right_tbl.values() {
                        if !r.get(1).is_null() && r.get(1) == l.get(1) {
                            matched_any = true;
                            let out = Row::new(vec![
                                l.get(0).clone(),
                                l.get(1).clone(),
                                r.get(2).clone(),
                            ]);
                            *expected.entry(out).or_insert(0) += 1;
                        }
                    }
                }
                if !matched_any {
                    let out = Row::new(vec![l.get(0).clone(), l.get(1).clone(), Value::Null]);
                    *expected.entry(out).or_insert(0) += 1;
                }
            }

            assert_eq!(mv, expected, "LEFT JOIN mismatch at step {step}");
        }

        dbsp.kill().unwrap();
    }

    #[test]
    fn dynamic_global_aggregate_min_max_avg_and_bag_union_all() {
        // Global aggregate: SELECT COUNT(*), MIN(v), MAX(v), AVG(v) FROM bag_t
        let plan = LogicalPlan {
            sources: vec![SourceTableSpec {
                source_id: 0,
                relid: 10,
                schema: "public".into(),
                table: "bag_t".into(),
                columns: vec![ColumnSpec {
                    name: "v".into(),
                    pg_type: PgType::Int4,
                }],
                pk_col_indices: None, // Non-PK bag source!
            }],
            output_columns: vec![
                ColumnSpec {
                    name: "cnt".into(),
                    pg_type: PgType::Int8,
                },
                ColumnSpec {
                    name: "mn".into(),
                    pg_type: PgType::Int4,
                },
                ColumnSpec {
                    name: "mx".into(),
                    pg_type: PgType::Int4,
                },
                ColumnSpec {
                    name: "av".into(),
                    pg_type: PgType::Numeric,
                },
            ],
            root: PlanNode::Aggregate {
                input: Box::new(PlanNode::Scan { source_id: 0 }),
                group_by: vec![],
                aggs: vec![
                    AggSpec {
                        func: AggFunc::CountStar,
                        arg: None,
                        input_type: None,
                        output_type: PgType::Int8,
                        distinct: false,
                    },
                    AggSpec {
                        func: AggFunc::Min,
                        arg: Some(Expr::Column(0)),
                        input_type: Some(PgType::Int4),
                        output_type: PgType::Int4,
                        distinct: false,
                    },
                    AggSpec {
                        func: AggFunc::Max,
                        arg: Some(Expr::Column(0)),
                        input_type: Some(PgType::Int4),
                        output_type: PgType::Int4,
                        distinct: false,
                    },
                    AggSpec {
                        func: AggFunc::Avg,
                        arg: Some(Expr::Column(0)),
                        input_type: Some(PgType::Int4),
                        output_type: PgType::Numeric,
                        distinct: false,
                    },
                ],
                output_exprs: vec![
                    Expr::Column(0),
                    Expr::Column(1),
                    Expr::Column(2),
                    Expr::Column(3),
                ],
            },
        };

        let plan_clone = plan.clone();
        let (mut dbsp, mut handles) =
            Runtime::init_circuit(CircuitConfig::with_workers(1), move |circuit| {
                Ok(build_dynamic_circuit(circuit, &plan_clone).unwrap())
            })
            .unwrap();

        let mut mv: BTreeMap<Row, i64> = BTreeMap::new();

        // Step 0: empty table must emit (0, NULL, NULL, NULL)!
        dbsp.transaction().unwrap();
        apply_deltas(&mut mv, handles.take_output_deltas());
        assert_eq!(
            mv.keys().cloned().collect::<Vec<_>>(),
            vec![Row::new(vec![
                Value::Int64(0),
                Value::Null,
                Value::Null,
                Value::Null,
            ])]
        );

        // Step 1: insert [10, 10, 20] -> count=3, min=10, max=20, avg=40/3=13.3333333333333333
        handles
            .push_mutations(vec![
                (
                    0,
                    SourceMutation::BagDelta {
                        row: Row::new(vec![Value::Int32(10)]),
                        weight: 2,
                    },
                ),
                (
                    0,
                    SourceMutation::BagDelta {
                        row: Row::new(vec![Value::Int32(20)]),
                        weight: 1,
                    },
                ),
            ])
            .unwrap();
        dbsp.transaction().unwrap();
        apply_deltas(&mut mv, handles.take_output_deltas());
        assert_eq!(
            mv.keys().cloned().collect::<Vec<_>>(),
            vec![Row::new(vec![
                Value::Int64(3),
                Value::Int32(10),
                Value::Int32(20),
                Value::Numeric(PgNumeric::parse("13.3333333333333333").unwrap()),
            ])]
        );

        // Step 2: delete both copies of 10 -> count=1, min=20, max=20, avg=20
        handles
            .push_mutations(vec![(
                0,
                SourceMutation::BagDelta {
                    row: Row::new(vec![Value::Int32(10)]),
                    weight: -2,
                },
            )])
            .unwrap();
        dbsp.transaction().unwrap();
        apply_deltas(&mut mv, handles.take_output_deltas());
        assert_eq!(
            mv.keys().cloned().collect::<Vec<_>>(),
            vec![Row::new(vec![
                Value::Int64(1),
                Value::Int32(20),
                Value::Int32(20),
                Value::Numeric(PgNumeric::from_i64(20)),
            ])]
        );

        // Step 3: delete 20 -> returns cleanly to empty-table default (0, NULL, NULL, NULL)!
        handles
            .push_mutations(vec![(
                0,
                SourceMutation::BagDelta {
                    row: Row::new(vec![Value::Int32(20)]),
                    weight: -1,
                },
            )])
            .unwrap();
        dbsp.transaction().unwrap();
        apply_deltas(&mut mv, handles.take_output_deltas());
        assert_eq!(
            mv.keys().cloned().collect::<Vec<_>>(),
            vec![Row::new(vec![
                Value::Int64(0),
                Value::Null,
                Value::Null,
                Value::Null,
            ])]
        );

        dbsp.kill().unwrap();

        // Also smoke-test DISTINCT + UNION ALL + Filter
        let union_plan = LogicalPlan {
            sources: vec![
                SourceTableSpec {
                    source_id: 0,
                    relid: 1,
                    schema: "public".into(),
                    table: "a".into(),
                    columns: vec![ColumnSpec {
                        name: "x".into(),
                        pg_type: PgType::Int4,
                    }],
                    pk_col_indices: None,
                },
                SourceTableSpec {
                    source_id: 1,
                    relid: 2,
                    schema: "public".into(),
                    table: "b".into(),
                    columns: vec![ColumnSpec {
                        name: "x".into(),
                        pg_type: PgType::Int4,
                    }],
                    pk_col_indices: None,
                },
            ],
            output_columns: vec![ColumnSpec {
                name: "x".into(),
                pg_type: PgType::Int4,
            }],
            root: PlanNode::Distinct {
                input: Box::new(PlanNode::UnionAll {
                    inputs: vec![
                        PlanNode::Filter {
                            input: Box::new(PlanNode::Scan { source_id: 0 }),
                            predicate: Expr::Binary {
                                op: BinaryOp::Gt,
                                left: Box::new(Expr::Column(0)),
                                right: Box::new(Expr::Literal(Value::Int32(0))),
                            },
                        },
                        PlanNode::Scan { source_id: 1 },
                    ],
                }),
            },
        };
        let (mut dbsp2, mut h2) =
            Runtime::init_circuit(CircuitConfig::with_workers(1), move |circuit| {
                Ok(build_dynamic_circuit(circuit, &union_plan).unwrap())
            })
            .unwrap();
        h2.push_mutations(vec![
            (
                0,
                SourceMutation::BagDelta {
                    row: Row::new(vec![Value::Int32(5)]),
                    weight: 1,
                },
            ),
            (
                0,
                SourceMutation::BagDelta {
                    row: Row::new(vec![Value::Int32(-1)]),
                    weight: 1,
                },
            ),
            (
                1,
                SourceMutation::BagDelta {
                    row: Row::new(vec![Value::Int32(5)]),
                    weight: 1,
                },
            ),
        ])
        .unwrap();
        dbsp2.transaction().unwrap();
        assert_eq!(
            h2.take_output_deltas(),
            vec![(Row::new(vec![Value::Int32(5)]), 1)]
        );
        dbsp2.kill().unwrap();
    }
}
