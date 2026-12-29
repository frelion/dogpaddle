//! `GROUP BY` and global ungrouped `Aggregate` DBSP operator compilation.

use dbsp::algebra::Semigroup;
use dbsp::operator::{Fold, IncrementalConstantGenerator};
use dbsp::utils::Tup2;
use dbsp::{Circuit, OrdIndexedZSet, OrdZSet, RootCircuit, Stream, ZWeight};
use dogpaddle_core::eval::{cmp_non_null, eval_expr, eval_predicate, eval_row};
use dogpaddle_core::plan::{AggFunc, AggSpec, Expr};
use dogpaddle_core::types::{PgNumeric, PgType, Row, Value};
use rkyv::{Archive, Deserialize, Serialize};
use size_of::SizeOf;

use crate::types::{DbspNumeric, DbspRow, DbspValue};

pub(super) fn build_aggregate(
    circuit: &mut RootCircuit,
    stream: Stream<RootCircuit, OrdZSet<DbspRow>>,
    group_by: &[Expr],
    aggs: &[AggSpec],
    output_exprs: &[Expr],
    having: Option<&Expr>,
) -> Result<Stream<RootCircuit, OrdZSet<DbspRow>>, String> {
    let gb_exprs = group_by.to_vec();
    let agg_arg_exprs: Vec<Option<Expr>> = aggs.iter().map(|a| a.arg.clone()).collect();

    let indexed: Stream<RootCircuit, OrdIndexedZSet<DbspRow, DbspRow>> =
        stream.map_index(move |row| {
            let gk = eval_row(&gb_exprs, &row.0)
                .unwrap_or_else(|e| panic!("group by eval error: {e}"));
            let mut args = Vec::with_capacity(agg_arg_exprs.len());
            for arg_opt in &agg_arg_exprs {
                match arg_opt {
                    Some(e) => args.push(
                        eval_expr(e, &row.0)
                            .unwrap_or_else(|err| panic!("agg arg eval error: {err}")),
                    ),
                    None => args.push(Value::Null),
                }
            }
            (DbspRow(gk), DbspRow::new(args))
        });

    let init_state = GroupAggState::empty(aggs);
    let specs_step = aggs.to_vec();
    let specs_out = aggs.to_vec();

    let fold = Fold::<DbspRow, GroupAggState, GroupAggSemigroup, _, _>::with_output(
        init_state,
        move |acc: &mut GroupAggState, args: &DbspRow, weight: ZWeight| {
            acc.step(&specs_step, &args.0, weight);
        },
        move |acc: GroupAggState| DbspRow(acc.finalize(&specs_out)),
    );

    let aggregated: Stream<RootCircuit, OrdIndexedZSet<DbspRow, DbspRow>> =
        indexed.aggregate(fold);

    let out_exprs_non_empty = output_exprs.to_vec();
    let having_pred = having.cloned();
    let non_empty_rows: Stream<RootCircuit, OrdZSet<DbspRow>> =
        aggregated.flat_map(move |(gk, agg_vals)| {
            let mut synth = Vec::with_capacity(gk.0.len() + agg_vals.0.len());
            synth.extend_from_slice(&gk.0.0);
            synth.extend_from_slice(&agg_vals.0.0);
            let synth_row = Row::new(synth);
            if let Some(ref h) = having_pred
                && !eval_predicate(h, &synth_row)
                    .unwrap_or_else(|e| panic!("HAVING eval error: {e}"))
            {
                return None;
            }
            Some(DbspRow(
                eval_row(&out_exprs_non_empty, &synth_row)
                    .unwrap_or_else(|e| panic!("aggregate output eval error: {e}")),
            ))
        });

    if group_by.is_empty() {
        let empty_agg_row = GroupAggState::empty(aggs).finalize(aggs);
        let emit_empty = match having {
            Some(h) => eval_predicate(h, &empty_agg_row)
                .map_err(|e| format!("failed to evaluate empty global HAVING: {e}"))?,
            None => true,
        };
        if !emit_empty {
            return Ok(non_empty_rows);
        }
        let empty_output_row = DbspRow(
            eval_row(output_exprs, &empty_agg_row)
                .map_err(|e| format!("failed to compute empty global aggregate row: {e}"))?,
        );

        let unit_batch: OrdIndexedZSet<DbspRow, DbspRow> = OrdIndexedZSet::from_tuples(
            (),
            vec![Tup2(Tup2(DbspRow::new(vec![]), DbspRow::new(vec![])), 1)],
        );
        let unit_stream: Stream<RootCircuit, OrdIndexedZSet<DbspRow, DbspRow>> =
            circuit.add_source(IncrementalConstantGenerator::new(unit_batch));

        let empty_fallback: Stream<RootCircuit, OrdZSet<DbspRow>> = unit_stream
            .antijoin(&aggregated)
            .map(move |(_k, _v)| empty_output_row.clone());

        Ok(non_empty_rows.plus(&empty_fallback))
    } else {
        Ok(non_empty_rows)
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
    CountDistinct(Vec<DbspValue>),
    SumInt { sum: i64, seen: bool },
    SumNumeric { sum: DbspNumeric, non_null_cnt: i64 },
    SumDistinct(Vec<DbspValue>),
    Min(Option<DbspValue>),
    Max(Option<DbspValue>),
    Avg { sum: DbspNumeric, non_null_cnt: i64 },
    AvgDistinct(Vec<DbspValue>),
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
                    AggSlot::SumInt { sum: sa, seen: seen_a },
                    AggSlot::SumInt { sum: sb, seen: seen_b },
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
                    sum: DbspNumeric(sa.0.checked_add(&sb.0)),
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
                    sum: DbspNumeric(sa.0.checked_add(&sb.0)),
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
                (AggFunc::CountStar, _, _) | (AggFunc::Count, false, _) => AggSlot::Count(0),
                (AggFunc::Count, true, _) => AggSlot::CountDistinct(Vec::new()),
                (AggFunc::Sum, true, _) => AggSlot::SumDistinct(Vec::new()),
                (AggFunc::Sum, false, PgType::Int8) => AggSlot::SumInt {
                    sum: 0,
                    seen: false,
                },
                (AggFunc::Sum, false, PgType::Numeric) => AggSlot::SumNumeric {
                    sum: DbspNumeric(PgNumeric::zero()),
                    non_null_cnt: 0,
                },
                (AggFunc::Min, _, _) => AggSlot::Min(None),
                (AggFunc::Max, _, _) => AggSlot::Max(None),
                (AggFunc::Avg, false, _) => AggSlot::Avg {
                    sum: DbspNumeric(PgNumeric::zero()),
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
                (AggSlot::Count(c), AggFunc::CountStar) => *c += weight,
                (AggSlot::Count(c), AggFunc::Count) if !val.is_null() => *c += weight,
                (AggSlot::Count(_, ), AggFunc::Count) => {}
                (AggSlot::CountDistinct(set), AggFunc::Count)
                | (AggSlot::SumDistinct(set), AggFunc::Sum)
                | (AggSlot::AvgDistinct(set), AggFunc::Avg) => {
                    if !val.is_null() {
                        insert_sorted_unique(set, DbspValue(val.clone()));
                    }
                }
                (AggSlot::SumInt { sum, seen }, AggFunc::Sum) => {
                    if !val.is_null() {
                        *sum += value_to_i64(val) * weight;
                        *seen = true;
                    }
                }
                (AggSlot::SumNumeric { sum, non_null_cnt }, AggFunc::Sum)
                | (AggSlot::Avg { sum, non_null_cnt }, AggFunc::Avg) => {
                    if !val.is_null() {
                        let n = value_to_numeric(val);
                        sum.0 = sum.0.checked_add(&n.mul_i64(weight));
                        *non_null_cnt += weight;
                    }
                }
                (AggSlot::Min(cur), AggFunc::Min) => {
                    if !val.is_null() {
                        *cur = merge_min(cur, &Some(DbspValue(val.clone())));
                    }
                }
                (AggSlot::Max(cur), AggFunc::Max) => {
                    if !val.is_null() {
                        *cur = merge_max(cur, &Some(DbspValue(val.clone())));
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
                        Value::Numeric(sum.0)
                    }
                }
                AggSlot::SumDistinct(set) => {
                    if set.is_empty() {
                        Value::Null
                    } else if spec.output_type == PgType::Int8 {
                        Value::Int64(set.iter().map(|v| value_to_i64(&v.0)).sum())
                    } else {
                        let mut sum = PgNumeric::zero();
                        for v in &set {
                            sum = sum.checked_add(&value_to_numeric(&v.0));
                        }
                        Value::Numeric(sum)
                    }
                }
                AggSlot::Min(v) | AggSlot::Max(v) => v.map(|dv| dv.0).unwrap_or(Value::Null),
                AggSlot::Avg { sum, non_null_cnt } => {
                    if non_null_cnt == 0 {
                        Value::Null
                    } else {
                        Value::Numeric(
                            sum.0
                                .pg_div(&PgNumeric::from_i64(non_null_cnt), 0)
                                .expect("non_null_cnt > 0"),
                        )
                    }
                }
                AggSlot::AvgDistinct(set) => {
                    if set.is_empty() {
                        Value::Null
                    } else {
                        let mut sum = PgNumeric::zero();
                        for v in &set {
                            sum = sum.checked_add(&value_to_numeric(&v.0));
                        }
                        Value::Numeric(
                            sum.pg_div(&PgNumeric::from_i64(set.len() as i64), 0)
                                .expect("set is non-empty"),
                        )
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

fn insert_sorted_unique(vec: &mut Vec<DbspValue>, val: DbspValue) {
    if let Err(pos) = vec.binary_search(&val) {
        vec.insert(pos, val);
    }
}

fn merge_sorted_unique(a: &[DbspValue], b: &[DbspValue]) -> Vec<DbspValue> {
    let mut out = a.to_vec();
    for v in b {
        insert_sorted_unique(&mut out, v.clone());
    }
    out
}

fn merge_min(a: &Option<DbspValue>, b: &Option<DbspValue>) -> Option<DbspValue> {
    match (a, b) {
        (None, x) | (x, None) => x.clone(),
        (Some(va), Some(vb)) => {
            if cmp_non_null(&va.0, &vb.0).unwrap() == std::cmp::Ordering::Less {
                Some(va.clone())
            } else {
                Some(vb.clone())
            }
        }
    }
}

fn merge_max(a: &Option<DbspValue>, b: &Option<DbspValue>) -> Option<DbspValue> {
    match (a, b) {
        (None, x) | (x, None) => x.clone(),
        (Some(va), Some(vb)) => {
            if cmp_non_null(&va.0, &vb.0).unwrap() == std::cmp::Ordering::Greater {
                Some(va.clone())
            } else {
                Some(vb.clone())
            }
        }
    }
}
