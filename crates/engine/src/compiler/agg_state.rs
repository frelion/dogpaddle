//! Semigroup accumulator state for DBSP `GROUP BY` and global aggregates.

use dbsp::ZWeight;
use dbsp::algebra::Semigroup;
use dogpaddle_core::plan::{AggFunc, AggSpec};
use dogpaddle_core::types::{PgNumeric, PgType, Value};
use rkyv::{Archive, Deserialize, Serialize};
use size_of::SizeOf;

use crate::types::{DbspKey, DbspNumeric, DbspRow, DbspValue};

use super::repr::{ConflictTracker, ExtremaState, RowReprSlot, ValReprSlot};

/// Per-row input carried into DBSP `Fold`: original group-key row representation plus aggregate args.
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
pub(super) struct AggInput {
    pub(super) key_repr: RowReprSlot,
    pub(super) filter_mask: Vec<bool>,
    pub(super) args: DbspRow,
}

/// Finalized per-group output: resolved original group-key row plus aggregate values.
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
pub(super) struct AggOutput {
    pub(super) group_row: DbspRow,
    pub(super) vals: DbspRow,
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
pub(super) enum AggSlot {
    Count(i64),
    CountDistinct(Vec<DbspKey>),
    SumInt { sum: i64, seen: bool },
    SumNumeric { sum: DbspNumeric, non_null_cnt: i64 },
    SumDistinct(Vec<(DbspKey, ValReprSlot)>),
    Min(ExtremaState),
    Max(ExtremaState),
    Avg { sum: DbspNumeric, non_null_cnt: i64 },
    AvgDistinct(Vec<(DbspKey, ValReprSlot)>),
    BoolAgg { true_cnt: i64, false_cnt: i64 },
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
pub(super) struct GroupAggState {
    pub(super) key_repr: RowReprSlot,
    pub(super) slots: Vec<AggSlot>,
}

#[derive(Clone, Default)]
pub(super) struct GroupAggSemigroup;

impl Semigroup<GroupAggState> for GroupAggSemigroup {
    fn combine(left: &GroupAggState, right: &GroupAggState) -> GroupAggState {
        let key_repr = left.key_repr.merge(&right.key_repr);
        let mut slots = Vec::with_capacity(left.slots.len());
        for (l, r) in left.slots.iter().zip(right.slots.iter()) {
            let merged = match (l, r) {
                (AggSlot::Count(a), AggSlot::Count(b)) => AggSlot::Count(a + b),
                (AggSlot::CountDistinct(a), AggSlot::CountDistinct(b)) => {
                    AggSlot::CountDistinct(merge_sorted_keys(a, b))
                }
                (
                    AggSlot::SumInt { sum: sa, seen: seen_a },
                    AggSlot::SumInt { sum: sb, seen: seen_b },
                ) => AggSlot::SumInt {
                    sum: sa + sb,
                    seen: *seen_a || *seen_b,
                },
                (
                    AggSlot::SumNumeric { sum: sa, non_null_cnt: ca },
                    AggSlot::SumNumeric { sum: sb, non_null_cnt: cb },
                ) => AggSlot::SumNumeric {
                    sum: DbspNumeric(sa.0.checked_add(&sb.0)),
                    non_null_cnt: ca + cb,
                },
                (AggSlot::SumDistinct(a), AggSlot::SumDistinct(b)) => {
                    AggSlot::SumDistinct(merge_sorted_distinct_repr(a, b))
                }
                (AggSlot::Min(a), AggSlot::Min(b)) => AggSlot::Min(a.merge(b, false)),
                (AggSlot::Max(a), AggSlot::Max(b)) => AggSlot::Max(a.merge(b, true)),
                (
                    AggSlot::Avg { sum: sa, non_null_cnt: ca },
                    AggSlot::Avg { sum: sb, non_null_cnt: cb },
                ) => AggSlot::Avg {
                    sum: DbspNumeric(sa.0.checked_add(&sb.0)),
                    non_null_cnt: ca + cb,
                },
                (AggSlot::AvgDistinct(a), AggSlot::AvgDistinct(b)) => {
                    AggSlot::AvgDistinct(merge_sorted_distinct_repr(a, b))
                }
                (
                    AggSlot::BoolAgg { true_cnt: ta, false_cnt: fa },
                    AggSlot::BoolAgg { true_cnt: tb, false_cnt: fb },
                ) => AggSlot::BoolAgg {
                    true_cnt: ta + tb,
                    false_cnt: fa + fb,
                },
                _ => panic!("mismatched AggSlot variants in GroupAggSemigroup::combine"),
            };
            slots.push(merged);
        }
        GroupAggState { key_repr, slots }
    }
}

pub(super) fn init_agg_slot(spec: &AggSpec) -> AggSlot {
    match (spec.func, spec.distinct, spec.output_type) {
        (AggFunc::CountStar, _, _) | (AggFunc::Count, false, _) => AggSlot::Count(0),
        (AggFunc::Count, true, _) => AggSlot::CountDistinct(Vec::new()),
        (AggFunc::Sum, true, _) => AggSlot::SumDistinct(Vec::new()),
        (AggFunc::Sum, false, PgType::Int8) => AggSlot::SumInt { sum: 0, seen: false },
        (AggFunc::Sum, false, PgType::Numeric) => AggSlot::SumNumeric {
            sum: DbspNumeric(PgNumeric::zero()),
            non_null_cnt: 0,
        },
        (AggFunc::Min, _, _) => AggSlot::Min(ExtremaState::Empty),
        (AggFunc::Max, _, _) => AggSlot::Max(ExtremaState::Empty),
        (AggFunc::Avg, false, _) => AggSlot::Avg {
            sum: DbspNumeric(PgNumeric::zero()),
            non_null_cnt: 0,
        },
        (AggFunc::Avg, true, _) => AggSlot::AvgDistinct(Vec::new()),
        (AggFunc::BoolOr | AggFunc::BoolAnd, _, _) => AggSlot::BoolAgg {
            true_cnt: 0,
            false_cnt: 0,
        },
        other => panic!("unsupported AggSpec combination: {other:?}"),
    }
}

pub(super) fn step_agg_slot(slot: &mut AggSlot, spec: &AggSpec, val: &Value, weight: ZWeight) {
    match (slot, spec.func) {
        (AggSlot::Count(c), AggFunc::CountStar) => *c += weight,
        (AggSlot::Count(c), AggFunc::Count) if !val.is_null() => *c += weight,
        (AggSlot::Count(_), AggFunc::Count) => {}
        (AggSlot::CountDistinct(set), AggFunc::Count) => {
            if !val.is_null() {
                insert_sorted_key(set, DbspKey(val.to_sql_key()));
            }
        }
        (AggSlot::SumDistinct(set), AggFunc::Sum)
        | (AggSlot::AvgDistinct(set), AggFunc::Avg) => {
            if !val.is_null() {
                insert_sorted_distinct_repr(
                    set,
                    DbspKey(val.to_sql_key()),
                    &ValReprSlot::Unique(DbspValue(val.clone())),
                );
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
                *cur = cur.merge(&ExtremaState::single(val.clone()), false);
            }
        }
        (AggSlot::Max(cur), AggFunc::Max) => {
            if !val.is_null() {
                *cur = cur.merge(&ExtremaState::single(val.clone()), true);
            }
        }
        (AggSlot::BoolAgg { true_cnt, false_cnt }, AggFunc::BoolOr | AggFunc::BoolAnd) => {
            match val {
                Value::Bool(true) => *true_cnt += weight,
                Value::Bool(false) => *false_cnt += weight,
                Value::Null => {}
                other => panic!("expected bool for bool aggregate, got {other:?}"),
            }
        }
        _ => panic!("mismatched AggSlot / AggFunc in GroupAggState::step"),
    }
}

impl GroupAggState {
    pub fn empty(specs: &[AggSpec]) -> Self {
        Self {
            key_repr: RowReprSlot::Empty,
            slots: specs.iter().map(init_agg_slot).collect(),
        }
    }

    pub fn step(&mut self, specs: &[AggSpec], input: &AggInput, weight: ZWeight) {
        if weight <= 0 {
            return;
        }
        self.key_repr.merge_in_place(&input.key_repr);
        for (idx, ((slot, spec), val)) in self
            .slots
            .iter_mut()
            .zip(specs.iter())
            .zip(input.args.0.0.iter())
            .enumerate()
        {
            if input.filter_mask.get(idx) == Some(&false) {
                continue;
            }
            step_agg_slot(slot, spec, val, weight);
        }
    }

    pub fn finalize(self, specs: &[AggSpec], conflict: &ConflictTracker) -> AggOutput {
        let group_row = self.key_repr.resolve(conflict, "GROUP BY");
        let mut out = Vec::with_capacity(self.slots.len());
        for (slot, spec) in self.slots.into_iter().zip(specs.iter()) {
            out.push(finalize_agg_slot(slot, spec, conflict));
        }
        AggOutput {
            group_row,
            vals: DbspRow::new(out),
        }
    }
}

pub(super) fn finalize_agg_slot(
    slot: AggSlot,
    spec: &AggSpec,
    conflict: &ConflictTracker,
) -> Value {
    match slot {
        AggSlot::Count(c) => Value::Int64(c),
        AggSlot::CountDistinct(set) => Value::Int64(set.len() as i64),
        AggSlot::SumInt { sum, seen } => if seen { Value::Int64(sum) } else { Value::Null },
        AggSlot::SumNumeric { sum, non_null_cnt } => {
            if non_null_cnt == 0 { Value::Null } else { Value::Numeric(sum.0) }
        }
        AggSlot::SumDistinct(set) => {
            if set.is_empty() {
                Value::Null
            } else if spec.output_type == PgType::Int8 {
                Value::Int64(
                    set.iter()
                        .map(|(_, repr)| value_to_i64(&repr.resolve(conflict, "SUM(DISTINCT)").0))
                        .sum(),
                )
            } else {
                let mut sum = PgNumeric::zero();
                for (_, repr) in &set {
                    let v = repr.resolve(conflict, "SUM(DISTINCT)");
                    sum = sum.checked_add(&value_to_numeric(&v.0));
                }
                Value::Numeric(sum)
            }
        }
        AggSlot::Min(state) => state.resolve(conflict, "MIN"),
        AggSlot::Max(state) => state.resolve(conflict, "MAX"),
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
                for (_, repr) in &set {
                    let v = repr.resolve(conflict, "AVG(DISTINCT)");
                    sum = sum.checked_add(&value_to_numeric(&v.0));
                }
                Value::Numeric(
                    sum.pg_div(&PgNumeric::from_i64(set.len() as i64), 0)
                        .expect("set is non-empty"),
                )
            }
        }
        AggSlot::BoolAgg { true_cnt, false_cnt } => {
            if true_cnt == 0 && false_cnt == 0 {
                Value::Null
            } else if spec.func == AggFunc::BoolOr {
                Value::Bool(true_cnt > 0)
            } else {
                Value::Bool(false_cnt == 0)
            }
        }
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

fn insert_sorted_key(vec: &mut Vec<DbspKey>, key: DbspKey) {
    if let Err(pos) = vec.binary_search(&key) {
        vec.insert(pos, key);
    }
}

fn merge_sorted_keys(a: &[DbspKey], b: &[DbspKey]) -> Vec<DbspKey> {
    let mut out = a.to_vec();
    for k in b {
        insert_sorted_key(&mut out, k.clone());
    }
    out
}

fn insert_sorted_distinct_repr(
    vec: &mut Vec<(DbspKey, ValReprSlot)>,
    key: DbspKey,
    repr: &ValReprSlot,
) {
    match vec.binary_search_by(|(existing, _)| existing.cmp(&key)) {
        Ok(pos) => vec[pos].1.merge_in_place(repr),
        Err(pos) => vec.insert(pos, (key, repr.clone())),
    }
}

fn merge_sorted_distinct_repr(
    a: &[(DbspKey, ValReprSlot)],
    b: &[(DbspKey, ValReprSlot)],
) -> Vec<(DbspKey, ValReprSlot)> {
    let mut out = a.to_vec();
    for (k, repr) in b {
        insert_sorted_distinct_repr(&mut out, k.clone(), repr);
    }
    out
}
