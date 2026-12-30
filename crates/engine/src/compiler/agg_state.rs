//! Semigroup accumulator state for DBSP `GROUP BY` and global aggregates.

use std::cmp::Ordering;

use dbsp::algebra::Semigroup;
use dbsp::ZWeight;
use dogpaddle_core::eval::cmp_non_null;
use dogpaddle_core::plan::{AggFunc, AggSpec};
use dogpaddle_core::types::{PgNumeric, PgType, Value};
use rkyv::{Archive, Deserialize, Serialize};
use size_of::SizeOf;

use crate::types::{DbspNumeric, DbspRow, DbspValue};

use super::setop::MaxDscales;

/// Per-row input carried into DBSP `Fold`: canonical group-key `dscale`s plus aggregate args.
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
    pub(super) key_dscales: MaxDscales,
    pub(super) filter_mask: Vec<bool>,
    pub(super) args: DbspRow,
}

/// Finalized per-group output: restored max `dscale`s for group-key columns plus aggregate values.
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
    pub(super) key_dscales: MaxDscales,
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
    CountDistinct(Vec<DbspValue>),
    SumInt { sum: i64, seen: bool },
    SumNumeric { sum: DbspNumeric, non_null_cnt: i64 },
    SumDistinct(Vec<DbspValue>),
    Min(Option<DbspValue>),
    Max(Option<DbspValue>),
    Avg { sum: DbspNumeric, non_null_cnt: i64 },
    AvgDistinct(Vec<DbspValue>),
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
    pub(super) key_dscales: MaxDscales,
    pub(super) slots: Vec<AggSlot>,
}

#[derive(Clone, Default)]
pub(super) struct GroupAggSemigroup;

impl Semigroup<GroupAggState> for GroupAggSemigroup {
    fn combine(left: &GroupAggState, right: &GroupAggState) -> GroupAggState {
        let mut key_dscales = left.key_dscales.clone();
        key_dscales.merge_in_place(&right.key_dscales.0);
        let mut slots = Vec::with_capacity(left.slots.len());
        for (l, r) in left.slots.iter().zip(right.slots.iter()) {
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
                (
                    AggSlot::BoolAgg {
                        true_cnt: ta,
                        false_cnt: fa,
                    },
                    AggSlot::BoolAgg {
                        true_cnt: tb,
                        false_cnt: fb,
                    },
                ) => AggSlot::BoolAgg {
                    true_cnt: ta + tb,
                    false_cnt: fa + fb,
                },
                _ => panic!("mismatched AggSlot variants in GroupAggSemigroup::combine"),
            };
            slots.push(merged);
        }
        GroupAggState { key_dscales, slots }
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
                (AggFunc::BoolOr | AggFunc::BoolAnd, _, _) => AggSlot::BoolAgg {
                    true_cnt: 0,
                    false_cnt: 0,
                },
                other => panic!("unsupported AggSpec combination: {other:?}"),
            })
            .collect();
        Self {
            key_dscales: MaxDscales::default(),
            slots,
        }
    }

    pub fn step(&mut self, specs: &[AggSpec], input: &AggInput, weight: ZWeight) {
        if weight <= 0 {
            return;
        }
        self.key_dscales.merge_in_place(&input.key_dscales.0);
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
            match (slot, spec.func) {
                (AggSlot::Count(c), AggFunc::CountStar) => *c += weight,
                (AggSlot::Count(c), AggFunc::Count) if !val.is_null() => *c += weight,
                (AggSlot::Count(_), AggFunc::Count) => {}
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
    }

    pub fn finalize(self, specs: &[AggSpec]) -> AggOutput {
        let mut out = Vec::with_capacity(self.slots.len());
        for (slot, spec) in self.slots.into_iter().zip(specs.iter()) {
            let val = finalize_slot(slot, spec);
            out.push(val);
        }
        AggOutput {
            key_dscales: self.key_dscales,
            vals: DbspRow::new(out),
        }
    }
}

fn finalize_slot(slot: AggSlot, spec: &AggSpec) -> Value {
    match slot {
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
        AggSlot::BoolAgg {
            true_cnt,
            false_cnt,
        } => {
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

fn cmp_distinct_key(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        (Value::Numeric(x), Value::Numeric(y)) => x.cmp_value(y),
        _ => a.cmp(b),
    }
}

fn insert_sorted_unique(vec: &mut Vec<DbspValue>, val: DbspValue) {
    match vec.binary_search_by(|existing| cmp_distinct_key(&existing.0, &val.0)) {
        Ok(pos) => {
            if let (Value::Numeric(cur), Value::Numeric(incoming)) = (&mut vec[pos].0, &val.0)
                && incoming.dscale() > cur.dscale()
            {
                *cur = cur.with_dscale(incoming.dscale());
            }
        }
        Err(pos) => vec.insert(pos, val),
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
            let ord = cmp_non_null(&va.0, &vb.0)
                .unwrap()
                .then_with(|| va.0.cmp(&vb.0));
            if ord == Ordering::Less {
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
            let ord = cmp_non_null(&va.0, &vb.0)
                .unwrap()
                .then_with(|| va.0.cmp(&vb.0));
            if ord == Ordering::Greater {
                Some(va.clone())
            } else {
                Some(vb.clone())
            }
        }
    }
}
