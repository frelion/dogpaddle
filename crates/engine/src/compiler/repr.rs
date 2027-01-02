//! Representation-preserving semigroup slots and fail-closed conflict tracking.
//!
//! When multiple distinct physical representations of equal SQL values coexist
//! in a representation-sensitive equivalence class (`GROUP BY`, `DISTINCT`,
//! `SUM(DISTINCT)`, `AVG(DISTINCT)`, or an extremum tie in `MIN`/`MAX`),
//! PostgreSQL's own output depends on scan order. These associative,
//! commutative, idempotent states keep the exact original representation when
//! unique and record a deterministic [`REPR_CONFLICT_PREFIX`] diagnostic on
//! [`ConflictTracker`] when two distinct live representations collide.

use std::cmp::Ordering;
use std::sync::{Arc, Mutex};

use dogpaddle_core::eval::cmp_non_null;
use dogpaddle_core::types::{Row, Value, format_repr_conflict};
use rkyv::{Archive, Deserialize, Serialize};
use size_of::SizeOf;

use crate::types::{DbspRow, DbspValue};

/// Shared per-circuit collector capturing the first representation conflict
/// emitted during a DBSP transaction step.
#[derive(Clone, Default)]
pub struct ConflictTracker(Arc<Mutex<Option<String>>>);

impl ConflictTracker {
    pub fn clear(&self) {
        if let Ok(mut slot) = self.0.lock() {
            *slot = None;
        }
    }

    pub fn record(&self, msg: String) {
        if let Ok(mut slot) = self.0.lock()
            && slot.is_none()
        {
            *slot = Some(msg);
        }
    }

    pub fn take(&self) -> Option<String> {
        self.0.lock().ok().and_then(|mut slot| slot.take())
    }
}

pub(super) fn format_val_repr(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_string(),
        Value::Text(s) => format!("{s:?}"),
        other => other.to_pg_text().unwrap_or_else(|| format!("{other:?}")),
    }
}

pub(super) fn format_row_repr(row: &Row) -> String {
    let parts: Vec<String> = row.0.iter().map(format_val_repr).collect();
    format!("({})", parts.join(", "))
}

fn pick_extremes<'a, T: Ord>(items: impl Iterator<Item = &'a T>) -> (&'a T, &'a T) {
    let mut iter = items;
    let first = iter.next().expect("at least one candidate");
    let mut low = first;
    let mut high = first;
    for item in iter {
        if item < low {
            low = item;
        }
        if item > high {
            high = item;
        }
    }
    (low, high)
}

fn merge_repr_pair<T: Ord + Clone>(
    a: (Option<&T>, Option<&T>),
    b: (Option<&T>, Option<&T>),
) -> Option<(T, Option<T>)> {
    let cands: Vec<&T> = [a.0, a.1, b.0, b.1].into_iter().flatten().collect();
    if cands.is_empty() {
        return None;
    }
    let (low, high) = pick_extremes(cands.into_iter());
    Some((low.clone(), (low != high).then(|| high.clone())))
}

macro_rules! define_repr_slot {
    ($name:ident, $item:ty, $fmt:path, $empty:expr) => {
        #[derive(
            Clone, Default, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, SizeOf,
            Archive, Serialize, Deserialize, feldera_macros::IsNone, feldera_macros::OrdRepr,
        )]
        #[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
        pub(super) enum $name {
            #[default]
            Empty,
            Unique($item),
            Conflict { low: $item, high: $item },
        }

        impl $name {
            fn pair(&self) -> (Option<&$item>, Option<&$item>) {
                match self {
                    Self::Empty => (None, None),
                    Self::Unique(v) => (Some(v), None),
                    Self::Conflict { low, high } => (Some(low), Some(high)),
                }
            }

            pub(super) fn merge(&self, other: &Self) -> Self {
                match merge_repr_pair(self.pair(), other.pair()) {
                    None => Self::Empty,
                    Some((v, None)) => Self::Unique(v),
                    Some((low, Some(high))) => Self::Conflict { low, high },
                }
            }

            pub(super) fn merge_in_place(&mut self, other: &Self) {
                if !matches!(other, Self::Empty) {
                    *self = self.merge(other);
                }
            }

            pub(super) fn resolve(&self, tracker: &ConflictTracker, context: &str) -> $item {
                match self {
                    Self::Empty => $empty,
                    Self::Unique(v) => v.clone(),
                    Self::Conflict { low, high } => {
                        tracker.record(format_repr_conflict(context, &$fmt(&low.0), &$fmt(&high.0)));
                        low.clone()
                    }
                }
            }
        }
    };
}

define_repr_slot!(RowReprSlot, DbspRow, format_row_repr, DbspRow::new(Vec::new()));
define_repr_slot!(ValReprSlot, DbspValue, format_val_repr, DbspValue(Value::Null));

/// Extremum state for `MIN` and `MAX` preserving exact scale when unique and
/// flagging a tie conflict only when equal-valued extrema differ in representation.
#[derive(
    Clone, Default, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, SizeOf,
    Archive, Serialize, Deserialize, feldera_macros::IsNone, feldera_macros::OrdRepr,
)]
#[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
pub(super) enum ExtremaState {
    #[default]
    Empty,
    Val { repr: DbspValue, tie_conflict: Option<DbspValue> },
}

impl ExtremaState {
    pub(super) fn single(val: Value) -> Self {
        Self::Val { repr: DbspValue(val), tie_conflict: None }
    }

    pub(super) fn merge(&self, other: &Self, is_max: bool) -> Self {
        match (self, other) {
            (Self::Empty, x) | (x, Self::Empty) => x.clone(),
            (
                Self::Val { repr: va, tie_conflict: ca },
                Self::Val { repr: vb, tie_conflict: cb },
            ) => {
                let ord = cmp_non_null(&va.0, &vb.0).expect("extrema values must be non-null");
                let a_wins = if is_max { ord == Ordering::Greater } else { ord == Ordering::Less };
                if a_wins {
                    return self.clone();
                }
                if ord != Ordering::Equal {
                    return other.clone();
                }
                let (low, tie_conflict) =
                    merge_repr_pair((Some(va), ca.as_ref()), (Some(vb), cb.as_ref()))
                        .expect("non-empty extrema merge");
                Self::Val { repr: low, tie_conflict }
            }
        }
    }

    pub(super) fn resolve(&self, tracker: &ConflictTracker, fn_name: &str) -> Value {
        match self {
            Self::Empty => Value::Null,
            Self::Val { repr, tie_conflict: None } => repr.0.clone(),
            Self::Val { repr, tie_conflict: Some(other) } => {
                tracker.record(format_repr_conflict(
                    fn_name,
                    &format_val_repr(&repr.0),
                    &format_val_repr(&other.0),
                ));
                repr.0.clone()
            }
        }
    }
}
