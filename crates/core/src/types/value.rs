//! Dynamic SQL [`Value`], [`Row`], and [`RowPatch`] types.
//!
//! Semantic contract:
//! - `Value::Null` compares equal to `Value::Null` and sorts before non-null
//!   values in internal storage/keys (`GROUP BY` / `DISTINCT` equivalence).
//! - SQL `JOIN` keys and `WHERE` predicates MUST explicitly check `is_null()`
//!   to enforce SQL three-valued logic.

use std::cmp::Ordering;
use std::fmt::Write;
use std::hash::{Hash, Hasher};

use rkyv::option::ArchivedOption;
use rkyv::{Archive, Deserialize, Serialize};
use size_of::SizeOf;

use super::{PgJsonb, PgNumeric};

/// Dynamic scalar value stored inside a [`Row`].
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
    serde::Serialize,
    serde::Deserialize,
)]
#[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
pub enum Value {
    #[default]
    Null,
    Bool(bool),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    Numeric(PgNumeric),
    Text(String),
    Bytea(Vec<u8>),
    Date(i32),
    Timestamp(i64),
    Timestamptz(i64),
    Uuid([u8; 16]),
    Jsonb(PgJsonb),
}

impl Value {
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int64(v) => Some(*v),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Text(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn as_numeric(&self) -> Option<&PgNumeric> {
        match self {
            Value::Numeric(n) => Some(n),
            _ => None,
        }
    }

    pub fn canonicalize_key(&self) -> Self {
        match self {
            Value::Numeric(n) => Value::Numeric(n.canonical_key()),
            Value::Jsonb(j) => Value::Jsonb(j.canonical_key()),
            other => other.clone(),
        }
    }

    pub fn eq_sql_key(&self, other: &Self) -> bool {
        match (self, other) {
            (Value::Numeric(a), Value::Numeric(b)) => a.cmp_value(b) == Ordering::Equal,
            (Value::Jsonb(a), Value::Jsonb(b)) => a.cmp_pg(b) == Ordering::Equal,
            _ => self == other,
        }
    }

    pub fn hash_sql_key<H: Hasher>(&self, state: &mut H) {
        match self {
            Value::Numeric(n) => {
                self.variant_rank().hash(state);
                n.hash_value(state);
            }
            Value::Jsonb(j) => {
                self.variant_rank().hash(state);
                j.canonical_key().hash(state);
            }
            other => other.hash(state),
        }
    }

    /// Format a non-null value into PostgreSQL's canonical text input syntax
    /// (returning `None` for `Value::Null`).
    pub fn to_pg_text(&self) -> Option<String> {
        match self {
            Value::Null => None,
            Value::Bool(b) => Some(if *b { "true" } else { "false" }.to_string()),
            Value::Int16(x) => Some(x.to_string()),
            Value::Int32(x) => Some(x.to_string()),
            Value::Int64(x) => Some(x.to_string()),
            Value::Numeric(n) => Some(n.to_pg_string()),
            Value::Text(s) => Some(s.clone()),
            Value::Bytea(bytes) => {
                let mut s = String::with_capacity(2 + bytes.len() * 2);
                s.push_str("\\x");
                for b in bytes {
                    let _ = write!(&mut s, "{b:02x}");
                }
                Some(s)
            }
            Value::Date(d) => Some(super::datetime::format_pg_date(*d)),
            Value::Timestamp(us) => Some(super::datetime::format_pg_timestamp(*us)),
            Value::Timestamptz(us) => Some(super::datetime::format_pg_timestamptz(*us)),
            Value::Uuid(bytes) => Some(uuid::Uuid::from_bytes(*bytes).to_string()),
            Value::Jsonb(j) => Some(j.as_str().to_string()),
        }
    }

    const fn variant_rank(&self) -> u8 {
        match self {
            Value::Null => 0,
            Value::Bool(_) => 1,
            Value::Int16(_) => 2,
            Value::Int32(_) => 3,
            Value::Int64(_) => 4,
            Value::Numeric(_) => 5,
            Value::Text(_) => 6,
            Value::Bytea(_) => 7,
            Value::Date(_) => 8,
            Value::Timestamp(_) => 9,
            Value::Timestamptz(_) => 10,
            Value::Uuid(_) => 11,
            Value::Jsonb(_) => 12,
        }
    }
}

fn archived_value_rank(v: &ArchivedValue) -> u8 {
    match v {
        ArchivedValue::Null => 0,
        ArchivedValue::Bool(_) => 1,
        ArchivedValue::Int16(_) => 2,
        ArchivedValue::Int32(_) => 3,
        ArchivedValue::Int64(_) => 4,
        ArchivedValue::Numeric(_) => 5,
        ArchivedValue::Text(_) => 6,
        ArchivedValue::Bytea(_) => 7,
        ArchivedValue::Date(_) => 8,
        ArchivedValue::Timestamp(_) => 9,
        ArchivedValue::Timestamptz(_) => 10,
        ArchivedValue::Uuid(_) => 11,
        ArchivedValue::Jsonb(_) => 12,
    }
}

/// Compare an [`ArchivedValue`] against an unarchived [`Value`] matching `Value::cmp`.
pub fn cmp_archived_value(a: &ArchivedValue, b: &Value) -> Ordering {
    let ra = archived_value_rank(a);
    let rb = b.variant_rank();
    if ra != rb {
        return ra.cmp(&rb);
    }
    match (a, b) {
        (ArchivedValue::Null, Value::Null) => Ordering::Equal,
        (ArchivedValue::Bool(x), Value::Bool(y)) => x.cmp(y),
        (ArchivedValue::Int16(x), Value::Int16(y)) => x.cmp(y),
        (ArchivedValue::Int32(x), Value::Int32(y)) => x.cmp(y),
        (ArchivedValue::Int64(x), Value::Int64(y)) => x.cmp(y),
        (ArchivedValue::Numeric(x), Value::Numeric(y)) => x.cmp_unarchived(y),
        (ArchivedValue::Text(x), Value::Text(y)) => x.as_str().cmp(y.as_str()),
        (ArchivedValue::Bytea(x), Value::Bytea(y)) => x.as_slice().cmp(y.as_slice()),
        (ArchivedValue::Date(x), Value::Date(y)) => x.cmp(y),
        (ArchivedValue::Timestamp(x), Value::Timestamp(y)) => x.cmp(y),
        (ArchivedValue::Timestamptz(x), Value::Timestamptz(y)) => x.cmp(y),
        (ArchivedValue::Uuid(x), Value::Uuid(y)) => x.cmp(y),
        (ArchivedValue::Jsonb(x), Value::Jsonb(y)) => x.cmp_unarchived(y),
        _ => unreachable!("matched variant ranks must match variants"),
    }
}

/// Dynamic tuple of [`Value`]s used as stream keys and payloads.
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
    serde::Serialize,
    serde::Deserialize,
)]
#[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
pub struct Row(pub Vec<Value>);

impl Row {
    pub fn new(values: Vec<Value>) -> Self {
        Self(values)
    }

    pub fn get(&self, idx: usize) -> &Value {
        &self.0[idx]
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn canonicalize_keys(&self) -> Self {
        Self(self.0.iter().map(Value::canonicalize_key).collect())
    }

    pub fn extract_numeric_dscales(&self) -> Vec<i32> {
        let mut out = Vec::new();
        for v in &self.0 {
            if let Value::Numeric(n) = v {
                out.push(n.dscale());
            }
        }
        out
    }

    pub fn restore_numeric_dscales(&self, dscales: &[i32]) -> Self {
        if dscales.is_empty() {
            return self.clone();
        }
        let mut idx = 0usize;
        let out = self
            .0
            .iter()
            .map(|v| match v {
                Value::Numeric(n) => {
                    let d = dscales.get(idx).copied().unwrap_or_else(|| n.dscale());
                    idx += 1;
                    Value::Numeric(n.with_dscale(d))
                }
                other => other.clone(),
            })
            .collect();
        Self(out)
    }
}

/// Compare an [`ArchivedRow`] against an unarchived [`Row`] matching `Row::cmp`.
pub fn cmp_archived_row(a: &ArchivedRow, b: &Row) -> Ordering {
    for (av, bv) in a.0.as_slice().iter().zip(b.0.iter()) {
        let ord = cmp_archived_value(av, bv);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.0.len().cmp(&b.0.len())
}

/// Column-wise patch for PK-backed updates.
///
/// `Some(v)` overwrites the column; `None` preserves the existing stored value
/// when PostgreSQL omits an unchanged TOASTed column (`'u'`).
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
)]
#[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
pub struct RowPatch(pub Vec<Option<Value>>);

impl RowPatch {
    pub fn new(cols: Vec<Option<Value>>) -> Self {
        Self(cols)
    }

    /// Apply this patch in-place onto an existing stored [`Row`].
    pub fn apply_to(&self, target: &mut Row) {
        if target.0.len() != self.0.len() {
            target.0 = self
                .0
                .iter()
                .map(|c| c.clone().unwrap_or(Value::Null))
                .collect();
            return;
        }
        for (slot, patch_col) in target.0.iter_mut().zip(self.0.iter()) {
            if let Some(val) = patch_col {
                *slot = val.clone();
            }
        }
    }

    /// Try to materialize a full [`Row`] (returns `None` if any column is `'u'`).
    pub fn into_full_row(self) -> Option<Row> {
        let mut out = Vec::with_capacity(self.0.len());
        for col in self.0 {
            out.push(col?);
        }
        Some(Row(out))
    }

    pub fn has_unchanged_toast(&self) -> bool {
        self.0.iter().any(Option::is_none)
    }
}

/// Compare an [`ArchivedRowPatch`] against an unarchived [`RowPatch`].
pub fn cmp_archived_patch(a: &ArchivedRowPatch, b: &RowPatch) -> Ordering {
    for (ao, bo) in a.0.as_slice().iter().zip(b.0.iter()) {
        let ord = match (ao, bo) {
            (ArchivedOption::None, None) => Ordering::Equal,
            (ArchivedOption::None, Some(_)) => Ordering::Less,
            (ArchivedOption::Some(_), None) => Ordering::Greater,
            (ArchivedOption::Some(av), Some(bv)) => cmp_archived_value(av, bv),
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.0.len().cmp(&b.0.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_patch_preserves_unchanged_toast() {
        let mut row = Row::new(vec![
            Value::Int64(1),
            Value::Text("huge-toast-payload".to_string()),
            Value::Text("gold".to_string()),
        ]);
        let patch = RowPatch::new(vec![
            Some(Value::Int64(1)),
            None,
            Some(Value::Text("platinum".to_string())),
        ]);
        patch.apply_to(&mut row);
        assert_eq!(
            row,
            Row::new(vec![
                Value::Int64(1),
                Value::Text("huge-toast-payload".to_string()),
                Value::Text("platinum".to_string()),
            ])
        );
    }

    #[test]
    fn archived_row_ordering_matches_unarchived() {
        let mut rows = [
            Row::new(vec![Value::Null, Value::Int64(1)]),
            Row::new(vec![Value::Bool(false), Value::Text("a".to_string())]),
            Row::new(vec![Value::Bool(true), Value::Text("b".to_string())]),
            Row::new(vec![
                Value::Numeric(PgNumeric::parse("-10.5").unwrap()),
                Value::Bytea(vec![1, 2]),
            ]),
            Row::new(vec![
                Value::Numeric(PgNumeric::parse("10.50").unwrap()),
                Value::Bytea(vec![1, 3]),
            ]),
        ];
        rows.sort();
        let bytes: Vec<_> = rows
            .iter()
            .map(|r| rkyv::to_bytes::<_, 256>(r).unwrap())
            .collect();
        for i in 0..rows.len() {
            for j in 0..rows.len() {
                // SAFETY: bytes were just produced by `rkyv::to_bytes` on `Row`.
                let ai = unsafe { rkyv::archived_root::<Row>(&bytes[i]) };
                let aj = unsafe { rkyv::archived_root::<Row>(&bytes[j]) };
                assert_eq!(rows[i].cmp(&rows[j]), ai.cmp(aj));
                assert_eq!(rows[i].cmp(&rows[j]), cmp_archived_row(ai, &rows[j]));
            }
        }
    }
}
