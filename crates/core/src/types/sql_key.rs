//! One-way SQL comparison key types (`NumericKey`, `JsonbKey`, `SqlKey`, `SqlKeyRow`).
//!
//! These types strip display-scale metadata so SQL-equal values (`1.0` and `1.00`,
//! or `{"a": 1.0}` and `{"a": 1.00}`) map to identical lookup keys for `GROUP BY`,
//! `DISTINCT`, `JOIN`, `PARTITION BY`, and `ORDER BY`. By construction, none of
//! these types offer a conversion back to [`PgNumeric`], [`PgJsonb`], [`Value`],
//! or [`Row`], making it impossible for a canonicalized key to leak into output rows.

use std::cmp::Ordering;

use rkyv::{Archive, Deserialize, Serialize};
use size_of::SizeOf;

use super::jsonb::cmp_jsonb_text_total;
use super::numeric::cmp_canonical;
use super::{PgJsonb, PgNumeric, Row, Value};

/// Error prefix identifying a fail-closed representation conflict inside an operator.
pub const REPR_CONFLICT_PREFIX: &str = "representation conflict:";

/// Format a deterministic representation-conflict diagnostic.
pub fn format_repr_conflict(context: &str, low: &str, high: &str) -> String {
    format!(
        "{REPR_CONFLICT_PREFIX} {context} encountered multiple representations of the same SQL value ({low} vs {high})"
    )
}

/// Extract the conflict diagnostic if `err` represents a fail-closed representation conflict.
pub fn strip_repr_conflict(err: &str) -> Option<&str> {
    let idx = err.find(REPR_CONFLICT_PREFIX)?;
    Some(err[idx..].trim())
}

/// One-way scale-stripped comparison key for [`PgNumeric`].
#[derive(Clone, Default, Debug, Eq, PartialEq, Hash, SizeOf, Archive, Serialize, Deserialize)]
#[archive_attr(derive(Eq, PartialEq))]
pub struct NumericKey {
    sign: i8,
    msb_exp: i32,
    digits: Vec<u8>,
}

impl NumericKey {
    pub(super) fn from_numeric(n: &PgNumeric) -> Self {
        Self {
            sign: n.sign,
            msb_exp: n.msb_exp,
            digits: n.digits.clone(),
        }
    }
}

impl PartialOrd for NumericKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for NumericKey {
    fn cmp(&self, other: &Self) -> Ordering {
        cmp_canonical(
            self.sign,
            self.msb_exp,
            &self.digits,
            other.sign,
            other.msb_exp,
            &other.digits,
        )
    }
}

impl PartialOrd for ArchivedNumericKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ArchivedNumericKey {
    fn cmp(&self, other: &Self) -> Ordering {
        cmp_canonical(
            self.sign,
            self.msb_exp,
            self.digits.as_slice(),
            other.sign,
            other.msb_exp,
            other.digits.as_slice(),
        )
    }
}

impl ArchivedNumericKey {
    /// Compare archived [`NumericKey`] against unarchived [`NumericKey`].
    pub fn cmp_unarchived(&self, other: &NumericKey) -> Ordering {
        cmp_canonical(
            self.sign,
            self.msb_exp,
            self.digits.as_slice(),
            other.sign,
            other.msb_exp,
            &other.digits,
        )
    }
}

/// One-way number-canonicalized comparison key for [`PgJsonb`].
#[derive(Clone, Default, Debug, Eq, PartialEq, Hash, SizeOf, Archive, Serialize, Deserialize)]
#[archive_attr(derive(Eq, PartialEq))]
pub struct JsonbKey(String);

impl JsonbKey {
    pub(super) fn from_jsonb(j: &PgJsonb) -> Self {
        let mut val = j.to_val();
        val.canonicalize_numbers();
        Self(val.to_pg_jsonb().as_str().to_string())
    }
}

impl PartialOrd for JsonbKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for JsonbKey {
    fn cmp(&self, other: &Self) -> Ordering {
        cmp_jsonb_text_total(&self.0, &other.0)
    }
}

impl PartialOrd for ArchivedJsonbKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ArchivedJsonbKey {
    fn cmp(&self, other: &Self) -> Ordering {
        cmp_jsonb_text_total(self.0.as_str(), other.0.as_str())
    }
}

impl ArchivedJsonbKey {
    /// Compare archived [`JsonbKey`] against unarchived [`JsonbKey`].
    pub fn cmp_unarchived(&self, other: &JsonbKey) -> Ordering {
        cmp_jsonb_text_total(self.0.as_str(), other.0.as_str())
    }
}

/// One-way SQL comparison key mirroring [`Value`] without display-scale payloads.
#[derive(
    Clone, Default, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, SizeOf, Archive, Serialize, Deserialize,
)]
#[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
pub enum SqlKey {
    #[default]
    Null,
    Bool(bool),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    Numeric(NumericKey),
    Text(String),
    Bytea(Vec<u8>),
    Date(i32),
    Timestamp(i64),
    Timestamptz(i64),
    Uuid([u8; 16]),
    Jsonb(JsonbKey),
}

impl SqlKey {
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    const fn rank(&self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Bool(_) => 1,
            Self::Int16(_) => 2,
            Self::Int32(_) => 3,
            Self::Int64(_) => 4,
            Self::Numeric(_) => 5,
            Self::Text(_) => 6,
            Self::Bytea(_) => 7,
            Self::Date(_) => 8,
            Self::Timestamp(_) => 9,
            Self::Timestamptz(_) => 10,
            Self::Uuid(_) => 11,
            Self::Jsonb(_) => 12,
        }
    }
}

fn archived_sql_key_rank(k: &ArchivedSqlKey) -> u8 {
    match k {
        ArchivedSqlKey::Null => 0,
        ArchivedSqlKey::Bool(_) => 1,
        ArchivedSqlKey::Int16(_) => 2,
        ArchivedSqlKey::Int32(_) => 3,
        ArchivedSqlKey::Int64(_) => 4,
        ArchivedSqlKey::Numeric(_) => 5,
        ArchivedSqlKey::Text(_) => 6,
        ArchivedSqlKey::Bytea(_) => 7,
        ArchivedSqlKey::Date(_) => 8,
        ArchivedSqlKey::Timestamp(_) => 9,
        ArchivedSqlKey::Timestamptz(_) => 10,
        ArchivedSqlKey::Uuid(_) => 11,
        ArchivedSqlKey::Jsonb(_) => 12,
    }
}

/// Compare an [`ArchivedSqlKey`] against an unarchived [`SqlKey`].
pub fn cmp_archived_sql_key(a: &ArchivedSqlKey, b: &SqlKey) -> Ordering {
    let ra = archived_sql_key_rank(a);
    let rb = b.rank();
    if ra != rb {
        return ra.cmp(&rb);
    }
    match (a, b) {
        (ArchivedSqlKey::Null, SqlKey::Null) => Ordering::Equal,
        (ArchivedSqlKey::Bool(x), SqlKey::Bool(y)) => x.cmp(y),
        (ArchivedSqlKey::Int16(x), SqlKey::Int16(y)) => x.cmp(y),
        (ArchivedSqlKey::Int32(x), SqlKey::Int32(y)) => x.cmp(y),
        (ArchivedSqlKey::Int64(x), SqlKey::Int64(y)) => x.cmp(y),
        (ArchivedSqlKey::Numeric(x), SqlKey::Numeric(y)) => x.cmp_unarchived(y),
        (ArchivedSqlKey::Text(x), SqlKey::Text(y)) => x.as_str().cmp(y.as_str()),
        (ArchivedSqlKey::Bytea(x), SqlKey::Bytea(y)) => x.as_slice().cmp(y.as_slice()),
        (ArchivedSqlKey::Date(x), SqlKey::Date(y)) => x.cmp(y),
        (ArchivedSqlKey::Timestamp(x), SqlKey::Timestamp(y)) => x.cmp(y),
        (ArchivedSqlKey::Timestamptz(x), SqlKey::Timestamptz(y)) => x.cmp(y),
        (ArchivedSqlKey::Uuid(x), SqlKey::Uuid(y)) => x.cmp(y),
        (ArchivedSqlKey::Jsonb(x), SqlKey::Jsonb(y)) => x.cmp_unarchived(y),
        _ => unreachable!("matched ranks must match variants"),
    }
}

/// One-way tuple of [`SqlKey`]s used strictly as DBSP index/partition keys.
#[derive(
    Clone, Default, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, SizeOf, Archive, Serialize, Deserialize,
)]
#[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
pub struct SqlKeyRow(pub Vec<SqlKey>);

/// Compare an [`ArchivedSqlKeyRow`] against an unarchived [`SqlKeyRow`].
pub fn cmp_archived_sql_key_row(a: &ArchivedSqlKeyRow, b: &SqlKeyRow) -> Ordering {
    for (ak, bk) in a.0.as_slice().iter().zip(b.0.iter()) {
        let ord = cmp_archived_sql_key(ak, bk);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.0.len().cmp(&b.0.len())
}

impl PgNumeric {
    /// Convert to a one-way scale-stripped [`NumericKey`] (no reverse conversion exists).
    pub fn to_sql_key(&self) -> NumericKey {
        NumericKey::from_numeric(self)
    }
}

impl PgJsonb {
    /// Convert to a one-way number-canonicalized [`JsonbKey`] (no reverse conversion exists).
    pub fn to_sql_key(&self) -> JsonbKey {
        JsonbKey::from_jsonb(self)
    }
}

impl Value {
    /// Convert to a one-way [`SqlKey`] (no reverse conversion exists).
    pub fn to_sql_key(&self) -> SqlKey {
        match self {
            Value::Null => SqlKey::Null,
            Value::Bool(v) => SqlKey::Bool(*v),
            Value::Int16(v) => SqlKey::Int16(*v),
            Value::Int32(v) => SqlKey::Int32(*v),
            Value::Int64(v) => SqlKey::Int64(*v),
            Value::Numeric(n) => SqlKey::Numeric(n.to_sql_key()),
            Value::Text(s) => SqlKey::Text(s.clone()),
            Value::Bytea(b) => SqlKey::Bytea(b.clone()),
            Value::Date(d) => SqlKey::Date(*d),
            Value::Timestamp(t) => SqlKey::Timestamp(*t),
            Value::Timestamptz(t) => SqlKey::Timestamptz(*t),
            Value::Uuid(u) => SqlKey::Uuid(*u),
            Value::Jsonb(j) => SqlKey::Jsonb(j.to_sql_key()),
        }
    }
}

impl Row {
    /// Convert to a one-way [`SqlKeyRow`] (no reverse conversion exists).
    pub fn to_sql_key_row(&self) -> SqlKeyRow {
        SqlKeyRow(self.0.iter().map(Value::to_sql_key).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archived_sql_key_ordering_matches_unarchived() {
        let mut keys = vec![
            Value::Null.to_sql_key(),
            Value::Numeric(PgNumeric::parse("-10.50").unwrap()).to_sql_key(),
            Value::Numeric(PgNumeric::parse("-2.0").unwrap()).to_sql_key(),
            Value::Numeric(PgNumeric::parse("0.00").unwrap()).to_sql_key(),
            Value::Numeric(PgNumeric::parse("1.0").unwrap()).to_sql_key(),
            Value::Numeric(PgNumeric::parse("1.000").unwrap()).to_sql_key(),
            Value::Jsonb(PgJsonb::parse(r#"{"a": 1.0}"#).unwrap()).to_sql_key(),
            Value::Jsonb(PgJsonb::parse(r#"{"a": 1.00}"#).unwrap()).to_sql_key(),
            Value::Jsonb(PgJsonb::parse(r#"{"aa": 1}"#).unwrap()).to_sql_key(),
        ];
        assert_eq!(keys[4], keys[5]);
        assert_eq!(keys[6], keys[7]);
        keys.sort();
        let bytes: Vec<_> = keys.iter().map(|k| rkyv::to_bytes::<_, 256>(k).unwrap()).collect();
        for i in 0..keys.len() {
            for j in 0..keys.len() {
                // SAFETY: bytes were just produced by `rkyv::to_bytes` on `SqlKey`.
                let ai = unsafe { rkyv::archived_root::<SqlKey>(&bytes[i]) };
                let aj = unsafe { rkyv::archived_root::<SqlKey>(&bytes[j]) };
                assert_eq!(keys[i].cmp(&keys[j]), ai.cmp(aj));
                assert_eq!(keys[i].cmp(&keys[j]), cmp_archived_sql_key(ai, &keys[j]));
            }
        }
    }
}
