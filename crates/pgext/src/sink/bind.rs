//! Native PostgreSQL array datum binding and zero-allocation key references.

use std::hash::{Hash, Hasher};

use dogpaddle_core::plan::ColumnSpec;
use dogpaddle_core::types::{PgType, Row, Value};
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

pub(super) fn array_oid_for_type(pg_type: PgType) -> PgOid {
    let oid = match pg_type {
        PgType::Bool => PgBuiltInOids::BOOLARRAYOID,
        PgType::Int2 => PgBuiltInOids::INT2ARRAYOID,
        PgType::Int4 => PgBuiltInOids::INT4ARRAYOID,
        PgType::Int8 => PgBuiltInOids::INT8ARRAYOID,
        PgType::Text
        | PgType::Numeric
        | PgType::Bytea
        | PgType::Date
        | PgType::Timestamp
        | PgType::Timestamptz
        | PgType::Uuid
        | PgType::Jsonb => PgBuiltInOids::TEXTARRAYOID,
    };
    PgOid::BuiltIn(oid)
}

pub(super) fn values_to_array_datum<'a>(
    pg_type: PgType,
    vals: impl Iterator<Item = &'a Value>,
) -> Result<DatumWithOid<'a>, String> {
    match pg_type {
        PgType::Bool => {
            let mut out = Vec::with_capacity(vals.size_hint().0);
            for v in vals {
                match v {
                    Value::Null => out.push(None),
                    Value::Bool(b) => out.push(Some(*b)),
                    other => return Err(format!("expected bool value, got {other:?}")),
                }
            }
            Ok(DatumWithOid::from(out))
        }
        PgType::Int2 => {
            let mut out = Vec::with_capacity(vals.size_hint().0);
            for v in vals {
                match v {
                    Value::Null => out.push(None),
                    Value::Int16(x) => out.push(Some(*x)),
                    other => return Err(format!("expected int2 value, got {other:?}")),
                }
            }
            Ok(DatumWithOid::from(out))
        }
        PgType::Int4 => {
            let mut out = Vec::with_capacity(vals.size_hint().0);
            for v in vals {
                match v {
                    Value::Null => out.push(None),
                    Value::Int32(x) => out.push(Some(*x)),
                    other => return Err(format!("expected int4 value, got {other:?}")),
                }
            }
            Ok(DatumWithOid::from(out))
        }
        PgType::Int8 => {
            let mut out = Vec::with_capacity(vals.size_hint().0);
            for v in vals {
                match v {
                    Value::Null => out.push(None),
                    Value::Int64(x) => out.push(Some(*x)),
                    other => return Err(format!("expected int8 value, got {other:?}")),
                }
            }
            Ok(DatumWithOid::from(out))
        }
        PgType::Text
        | PgType::Numeric
        | PgType::Bytea
        | PgType::Date
        | PgType::Timestamp
        | PgType::Timestamptz
        | PgType::Uuid
        | PgType::Jsonb => {
            let out: Vec<Option<String>> = vals.map(Value::to_pg_text).collect();
            Ok(DatumWithOid::from(out))
        }
    }
}

pub(super) fn build_row_args<'a>(
    cols: &[ColumnSpec],
    col_indices: &[usize],
    rows: &[&'a Row],
) -> Result<Vec<DatumWithOid<'a>>, String> {
    let mut args = Vec::with_capacity(col_indices.len());
    for &col_i in col_indices {
        args.push(values_to_array_datum(
            cols[col_i].pg_type,
            rows.iter().map(|r| r.get(col_i)),
        )?);
    }
    Ok(args)
}

pub(super) enum KeyRef<'a> {
    One(&'a Value),
    Many(Vec<&'a Value>),
}

impl PartialEq for KeyRef<'_> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::One(a), Self::One(b)) => a.eq_sql_key(b),
            (Self::Many(a), Self::Many(b)) => {
                a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| x.eq_sql_key(y))
            }
            _ => false,
        }
    }
}

impl Eq for KeyRef<'_> {}

impl Hash for KeyRef<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::One(v) => {
                0u8.hash(state);
                v.hash_sql_key(state);
            }
            Self::Many(vs) => {
                1u8.hash(state);
                vs.len().hash(state);
                for v in vs {
                    v.hash_sql_key(state);
                }
            }
        }
    }
}

impl<'a> KeyRef<'a> {
    pub(super) fn from_row(row: &'a Row, key_cols: &[usize]) -> Self {
        if key_cols.len() == 1 {
            Self::One(row.get(key_cols[0]))
        } else {
            Self::Many(key_cols.iter().map(|&i| row.get(i)).collect())
        }
    }

    pub(super) fn get(&self, pos: usize) -> &'a Value {
        match self {
            Self::One(v) => v,
            Self::Many(vs) => vs[pos],
        }
    }

    pub(super) fn null_mask(&self) -> Vec<bool> {
        match self {
            Self::One(v) => vec![v.is_null()],
            Self::Many(vs) => vs.iter().map(|v| v.is_null()).collect(),
        }
    }
}

