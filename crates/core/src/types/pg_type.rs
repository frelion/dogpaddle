//! Single Source of Truth for supported PostgreSQL types (`PgType`):
//! built-in OID mapping, SQL DDL type name, and text parsing.

use thiserror::Error;

use super::{PgJsonb, PgNumeric, Value};

/// Error returned when parsing or constructing a [`PgNumeric`] or [`Value`].
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ValueError {
    #[error("invalid PostgreSQL NUMERIC literal: {0}")]
    InvalidNumeric(String),
    #[error("non-finite PostgreSQL NUMERIC value ({0}) is not supported")]
    NonFiniteNumeric(String),
    #[error("PostgreSQL NUMERIC exponent out of supported range: {0}")]
    NumericExponentOverflow(String),
    #[error("invalid value for type {ty}: {detail}")]
    InvalidValue { ty: &'static str, detail: String },
}

/// Supported deterministic PostgreSQL column types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum PgType {
    Bool,
    Int2,
    Int4,
    Int8,
    Numeric,
    Text,
    Bytea,
    Date,
    Timestamp,
    Timestamptz,
    Uuid,
    Jsonb,
}

impl PgType {
    /// Map a built-in PostgreSQL `pg_type.oid` to [`PgType`].
    ///
    /// Built-in OIDs are stable across PostgreSQL releases (`pg_type.dat`).
    pub const fn from_pg_oid(oid: u32) -> Option<Self> {
        match oid {
            16 => Some(Self::Bool),          // BOOLOID
            17 => Some(Self::Bytea),         // BYTEAOID
            20 => Some(Self::Int8),          // INT8OID
            21 => Some(Self::Int2),          // INT2OID
            23 => Some(Self::Int4),          // INT4OID
            25 | 1043 => Some(Self::Text),   // TEXTOID, VARCHAROID (BPCHAR 1042 rejected fail-closed)
            1082 => Some(Self::Date),        // DATEOID
            1114 => Some(Self::Timestamp),   // TIMESTAMPOID
            1184 => Some(Self::Timestamptz), // TIMESTAMPTZOID
            1700 => Some(Self::Numeric),     // NUMERICOID
            2950 => Some(Self::Uuid),        // UUIDOID
            3802 => Some(Self::Jsonb),       // JSONBOID
            _ => None,
        }
    }

    /// Canonical SQL DDL type name used when creating target streaming tables
    /// and casting bound parameters.
    pub const fn sql_name(self) -> &'static str {
        match self {
            Self::Bool => "BOOLEAN",
            Self::Int2 => "SMALLINT",
            Self::Int4 => "INTEGER",
            Self::Int8 => "BIGINT",
            Self::Numeric => "NUMERIC",
            Self::Text => "TEXT",
            Self::Bytea => "BYTEA",
            Self::Date => "DATE",
            Self::Timestamp => "TIMESTAMP",
            Self::Timestamptz => "TIMESTAMPTZ",
            Self::Uuid => "UUID",
            Self::Jsonb => "JSONB",
        }
    }

    /// Common lossless numeric supertype when aligning two numeric keys/operands.
    pub const fn common_numeric(a: Self, b: Self) -> Option<Self> {
        use PgType::*;
        match (a, b) {
            (x, y) if matches!(x, Int2 | Int4 | Int8 | Numeric) && x as u8 == y as u8 => Some(x),
            (Int2, Int4) | (Int4, Int2) => Some(Int4),
            (Int2 | Int4, Int8) | (Int8, Int2 | Int4) => Some(Int8),
            (Int2 | Int4 | Int8, Numeric) | (Numeric, Int2 | Int4 | Int8) => Some(Numeric),
            _ => None,
        }
    }

    /// Parse a PostgreSQL text-format value into a typed [`Value`].
    pub fn parse_text(self, text: &str) -> Result<Value, ValueError> {
        match self {
            Self::Bool => match text {
                "t" | "true" | "TRUE" | "1" => Ok(Value::Bool(true)),
                "f" | "false" | "FALSE" | "0" => Ok(Value::Bool(false)),
                _ => Err(ValueError::InvalidValue {
                    ty: "bool",
                    detail: text.to_string(),
                }),
            },
            Self::Int2 => text
                .trim()
                .parse::<i16>()
                .map(Value::Int16)
                .map_err(|e| ValueError::InvalidValue {
                    ty: "int2",
                    detail: format!("{text}: {e}"),
                }),
            Self::Int4 => text
                .trim()
                .parse::<i32>()
                .map(Value::Int32)
                .map_err(|e| ValueError::InvalidValue {
                    ty: "int4",
                    detail: format!("{text}: {e}"),
                }),
            Self::Int8 => text
                .trim()
                .parse::<i64>()
                .map(Value::Int64)
                .map_err(|e| ValueError::InvalidValue {
                    ty: "int8",
                    detail: format!("{text}: {e}"),
                }),
            Self::Numeric => PgNumeric::parse(text).map(Value::Numeric),
            Self::Text => Ok(Value::Text(text.to_string())),
            Self::Bytea => parse_pg_bytea_text(text).map(Value::Bytea),
            Self::Date => super::datetime::parse_pg_date(text).map(Value::Date),
            Self::Timestamp => super::datetime::parse_pg_timestamp(text).map(Value::Timestamp),
            Self::Timestamptz => super::datetime::parse_pg_timestamptz(text).map(Value::Timestamptz),
            Self::Uuid => uuid::Uuid::parse_str(text.trim())
                .map(|u| Value::Uuid(*u.as_bytes()))
                .map_err(|e| ValueError::InvalidValue {
                    ty: "uuid",
                    detail: format!("{text}: {e}"),
                }),
            Self::Jsonb => PgJsonb::parse(text).map(Value::Jsonb),
        }
    }
}

fn parse_pg_bytea_text(text: &str) -> Result<Vec<u8>, ValueError> {
    let Some(hex) = text.strip_prefix("\\x") else {
        return Err(ValueError::InvalidValue {
            ty: "bytea",
            detail: "expected hex-format bytea starting with \\x (session bytea_output must be hex)".to_string(),
        });
    };
    if !hex.len().is_multiple_of(2) {
        return Err(ValueError::InvalidValue {
            ty: "bytea",
            detail: "odd-length hex bytea".to_string(),
        });
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    let bytes = hex.as_bytes();
    for i in (0..bytes.len()).step_by(2) {
        let hi = hex_nibble(bytes[i]).ok_or_else(|| ValueError::InvalidValue {
            ty: "bytea",
            detail: "invalid hex character".to_string(),
        })?;
        let lo = hex_nibble(bytes[i + 1]).ok_or_else(|| ValueError::InvalidValue {
            ty: "bytea",
            detail: "invalid hex character".to_string(),
        })?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bytea_parse_requires_hex_prefix() {
        assert_eq!(
            PgType::Bytea.parse_text("\\x00ff").unwrap(),
            Value::Bytea(vec![0x00, 0xff])
        );
        assert_eq!(PgType::Bytea.parse_text("\\x").unwrap(), Value::Bytea(vec![]));
        for bad in ["\\000\\377", "abc", "\\\\", "00ff", "\\x0", "\\xzz"] {
            assert!(
                matches!(
                    PgType::Bytea.parse_text(bad),
                    Err(ValueError::InvalidValue { ty: "bytea", .. })
                ),
                "expected bytea parse error for {bad:?}"
            );
        }
    }
}
