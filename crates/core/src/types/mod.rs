//! Core dynamic SQL data model (zero PG, zero DBSP dependencies).

pub(crate) mod datetime;
pub(crate) mod jsonb;
mod lsn;
mod numeric;
mod pg_type;
mod sql_key;
mod value;

pub use jsonb::{ArchivedPgJsonb, PgJsonb};
pub use lsn::{Lsn, LsnWatermark};
pub use numeric::{ArchivedPgNumeric, PgNumeric};
pub use pg_type::{PgType, ValueError};
pub use sql_key::{
    ArchivedJsonbKey, ArchivedNumericKey, ArchivedSqlKey, ArchivedSqlKeyRow, JsonbKey, NumericKey,
    REPR_CONFLICT_PREFIX, SqlKey, SqlKeyRow, cmp_archived_sql_key, cmp_archived_sql_key_row,
    format_repr_conflict, strip_repr_conflict,
};
pub use value::{
    ArchivedRow, ArchivedRowPatch, ArchivedValue, Row, RowPatch, Value, cmp_archived_patch,
    cmp_archived_row, cmp_archived_value,
};
