//! Core dynamic SQL data model (zero PG, zero DBSP dependencies).

pub(crate) mod datetime;
mod lsn;
mod numeric;
mod pg_type;
mod value;

pub use lsn::{Lsn, LsnWatermark};
pub use numeric::{ArchivedPgNumeric, PgNumeric};
pub use pg_type::{PgType, ValueError};
pub use value::{
    ArchivedRow, ArchivedRowPatch, ArchivedValue, Row, RowPatch, Value, cmp_archived_patch,
    cmp_archived_row, cmp_archived_value,
};
