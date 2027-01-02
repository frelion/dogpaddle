//! Zero-copy `#[repr(transparent)]` bridge types attaching `dbsp::DBData`
//! (`IsNone`, `OrdRepr`, `SupportsRoaring`) to `dogpaddle-core` types without
//! duplicating type definitions or pulling `dbsp` into `dogpaddle-core`.

use std::cmp::Ordering;

use dbsp::dynamic::OrdRepr;
use dogpaddle_core::types::{
    PgNumeric, Row, RowPatch, SqlKey, SqlKeyRow, Value, cmp_archived_patch, cmp_archived_row,
    cmp_archived_sql_key, cmp_archived_sql_key_row, cmp_archived_value,
};
use rkyv::{Archive, Deserialize, Serialize};
use size_of::SizeOf;

/// DBSP-compatible wrapper around [`PgNumeric`].
#[repr(transparent)]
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
)]
#[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
pub struct DbspNumeric(pub PgNumeric);

impl OrdRepr<DbspNumeric> for ArchivedDbspNumeric {
    fn ord_cmp(&self, other: &DbspNumeric) -> Ordering {
        self.0.cmp_unarchived(&other.0)
    }
}

/// DBSP-compatible wrapper around [`Value`].
#[repr(transparent)]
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
)]
#[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
pub struct DbspValue(pub Value);

impl OrdRepr<DbspValue> for ArchivedDbspValue {
    fn ord_cmp(&self, other: &DbspValue) -> Ordering {
        cmp_archived_value(&self.0, &other.0)
    }
}

/// DBSP-compatible wrapper around [`Row`].
#[repr(transparent)]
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
)]
#[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
pub struct DbspRow(pub Row);

impl DbspRow {
    pub fn new(values: Vec<Value>) -> Self {
        Self(Row::new(values))
    }

    pub fn into_inner(self) -> Row {
        self.0
    }
}

impl OrdRepr<DbspRow> for ArchivedDbspRow {
    fn ord_cmp(&self, other: &DbspRow) -> Ordering {
        cmp_archived_row(&self.0, &other.0)
    }
}

/// DBSP-compatible wrapper around [`RowPatch`].
#[repr(transparent)]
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
)]
#[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
pub struct DbspPatch(pub RowPatch);

impl OrdRepr<DbspPatch> for ArchivedDbspPatch {
    fn ord_cmp(&self, other: &DbspPatch) -> Ordering {
        cmp_archived_patch(&self.0, &other.0)
    }
}

/// DBSP-compatible wrapper around one-way [`SqlKey`].
#[repr(transparent)]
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
)]
#[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
pub struct DbspKey(pub SqlKey);

impl OrdRepr<DbspKey> for ArchivedDbspKey {
    fn ord_cmp(&self, other: &DbspKey) -> Ordering {
        cmp_archived_sql_key(&self.0, &other.0)
    }
}

/// DBSP-compatible wrapper around one-way [`SqlKeyRow`].
#[repr(transparent)]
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
)]
#[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
pub struct DbspKeyRow(pub SqlKeyRow);

impl OrdRepr<DbspKeyRow> for ArchivedDbspKeyRow {
    fn ord_cmp(&self, other: &DbspKeyRow) -> Ordering {
        cmp_archived_sql_key_row(&self.0, &other.0)
    }
}
