//! Relational operator tree and source table mutation IR.

use crate::types::{PgType, Row, RowPatch};

use super::{AggSpec, Expr};

/// Complete executable plan for a DogPaddle streaming table.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LogicalPlan {
    /// Physical PostgreSQL source tables referenced by this streaming table.
    /// Indexed by `source_id = 0..sources.len()`.
    pub sources: Vec<SourceTableSpec>,
    /// Output columns (name and PG type) matching the target table schema.
    pub output_columns: Vec<ColumnSpec>,
    /// Root relational operator tree.
    pub root: PlanNode,
}

/// Column name + supported PostgreSQL type.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ColumnSpec {
    pub name: String,
    pub pg_type: PgType,
}

/// Physical source table metadata used for snapshot scanning and `pgoutput` decoding.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SourceTableSpec {
    pub source_id: usize,
    pub relid: u32,
    pub schema: String,
    pub table: String,
    /// Columns projected out of this source table (in the exact order emitted by `Scan`).
    pub columns: Vec<ColumnSpec>,
    /// Primary key column indices into `columns`:
    /// - `Some(indices)`: PK-backed table (`add_input_map`, supports TOAST `'u'` patching).
    /// - `None`: non-PK bag table (`add_input_zset`, requires `REPLICA IDENTITY FULL`).
    pub pk_col_indices: Option<Vec<usize>>,
}

/// Supported join flavors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum JoinKind {
    Inner,
    Left,
}

/// Relational operator tree compiled dynamically into a DBSP circuit.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum PlanNode {
    Scan {
        source_id: usize,
    },
    Filter {
        input: Box<PlanNode>,
        predicate: Expr,
    },
    Project {
        input: Box<PlanNode>,
        exprs: Vec<Expr>,
    },
    Join {
        kind: JoinKind,
        left: Box<PlanNode>,
        right: Box<PlanNode>,
        left_keys: Vec<Expr>,
        right_keys: Vec<Expr>,
        right_arity: usize,
    },
    Aggregate {
        input: Box<PlanNode>,
        group_by: Vec<Expr>,
        aggs: Vec<AggSpec>,
        output_exprs: Vec<Expr>,
    },
    Distinct {
        input: Box<PlanNode>,
    },
    UnionAll {
        inputs: Vec<PlanNode>,
    },
}

/// Mutation for either a PK-backed source table or a non-PK bag source table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceMutation {
    MapInsert { pk: Row, row: Row },
    MapUpdate { pk: Row, patch: RowPatch },
    MapReplaceKey { old_pk: Row, new_pk: Row, row: Row },
    MapDelete { pk: Row },
    BagDelta { row: Row, weight: i64 },
}
