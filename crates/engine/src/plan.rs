//! Serialized Logical Plan IR shared between the PostgreSQL `Query` tree
//! translator (`crates/pgext`) and the pure-Rust DBSP circuit builder
//! (`crates/engine`).

use crate::value::{PgType, Row, RowPatch, Value};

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

/// Physical source table metadata used for both snapshot scanning and `pgoutput`
/// decoding into DBSP inputs.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SourceTableSpec {
    pub source_id: usize,
    pub relid: u32,
    pub schema: String,
    pub table: String,
    /// Columns projected out of this source table (in the exact order emitted by `Scan`).
    pub columns: Vec<ColumnSpec>,
    /// Primary key column indices into `columns`.
    /// - `Some(indices)`: PK-backed table using `dbsp::add_input_map` (supports
    ///   default `REPLICA IDENTITY` and unchanged TOAST `'u'` patching).
    /// - `None`: non-PK bag table using `dbsp::add_input_zset` (requires
    ///   `REPLICA IDENTITY FULL`).
    pub pk_col_indices: Option<Vec<usize>>,
}

/// Join flavor supported in Phase 2.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum JoinKind {
    Inner,
    Left,
}

/// Relational operator tree compiled dynamically into a `dbsp::RootCircuit`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum PlanNode {
    /// Scan a physical source table (`sources[source_id]`).
    Scan { source_id: usize },

    /// Row-level predicate filter (`WHERE`). Only rows where `predicate`
    /// evaluates to `Value::Bool(true)` pass (`false` and `NULL` are dropped).
    Filter {
        input: Box<PlanNode>,
        predicate: Expr,
    },

    /// Row-level projection (`SELECT` expressions).
    Project {
        input: Box<PlanNode>,
        exprs: Vec<Expr>,
    },

    /// Equi-join (`INNER JOIN` or `LEFT JOIN`).
    ///
    /// Output row layout is `left_row ++ right_row`. For `JoinKind::Left`,
    /// unmatched left rows (including left rows with `NULL` in any join key)
    /// emit `left_row ++ vec![Value::Null; right_arity]`.
    Join {
        kind: JoinKind,
        left: Box<PlanNode>,
        right: Box<PlanNode>,
        left_keys: Vec<Expr>,
        right_keys: Vec<Expr>,
        right_arity: usize,
    },

    /// Grouping and/or aggregation (`GROUP BY` + `COUNT`/`SUM`/`MIN`/`MAX`/`AVG`).
    ///
    /// `output_exprs` are evaluated against a synthetic row whose columns are:
    /// `[group_key_0, ..., group_key_{g-1}, agg_0, ..., agg_{a-1}]`.
    ///
    /// When `group_by` is empty (ungrouped global aggregate such as
    /// `SELECT COUNT(*), SUM(x) FROM t`), SQL requires emitting 1 default row
    /// even when the input relation is empty; our DBSP circuit models this
    /// explicitly with a constant unit row + antijoin.
    Aggregate {
        input: Box<PlanNode>,
        group_by: Vec<Expr>,
        aggs: Vec<AggSpec>,
        output_exprs: Vec<Expr>,
    },

    /// Set deduplication (`SELECT DISTINCT`).
    Distinct { input: Box<PlanNode> },

    /// Bag union (`UNION ALL`) of two or more branches with identical output types.
    UnionAll { inputs: Vec<PlanNode> },
}

/// Aggregate specification inside [`PlanNode::Aggregate`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AggSpec {
    pub func: AggFunc,
    /// `None` for `COUNT(*)`; `Some(expr)` for single-argument aggregates.
    pub arg: Option<Expr>,
    /// Input column type of `arg` (used to choose PG-exact output type, e.g.
    /// `SUM(int4) -> int8`, `SUM(int8) -> numeric`).
    pub input_type: Option<PgType>,
    /// Exact PostgreSQL result type of this aggregate.
    pub output_type: PgType,
    /// `COUNT(DISTINCT x)` etc.
    pub distinct: bool,
}

/// Supported deterministic aggregate functions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum AggFunc {
    CountStar,
    Count,
    Sum,
    Min,
    Max,
    Avg,
}

/// Pure, immutable scalar expression tree.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Expr {
    /// Column reference (0-based index into current input [`Row`]).
    Column(usize),
    /// Constant literal [`Value`].
    Literal(Value),
    /// Unary operator (`NOT`, unary `-`, `IS NULL`, `IS NOT NULL`, `IS TRUE`, ...).
    Unary { op: UnaryOp, expr: Box<Expr> },
    /// Binary operator (comparisons, arithmetic, `AND`, `OR`, `IS [NOT] DISTINCT FROM`).
    Binary {
        op: BinaryOp,
        left: Box<Expr>,
        right: Box<Expr>,
    },
    /// `CASE WHEN c1 THEN r1 ... ELSE default END`.
    Case {
        when_then: Vec<(Expr, Expr)>,
        else_expr: Option<Box<Expr>>,
    },
    /// `COALESCE(e1, e2, ...)`.
    Coalesce(Vec<Expr>),
    /// Explicit/implicit lossless type cast between supported [`PgType`]s.
    Cast { expr: Box<Expr>, target: PgType },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum UnaryOp {
    Not,
    Neg,
    IsNull,
    IsNotNull,
    IsTrue,
    IsNotTrue,
    IsFalse,
    IsNotFalse,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum BinaryOp {
    And,
    Or,
    Eq,
    Neq,
    Lt,
    Le,
    Gt,
    Ge,
    IsDistinctFrom,
    IsNotDistinctFrom,
    Add,
    Sub,
    Mul,
    Div,
    Concat,
}

/// Mutation for either a PK-backed source table (`add_input_map`) or a non-PK
/// bag source table (`add_input_zset`, requiring `REPLICA IDENTITY FULL`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceMutation {
    /// PK table: insert full row at `pk`.
    MapInsert { pk: Row, row: Row },
    /// PK table: update existing `pk` with column-wise patch (preserving `'u'` TOAST).
    MapUpdate { pk: Row, patch: RowPatch },
    /// PK table: primary-key-changing update (delete `old_pk`, insert full `row` at `new_pk`).
    MapReplaceKey { old_pk: Row, new_pk: Row, row: Row },
    /// PK table: delete by `pk`.
    MapDelete { pk: Row },
    /// Non-PK bag table: weighted Z-set row delta (`+1` insert, `-1` delete).
    BagDelta { row: Row, weight: i64 },
}
