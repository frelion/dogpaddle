//! Pure, immutable scalar expression and aggregate specifications.

use crate::types::{PgType, Value};

/// Aggregate specification inside [`super::PlanNode::Aggregate`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AggSpec {
    pub func: AggFunc,
    /// `None` for `COUNT(*)`; `Some(expr)` for single-argument aggregates.
    pub arg: Option<Expr>,
    /// Input column type of `arg` (e.g. `SUM(int4) -> int8`, `SUM(int8) -> numeric`).
    pub input_type: Option<PgType>,
    /// Exact PostgreSQL result type of this aggregate.
    pub output_type: PgType,
    /// `COUNT(DISTINCT x)` etc.
    pub distinct: bool,
    /// Optional `FILTER (WHERE ...)` predicate evaluated before `arg` (short-circuit).
    #[serde(default)]
    pub filter: Option<Expr>,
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
    BoolOr,
    BoolAnd,
}

/// Pure, immutable scalar expression tree.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Expr {
    /// Column reference (0-based index into current input [`crate::types::Row`]).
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
    /// PostgreSQL `NUMERIC(precision, scale)` typmod coercion (half-away-from-zero rounding + precision check).
    NumericTypmod {
        expr: Box<Expr>,
        precision: i32,
        scale: i32,
    },
    /// Immutable scalar function call.
    Func { func: ScalarFunc, args: Vec<Expr> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ScalarFunc {
    Lower,
    Upper,
    CharLength,
    Substring,
    DateTrunc,
    Extract,
    Round,
    Abs,
    NullIf,
    Btrim,
    Ltrim,
    Rtrim,
    Greatest,
    Least,
    ConcatWs,
    JsonbExtractPath,
    JsonbExtractPathText,
    JsonbExistsAny,
    JsonbExistsAll,
    JsonbDeleteKeys,
    JsonbDeletePath,
    JsonbTypeof,
    JsonbArrayLength,
    JsonbStripNulls,
    ToJsonb,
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
    Like,
    JsonbGet,
    JsonbGetText,
    JsonbContains,
    JsonbContainedBy,
    JsonbExists,
    JsonbDelete,
}
