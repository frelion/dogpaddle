//! Serialized Logical Plan IR shared across `frontend`, `engine`, and `control`.

mod expr;
mod logical;

pub use expr::{AggFunc, AggSpec, BinaryOp, Expr, ScalarFunc, UnaryOp};
pub use logical::{
    CURRENT_PLAN_VERSION, ColumnSpec, JoinKind, LogicalPlan, PlanNode, SortKeySpec,
    SourceMutation, SourceTableSpec, plan_node_is_unique,
};
