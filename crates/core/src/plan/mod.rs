//! Serialized Logical Plan IR shared across `frontend`, `engine`, and `control`.

mod expr;
mod logical;

pub use expr::{AggFunc, AggSpec, BinaryOp, Expr, ScalarFunc, UnaryOp};
pub use logical::{
    CURRENT_PLAN_VERSION, ColumnSpec, JoinKind, LogicalPlan, PlanNode, SortKeySpec,
    SourceMutation, SourceTableSpec, WindowFrame, WindowFrameBound, WindowFrameMode,
    WindowFuncSpec, json_has_legacy_numeric_literal, plan_node_is_unique,
};
