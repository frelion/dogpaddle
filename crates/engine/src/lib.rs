//! Pure-Rust DBSP execution runtime for DogPaddle.
//!
//! This crate intentionally has **zero** dependency on `pgrx` or PostgreSQL
//! server symbols so that the thread-isolation invariant (PostgreSQL C APIs
//! stay exclusively on the BGW main thread; DBSP runs on isolated Rust
//! threads) is enforced at compile time.

pub mod circuit;
pub mod dynamic_circuit;
pub mod expr;
pub mod pgoutput;
pub mod plan;
pub mod runtime;
pub mod value;

pub use circuit::{MvpTable, TableMutation};
pub use dynamic_circuit::{DynamicCircuitHandles, build_dynamic_circuit};
pub use expr::{EvalError, eval_expr, eval_predicate, eval_row};
pub use pgoutput::{
    OldTupleKind, PgOutputError, PgOutputMessage, RelationColumn, RelationMsg, TupleField,
    decode_pgoutput,
};
pub use plan::{
    AggFunc, AggSpec, BinaryOp, ColumnSpec, Expr, JoinKind, LogicalPlan, PlanNode, SourceMutation,
    SourceTableSpec, UnaryOp,
};
pub use runtime::{
    CheckpointInfo, CircuitKind, EngineCommand, EngineConfig, EngineError, EngineEvent,
    EngineHandle, StorageSpec,
};
pub use uuid::Uuid;
pub use value::{PgNumeric, PgType, Row, RowPatch, Value, ValueError};
