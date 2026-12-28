//! Pure-Rust DBSP execution runtime for DogPaddle.
//!
//! This crate intentionally has **zero** dependency on `pgrx` or PostgreSQL
//! server symbols so that the thread-isolation invariant (PostgreSQL C APIs
//! stay exclusively on the BGW main thread; DBSP runs on isolated Rust
//! threads) is enforced at compile time.

pub mod circuit;
pub mod pgoutput;
pub mod runtime;
pub mod value;

pub use circuit::{MvpTable, TableMutation};
pub use pgoutput::{
    OldTupleKind, PgOutputError, PgOutputMessage, RelationColumn, RelationMsg, TupleField,
    decode_pgoutput,
};
pub use runtime::{
    CheckpointInfo, CircuitKind, EngineCommand, EngineConfig, EngineError, EngineEvent,
    EngineHandle, StorageSpec,
};
pub use value::{PgNumeric, PgType, Row, RowPatch, Value, ValueError};
