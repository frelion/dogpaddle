//! Pure-Rust DBSP execution runtime for DogPaddle.
//!
//! This crate intentionally has **zero** dependency on `pgrx` or PostgreSQL
//! server symbols so that the thread-isolation invariant (PostgreSQL C APIs
//! stay exclusively on the BGW main thread; DBSP runs on isolated Rust
//! threads) is enforced at compile time.

pub mod runtime;

pub use runtime::{
    CheckpointInfo, EngineCommand, EngineConfig, EngineError, EngineEvent, EngineHandle,
    StorageSpec,
};
