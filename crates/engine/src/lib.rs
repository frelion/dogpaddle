//! Feldera DBSP execution engine adapter for DogPaddle.
//!
//! Depends on `dogpaddle-core` and `dbsp`, with **zero** `pgrx` / PostgreSQL
//! server symbols so thread isolation is enforced at compile time.

pub mod compiler;
pub mod runtime;
pub mod types;

pub use compiler::{DynamicCircuitHandles, build_dynamic_circuit};
pub use dogpaddle_core;
pub use runtime::{DbspEngineFactory, EngineError, EngineHandle};

#[cfg(test)]
#[path = "dst_semantics_tests.rs"]
mod dst_semantics;
