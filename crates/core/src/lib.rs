//! Pure-Rust kernel for DogPaddle: zero PostgreSQL and zero DBSP dependencies.
//!
//! Contains the canonical SQL value/row model, `LogicalPlan` IR, three-valued
//! expression evaluator, `pgoutput` protocol decoder/mapper, dependency-inversion
//! ports, and Sans-I/O synchronization/supervision state machines.

#[cfg(test)]
mod dst;
pub mod eval;
pub mod journal;
pub mod plan;
pub mod ports;
pub mod protocol;
pub mod types;
pub mod wire;

pub use uuid::Uuid;
