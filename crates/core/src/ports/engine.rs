//! Compute engine port (implemented by `dogpaddle-engine`'s DBSP worker runtime).

use std::path::PathBuf;

use uuid::Uuid;

use crate::plan::{LogicalPlan, SourceMutation};
use crate::types::Row;

/// Metadata returned when a durable compute checkpoint completes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointInfo {
    pub uuid: Uuid,
}

/// Disk spill and checkpoint configuration passed when launching an engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageSpec {
    pub dir: PathBuf,
    pub min_spill_bytes: u64,
    pub init_checkpoint: Option<Uuid>,
}

/// Configuration for launching one view's incremental compute engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineLaunchConfig {
    pub plan: LogicalPlan,
    pub workers: usize,
    pub max_rss_bytes: Option<u64>,
    pub storage: Option<StorageSpec>,
}

/// Consumer receiving bounded chunks of output deltas from a streaming DBSP step.
pub type DeltaConsumer<'a> = dyn FnMut(Vec<(Row, i64)>) -> Result<(), String> + 'a;

/// One live incremental compute engine instance.
pub trait ComputeEngine {
    fn step(&self, mutations: Vec<(usize, SourceMutation)>) -> Result<Vec<(Row, i64)>, String>;
    /// Stage one chunk of a large committed transaction without stepping the circuit yet.
    fn push_mutations(&self, mutations: Vec<(usize, SourceMutation)>) -> Result<(), String>;
    /// Execute one atomic DBSP transaction across all staged mutations and return output deltas.
    fn commit_step(&self) -> Result<Vec<(Row, i64)>, String>;
    /// Execute a step and stream output deltas in bounded chunks to `on_chunk`.
    fn step_stream(
        &self,
        mutations: Vec<(usize, SourceMutation)>,
        on_chunk: &mut DeltaConsumer<'_>,
    ) -> Result<(), String> {
        let deltas = self.step(mutations)?;
        if !deltas.is_empty() {
            on_chunk(deltas)?;
        }
        Ok(())
    }
    /// Commit staged mutations and stream output deltas in bounded chunks to `on_chunk`.
    fn commit_step_stream(&self, on_chunk: &mut DeltaConsumer<'_>) -> Result<(), String> {
        let deltas = self.commit_step()?;
        if !deltas.is_empty() {
            on_chunk(deltas)?;
        }
        Ok(())
    }
    fn checkpoint(&self) -> Result<CheckpointInfo, String>;
    fn gc_checkpoints(&self, keep: Uuid) -> Result<(), String>;
    fn shutdown(self);
}

/// Factory creating isolated incremental compute engine instances.
pub trait ComputeEngineFactory {
    type Engine: ComputeEngine;

    fn spawn(&self, config: EngineLaunchConfig) -> Result<Self::Engine, String>;
}
