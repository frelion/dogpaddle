//! Dependency-inversion ports (traits) implemented by outer adapters
//! (`dogpaddle-engine`, `dogpaddle` PG extension, and in-memory test fakes).

mod catalog;
mod engine;
mod sink;
mod storage;
mod wal;

pub use catalog::{SupervisorCatalog, ViewCatalog, ViewRecord, ViewScheduleEntry, ViewStatus};
pub use engine::{CheckpointInfo, ComputeEngine, ComputeEngineFactory, EngineLaunchConfig, StorageSpec};
pub use sink::DeltaSink;
pub use storage::{SlotAdmin, StateStore, WorkerHost};
pub use wal::{SlotSnapshot, SnapshotScanner, WalClient, WalClientFactory, WalEvent};
