//! Dependency-inversion ports (traits) implemented by outer adapters
//! (`dogpaddle-engine`, `dogpaddle` PG extension, and in-memory test fakes).

mod catalog;
mod engine;
mod fs;
mod journal;
mod sink;
mod storage;
mod wal;

pub use catalog::{SupervisorCatalog, ViewCatalog, ViewRecord, ViewScheduleEntry, ViewStatus};
pub use engine::{
    CheckpointInfo, ComputeEngine, ComputeEngineFactory, DeltaConsumer, EngineLaunchConfig,
    StorageSpec,
};
pub use fs::{DurableFs, OpenMode};
pub use journal::{
    JournalAdmin, JournalGcReport, JournalRead, JournalReader, JournalReaderFactory, JournalWriter,
    PublicationAdmin, SHARED_PUBLICATION_NAME, SHARED_SLOT_NAME, shared_slot_name_for_db,
};
pub use sink::{ChunkSink, DeltaSink, DeltaStreamProducer, InitialLoadPopulate};
pub use storage::{SlotAdmin, StateStore, WorkerHost};
pub use wal::{SlotSnapshot, SnapshotScanner, WalClient, WalClientFactory, WalEvent};
