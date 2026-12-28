//! WAL streaming and consistent snapshot scanning ports.

use crate::plan::{LogicalPlan, SourceMutation};
use crate::protocol::Lsn;

/// Result of creating a logical replication slot with an exported snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotSnapshot {
    pub slot_name: String,
    pub consistent_point: Lsn,
    pub snapshot_name: String,
}

/// Incoming event from a logical replication stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalEvent {
    XLogData(Vec<u8>),
    Keepalive {
        wal_end: Lsn,
        reply_requested: bool,
    },
    CopyEnded,
}

/// Active logical replication connection owned by a view session.
pub trait WalClient {
    fn drop_slot_if_exists(&self, slot_name: &str) -> Result<(), String>;
    fn create_slot_export_snapshot(&self, slot_name: &str) -> Result<SlotSnapshot, String>;
    fn start_replication(
        &self,
        slot_name: &str,
        start_lsn: Lsn,
        publication_name: &str,
    ) -> Result<(), String>;
    fn poll_event(&self) -> Result<Option<WalEvent>, String>;
    fn send_standby_status(&self, flushed_lsn: Lsn, request_reply: bool) -> Result<(), String>;
    /// Wait until readable WAL data arrives, timeout elapses, or shutdown is signaled.
    /// Returns `false` if the host received shutdown/postmaster-death.
    fn wait_readable_or_shutdown(&self, timeout_ms: i64) -> bool;
}

/// Factory opening logical replication connections.
pub trait WalClientFactory {
    type Client: WalClient;

    fn connect(&self) -> Result<Self::Client, String>;
}

/// Consistent read-only source table scanner aligned to an exported snapshot.
pub trait SnapshotScanner {
    fn scan_snapshot_chunks(
        &self,
        snapshot_name: &str,
        plan: &LogicalPlan,
        chunk_size: usize,
        on_chunk: &mut dyn FnMut(Vec<(usize, SourceMutation)>) -> Result<(), String>,
    ) -> Result<(), String>;
}
