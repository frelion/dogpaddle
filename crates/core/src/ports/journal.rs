//! Ports for the local segmented Change Journal and shared Publication management.

use crate::types::Lsn;
use crate::wire::{JournalTxChunk, JournalTxRecord};

/// Legacy shared logical replication slot name (retained for upgraded databases).
pub const SHARED_SLOT_NAME: &str = "dogpaddle_slot_shared";

/// Shared PostgreSQL publication name (one per database).
pub const SHARED_PUBLICATION_NAME: &str = "dogpaddle_pub_shared";

/// Per-database shared logical replication slot name isolating restored/renamed DBs.
pub fn shared_slot_name_for_db(db_oid: u32) -> String {
    format!("dogpaddle_slot_{db_oid}")
}

/// Result of reading committed transactions from the local Change Journal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JournalRead {
    /// One or more committed transactions with `commit_lsn > after_lsn`, plus
    /// any segment-header `Relation` payloads needed for the segments read.
    Batch {
        relations: Vec<Vec<u8>>,
        txs: Vec<JournalTxRecord>,
    },
    /// One chunk of an already-committed large transaction (`commit_lsn` was
    /// verified via lookahead). Followed by zero or more `TxChunk`s and a final
    /// single-record `Batch` carrying the committing tail frame at `commit_lsn`.
    TxChunk {
        relations: Vec<Vec<u8>>,
        commit_lsn: Lsn,
        chunk: JournalTxChunk,
    },
    /// Caught up to the Decoder's latest flushed LSN; no newer commits yet.
    Empty,
    /// Requested `after_lsn` fell behind the rolling journal retention window
    /// (older segments were trimmed). The view must auto-resync via cold start.
    Trimmed { earliest_lsn: Lsn },
    /// On-disk CRC32 or framing corruption detected in a committed journal region.
    /// The view must discard any staged state and resync via cold start.
    Corrupt { reason: String },
}

/// Summary returned by one rolling journal GC pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JournalGcReport {
    pub removed_segments: usize,
    pub remaining_bytes: u64,
    pub earliest_lsn: Option<Lsn>,
}

/// Append-only journal writer owned exclusively by the single Decoder BGW.
pub trait JournalWriter {
    /// Highest `commit_lsn` durably flushed to disk.
    fn flushed_lsn(&self) -> Lsn;

    /// Append a batch of committed transactions, rotating segments if needed
    /// (writing `active_relations` into new segment headers), `fsync` once,
    /// and return the new durable `flushed_lsn`.
    fn append_batch(
        &mut self,
        active_relations: &[Vec<u8>],
        txs: &[JournalTxRecord],
    ) -> Result<Lsn, String>;

    /// Append an intermediate chunk of a large in-flight transaction to the
    /// current segment WITHOUT advancing `flushed_lsn` or fsyncing.
    fn append_tx_chunk(
        &mut self,
        begin_lsn: Lsn,
        active_relations: &[Vec<u8>],
        chunk: &JournalTxChunk,
    ) -> Result<(), String>;

    /// Truncate any uncommitted chunks written by `append_tx_chunk` (e.g. on
    /// reconnect mid-transaction or duplicate commit `<= flushed_lsn`).
    fn abort_tx_chunks(&mut self) -> Result<(), String>;

    /// Persist that idle WAL up to `safe_lsn` contained no additional published
    /// commits beyond `flushed_lsn()`, before advancing PG's `confirmed_flush_lsn`.
    fn record_idle_ack(&mut self, _safe_lsn: Lsn) -> Result<(), String> {
        Ok(())
    }

    /// Reconcile local journal recovery state against PostgreSQL's persisted
    /// `slot.confirmed_flush_lsn`. If continuity up to `acked_lsn` cannot be
    /// proven, advances `manifest.retained_after_lsn` to `acked_lsn` under a new
    /// `epoch`, clears broken segments, and returns `Ok(true)` so lagging views
    /// cold-start resync.
    fn reconcile_acked_lsn(&mut self, _acked_lsn: Lsn) -> Result<bool, String> {
        Ok(false)
    }

    /// Record that the shared replication slot was freshly created at `origin_lsn`
    /// (e.g. cold start, manual slot drop, or Primary->Standby failover).
    fn reset_to_origin(&mut self, _origin_lsn: Lsn) -> Result<(), String> {
        Ok(())
    }
}

/// Independent cursor-based journal reader used by each mounted view.
pub trait JournalReader {
    /// Read up to `max_txs` committed transactions with `commit_lsn > after_lsn`.
    fn read_after(&mut self, after_lsn: Lsn, max_txs: usize) -> Result<JournalRead, String>;

    /// Block until the Decoder flushes past `known_lsn`, `timeout_ms` elapses,
    /// or the host receives shutdown. Returns `false` on shutdown.
    fn wait_for_data_or_shutdown(&self, known_lsn: Lsn, timeout_ms: i64) -> bool;
}

/// Factory opening independent [`JournalReader`] cursors for views hosted in a Pool Worker.
pub trait JournalReaderFactory {
    type Reader: JournalReader;

    fn open_reader(&self) -> Self::Reader;
    fn wait_for_data_or_shutdown(&self, min_known_lsn: Lsn, timeout_ms: i64) -> bool;
}

/// Rolling journal garbage-collection port used by the Supervisor.
pub trait JournalAdmin {
    /// Delete segments strictly older than `min_retained_lsn` (when `Some`),
    /// and if total journal bytes still exceed `max_journal_bytes`, trim oldest
    /// segments FIFO so local disk usage stays bounded.
    fn gc_segments(
        &self,
        min_retained_lsn: Option<Lsn>,
        max_journal_bytes: u64,
    ) -> Result<JournalGcReport, String>;

    /// Remove all journal files (called when the last streaming table is dropped).
    fn remove_all(&self) -> Result<(), String>;
}

/// Shared PostgreSQL publication synchronization port used by the Supervisor and Bootstrap.
pub trait PublicationAdmin {
    /// Ensure `pub_name` exists and publishes exactly the given `(schema, table)` set.
    fn ensure_shared_publication(
        &self,
        pub_name: &str,
        tables: &[(String, String)],
    ) -> Result<(), String>;

    /// Verify that all `tables` are currently members of `pub_name` before exporting
    /// a cold-start snapshot, preventing a view from activating without WAL coverage.
    fn verify_tables_published(
        &self,
        pub_name: &str,
        tables: &[(String, String)],
    ) -> Result<(), String>;

    /// Drop the shared publication when no streaming tables remain.
    fn drop_shared_publication(&self, pub_name: &str) -> Result<(), String>;
}
