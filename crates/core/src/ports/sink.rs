//! Target table delta sink port.

use uuid::Uuid;

use crate::ports::ViewRecord;
use crate::types::{Lsn, Row};

/// Chunk writer callback scoped to the single atomic cold-start target-table transaction.
pub type ChunkSink<'a> = dyn FnMut(&[(Row, i64)]) -> Result<(), String> + 'a;

/// Callback invoked inside the single atomic cold-start transaction to stream chunks.
pub type InitialLoadPopulate<'a> =
    dyn FnMut(&mut ChunkSink<'_>) -> Result<Option<Uuid>, String> + 'a;

/// Producer feeding bounded delta chunks inside one atomic incremental target-table transaction.
pub type DeltaStreamProducer<'a> = dyn FnMut(&mut ChunkSink<'_>) -> Result<(), String> + 'a;

/// Atomic sink that writes streaming table deltas and advances `applied_lsn`
/// in the exact same PostgreSQL transaction.
pub trait DeltaSink {
    fn run_initial_tx(
        &self,
        view: &ViewRecord,
        consistent_point: Lsn,
        populate: &mut InitialLoadPopulate<'_>,
    ) -> Result<(), String>;

    fn apply_deltas_tx(
        &self,
        view: &ViewRecord,
        deltas: &[(Row, i64)],
        end_lsn: Lsn,
    ) -> Result<(), String>;

    /// Apply streamed delta chunks and update `applied_lsn` in one atomic PG transaction.
    fn apply_deltas_stream_tx(
        &self,
        view: &ViewRecord,
        end_lsn: Lsn,
        _tx_count: u64,
        produce: &mut DeltaStreamProducer<'_>,
    ) -> Result<(), String> {
        let mut all = Vec::new();
        let mut collect = |chunk: &[(Row, i64)]| {
            all.extend_from_slice(chunk);
            Ok(())
        };
        produce(&mut collect)?;
        self.apply_deltas_tx(view, &all, end_lsn)
    }
}
