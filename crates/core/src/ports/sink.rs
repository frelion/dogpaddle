//! Target table delta sink port.

use uuid::Uuid;

use crate::ports::ViewRecord;
use crate::types::{Lsn, Row};

/// Chunk writer callback scoped to the single atomic cold-start target-table transaction.
pub type ChunkSink<'a> = dyn FnMut(&[(Row, i64)]) -> Result<(), String> + 'a;

/// Callback invoked inside the single atomic cold-start transaction to stream chunks.
pub type InitialLoadPopulate<'a> =
    dyn FnMut(&mut ChunkSink<'_>) -> Result<Option<Uuid>, String> + 'a;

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
}
