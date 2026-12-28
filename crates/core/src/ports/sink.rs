//! Target table delta sink port.

use uuid::Uuid;

use crate::ports::ViewRecord;
use crate::protocol::Lsn;
use crate::types::Row;

/// Chunk writer scoped to the single atomic cold-start target-table transaction.
pub trait InitialLoadWriter {
    fn apply_chunk(&mut self, deltas: &[(Row, i64)]) -> Result<(), String>;
}

/// Callback invoked inside the single atomic cold-start transaction to stream chunks.
pub type InitialLoadPopulate<'a> =
    dyn FnMut(&mut dyn InitialLoadWriter) -> Result<Option<Uuid>, String> + 'a;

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
