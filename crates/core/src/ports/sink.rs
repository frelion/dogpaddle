//! Target table delta sink port.

use uuid::Uuid;

use crate::ports::ViewRecord;
use crate::protocol::Lsn;
use crate::types::Row;

/// Atomic sink that writes streaming table deltas and advances `applied_lsn`
/// in the exact same PostgreSQL transaction.
pub trait DeltaSink {
    fn apply_initial_tx(
        &self,
        view: &ViewRecord,
        deltas: &[(Row, i64)],
        consistent_point: Lsn,
        checkpoint_uuid: Option<Uuid>,
    ) -> Result<(), String>;

    fn apply_deltas_tx(
        &self,
        view: &ViewRecord,
        deltas: &[(Row, i64)],
        end_lsn: Lsn,
    ) -> Result<(), String>;
}
