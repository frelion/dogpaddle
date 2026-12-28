//! Storage, worker-process host, and replication slot admin ports.

use std::collections::HashSet;
use std::path::PathBuf;

use super::ViewScheduleEntry;

/// Per-view local disk storage backing DBSP spill files and checkpoints.
pub trait StateStore {
    fn view_dir(&self, view_id: i64) -> PathBuf;
    fn dir_exists(&self, view_id: i64) -> bool;
    fn prepare_clean_dir(&self, view_id: i64) -> Result<PathBuf, String>;
    fn remove_dir(&self, view_id: i64);
}

/// Supervisor-side handle for launching and stopping per-view worker processes.
pub trait WorkerHost {
    fn stale_ids(&self, active_ids: &HashSet<i64>) -> Vec<i64>;
    fn is_running(&mut self, view_id: i64) -> bool;
    fn spawn(&mut self, entry: &ViewScheduleEntry);
    fn terminate(&mut self, view_id: i64);
}

/// Administrative replication slot cleanup port used by the Supervisor.
pub trait SlotAdmin {
    fn drop_slot_if_exists(&self, slot_name: &str) -> Result<(), String>;
}
