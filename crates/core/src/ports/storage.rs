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

/// Supervisor-side handle for launching and stopping:
/// - the single shared Decoder BGW,
/// - the fixed `K` resident View Pool Workers (sharded by `view_id % K`), and
/// - bounded one-shot Bootstrap Workers for cold-start/resync views.
pub trait WorkerHost {
    fn is_decoder_running(&mut self) -> bool;
    fn spawn_decoder(&mut self);
    fn terminate_decoder(&mut self);

    fn is_pool_worker_running(&mut self, shard_id: usize) -> bool;
    fn spawn_pool_worker(&mut self, shard_id: usize);
    fn terminate_all_pool_workers(&mut self);

    fn stale_bootstrap_ids(&self, active_ids: &HashSet<i64>) -> Vec<i64>;
    fn running_bootstrap_count(&mut self) -> usize;
    fn is_bootstrap_running(&mut self, view_id: i64) -> bool;
    fn spawn_bootstrap(&mut self, entry: &ViewScheduleEntry);
    fn terminate_bootstrap(&mut self, view_id: i64);
}

/// Administrative replication slot cleanup port used by the Supervisor.
pub trait SlotAdmin {
    fn drop_slot_if_exists(&self, slot_name: &str) -> Result<(), String>;
}
