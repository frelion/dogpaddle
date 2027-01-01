//! Pure-Rust Sans-I/O Supervisor reconciliation state machine:
//! - Shared Publication synchronization across all runnable streaming tables.
//! - Single shared Decoder BGW lifecycle + PG shared-slot lag safety net.
//! - Fixed `K` resident View Pool Workers (`0..pool_size`, sharded by `view_id % K`).
//! - Bounded one-shot Bootstrap Workers (`0..max_bootstrap_workers`) for cold-start/resync.
//! - Kafka-style rolling local Journal GC (zero slow-view eviction logic).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::{Duration, Instant};

use crate::ports::{
    JournalAdmin, PublicationAdmin, SHARED_PUBLICATION_NAME, SlotAdmin, StateStore,
    SupervisorCatalog, ViewStatus, WorkerHost,
};

use super::Lsn;

const MAX_RESYNC_ATTEMPTS: u32 = 5;
const BASE_BACKOFF_SECS: u64 = 1;
const MAX_BACKOFF_SECS: u64 = 30;

#[derive(Debug, Clone, Copy)]
struct BackoffEntry {
    attempts: u32,
    next_allowed_at: Instant,
}

enum BackoffDecision {
    SpawnNow,
    CoolingDown,
    Exhausted(u32),
}

/// Per-view exponential backoff tracker preventing bootstrap/resync retry storms.
#[derive(Debug, Default)]
pub struct ResyncBackoffState {
    entries: HashMap<i64, BackoffEntry>,
}

impl ResyncBackoffState {
    pub fn clear(&mut self, view_id: i64) {
        self.entries.remove(&view_id);
    }

    pub fn prune(&mut self, active_ids: &HashSet<i64>) {
        self.entries.retain(|id, _| active_ids.contains(id));
    }

    fn delay_for(attempts: u32) -> Duration {
        let shift = attempts.saturating_sub(1).min(5);
        let secs = BASE_BACKOFF_SECS
            .saturating_mul(1u64 << shift)
            .min(MAX_BACKOFF_SECS);
        Duration::from_secs(secs)
    }

    fn evaluate_spawn(&mut self, view_id: i64, now: Instant) -> BackoffDecision {
        let Some(entry) = self.entries.get_mut(&view_id) else {
            self.entries.insert(
                view_id,
                BackoffEntry {
                    attempts: 1,
                    next_allowed_at: now + Self::delay_for(1),
                },
            );
            return BackoffDecision::SpawnNow;
        };
        if now < entry.next_allowed_at {
            return BackoffDecision::CoolingDown;
        }
        if entry.attempts >= MAX_RESYNC_ATTEMPTS {
            return BackoffDecision::Exhausted(entry.attempts);
        }
        entry.attempts += 1;
        entry.next_allowed_at = now + Self::delay_for(entry.attempts);
        BackoffDecision::SpawnNow
    }
}

/// Observer hooks decoupling supervisor decisions from PG logging.
pub trait SupervisorObserver {
    fn log(&self, msg: &str);
    fn warn(&self, msg: &str);
}

/// Outer-adapter ports required by one Supervisor reconciliation tick.
pub struct SupervisorDeps<'a, C, H, A, P, J, S, O>
where
    C: SupervisorCatalog,
    H: WorkerHost,
    A: SlotAdmin,
    P: PublicationAdmin,
    J: JournalAdmin,
    S: StateStore,
    O: SupervisorObserver,
{
    pub catalog: &'a C,
    pub workers: &'a mut H,
    pub slots: &'a A,
    pub publications: &'a P,
    pub journal: &'a J,
    pub state_store: &'a S,
    pub observer: &'a O,
    pub slot_name: &'a str,
    pub max_slot_lag_bytes: Option<i64>,
    pub max_journal_bytes: u64,
    pub pool_size: usize,
    pub max_bootstrap_workers: usize,
}

struct RunnableSummary {
    union_tables: BTreeSet<(String, String)>,
    runnable_count: usize,
    subscribed_count: usize,
    min_checkpoint_lsn: Option<Lsn>,
    any_uninitialized: bool,
}

fn collect_runnable_summary(entries: &[crate::ports::ViewScheduleEntry]) -> RunnableSummary {
    let mut summary = RunnableSummary {
        union_tables: BTreeSet::new(),
        runnable_count: 0,
        subscribed_count: 0,
        min_checkpoint_lsn: None,
        any_uninitialized: false,
    };
    for entry in entries {
        let is_runnable = entry.status.is_runnable() || entry.status == ViewStatus::RefreshRequested;
        let is_paused = entry.status == ViewStatus::Paused;
        if !is_runnable && !is_paused {
            continue;
        }
        summary.subscribed_count += 1;
        summary.union_tables.extend(entry.source_tables.iter().cloned());
        if is_runnable {
            summary.runnable_count += 1;
        }
        if entry.status != ViewStatus::Active && !is_paused {
            summary.any_uninitialized = true;
            continue;
        }
        match (summary.min_checkpoint_lsn, entry.checkpoint_lsn) {
            (Some(cur), Some(cp)) => summary.min_checkpoint_lsn = Some(cur.min(cp)),
            (None, Some(cp)) => summary.min_checkpoint_lsn = Some(cp),
            (_, None) if entry.status == ViewStatus::Active => summary.any_uninitialized = true,
            (_, None) => {}
        }
    }
    summary
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PipelineHealth {
    Idle,
    Ready,
    PubSyncFailed,
    FuseTripped,
}

fn reconcile_shared_pipeline<C, H, A, P, J, S, O>(
    deps: &mut SupervisorDeps<'_, C, H, A, P, J, S, O>,
    entries: &[crate::ports::ViewScheduleEntry],
    union_tables: BTreeSet<(String, String)>,
    spawn_pools: bool,
) -> PipelineHealth
where
    C: SupervisorCatalog,
    H: WorkerHost,
    A: SlotAdmin,
    P: PublicationAdmin,
    J: JournalAdmin,
    S: StateStore,
    O: SupervisorObserver,
{
    let tables_vec: Vec<(String, String)> = union_tables.into_iter().collect();
    let pub_ok = match deps
        .publications
        .ensure_shared_publication(SHARED_PUBLICATION_NAME, &tables_vec)
    {
        Ok(()) => true,
        Err(err) => {
            deps.observer.warn(&format!(
                "dogpaddle: failed to sync shared publication '{SHARED_PUBLICATION_NAME}': {err}"
            ));
            false
        }
    };

    if let Some(limit_bytes) = deps.max_slot_lag_bytes
        && let Ok(Some(lag_bytes)) = deps.catalog.query_slot_lag_bytes(deps.slot_name)
        && lag_bytes > limit_bytes
    {
        trip_slot_lag_fuse(deps, entries, lag_bytes, limit_bytes);
        return PipelineHealth::FuseTripped;
    }

    if !deps.workers.is_decoder_running() {
        deps.workers.spawn_decoder();
    }
    if spawn_pools {
        for shard_id in 0..deps.pool_size.max(1) {
            if !deps.workers.is_pool_worker_running(shard_id) {
                deps.workers.spawn_pool_worker(shard_id);
            }
        }
    }
    if pub_ok {
        PipelineHealth::Ready
    } else {
        PipelineHealth::PubSyncFailed
    }
}

fn trip_slot_lag_fuse<C, H, A, P, J, S, O>(
    deps: &mut SupervisorDeps<'_, C, H, A, P, J, S, O>,
    entries: &[crate::ports::ViewScheduleEntry],
    lag_bytes: i64,
    limit_bytes: i64,
) where
    C: SupervisorCatalog,
    H: WorkerHost,
    A: SlotAdmin,
    P: PublicationAdmin,
    J: JournalAdmin,
    S: StateStore,
    O: SupervisorObserver,
{
    let slot_name = deps.slot_name;
    let reason = format!(
        "WAL replication slot '{slot_name}' lag ({lag_bytes} bytes) exceeded dogpaddle.max_disk_mb ({} MiB); circuit breaker tripped and shared slot dropped",
        limit_bytes / (1024 * 1024)
    );
    deps.observer.warn(&format!("dogpaddle: {reason}"));
    // Update catalog status BEFORE blocking on worker/decoder termination.
    for entry in entries.iter().filter(|e| e.status.is_runnable()) {
        let _ = deps
            .catalog
            .set_view_status(entry.view_id, ViewStatus::Error, Some(&reason));
    }
    deps.workers.terminate_decoder();
    deps.workers.terminate_all_pool_workers();
    for entry in entries {
        if deps.workers.is_bootstrap_running(entry.view_id) {
            deps.workers.terminate_bootstrap(entry.view_id);
        }
    }
    if let Err(err) = deps.slots.drop_slot_if_exists(slot_name) {
        deps.observer.warn(&format!(
            "dogpaddle: failed to drop lagging shared slot '{slot_name}': {err}"
        ));
    }
    // best-effort: slot drop breaks WAL continuity for paused views too.
    let _ = deps.journal.remove_all();
    for entry in entries.iter().filter(|e| e.status == ViewStatus::Paused) {
        deps.state_store.remove_dir(entry.view_id);
        let _ = deps.catalog.invalidate_paused_checkpoint(entry.view_id); // best-effort
    }
}

/// Reconcile a single view's one-shot bootstrap/drop lifecycle. Returns `true` if the view remains.
#[allow(clippy::too_many_arguments)]
fn reconcile_view_entry<C, H, A, P, J, S, O>(
    deps: &mut SupervisorDeps<'_, C, H, A, P, J, S, O>,
    entry: &crate::ports::ViewScheduleEntry,
    slot_fuse_tripped: bool,
    shared_slot_ready: bool,
    bootstrap_cap: usize,
    backoff: &mut ResyncBackoffState,
    now: Instant,
) -> bool
where
    C: SupervisorCatalog,
    H: WorkerHost,
    A: SlotAdmin,
    P: PublicationAdmin,
    J: JournalAdmin,
    S: StateStore,
    O: SupervisorObserver,
{
    match entry.status {
        ViewStatus::Dropping => {
            backoff.clear(entry.view_id);
            deps.workers.terminate_bootstrap(entry.view_id);
            deps.state_store.remove_dir(entry.view_id);
            match deps.catalog.finalize_drop_view_sql(entry) {
                Ok(()) => {
                    deps.observer
                        .log(&format!("dogpaddle: dropped streaming table '{}'", entry.view_name));
                    false
                }
                Err(err) => {
                    deps.observer.warn(&format!(
                        "dogpaddle: failed to finalize drop for view '{}': {err}",
                        entry.view_name
                    ));
                    true
                }
            }
        }
        ViewStatus::RefreshRequested => {
            if !slot_fuse_tripped {
                backoff.clear(entry.view_id);
                deps.workers.terminate_bootstrap(entry.view_id);
                deps.state_store.remove_dir(entry.view_id);
                let _ = deps.catalog.clear_checkpoint_for_resync(entry.view_id);
                if shared_slot_ready && deps.workers.running_bootstrap_count() < bootstrap_cap {
                    deps.workers.spawn_bootstrap(entry);
                }
            }
            true
        }
        ViewStatus::Initializing | ViewStatus::Resyncing => {
            let can_spawn = !slot_fuse_tripped
                && shared_slot_ready
                && !deps.workers.is_bootstrap_running(entry.view_id)
                && deps.workers.running_bootstrap_count() < bootstrap_cap;
            if !can_spawn {
                return true;
            }
            match backoff.evaluate_spawn(entry.view_id, now) {
                BackoffDecision::SpawnNow => deps.workers.spawn_bootstrap(entry),
                BackoffDecision::CoolingDown => {}
                BackoffDecision::Exhausted(attempts) => {
                    let reason = format!(
                        "automatic resync failed after {attempts} consecutive attempts; circuit-broken to prevent retry storm (run dogpaddle.refresh_streaming_table to retry)"
                    );
                    deps.observer
                        .warn(&format!("dogpaddle[view={}]: {reason}", entry.view_name));
                    let res = deps.catalog.set_view_status(
                        entry.view_id,
                        ViewStatus::Error,
                        Some(&reason),
                    );
                    if let Err(err) = res {
                        deps.observer.warn(&format!(
                            "dogpaddle[view={}]: failed to mark retry-exhausted view error: {err}",
                            entry.view_name
                        ));
                    }
                    backoff.clear(entry.view_id);
                }
            }
            true
        }
        ViewStatus::Active => {
            backoff.clear(entry.view_id);
            true
        }
        ViewStatus::Paused => {
            backoff.clear(entry.view_id);
            if deps.workers.is_bootstrap_running(entry.view_id) {
                deps.observer.log(&format!(
                    "dogpaddle: stopping bootstrap worker for paused streaming table '{}'",
                    entry.view_name
                ));
                deps.workers.terminate_bootstrap(entry.view_id);
            }
            true
        }
        ViewStatus::Invalid | ViewStatus::Error => {
            backoff.clear(entry.view_id);
            if deps.workers.is_bootstrap_running(entry.view_id) {
                deps.observer.log(&format!(
                    "dogpaddle: stopping bootstrap worker for {} streaming table '{}'",
                    entry.status.as_str(),
                    entry.view_name
                ));
                deps.workers.terminate_bootstrap(entry.view_id);
            }
            if entry.status == ViewStatus::Invalid {
                deps.state_store.remove_dir(entry.view_id);
            }
            true
        }
    }
}

fn reconcile_idle_or_gc<C, H, A, P, J, S, O>(
    deps: &mut SupervisorDeps<'_, C, H, A, P, J, S, O>,
    summary: &RunnableSummary,
    remaining_after_drops: usize,
    slot_fuse_tripped: bool,
) where
    C: SupervisorCatalog,
    H: WorkerHost,
    A: SlotAdmin,
    P: PublicationAdmin,
    J: JournalAdmin,
    S: StateStore,
    O: SupervisorObserver,
{
    if summary.subscribed_count == 0 {
        let slot_name = deps.slot_name;
        deps.workers.terminate_all_pool_workers();
        if deps.workers.is_decoder_running() {
            deps.workers.terminate_decoder();
        }
        if let Ok(Some(_)) = deps.catalog.query_slot_confirmed_flush(slot_name) {
            if let Err(err) = deps.slots.drop_slot_if_exists(slot_name) {
                deps.observer.warn(&format!(
                    "dogpaddle: failed to drop idle shared slot '{slot_name}': {err}"
                ));
            }
            if let Err(err) = deps.journal.remove_all() {
                deps.observer
                    .warn(&format!("dogpaddle: failed to clear idle journal: {err}"));
            }
        }
        if remaining_after_drops == 0 {
            let _ = deps.publications.drop_shared_publication(SHARED_PUBLICATION_NAME); // best-effort
            let _ = deps.journal.remove_all(); // best-effort
        }
        return;
    }
    if summary.runnable_count == 0 {
        // All subscribed views are paused: free Pool Worker RAM while Decoder keeps rolling journal.
        deps.workers.terminate_all_pool_workers();
    }
    if slot_fuse_tripped {
        return;
    }
    let retain_lsn = (!summary.any_uninitialized)
        .then_some(summary.min_checkpoint_lsn)
        .flatten();
    if let Err(err) = deps.journal.gc_segments(retain_lsn, deps.max_journal_bytes) {
        deps.observer
            .warn(&format!("dogpaddle: journal GC warning: {err}"));
    }
}

/// Run a single deterministic Supervisor reconciliation pass.
pub fn reconcile_once<C, H, A, P, J, S, O>(
    deps: &mut SupervisorDeps<'_, C, H, A, P, J, S, O>,
    backoff: &mut ResyncBackoffState,
) where
    C: SupervisorCatalog,
    H: WorkerHost,
    A: SlotAdmin,
    P: PublicationAdmin,
    J: JournalAdmin,
    S: StateStore,
    O: SupervisorObserver,
{
    reconcile_once_at(deps, backoff, Instant::now());
}

fn reconcile_once_at<C, H, A, P, J, S, O>(
    deps: &mut SupervisorDeps<'_, C, H, A, P, J, S, O>,
    backoff: &mut ResyncBackoffState,
    now: Instant,
) where
    C: SupervisorCatalog,
    H: WorkerHost,
    A: SlotAdmin,
    P: PublicationAdmin,
    J: JournalAdmin,
    S: StateStore,
    O: SupervisorObserver,
{
    let entries = match deps.catalog.list_schedule_entries() {
        Ok(e) => e,
        Err(err) => {
            deps.observer
                .warn(&format!("dogpaddle: supervisor catalog scan failed: {err}"));
            return;
        }
    };

    let active_ids: HashSet<i64> = entries.iter().map(|e| e.view_id).collect();
    backoff.prune(&active_ids);
    for stale_id in deps.workers.stale_bootstrap_ids(&active_ids) {
        deps.workers.terminate_bootstrap(stale_id);
    }

    let mut summary = collect_runnable_summary(&entries);
    let union_tables = std::mem::take(&mut summary.union_tables);
    let health = if summary.subscribed_count > 0 {
        reconcile_shared_pipeline(deps, &entries, union_tables, summary.runnable_count > 0)
    } else {
        PipelineHealth::Idle
    };
    let slot_fuse_tripped = health == PipelineHealth::FuseTripped;
    let slot_ok = matches!(deps.catalog.query_slot_confirmed_flush(deps.slot_name), Ok(Some(_)));
    let shared_slot_ready = summary.runnable_count > 0 && health == PipelineHealth::Ready && slot_ok;

    let cap = deps.max_bootstrap_workers.max(1);
    let remaining = entries
        .iter()
        .filter(|e| reconcile_view_entry(deps, e, slot_fuse_tripped, shared_slot_ready, cap, backoff, now))
        .count();
    reconcile_idle_or_gc(deps, &summary, remaining, slot_fuse_tripped);
}

#[cfg(test)]
#[path = "supervisor_tests.rs"]
mod tests;
