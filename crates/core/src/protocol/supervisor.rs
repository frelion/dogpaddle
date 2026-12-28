//! Pure-Rust Sans-I/O Supervisor reconciliation state machine:
//! - Shared Publication synchronization across all runnable streaming tables.
//! - Single shared Decoder BGW lifecycle + PG shared-slot lag safety net.
//! - Fixed `K` resident View Pool Workers (`0..pool_size`, sharded by `view_id % K`).
//! - Bounded one-shot Bootstrap Workers (`0..max_bootstrap_workers`) for cold-start/resync.
//! - Kafka-style rolling local Journal GC (zero slow-view eviction logic).

use std::collections::{BTreeSet, HashSet};

use crate::ports::{
    JournalAdmin, PublicationAdmin, SHARED_PUBLICATION_NAME, SHARED_SLOT_NAME, SlotAdmin,
    StateStore, SupervisorCatalog, ViewStatus, WorkerHost,
};

use super::Lsn;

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
    pub max_slot_lag_bytes: Option<i64>,
    pub max_journal_bytes: u64,
    pub pool_size: usize,
    pub max_bootstrap_workers: usize,
}

/// Run a single deterministic Supervisor reconciliation pass.
pub fn reconcile_once<C, H, A, P, J, S, O>(deps: &mut SupervisorDeps<'_, C, H, A, P, J, S, O>)
where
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
    for stale_id in deps.workers.stale_bootstrap_ids(&active_ids) {
        deps.workers.terminate_bootstrap(stale_id);
    }

    // Step 1: Collect source-table union and minimum checkpoint LSN across runnable views.
    let mut union_tables: BTreeSet<(String, String)> = BTreeSet::new();
    let mut runnable_count = 0usize;
    let mut min_checkpoint_lsn: Option<Lsn> = None;
    let mut any_uninitialized = false;

    for entry in &entries {
        if entry.status.is_runnable() || entry.status == ViewStatus::RefreshRequested {
            runnable_count += 1;
            for t in &entry.source_tables {
                union_tables.insert(t.clone());
            }
            if entry.status == ViewStatus::Active {
                if let Some(cp) = entry.checkpoint_lsn {
                    min_checkpoint_lsn = Some(match min_checkpoint_lsn {
                        Some(cur) => cur.min(cp),
                        None => cp,
                    });
                } else {
                    any_uninitialized = true;
                }
            } else {
                any_uninitialized = true;
            }
        }
    }

    // Step 2: Sync shared publication, check PG slot lag safety net, and keep
    // Decoder + fixed Pool Workers alive while any view is runnable.
    let mut slot_fuse_tripped = false;
    if runnable_count > 0 {
        let tables_vec: Vec<(String, String)> = union_tables.into_iter().collect();
        if let Err(err) = deps
            .publications
            .ensure_shared_publication(SHARED_PUBLICATION_NAME, &tables_vec)
        {
            deps.observer.warn(&format!(
                "dogpaddle: failed to sync shared publication '{SHARED_PUBLICATION_NAME}': {err}"
            ));
        }

        if let Some(limit_bytes) = deps.max_slot_lag_bytes
            && let Ok(Some(lag_bytes)) = deps.catalog.query_slot_lag_bytes(SHARED_SLOT_NAME)
            && lag_bytes > limit_bytes
        {
            slot_fuse_tripped = true;
            let reason = format!(
                "WAL replication slot '{SHARED_SLOT_NAME}' lag ({lag_bytes} bytes) exceeded dogpaddle.max_slot_lag_kb ({} KiB); circuit breaker tripped and shared slot dropped",
                limit_bytes / 1024
            );
            deps.observer.warn(&format!("dogpaddle: {reason}"));
            // Update catalog status BEFORE blocking on worker/decoder termination.
            for entry in &entries {
                if entry.status.is_runnable() {
                    let _ = deps
                        .catalog
                        .set_view_status(entry.view_id, ViewStatus::Error, Some(&reason));
                }
            }
            deps.workers.terminate_decoder();
            deps.workers.terminate_all_pool_workers();
            for entry in &entries {
                if deps.workers.is_bootstrap_running(entry.view_id) {
                    deps.workers.terminate_bootstrap(entry.view_id);
                }
            }
            if let Err(err) = deps.slots.drop_slot_if_exists(SHARED_SLOT_NAME) {
                deps.observer.warn(&format!(
                    "dogpaddle: failed to drop lagging shared slot '{SHARED_SLOT_NAME}': {err}"
                ));
            }
        } else {
            if !deps.workers.is_decoder_running() {
                deps.workers.spawn_decoder();
            }
            for shard_id in 0..deps.pool_size.max(1) {
                if !deps.workers.is_pool_worker_running(shard_id) {
                    deps.workers.spawn_pool_worker(shard_id);
                }
            }
        }
    }

    // Step 3: Reconcile per-view one-shot Bootstrap Workers, drops, and cleanup.
    let mut remaining_after_drops = 0usize;
    let bootstrap_cap = deps.max_bootstrap_workers.max(1);
    for entry in &entries {
        match entry.status {
            ViewStatus::Dropping => {
                deps.workers.terminate_bootstrap(entry.view_id);
                deps.state_store.remove_dir(entry.view_id);
                match deps.catalog.finalize_drop_view_sql(entry) {
                    Ok(()) => deps
                        .observer
                        .log(&format!("dogpaddle: dropped streaming table '{}'", entry.view_name)),
                    Err(err) => {
                        remaining_after_drops += 1;
                        deps.observer.warn(&format!(
                            "dogpaddle: failed to finalize drop for view '{}': {err}",
                            entry.view_name
                        ));
                    }
                }
            }
            ViewStatus::RefreshRequested => {
                remaining_after_drops += 1;
                if slot_fuse_tripped {
                    continue;
                }
                deps.workers.terminate_bootstrap(entry.view_id);
                deps.state_store.remove_dir(entry.view_id);
                let _ = deps.catalog.clear_checkpoint_for_resync(entry.view_id);
                if deps.workers.running_bootstrap_count() < bootstrap_cap {
                    deps.workers.spawn_bootstrap(entry);
                }
            }
            ViewStatus::Initializing | ViewStatus::Resyncing => {
                remaining_after_drops += 1;
                if slot_fuse_tripped {
                    continue;
                }
                if !deps.workers.is_bootstrap_running(entry.view_id)
                    && deps.workers.running_bootstrap_count() < bootstrap_cap
                {
                    deps.workers.spawn_bootstrap(entry);
                }
            }
            ViewStatus::Active => {
                remaining_after_drops += 1;
                // Handled automatically by its shard's resident Pool Worker.
            }
            ViewStatus::Invalid | ViewStatus::Error => {
                remaining_after_drops += 1;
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
            }
        }
    }

    // Step 4: Clean up shared resources when no runnable views remain, or run rolling GC.
    if runnable_count == 0 {
        deps.workers.terminate_all_pool_workers();
        if deps.workers.is_decoder_running() {
            deps.workers.terminate_decoder();
        }
        if remaining_after_drops == 0 {
            if let Ok(Some(_)) = deps.catalog.query_slot_confirmed_flush(SHARED_SLOT_NAME) {
                let _ = deps.slots.drop_slot_if_exists(SHARED_SLOT_NAME);
            }
            let _ = deps
                .publications
                .drop_shared_publication(SHARED_PUBLICATION_NAME);
            let _ = deps.journal.remove_all();
        } else if let Ok(Some(_)) = deps.catalog.query_slot_confirmed_flush(SHARED_SLOT_NAME) {
            let _ = deps.slots.drop_slot_if_exists(SHARED_SLOT_NAME);
        }
    } else if !slot_fuse_tripped {
        let retain_lsn = if any_uninitialized {
            None
        } else {
            min_checkpoint_lsn
        };
        if let Err(err) = deps
            .journal
            .gc_segments(retain_lsn, deps.max_journal_bytes)
        {
            deps.observer
                .warn(&format!("dogpaddle: journal GC warning: {err}"));
        }
    }
}

#[cfg(test)]
#[path = "supervisor_tests.rs"]
mod tests;
