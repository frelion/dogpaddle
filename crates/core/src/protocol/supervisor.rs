//! Pure-Rust Supervisor reconciliation state machine:
//! - Shared Publication synchronization across all runnable streaming tables.
//! - Single shared Decoder BGW lifecycle + PG shared-slot lag safety net.
//! - Independent per-view Worker BGW lifecycle (`Initializing`, `Active`,
//!   `RefreshRequested`, `Invalid`, `Error`, `Dropping`).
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
    for stale_id in deps.workers.stale_ids(&active_ids) {
        deps.workers.terminate(stale_id);
    }

    // Step 1: Collect the union of source tables and minimum checkpoint LSN across
    // all runnable views (`Initializing | Active | Resyncing | RefreshRequested`).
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

    // Step 2: Synchronize the shared publication BEFORE spawning Decoder or View Workers
    // so any cold-start snapshot consistent_point is guaranteed to see future commits.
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

        // Safety net: if the shared PG slot itself lags past `max_slot_lag_bytes`
        // (e.g. Decoder stuck/unhealthy), trip the circuit breaker to protect `pg_wal`.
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
            for entry in &entries {
                if entry.status.is_runnable() {
                    let _ = deps
                        .catalog
                        .set_view_status(entry.view_id, ViewStatus::Error, Some(&reason));
                }
            }
            deps.workers.terminate_decoder();
            for entry in &entries {
                if entry.status.is_runnable() {
                    deps.workers.terminate(entry.view_id);
                }
            }
            if let Err(err) = deps.slots.drop_slot_if_exists(SHARED_SLOT_NAME) {
                deps.observer.warn(&format!(
                    "dogpaddle: failed to drop lagging shared slot '{SHARED_SLOT_NAME}': {err}"
                ));
            }
        } else if !deps.workers.is_decoder_running() {
            deps.workers.spawn_decoder();
        }
    }

    // Step 3: Reconcile each view's independent Worker lifecycle.
    let mut remaining_after_drops = 0usize;
    for entry in &entries {
        match entry.status {
            ViewStatus::Dropping => {
                deps.workers.terminate(entry.view_id);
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
                deps.workers.terminate(entry.view_id);
                deps.state_store.remove_dir(entry.view_id);
                let _ = deps.catalog.clear_checkpoint_for_resync(entry.view_id);
                deps.workers.spawn(entry);
            }
            ViewStatus::Initializing | ViewStatus::Active | ViewStatus::Resyncing => {
                remaining_after_drops += 1;
                if slot_fuse_tripped {
                    continue;
                }
                if !deps.workers.is_running(entry.view_id) {
                    deps.workers.spawn(entry);
                }
            }
            ViewStatus::Invalid | ViewStatus::Error => {
                remaining_after_drops += 1;
                if deps.workers.is_running(entry.view_id) {
                    deps.observer.log(&format!(
                        "dogpaddle: stopping worker for {} streaming table '{}'",
                        entry.status.as_str(),
                        entry.view_name
                    ));
                    deps.workers.terminate(entry.view_id);
                }
                if entry.status == ViewStatus::Invalid {
                    deps.state_store.remove_dir(entry.view_id);
                }
            }
        }
    }

    // Step 4: Clean up shared resources when no runnable views remain, or run
    // Kafka-style rolling Journal GC while views are active.
    if runnable_count == 0 {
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
            // All remaining views are Invalid/Error: release the shared PG slot so
            // `pg_wal` is never pinned while no runnable views exist.
            let _ = deps.slots.drop_slot_if_exists(SHARED_SLOT_NAME);
        }
    } else if !slot_fuse_tripped {
        // When a view is initializing/resyncing, don't eagerly trim by checkpoint_lsn,
        // only enforce the hard rolling `max_journal_bytes` cap.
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
mod tests {
    use std::cell::RefCell;
    use std::path::PathBuf;

    use super::*;
    use crate::ports::{JournalGcReport, ViewScheduleEntry};

    #[derive(Default)]
    struct FakeCatalog {
        entries: Vec<ViewScheduleEntry>,
        lag: Option<i64>,
        shared_slot_exists: Option<Lsn>,
        events: RefCell<Vec<String>>,
    }

    impl SupervisorCatalog for FakeCatalog {
        fn list_schedule_entries(&self) -> Result<Vec<ViewScheduleEntry>, String> {
            Ok(self.entries.clone())
        }
        fn clear_checkpoint_for_resync(&self, view_id: i64) -> Result<(), String> {
            self.events.borrow_mut().push(format!("clear:{view_id}"));
            Ok(())
        }
        fn set_view_status(
            &self,
            view_id: i64,
            status: ViewStatus,
            err: Option<&str>,
        ) -> Result<(), String> {
            self.events
                .borrow_mut()
                .push(format!("status:{view_id}:{}:{}", status.as_str(), err.unwrap_or("")));
            Ok(())
        }
        fn query_slot_confirmed_flush(&self, _slot: &str) -> Result<Option<Lsn>, String> {
            Ok(self.shared_slot_exists)
        }
        fn query_slot_lag_bytes(&self, _slot: &str) -> Result<Option<i64>, String> {
            Ok(self.lag)
        }
        fn finalize_drop_view_sql(&self, entry: &ViewScheduleEntry) -> Result<(), String> {
            self.events
                .borrow_mut()
                .push(format!("finalize_drop:{}", entry.view_id));
            Ok(())
        }
    }

    #[derive(Default)]
    struct FakeWorkers {
        decoder: bool,
        running: HashSet<i64>,
        log: Vec<String>,
    }

    impl WorkerHost for FakeWorkers {
        fn is_decoder_running(&mut self) -> bool {
            self.decoder
        }
        fn spawn_decoder(&mut self) {
            self.decoder = true;
            self.log.push("spawn_decoder".to_string());
        }
        fn terminate_decoder(&mut self) {
            if self.decoder {
                self.decoder = false;
                self.log.push("term_decoder".to_string());
            }
        }
        fn stale_ids(&self, active_ids: &HashSet<i64>) -> Vec<i64> {
            self.running.difference(active_ids).copied().collect()
        }
        fn is_running(&mut self, view_id: i64) -> bool {
            self.running.contains(&view_id)
        }
        fn spawn(&mut self, entry: &ViewScheduleEntry) {
            self.running.insert(entry.view_id);
            self.log.push(format!("spawn:{}", entry.view_id));
        }
        fn terminate(&mut self, view_id: i64) {
            if self.running.remove(&view_id) {
                self.log.push(format!("term:{view_id}"));
            }
        }
    }

    #[derive(Default)]
    struct FakeSlots {
        dropped: RefCell<Vec<String>>,
    }
    impl SlotAdmin for FakeSlots {
        fn drop_slot_if_exists(&self, slot: &str) -> Result<(), String> {
            self.dropped.borrow_mut().push(slot.to_string());
            Ok(())
        }
    }

    #[derive(Default)]
    struct FakePubs {
        synced: RefCell<Vec<Vec<(String, String)>>>,
        dropped: RefCell<Vec<String>>,
    }
    impl PublicationAdmin for FakePubs {
        fn ensure_shared_publication(
            &self,
            _pub_name: &str,
            tables: &[(String, String)],
        ) -> Result<(), String> {
            self.synced.borrow_mut().push(tables.to_vec());
            Ok(())
        }
        fn drop_shared_publication(&self, pub_name: &str) -> Result<(), String> {
            self.dropped.borrow_mut().push(pub_name.to_string());
            Ok(())
        }
    }

    #[derive(Default)]
    struct FakeJournalAdmin {
        gc_calls: RefCell<Vec<(Option<Lsn>, u64)>>,
        removed_all: RefCell<bool>,
    }
    impl JournalAdmin for FakeJournalAdmin {
        fn gc_segments(
            &self,
            min_retained_lsn: Option<Lsn>,
            max_journal_bytes: u64,
        ) -> Result<JournalGcReport, String> {
            self.gc_calls
                .borrow_mut()
                .push((min_retained_lsn, max_journal_bytes));
            Ok(JournalGcReport::default())
        }
        fn remove_all(&self) -> Result<(), String> {
            *self.removed_all.borrow_mut() = true;
            Ok(())
        }
    }

    #[derive(Default)]
    struct FakeStore {
        removed: RefCell<Vec<i64>>,
    }
    impl StateStore for FakeStore {
        fn view_dir(&self, view_id: i64) -> PathBuf {
            PathBuf::from(format!("/fake/view_{view_id}"))
        }
        fn dir_exists(&self, _view_id: i64) -> bool {
            true
        }
        fn prepare_clean_dir(&self, view_id: i64) -> Result<PathBuf, String> {
            Ok(self.view_dir(view_id))
        }
        fn remove_dir(&self, view_id: i64) {
            self.removed.borrow_mut().push(view_id);
        }
    }

    struct NoopObs;
    impl SupervisorObserver for NoopObs {
        fn log(&self, _msg: &str) {}
        fn warn(&self, _msg: &str) {}
    }

    fn entry(id: i64, status: ViewStatus, cp: Option<Lsn>, tables: &[&str]) -> ViewScheduleEntry {
        ViewScheduleEntry {
            view_id: id,
            view_name: format!("v{id}"),
            status,
            target_schema: "public".to_string(),
            target_table: format!("v{id}"),
            checkpoint_lsn: cp,
            source_tables: tables
                .iter()
                .map(|t| ("public".to_string(), (*t).to_string()))
                .collect(),
        }
    }

    #[test]
    fn shared_decoder_publication_and_rolling_journal_gc() {
        let cat = FakeCatalog {
            entries: vec![
                entry(1, ViewStatus::Active, Some(Lsn(300)), &["orders"]),
                entry(2, ViewStatus::Active, Some(Lsn(200)), &["customers", "orders"]),
            ],
            ..Default::default()
        };
        let mut workers = FakeWorkers::default();
        let slots = FakeSlots::default();
        let pubs = FakePubs::default();
        let journal = FakeJournalAdmin::default();
        let store = FakeStore::default();
        let obs = NoopObs;

        let mut deps = SupervisorDeps {
            catalog: &cat,
            workers: &mut workers,
            slots: &slots,
            publications: &pubs,
            journal: &journal,
            state_store: &store,
            observer: &obs,
            max_slot_lag_bytes: None,
            max_journal_bytes: 64 * 1024 * 1024,
        };
        reconcile_once(&mut deps);

        assert_eq!(
            pubs.synced.borrow()[0],
            vec![
                ("public".to_string(), "customers".to_string()),
                ("public".to_string(), "orders".to_string()),
            ]
        );
        assert!(workers.decoder);
        assert!(workers.running.contains(&1));
        assert!(workers.running.contains(&2));
        // Rolling GC retains min(300, 200) = 200
        assert_eq!(
            journal.gc_calls.borrow().as_slice(),
            &[(Some(Lsn(200)), 64 * 1024 * 1024)]
        );
    }

    #[test]
    fn drop_last_view_cleans_shared_slot_publication_and_journal() {
        let cat = FakeCatalog {
            entries: vec![entry(1, ViewStatus::Dropping, Some(Lsn(100)), &["orders"])],
            shared_slot_exists: Some(Lsn(100)),
            ..Default::default()
        };
        let mut workers = FakeWorkers {
            decoder: true,
            running: HashSet::from([1]),
            log: Vec::new(),
        };
        let slots = FakeSlots::default();
        let pubs = FakePubs::default();
        let journal = FakeJournalAdmin::default();
        let store = FakeStore::default();
        let obs = NoopObs;

        let mut deps = SupervisorDeps {
            catalog: &cat,
            workers: &mut workers,
            slots: &slots,
            publications: &pubs,
            journal: &journal,
            state_store: &store,
            observer: &obs,
            max_slot_lag_bytes: None,
            max_journal_bytes: 1024,
        };
        reconcile_once(&mut deps);

        assert!(!workers.decoder);
        assert!(workers.running.is_empty());
        assert_eq!(slots.dropped.borrow().as_slice(), &[SHARED_SLOT_NAME]);
        assert_eq!(pubs.dropped.borrow().as_slice(), &[SHARED_PUBLICATION_NAME]);
        assert!(*journal.removed_all.borrow());
        assert_eq!(store.removed.borrow().as_slice(), &[1]);
    }

    #[test]
    fn wal_lag_fuse_trips_on_shared_slot() {
        let cat = FakeCatalog {
            entries: vec![entry(1, ViewStatus::Active, Some(Lsn(100)), &["orders"])],
            lag: Some(8 * 1024 * 1024),
            ..Default::default()
        };
        let mut workers = FakeWorkers {
            decoder: true,
            running: HashSet::from([1]),
            log: Vec::new(),
        };
        let slots = FakeSlots::default();
        let pubs = FakePubs::default();
        let journal = FakeJournalAdmin::default();
        let store = FakeStore::default();
        let obs = NoopObs;

        let mut deps = SupervisorDeps {
            catalog: &cat,
            workers: &mut workers,
            slots: &slots,
            publications: &pubs,
            journal: &journal,
            state_store: &store,
            observer: &obs,
            max_slot_lag_bytes: Some(1024 * 1024),
            max_journal_bytes: 64 * 1024 * 1024,
        };
        reconcile_once(&mut deps);

        assert!(!workers.decoder);
        assert!(workers.running.is_empty());
        assert_eq!(slots.dropped.borrow().as_slice(), &[SHARED_SLOT_NAME]);
        assert!(cat.events.borrow().iter().any(|e| e.starts_with("status:1:error:")));
    }
}
