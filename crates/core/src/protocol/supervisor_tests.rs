//! Unit tests for the Supervisor reconciliation state machine (fixed Pool Workers,
//! throttled Bootstrap Workers, rolling Journal GC, and shared slot lag fuse).

use std::cell::RefCell;
use std::path::PathBuf;

use super::*;
use crate::ports::{JournalGcReport, SHARED_SLOT_NAME, ViewScheduleEntry};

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
    fn invalidate_paused_checkpoint(&self, view_id: i64) -> Result<(), String> {
        self.events
            .borrow_mut()
            .push(format!("invalidate_paused:{view_id}"));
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
    pools: HashSet<usize>,
    bootstraps: HashSet<i64>,
}

impl WorkerHost for FakeWorkers {
    fn is_decoder_running(&mut self) -> bool {
        self.decoder
    }
    fn spawn_decoder(&mut self) {
        self.decoder = true;
    }
    fn terminate_decoder(&mut self) {
        self.decoder = false;
    }
    fn is_pool_worker_running(&mut self, shard_id: usize) -> bool {
        self.pools.contains(&shard_id)
    }
    fn spawn_pool_worker(&mut self, shard_id: usize) {
        self.pools.insert(shard_id);
    }
    fn terminate_all_pool_workers(&mut self) {
        self.pools.clear();
    }
    fn stale_bootstrap_ids(&self, active_ids: &HashSet<i64>) -> Vec<i64> {
        self.bootstraps.difference(active_ids).copied().collect()
    }
    fn running_bootstrap_count(&mut self) -> usize {
        self.bootstraps.len()
    }
    fn is_bootstrap_running(&mut self, view_id: i64) -> bool {
        self.bootstraps.contains(&view_id)
    }
    fn spawn_bootstrap(&mut self, entry: &ViewScheduleEntry) {
        self.bootstraps.insert(entry.view_id);
    }
    fn terminate_bootstrap(&mut self, view_id: i64) {
        self.bootstraps.remove(&view_id);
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
    fail_sync: RefCell<bool>,
    synced: RefCell<Vec<Vec<(String, String)>>>,
    dropped: RefCell<Vec<String>>,
}
impl PublicationAdmin for FakePubs {
    fn ensure_shared_publication(
        &self,
        _pub_name: &str,
        tables: &[(String, String)],
    ) -> Result<(), String> {
        if *self.fail_sync.borrow() {
            return Err("simulated ALTER PUBLICATION lock failure".to_string());
        }
        self.synced.borrow_mut().push(tables.to_vec());
        Ok(())
    }
    fn verify_tables_published(
        &self,
        _pub_name: &str,
        _tables: &[(String, String)],
    ) -> Result<(), String> {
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
fn pool_workers_fixed_size_and_bootstrap_throttled() {
    let cat = FakeCatalog {
        entries: vec![
            entry(1, ViewStatus::Active, Some(Lsn(300)), &["orders"]),
            entry(2, ViewStatus::Initializing, None, &["orders"]),
            entry(3, ViewStatus::Initializing, None, &["customers"]),
            entry(4, ViewStatus::Initializing, None, &["events"]),
        ],
        shared_slot_exists: Some(Lsn(100)),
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
        slot_name: SHARED_SLOT_NAME,
        max_slot_lag_bytes: None,
        max_journal_bytes: 64 * 1024 * 1024,
        pool_size: 2,
        max_bootstrap_workers: 2,
    };
    reconcile_once(&mut deps, &mut ResyncBackoffState::default());

    assert!(workers.decoder);
    assert_eq!(workers.pools, HashSet::from([0, 1]));
    // Only 2 of the 3 initializing views should launch concurrently.
    assert_eq!(workers.bootstraps.len(), 2);
    assert_eq!(
        journal.gc_calls.borrow().as_slice(),
        &[(None, 64 * 1024 * 1024)]
    );
}

#[test]
fn bootstrap_waits_for_shared_slot_before_spawning() {
    let mut cat = FakeCatalog {
        entries: vec![
            entry(1, ViewStatus::Initializing, None, &["orders"]),
            entry(2, ViewStatus::Initializing, None, &["customers"]),
            entry(3, ViewStatus::Initializing, None, &["events"]),
        ],
        shared_slot_exists: None,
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
        slot_name: SHARED_SLOT_NAME,
        max_slot_lag_bytes: None,
        max_journal_bytes: 64 * 1024 * 1024,
        pool_size: 2,
        max_bootstrap_workers: 2,
    };
    reconcile_once(&mut deps, &mut ResyncBackoffState::default());

    assert!(workers.decoder);
    assert_eq!(workers.pools, HashSet::from([0, 1]));
    assert!(workers.bootstraps.is_empty());

    cat.shared_slot_exists = Some(Lsn(100));
    let mut deps = SupervisorDeps {
        catalog: &cat,
        workers: &mut workers,
        slots: &slots,
        publications: &pubs,
        journal: &journal,
        state_store: &store,
        observer: &obs,
        slot_name: SHARED_SLOT_NAME,
        max_slot_lag_bytes: None,
        max_journal_bytes: 64 * 1024 * 1024,
        pool_size: 2,
        max_bootstrap_workers: 2,
    };
    reconcile_once(&mut deps, &mut ResyncBackoffState::default());

    assert_eq!(workers.bootstraps.len(), 2);
}

#[test]
fn drop_last_view_cleans_pool_decoder_slot_pub_and_journal() {
    let cat = FakeCatalog {
        entries: vec![entry(1, ViewStatus::Dropping, Some(Lsn(100)), &["orders"])],
        shared_slot_exists: Some(Lsn(100)),
        ..Default::default()
    };
    let mut workers = FakeWorkers {
        decoder: true,
        pools: HashSet::from([0, 1]),
        bootstraps: HashSet::from([1]),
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
        slot_name: SHARED_SLOT_NAME,
        max_slot_lag_bytes: None,
        max_journal_bytes: 1024,
        pool_size: 2,
        max_bootstrap_workers: 2,
    };
    reconcile_once(&mut deps, &mut ResyncBackoffState::default());

    assert!(!workers.decoder);
    assert!(workers.pools.is_empty());
    assert!(workers.bootstraps.is_empty());
    assert_eq!(slots.dropped.borrow().as_slice(), &[SHARED_SLOT_NAME]);
    assert_eq!(pubs.dropped.borrow().as_slice(), &[SHARED_PUBLICATION_NAME]);
    assert!(*journal.removed_all.borrow());
    assert_eq!(store.removed.borrow().as_slice(), &[1]);
}

#[test]
fn wal_lag_fuse_stops_decoder_pools_and_bootstraps() {
    let cat = FakeCatalog {
        entries: vec![
            entry(1, ViewStatus::Active, Some(Lsn(100)), &["orders"]),
            entry(2, ViewStatus::Resyncing, None, &["orders"]),
        ],
        lag: Some(8 * 1024 * 1024),
        ..Default::default()
    };
    let mut workers = FakeWorkers {
        decoder: true,
        pools: HashSet::from([0, 1]),
        bootstraps: HashSet::from([2]),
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
        slot_name: SHARED_SLOT_NAME,
        max_slot_lag_bytes: Some(1024 * 1024),
        max_journal_bytes: 64 * 1024 * 1024,
        pool_size: 2,
        max_bootstrap_workers: 2,
    };
    reconcile_once(&mut deps, &mut ResyncBackoffState::default());

    assert!(!workers.decoder);
    assert!(workers.pools.is_empty());
    assert!(workers.bootstraps.is_empty());
    assert_eq!(slots.dropped.borrow().as_slice(), &[SHARED_SLOT_NAME]);
    assert!(cat.events.borrow().iter().any(|e| e.starts_with("status:1:error:")));
    assert!(cat.events.borrow().iter().any(|e| e.starts_with("status:2:error:")));
}

#[test]
fn resync_backoff_delays_retries_and_trips_error_after_five_failures() {
    let cat = FakeCatalog {
        entries: vec![entry(1, ViewStatus::Resyncing, None, &["orders"])],
        shared_slot_exists: Some(Lsn(100)),
        ..Default::default()
    };
    let mut workers = FakeWorkers::default();
    let slots = FakeSlots::default();
    let pubs = FakePubs::default();
    let journal = FakeJournalAdmin::default();
    let store = FakeStore::default();
    let obs = NoopObs;
    let mut backoff = ResyncBackoffState::default();
    let t0 = Instant::now();

    let tick = |workers: &mut FakeWorkers, backoff: &mut ResyncBackoffState, offset_ms: u64| {
        let mut deps = SupervisorDeps {
            catalog: &cat,
            workers,
            slots: &slots,
            publications: &pubs,
            journal: &journal,
            state_store: &store,
            observer: &obs,
            slot_name: SHARED_SLOT_NAME,
        max_slot_lag_bytes: None,
            max_journal_bytes: 64 * 1024 * 1024,
            pool_size: 2,
            max_bootstrap_workers: 2,
        };
        reconcile_once_at(&mut deps, backoff, t0 + Duration::from_millis(offset_ms));
    };

    // Delays after attempts 1..=5 are 1s, 2s, 4s, 8s, 16s -> spawn times 0, 1, 3, 7, 15s; exhausts at 31s.
    let mut spawns = Vec::new();
    for &ms in &[0, 500, 1_000, 2_900, 3_000, 6_900, 7_000, 14_900, 15_000, 30_900] {
        tick(&mut workers, &mut backoff, ms);
        if workers.bootstraps.remove(&1) {
            spawns.push(ms);
        }
    }
    assert_eq!(spawns, vec![0, 1_000, 3_000, 7_000, 15_000]);
    assert!(cat.events.borrow().is_empty());

    tick(&mut workers, &mut backoff, 31_000);
    assert!(workers.bootstraps.is_empty());
    assert!(
        cat.events
            .borrow()
            .iter()
            .any(|e| e.starts_with("status:1:error:automatic resync failed after 5"))
    );
}

#[test]
fn manual_refresh_resets_resync_backoff_immediately() {
    let mut cat = FakeCatalog {
        entries: vec![entry(1, ViewStatus::Resyncing, None, &["orders"])],
        shared_slot_exists: Some(Lsn(100)),
        ..Default::default()
    };
    let mut workers = FakeWorkers::default();
    let slots = FakeSlots::default();
    let pubs = FakePubs::default();
    let journal = FakeJournalAdmin::default();
    let store = FakeStore::default();
    let obs = NoopObs;
    let mut backoff = ResyncBackoffState::default();
    let t0 = Instant::now();

    let run = |cat: &FakeCatalog, workers: &mut FakeWorkers, backoff: &mut ResyncBackoffState, ms: u64| {
        let mut deps = SupervisorDeps {
            catalog: cat,
            workers,
            slots: &slots,
            publications: &pubs,
            journal: &journal,
            state_store: &store,
            observer: &obs,
            slot_name: SHARED_SLOT_NAME,
        max_slot_lag_bytes: None,
            max_journal_bytes: 64 * 1024 * 1024,
            pool_size: 2,
            max_bootstrap_workers: 2,
        };
        reconcile_once_at(&mut deps, backoff, t0 + Duration::from_millis(ms));
    };

    run(&cat, &mut workers, &mut backoff, 0);
    assert!(workers.bootstraps.remove(&1));

    // Still inside 1s cooldown: resync must NOT spawn.
    run(&cat, &mut workers, &mut backoff, 200);
    assert!(!workers.bootstraps.contains(&1));

    // Manual refresh clears backoff and spawns immediately.
    cat.entries = vec![entry(1, ViewStatus::RefreshRequested, None, &["orders"])];
    run(&cat, &mut workers, &mut backoff, 250);
    assert!(workers.bootstraps.contains(&1));
}

#[test]
fn partial_pause_keeps_subscription_and_retains_checkpoint() {
    let cat = FakeCatalog {
        entries: vec![
            entry(1, ViewStatus::Active, Some(Lsn(500)), &["orders"]),
            entry(2, ViewStatus::Paused, Some(Lsn(100)), &["exclusives"]),
            entry(3, ViewStatus::Paused, None, &["cold_only"]),
        ],
        shared_slot_exists: Some(Lsn(500)),
        ..Default::default()
    };
    let mut workers = FakeWorkers {
        decoder: true,
        pools: HashSet::from([0, 1]),
        bootstraps: HashSet::from([2]),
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
        slot_name: SHARED_SLOT_NAME,
        max_slot_lag_bytes: None,
        max_journal_bytes: 64 * 1024 * 1024,
        pool_size: 2,
        max_bootstrap_workers: 2,
    };
    reconcile_once(&mut deps, &mut ResyncBackoffState::default());

    assert!(workers.decoder);
    assert!(!workers.bootstraps.contains(&2));
    assert!(store.removed.borrow().is_empty());
    let synced = pubs.synced.borrow();
    assert!(synced[0].contains(&("public".to_string(), "orders".to_string())));
    assert!(synced[0].contains(&("public".to_string(), "exclusives".to_string())));
    assert!(synced[0].contains(&("public".to_string(), "cold_only".to_string())));
    drop(synced);
    // View 2 (cp=100) pins Pass 1 retention; View 3 (paused, cp=None) does NOT suppress retain_lsn.
    assert_eq!(journal.gc_calls.borrow().as_slice(), &[(Some(Lsn(100)), 64 * 1024 * 1024)]);

    // When only View 3 (paused, cp=None) and View 1 (active, cp=500) exist, retain_lsn is Some(500).
    let cat2 = FakeCatalog {
        entries: vec![
            entry(1, ViewStatus::Active, Some(Lsn(500)), &["orders"]),
            entry(3, ViewStatus::Paused, None, &["cold_only"]),
        ],
        shared_slot_exists: Some(Lsn(500)),
        ..Default::default()
    };
    let journal2 = FakeJournalAdmin::default();
    let mut deps2 = SupervisorDeps {
        catalog: &cat2,
        workers: &mut workers,
        slots: &slots,
        publications: &pubs,
        journal: &journal2,
        state_store: &store,
        observer: &obs,
        slot_name: SHARED_SLOT_NAME,
        max_slot_lag_bytes: None,
        max_journal_bytes: 64 * 1024 * 1024,
        pool_size: 2,
        max_bootstrap_workers: 2,
    };
    reconcile_once(&mut deps2, &mut ResyncBackoffState::default());
    assert_eq!(journal2.gc_calls.borrow().as_slice(), &[(Some(Lsn(500)), 64 * 1024 * 1024)]);
}

#[test]
fn all_paused_stops_pools_keeps_decoder_and_slot_and_runs_gc() {
    let cat = FakeCatalog {
        entries: vec![entry(2, ViewStatus::Paused, Some(Lsn(100)), &["orders"])],
        shared_slot_exists: Some(Lsn(100)),
        ..Default::default()
    };
    let mut workers = FakeWorkers {
        decoder: true,
        pools: HashSet::from([0, 1]),
        bootstraps: HashSet::from([2]),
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
        slot_name: SHARED_SLOT_NAME,
        max_slot_lag_bytes: None,
        max_journal_bytes: 64 * 1024 * 1024,
        pool_size: 2,
        max_bootstrap_workers: 2,
    };
    reconcile_once(&mut deps, &mut ResyncBackoffState::default());

    assert!(workers.decoder);
    assert!(workers.pools.is_empty());
    assert!(workers.bootstraps.is_empty());
    assert!(slots.dropped.borrow().is_empty());
    assert!(pubs.dropped.borrow().is_empty());
    assert!(!*journal.removed_all.borrow());
    assert!(store.removed.borrow().is_empty());
    assert_eq!(journal.gc_calls.borrow().as_slice(), &[(Some(Lsn(100)), 64 * 1024 * 1024)]);
}

#[test]
fn wal_lag_fuse_invalidates_paused_checkpoint_and_clears_journal() {
    let cat = FakeCatalog {
        entries: vec![
            entry(1, ViewStatus::Active, Some(Lsn(100)), &["orders"]),
            entry(2, ViewStatus::Paused, Some(Lsn(50)), &["exclusives"]),
        ],
        lag: Some(8 * 1024 * 1024),
        ..Default::default()
    };
    let mut workers = FakeWorkers {
        decoder: true,
        pools: HashSet::from([0, 1]),
        bootstraps: HashSet::new(),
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
        slot_name: SHARED_SLOT_NAME,
        max_slot_lag_bytes: Some(1024 * 1024),
        max_journal_bytes: 64 * 1024 * 1024,
        pool_size: 2,
        max_bootstrap_workers: 2,
    };
    reconcile_once(&mut deps, &mut ResyncBackoffState::default());

    assert!(!workers.decoder);
    assert!(workers.pools.is_empty());
    assert_eq!(slots.dropped.borrow().as_slice(), &[SHARED_SLOT_NAME]);
    assert!(*journal.removed_all.borrow());
    assert_eq!(store.removed.borrow().as_slice(), &[2]);
    assert!(cat.events.borrow().contains(&"invalidate_paused:2".to_string()));
}

#[test]
fn publication_sync_failure_blocks_bootstrap_spawn_until_recovered() {
    let cat = FakeCatalog {
        entries: vec![
            entry(1, ViewStatus::Active, Some(Lsn(100)), &["orders"]),
            entry(2, ViewStatus::Initializing, None, &["new_table"]),
        ],
        shared_slot_exists: Some(Lsn(100)),
        ..Default::default()
    };
    let mut workers = FakeWorkers::default();
    let slots = FakeSlots::default();
    let pubs = FakePubs {
        fail_sync: RefCell::new(true),
        ..Default::default()
    };
    let journal = FakeJournalAdmin::default();
    let store = FakeStore::default();
    let obs = NoopObs;
    let mut backoff = ResyncBackoffState::default();

    {
        let mut deps = SupervisorDeps {
            catalog: &cat,
            workers: &mut workers,
            slots: &slots,
            publications: &pubs,
            journal: &journal,
            state_store: &store,
            observer: &obs,
            slot_name: SHARED_SLOT_NAME,
            max_slot_lag_bytes: None,
            max_journal_bytes: 64 * 1024 * 1024,
            pool_size: 2,
            max_bootstrap_workers: 2,
        };
        reconcile_once(&mut deps, &mut backoff);
    }
    assert!(workers.decoder);
    assert_eq!(workers.pools, HashSet::from([0, 1]));
    assert!(
        workers.bootstraps.is_empty(),
        "bootstrap must not spawn before publication sync succeeds"
    );

    *pubs.fail_sync.borrow_mut() = false;
    {
        let mut deps = SupervisorDeps {
            catalog: &cat,
            workers: &mut workers,
            slots: &slots,
            publications: &pubs,
            journal: &journal,
            state_store: &store,
            observer: &obs,
            slot_name: SHARED_SLOT_NAME,
            max_slot_lag_bytes: None,
            max_journal_bytes: 64 * 1024 * 1024,
            pool_size: 2,
            max_bootstrap_workers: 2,
        };
        reconcile_once(&mut deps, &mut backoff);
    }
    assert_eq!(workers.bootstraps, HashSet::from([2]));
}


