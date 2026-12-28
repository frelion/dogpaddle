//! Pure-Rust Supervisor reconciliation state machine (view lifecycle, stale
//! worker cleanup, orphaned slot GC, and WAL replication slot lag fuse).

use std::collections::HashSet;

use crate::ports::{SlotAdmin, StateStore, SupervisorCatalog, ViewStatus, WorkerHost};

/// Observer hooks decoupling supervisor decisions from PG logging.
pub trait SupervisorObserver {
    fn log(&self, msg: &str);
    fn warn(&self, msg: &str);
}

/// Outer-adapter ports required by one Supervisor reconciliation tick.
pub struct SupervisorDeps<'a, C, H, A, S, O>
where
    C: SupervisorCatalog,
    H: WorkerHost,
    A: SlotAdmin,
    S: StateStore,
    O: SupervisorObserver,
{
    pub catalog: &'a C,
    pub workers: &'a mut H,
    pub slots: &'a A,
    pub state_store: &'a S,
    pub observer: &'a O,
    pub max_slot_lag_bytes: Option<i64>,
}

/// Run a single deterministic Supervisor reconciliation pass.
pub fn reconcile_once<C, H, A, S, O>(deps: &mut SupervisorDeps<'_, C, H, A, S, O>)
where
    C: SupervisorCatalog,
    H: WorkerHost,
    A: SlotAdmin,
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

    for entry in entries {
        match entry.status {
            ViewStatus::Dropping => {
                deps.workers.terminate(entry.view_id);
                if let Err(err) = deps.slots.drop_slot_if_exists(&entry.slot_name) {
                    deps.observer.warn(&format!(
                        "dogpaddle: failed to drop slot '{}' while dropping view '{}': {err}",
                        entry.slot_name, entry.view_name
                    ));
                }
                deps.state_store.remove_dir(entry.view_id);
                match deps.catalog.finalize_drop_view_sql(&entry) {
                    Ok(()) => deps
                        .observer
                        .log(&format!("dogpaddle: dropped streaming table '{}'", entry.view_name)),
                    Err(err) => deps.observer.warn(&format!(
                        "dogpaddle: failed to finalize drop for view '{}': {err}",
                        entry.view_name
                    )),
                }
            }
            ViewStatus::RefreshRequested => {
                deps.workers.terminate(entry.view_id);
                deps.state_store.remove_dir(entry.view_id);
                let _ = deps.catalog.clear_checkpoint_for_resync(entry.view_id);
                deps.workers.spawn(&entry);
            }
            ViewStatus::Initializing | ViewStatus::Active | ViewStatus::Resyncing => {
                if let Some(limit_bytes) = deps.max_slot_lag_bytes
                    && let Ok(Some(lag_bytes)) = deps.catalog.query_slot_lag_bytes(&entry.slot_name)
                    && lag_bytes > limit_bytes
                {
                    let reason = format!(
                        "WAL replication slot '{}' lag ({lag_bytes} bytes) exceeded dogpaddle.max_slot_lag_kb ({} KiB); circuit breaker tripped and slot dropped",
                        entry.slot_name,
                        limit_bytes / 1024
                    );
                    deps.observer.warn(&format!(
                        "dogpaddle: tripping WAL lag circuit breaker for '{}': {reason}",
                        entry.view_name
                    ));
                    let _ = deps
                        .catalog
                        .set_view_status(entry.view_id, ViewStatus::Error, Some(&reason));
                    deps.workers.terminate(entry.view_id);
                    if let Err(err) = deps.slots.drop_slot_if_exists(&entry.slot_name) {
                        deps.observer.warn(&format!(
                            "dogpaddle: failed to drop lagging slot '{}': {err}",
                            entry.slot_name
                        ));
                    }
                    continue;
                }

                if !deps.workers.is_running(entry.view_id) {
                    deps.workers.spawn(&entry);
                }
            }
            ViewStatus::Invalid | ViewStatus::Error => {
                let was_running = deps.workers.is_running(entry.view_id);
                if was_running {
                    deps.observer.log(&format!(
                        "dogpaddle: stopping worker for {} streaming table '{}' and releasing slot '{}'",
                        entry.status.as_str(),
                        entry.view_name,
                        entry.slot_name
                    ));
                    deps.workers.terminate(entry.view_id);
                    let _ = deps.slots.drop_slot_if_exists(&entry.slot_name);
                } else if let Ok(Some(_)) = deps.catalog.query_slot_confirmed_flush(&entry.slot_name)
                {
                    deps.observer.log(&format!(
                        "dogpaddle: dropping orphaned slot '{}' for {} streaming table '{}'",
                        entry.slot_name,
                        entry.status.as_str(),
                        entry.view_name
                    ));
                    let _ = deps.slots.drop_slot_if_exists(&entry.slot_name);
                }
                if entry.status == ViewStatus::Invalid {
                    deps.state_store.remove_dir(entry.view_id);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::path::PathBuf;

    use super::*;
    use crate::ports::ViewScheduleEntry;
    use crate::protocol::Lsn;

    #[derive(Default)]
    struct FakeCatalog {
        entries: Vec<ViewScheduleEntry>,
        lag: Option<i64>,
        orphaned_slot: Option<Lsn>,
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
            Ok(self.orphaned_slot)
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
        running: HashSet<i64>,
        log: Vec<String>,
    }

    impl WorkerHost for FakeWorkers {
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

    fn entry(id: i64, status: ViewStatus) -> ViewScheduleEntry {
        ViewScheduleEntry {
            view_id: id,
            view_name: format!("v{id}"),
            status,
            slot_name: format!("slot_{id}"),
            publication_name: format!("pub_{id}"),
            target_schema: "public".into(),
            target_table: format!("v{id}"),
        }
    }

    #[test]
    fn wal_lag_fuse_trips_and_drops_slot() {
        let cat = FakeCatalog {
            entries: vec![entry(1, ViewStatus::Active)],
            lag: Some(128 * 1024),
            ..Default::default()
        };
        let mut workers = FakeWorkers::default();
        workers.running.insert(1);
        let slots = FakeSlots::default();
        let store = FakeStore::default();
        let mut deps = SupervisorDeps {
            catalog: &cat,
            workers: &mut workers,
            slots: &slots,
            state_store: &store,
            observer: &NoopObs,
            max_slot_lag_bytes: Some(64 * 1024),
        };
        reconcile_once(&mut deps);

        assert!(cat.events.borrow()[0].contains("status:1:error:"));
        assert!(cat.events.borrow()[0].contains("max_slot_lag_kb"));
        assert!(cat.events.borrow()[0].contains("circuit breaker"));
        assert_eq!(workers.log, vec!["term:1"]);
        assert_eq!(*slots.dropped.borrow(), vec!["slot_1"]);
    }

    #[test]
    fn drop_refresh_and_invalid_cleanup() {
        let cat = FakeCatalog {
            entries: vec![
                entry(1, ViewStatus::Dropping),
                entry(2, ViewStatus::RefreshRequested),
                entry(3, ViewStatus::Invalid),
            ],
            orphaned_slot: Some(Lsn(10)),
            ..Default::default()
        };
        let mut workers = FakeWorkers::default();
        workers.running.extend([1, 2, 99]);
        let slots = FakeSlots::default();
        let store = FakeStore::default();
        let mut deps = SupervisorDeps {
            catalog: &cat,
            workers: &mut workers,
            slots: &slots,
            state_store: &store,
            observer: &NoopObs,
            max_slot_lag_bytes: None,
        };
        reconcile_once(&mut deps);

        assert!(workers.log.contains(&"term:99".to_string()));
        assert!(workers.log.contains(&"term:1".to_string()));
        assert!(workers.log.contains(&"term:2".to_string()));
        assert!(workers.log.contains(&"spawn:2".to_string()));
        assert_eq!(*slots.dropped.borrow(), vec!["slot_1", "slot_3"]);
        assert_eq!(*store.removed.borrow(), vec![1, 2, 3]);
        assert!(cat.events.borrow().contains(&"finalize_drop:1".to_string()));
        assert!(cat.events.borrow().contains(&"clear:2".to_string()));
    }
}
