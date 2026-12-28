use std::cell::RefCell;
use std::collections::VecDeque;
use std::path::PathBuf;

use uuid::Uuid;

use super::*;
use crate::plan::{ColumnSpec, LogicalPlan, PlanNode, SourceTableSpec};
use crate::ports::{CheckpointInfo, SlotSnapshot};
use crate::types::{PgType, Row, Value};

fn sample_plan() -> LogicalPlan {
    LogicalPlan {
        sources: vec![SourceTableSpec {
            source_id: 0,
            relid: 100,
            schema: "public".into(),
            table: "items".into(),
            columns: vec![ColumnSpec {
                name: "id".into(),
                pg_type: PgType::Int8,
            }],
            pk_col_indices: Some(vec![0]),
        }],
        output_columns: vec![ColumnSpec {
            name: "id".into(),
            pg_type: PgType::Int8,
        }],
        root: PlanNode::Scan { source_id: 0 },
    }
}

fn encode_relation(rel_id: u32, col_oid: u32) -> Vec<u8> {
    let mut b = vec![b'R'];
    b.extend_from_slice(&rel_id.to_be_bytes());
    b.extend_from_slice(b"public\0items\0");
    b.push(b'd');
    b.extend_from_slice(&1u16.to_be_bytes());
    b.push(1);
    b.extend_from_slice(b"id\0");
    b.extend_from_slice(&col_oid.to_be_bytes());
    b.extend_from_slice(&(-1i32).to_be_bytes());
    b
}

fn encode_begin(lsn: u64) -> Vec<u8> {
    let mut b = vec![b'B'];
    b.extend_from_slice(&lsn.to_be_bytes());
    b.extend_from_slice(&0i64.to_be_bytes());
    b.extend_from_slice(&1u32.to_be_bytes());
    b
}

fn encode_insert(rel_id: u32, id_text: &str) -> Vec<u8> {
    let mut b = vec![b'I'];
    b.extend_from_slice(&rel_id.to_be_bytes());
    b.push(b'N');
    b.extend_from_slice(&1u16.to_be_bytes());
    b.push(b't');
    b.extend_from_slice(&(id_text.len() as u32).to_be_bytes());
    b.extend_from_slice(id_text.as_bytes());
    b
}

fn encode_commit(end_lsn: u64) -> Vec<u8> {
    let mut b = vec![b'C', 0u8];
    b.extend_from_slice(&end_lsn.to_be_bytes());
    b.extend_from_slice(&end_lsn.to_be_bytes());
    b.extend_from_slice(&0i64.to_be_bytes());
    b
}

fn encode_truncate(rel_id: u32) -> Vec<u8> {
    let mut b = vec![b'T'];
    b.extend_from_slice(&1u32.to_be_bytes());
    b.push(0);
    b.extend_from_slice(&rel_id.to_be_bytes());
    b
}

struct SeqEngineFactory<'a> {
    trace: &'a RefCell<Vec<String>>,
    init_cp_seen: &'a RefCell<Vec<Option<Uuid>>>,
}

struct SeqEngine<'a> {
    trace: &'a RefCell<Vec<String>>,
    next_cp: RefCell<u128>,
}

impl ComputeEngine for SeqEngine<'_> {
    fn step(&self, mutations: Vec<(usize, SourceMutation)>) -> Result<Vec<(Row, i64)>, String> {
        self.trace
            .borrow_mut()
            .push(format!("engine.step({})", mutations.len()));
        Ok(vec![(Row::new(vec![Value::Int64(1)]), 1)])
    }
    fn checkpoint(&self) -> Result<CheckpointInfo, String> {
        let mut c = self.next_cp.borrow_mut();
        *c += 1;
        let id = *c;
        let uuid = Uuid::from_u128(id);
        self.trace.borrow_mut().push(format!("engine.cp({id})"));
        Ok(CheckpointInfo { uuid })
    }
    fn gc_checkpoints(&self, keep: Uuid) -> Result<(), String> {
        self.trace
            .borrow_mut()
            .push(format!("engine.gc({})", keep.as_u128()));
        Ok(())
    }
    fn shutdown(self) {}
}

impl<'a> ComputeEngineFactory for SeqEngineFactory<'a> {
    type Engine = SeqEngine<'a>;
    fn spawn(&self, config: EngineLaunchConfig) -> Result<Self::Engine, String> {
        self.init_cp_seen
            .borrow_mut()
            .push(config.storage.and_then(|s| s.init_checkpoint));
        Ok(SeqEngine {
            trace: self.trace,
            next_cp: RefCell::new(0),
        })
    }
}

struct FakeWal<'a> {
    events: RefCell<VecDeque<WalEvent>>,
    acks: &'a RefCell<Vec<Lsn>>,
    start_lsns: &'a RefCell<Vec<Lsn>>,
    trace: &'a RefCell<Vec<String>>,
}

impl WalClient for FakeWal<'_> {
    fn drop_slot_if_exists(&self, slot: &str) -> Result<(), String> {
        self.trace.borrow_mut().push(format!("wal.drop({slot})"));
        Ok(())
    }
    fn create_slot_export_snapshot(&self, slot: &str) -> Result<SlotSnapshot, String> {
        self.trace.borrow_mut().push(format!("wal.create({slot})"));
        Ok(SlotSnapshot {
            slot_name: slot.into(),
            consistent_point: Lsn(100),
            snapshot_name: "0001-0001-1".into(),
        })
    }
    fn start_replication(&self, _slot: &str, start_lsn: Lsn, _pub_name: &str) -> Result<(), String> {
        self.start_lsns.borrow_mut().push(start_lsn);
        self.trace
            .borrow_mut()
            .push(format!("wal.start({start_lsn})"));
        Ok(())
    }
    fn poll_event(&self) -> Result<Option<WalEvent>, String> {
        Ok(self.events.borrow_mut().pop_front())
    }
    fn send_standby_status(&self, flushed_lsn: Lsn, _reply: bool) -> Result<(), String> {
        self.acks.borrow_mut().push(flushed_lsn);
        self.trace
            .borrow_mut()
            .push(format!("wal.ack({flushed_lsn})"));
        Ok(())
    }
    fn wait_readable_or_shutdown(&self, _timeout_ms: i64) -> bool {
        false
    }
}

struct FakeWalFactory<'a> {
    events: Vec<WalEvent>,
    acks: &'a RefCell<Vec<Lsn>>,
    start_lsns: &'a RefCell<Vec<Lsn>>,
    trace: &'a RefCell<Vec<String>>,
}

impl<'a> WalClientFactory for FakeWalFactory<'a> {
    type Client = FakeWal<'a>;
    fn connect(&self) -> Result<Self::Client, String> {
        Ok(FakeWal {
            events: RefCell::new(self.events.clone().into()),
            acks: self.acks,
            start_lsns: self.start_lsns,
            trace: self.trace,
        })
    }
}

struct FakeScanner;
impl SnapshotScanner for FakeScanner {
    fn scan_snapshot(
        &self,
        _snap: &str,
        _plan: &LogicalPlan,
    ) -> Result<Vec<(usize, SourceMutation)>, String> {
        Ok(vec![(
            0,
            SourceMutation::MapInsert {
                pk: Row::new(vec![Value::Int64(1)]),
                row: Row::new(vec![Value::Int64(1)]),
            },
        )])
    }
}

struct FakeCatalog<'a> {
    confirmed_flush: Option<Lsn>,
    fail_update_cp: bool,
    trace: &'a RefCell<Vec<String>>,
}

impl ViewCatalog for FakeCatalog<'_> {
    fn clear_checkpoint_for_resync(&self, _view_id: i64) -> Result<(), String> {
        self.trace.borrow_mut().push("cat.clear_cp".into());
        Ok(())
    }
    fn update_checkpoint(
        &self,
        _view_id: i64,
        cp_lsn: Lsn,
        cp_uuid: Uuid,
    ) -> Result<(), String> {
        if self.fail_update_cp {
            self.trace.borrow_mut().push("cat.update_cp.ERR".into());
            return Err("simulated PG crash during checkpoint commit".into());
        }
        self.trace
            .borrow_mut()
            .push(format!("cat.update_cp({cp_lsn},{})", cp_uuid.as_u128()));
        Ok(())
    }
    fn query_slot_confirmed_flush(&self, _slot: &str) -> Result<Option<Lsn>, String> {
        Ok(self.confirmed_flush)
    }
}

struct FakeSink<'a> {
    applied_lsns: RefCell<Vec<Lsn>>,
    trace: &'a RefCell<Vec<String>>,
}

impl DeltaSink for FakeSink<'_> {
    fn apply_initial_tx(
        &self,
        _view: &ViewRecord,
        _deltas: &[(Row, i64)],
        consistent_point: Lsn,
        cp_uuid: Option<Uuid>,
    ) -> Result<(), String> {
        self.trace.borrow_mut().push(format!(
            "sink.init({consistent_point},{})",
            cp_uuid.map(|u| u.as_u128()).unwrap_or(0)
        ));
        Ok(())
    }
    fn apply_deltas_tx(
        &self,
        _view: &ViewRecord,
        _deltas: &[(Row, i64)],
        end_lsn: Lsn,
    ) -> Result<(), String> {
        self.applied_lsns.borrow_mut().push(end_lsn);
        self.trace.borrow_mut().push(format!("sink.apply({end_lsn})"));
        Ok(())
    }
}

struct FakeStore(bool);
impl StateStore for FakeStore {
    fn view_dir(&self, view_id: i64) -> PathBuf {
        PathBuf::from(format!("/fake/view_{view_id}"))
    }
    fn dir_exists(&self, _view_id: i64) -> bool {
        self.0
    }
    fn prepare_clean_dir(&self, view_id: i64) -> Result<PathBuf, String> {
        Ok(self.view_dir(view_id))
    }
    fn remove_dir(&self, _view_id: i64) {}
}

struct FakeObserver {
    cp_tx: u64,
    logs: RefCell<Vec<String>>,
}
impl SessionObserver for FakeObserver {
    fn should_shutdown(&self) -> bool {
        false
    }
    fn poll_signals(&self) {}
    fn config(&self) -> SessionConfig {
        SessionConfig {
            min_spill_bytes: 0,
            max_rss_bytes: None,
            checkpoint_interval_tx: self.cp_tx,
            checkpoint_interval_sec: 0,
            wait_timeout_ms: 10,
        }
    }
    fn log(&self, msg: &str) {
        self.logs.borrow_mut().push(msg.to_string());
    }
    fn warn(&self, msg: &str) {
        self.logs.borrow_mut().push(format!("WARN:{msg}"));
    }
}

fn active_view(cp: Lsn, applied: Lsn) -> ViewRecord {
    ViewRecord {
        view_id: 1,
        view_name: "st".into(),
        target_schema: "public".into(),
        target_table: "st".into(),
        slot_name: "slot_st".into(),
        publication_name: "pub_st".into(),
        plan: sample_plan(),
        status: ViewStatus::Active,
        applied_lsn: Some(applied),
        checkpoint_lsn: Some(cp),
        checkpoint_uuid: Some(Uuid::from_u128(42)),
    }
}

#[test]
fn warm_resume_silent_replays_gap_and_pins_slot_ack() {
    let trace = RefCell::new(Vec::new());
    let init_cps = RefCell::new(Vec::new());
    let acks = RefCell::new(Vec::new());
    let starts = RefCell::new(Vec::new());
    let sink = FakeSink {
        applied_lsns: RefCell::new(Vec::new()),
        trace: &trace,
    };
    let obs = FakeObserver {
        cp_tx: 2,
        logs: RefCell::new(Vec::new()),
    };

    let events = vec![
        WalEvent::XLogData(encode_relation(100, 20)),
        // tx <= cp (100): skipped completely
        WalEvent::XLogData(encode_begin(90)),
        WalEvent::XLogData(encode_insert(100, "1")),
        WalEvent::XLogData(encode_commit(95)),
        // cp < tx <= applied (120): silent replay ONLY (no sink write!)
        WalEvent::XLogData(encode_begin(110)),
        WalEvent::XLogData(encode_insert(100, "2")),
        WalEvent::XLogData(encode_commit(120)),
        // Keepalive while applied (120) > cp (100): must NOT ack past 100!
        WalEvent::Keepalive {
            wal_end: Lsn(500),
            reply_requested: true,
        },
        // tx > applied (130): normal apply, cp_tx=2 not yet hit -> ack remains 100!
        WalEvent::XLogData(encode_begin(125)),
        WalEvent::XLogData(encode_insert(100, "3")),
        WalEvent::XLogData(encode_commit(130)),
        // tx 2 (140): triggers two-phase checkpoint -> cp -> cat -> gc -> ack(140)
        WalEvent::XLogData(encode_begin(135)),
        WalEvent::XLogData(encode_insert(100, "4")),
        WalEvent::XLogData(encode_commit(140)),
    ];

    let deps = SessionDeps {
        engine_factory: &SeqEngineFactory {
            trace: &trace,
            init_cp_seen: &init_cps,
        },
        wal_factory: &FakeWalFactory {
            events,
            acks: &acks,
            start_lsns: &starts,
            trace: &trace,
        },
        scanner: &FakeScanner,
        catalog: &FakeCatalog {
            confirmed_flush: Some(Lsn(100)),
            fail_update_cp: false,
            trace: &trace,
        },
        sink: &sink,
        state_store: &FakeStore(true),
        observer: &obs,
    };

    let outcome = run_view_session(&active_view(Lsn(100), Lsn(120)), &deps).unwrap();
    assert_eq!(outcome, SessionOutcome::Shutdown);
    assert_eq!(*init_cps.borrow(), vec![Some(Uuid::from_u128(42))]);
    assert_eq!(*starts.borrow(), vec![Lsn(100)]);
    // Sink MUST only receive 130 and 140 — never 95 or 120!
    assert_eq!(*sink.applied_lsns.borrow(), vec![Lsn(130), Lsn(140)]);
    // Slot ack MUST stay pinned at 100 until checkpoint commits at 140!
    assert_eq!(*acks.borrow(), vec![Lsn(100), Lsn(100), Lsn(140)]);

    let t = trace.borrow();
    let cp_pos = t.iter().position(|s| s == "engine.cp(1)").unwrap();
    let cat_pos = t
        .iter()
        .position(|s| s == "cat.update_cp(0/8C,1)")
        .unwrap();
    let gc_pos = t.iter().position(|s| s == "engine.gc(1)").unwrap();
    assert!(cp_pos < cat_pos && cat_pos < gc_pos);

    let logs = obs.logs.borrow().join("\n");
    assert!(logs.contains("resumed from checkpoint"));
    assert!(logs.contains("silent-replayed tx"));
}

#[test]
fn two_phase_checkpoint_failure_does_not_gc_or_advance_slot() {
    let trace = RefCell::new(Vec::new());
    let init_cps = RefCell::new(Vec::new());
    let acks = RefCell::new(Vec::new());
    let starts = RefCell::new(Vec::new());
    let sink = FakeSink {
        applied_lsns: RefCell::new(Vec::new()),
        trace: &trace,
    };
    let obs = FakeObserver {
        cp_tx: 1,
        logs: RefCell::new(Vec::new()),
    };

    let events = vec![
        WalEvent::XLogData(encode_relation(100, 20)),
        WalEvent::XLogData(encode_begin(110)),
        WalEvent::XLogData(encode_insert(100, "1")),
        WalEvent::XLogData(encode_commit(120)),
    ];
    let deps = SessionDeps {
        engine_factory: &SeqEngineFactory {
            trace: &trace,
            init_cp_seen: &init_cps,
        },
        wal_factory: &FakeWalFactory {
            events,
            acks: &acks,
            start_lsns: &starts,
            trace: &trace,
        },
        scanner: &FakeScanner,
        catalog: &FakeCatalog {
            confirmed_flush: Some(Lsn(100)),
            fail_update_cp: true,
            trace: &trace,
        },
        sink: &sink,
        state_store: &FakeStore(true),
        observer: &obs,
    };

    assert!(run_view_session(&active_view(Lsn(100), Lsn(100)), &deps).is_err());
    // GC and slot ack MUST NOT run if catalog commit failed.
    assert!(!trace.borrow().iter().any(|s| s.starts_with("engine.gc")));
    assert!(acks.borrow().is_empty());
}

#[test]
fn fallback_to_cold_start_when_dir_missing_or_slot_advanced() {
    for (dir_exists, slot_cf) in [(false, Lsn(100)), (true, Lsn(110))] {
        let trace = RefCell::new(Vec::new());
        let init_cps = RefCell::new(Vec::new());
        let acks = RefCell::new(Vec::new());
        let starts = RefCell::new(Vec::new());
        let sink = FakeSink {
            applied_lsns: RefCell::new(Vec::new()),
            trace: &trace,
        };
        let obs = FakeObserver {
            cp_tx: 10,
            logs: RefCell::new(Vec::new()),
        };
        let deps = SessionDeps {
            engine_factory: &SeqEngineFactory {
                trace: &trace,
                init_cp_seen: &init_cps,
            },
            wal_factory: &FakeWalFactory {
                events: vec![],
                acks: &acks,
                start_lsns: &starts,
                trace: &trace,
            },
            scanner: &FakeScanner,
            catalog: &FakeCatalog {
                confirmed_flush: Some(slot_cf),
                fail_update_cp: false,
                trace: &trace,
            },
            sink: &sink,
            state_store: &FakeStore(dir_exists),
            observer: &obs,
        };

        assert_eq!(
            run_view_session(&active_view(Lsn(100), Lsn(120)), &deps).unwrap(),
            SessionOutcome::Shutdown
        );
        assert_eq!(*init_cps.borrow(), vec![None]);
        let logs = obs.logs.borrow().join("\n");
        assert!(logs.contains("warm checkpoint resume unavailable"));
        assert!(logs.contains("falling back to cold-start snapshot resync"));
    }
}

#[test]
fn schema_drift_and_truncate_outcomes() {
    // Schema drift (type changed from int8=20 to int4=23)
    let trace = RefCell::new(Vec::new());
    let init_cps = RefCell::new(Vec::new());
    let acks = RefCell::new(Vec::new());
    let starts = RefCell::new(Vec::new());
    let obs = FakeObserver {
        cp_tx: 10,
        logs: RefCell::new(Vec::new()),
    };
    let deps_drift = SessionDeps {
        engine_factory: &SeqEngineFactory {
            trace: &trace,
            init_cp_seen: &init_cps,
        },
        wal_factory: &FakeWalFactory {
            events: vec![WalEvent::XLogData(encode_relation(100, 23))],
            acks: &acks,
            start_lsns: &starts,
            trace: &trace,
        },
        scanner: &FakeScanner,
        catalog: &FakeCatalog {
            confirmed_flush: Some(Lsn(100)),
            fail_update_cp: false,
            trace: &trace,
        },
        sink: &FakeSink {
            applied_lsns: RefCell::new(Vec::new()),
            trace: &trace,
        },
        state_store: &FakeStore(true),
        observer: &obs,
    };
    assert!(matches!(
        run_view_session(&active_view(Lsn(100), Lsn(100)), &deps_drift).unwrap(),
        SessionOutcome::Invalidated(_)
    ));

    // TRUNCATE -> NeedsResync
    let deps_trunc = SessionDeps {
        wal_factory: &FakeWalFactory {
            events: vec![
                WalEvent::XLogData(encode_relation(100, 20)),
                WalEvent::XLogData(encode_begin(110)),
                WalEvent::XLogData(encode_truncate(100)),
                WalEvent::XLogData(encode_commit(120)),
            ],
            acks: &acks,
            start_lsns: &starts,
            trace: &trace,
        },
        ..deps_drift
    };
    assert_eq!(
        run_view_session(&active_view(Lsn(100), Lsn(100)), &deps_trunc).unwrap(),
        SessionOutcome::NeedsResync
    );
}
