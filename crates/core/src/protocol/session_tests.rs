//! Pure-Rust fault-injection tests for the Journal-backed View Worker session protocol.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::path::PathBuf;
use std::rc::Rc;

use uuid::Uuid;

use super::*;
use crate::plan::{ColumnSpec, LogicalPlan, PlanNode, SourceTableSpec};
use crate::ports::{CheckpointInfo, SlotSnapshot, WalEvent};
use crate::types::{PgType, Row, Value};
use crate::wire::JournalTxRecord;

const REL_ID: u32 = 16384;
const UNRELATED_REL_ID: u32 = 99999;

fn sample_view(
    status: ViewStatus,
    applied: Option<Lsn>,
    cp_lsn: Option<Lsn>,
    cp_uuid: Option<Uuid>,
) -> ViewRecord {
    ViewRecord {
        view_id: 7,
        view_name: "v_test".to_string(),
        target_schema: "public".to_string(),
        target_table: "v_test".to_string(),
        slot_name: "dogpaddle_slot_shared".to_string(),
        publication_name: "dogpaddle_pub_shared".to_string(),
        plan: LogicalPlan {
            sources: vec![SourceTableSpec {
                source_id: 0,
                relid: REL_ID,
                schema: "public".to_string(),
                table: "t".to_string(),
                columns: vec![ColumnSpec {
                    name: "id".to_string(),
                    pg_type: PgType::Int8,
                }],
                pk_col_indices: Some(vec![0]),
            }],
            output_columns: vec![ColumnSpec {
                name: "id".to_string(),
                pg_type: PgType::Int8,
            }],
            root: PlanNode::Scan { source_id: 0 },
        },
        status,
        applied_lsn: applied,
        checkpoint_lsn: cp_lsn,
        checkpoint_uuid: cp_uuid,
    }
}

fn pgoutput_relation(rel_id: u32, col_name: &str) -> Vec<u8> {
    let mut b = vec![b'R'];
    b.extend_from_slice(&rel_id.to_be_bytes());
    b.extend_from_slice(b"public\0");
    b.extend_from_slice(b"t\0");
    b.push(b'd');
    b.extend_from_slice(&1u16.to_be_bytes());
    b.push(0x01);
    b.extend_from_slice(col_name.as_bytes());
    b.push(0);
    b.extend_from_slice(&20u32.to_be_bytes());
    b.extend_from_slice(&(-1i32).to_be_bytes());
    b
}

fn pgoutput_insert(rel_id: u32, id_text: &str) -> Vec<u8> {
    let mut b = vec![b'I'];
    b.extend_from_slice(&rel_id.to_be_bytes());
    b.push(b'N');
    b.extend_from_slice(&1u16.to_be_bytes());
    b.push(b't');
    b.extend_from_slice(&(id_text.len() as i32).to_be_bytes());
    b.extend_from_slice(id_text.as_bytes());
    b
}

fn pgoutput_truncate(rel_id: u32) -> Vec<u8> {
    let mut b = vec![b'T'];
    b.extend_from_slice(&1u32.to_be_bytes());
    b.push(0u8);
    b.extend_from_slice(&rel_id.to_be_bytes());
    b
}

#[derive(Default)]
struct Trace {
    steps: Vec<usize>,
    sink_initial: Vec<Lsn>,
    sink_deltas: Vec<(Lsn, usize)>,
    checkpoints: Vec<Uuid>,
    gcs: Vec<Uuid>,
    catalog_cps: Vec<(Lsn, Uuid)>,
    temp_slots_created: Vec<String>,
    temp_slots_dropped: Vec<String>,
    logs: Vec<String>,
}

struct FakeEngine {
    trace: Rc<RefCell<Trace>>,
    next_cp: Rc<RefCell<u128>>,
}

impl ComputeEngine for FakeEngine {
    fn step(&self, mutations: Vec<(usize, SourceMutation)>) -> Result<Vec<(Row, i64)>, String> {
        let n = mutations.len();
        self.trace.borrow_mut().steps.push(n);
        Ok((0..n)
            .map(|i| (Row(vec![Value::Int64(i as i64)]), 1))
            .collect())
    }
    fn checkpoint(&self) -> Result<CheckpointInfo, String> {
        let mut n = self.next_cp.borrow_mut();
        *n += 1;
        let uuid = Uuid::from_u128(*n);
        self.trace.borrow_mut().checkpoints.push(uuid);
        Ok(CheckpointInfo { uuid })
    }
    fn gc_checkpoints(&self, keep: Uuid) -> Result<(), String> {
        self.trace.borrow_mut().gcs.push(keep);
        Ok(())
    }
    fn shutdown(self) {}
}

struct FakeEngineFactory {
    trace: Rc<RefCell<Trace>>,
    next_cp: Rc<RefCell<u128>>,
}

impl ComputeEngineFactory for FakeEngineFactory {
    type Engine = FakeEngine;
    fn spawn(&self, _cfg: EngineLaunchConfig) -> Result<FakeEngine, String> {
        Ok(FakeEngine {
            trace: self.trace.clone(),
            next_cp: self.next_cp.clone(),
        })
    }
}

struct FakeWalClient {
    trace: Rc<RefCell<Trace>>,
}

impl WalClient for FakeWalClient {
    fn drop_slot_if_exists(&self, slot_name: &str) -> Result<(), String> {
        self.trace
            .borrow_mut()
            .temp_slots_dropped
            .push(slot_name.to_string());
        Ok(())
    }
    fn create_slot_export_snapshot(&self, slot_name: &str) -> Result<SlotSnapshot, String> {
        self.trace
            .borrow_mut()
            .temp_slots_created
            .push(slot_name.to_string());
        Ok(SlotSnapshot {
            slot_name: slot_name.to_string(),
            consistent_point: Lsn(500),
            snapshot_name: "snap-500".to_string(),
        })
    }
    fn start_replication(&self, _s: &str, _l: Lsn, _p: &str) -> Result<(), String> {
        Ok(())
    }
    fn poll_event(&self) -> Result<Option<WalEvent>, String> {
        Ok(None)
    }
    fn send_standby_status(&self, _flushed: Lsn, _req: bool) -> Result<(), String> {
        Ok(())
    }
    fn wait_readable_or_shutdown(&self, _timeout_ms: i64) -> bool {
        false
    }
}

struct FakeWalFactory {
    trace: Rc<RefCell<Trace>>,
}

impl WalClientFactory for FakeWalFactory {
    type Client = FakeWalClient;
    fn connect(&self) -> Result<FakeWalClient, String> {
        Ok(FakeWalClient {
            trace: self.trace.clone(),
        })
    }
}

struct FakeJournalReader {
    reads: VecDeque<JournalRead>,
}

impl JournalReader for FakeJournalReader {
    fn read_after(&mut self, _after_lsn: Lsn, max_txs: usize) -> Result<JournalRead, String> {
        if max_txs == 0 {
            // Warm-resume probe: peek front if it's Trimmed, otherwise Empty.
            if let Some(JournalRead::Trimmed { earliest_lsn }) = self.reads.front() {
                return Ok(JournalRead::Trimmed {
                    earliest_lsn: *earliest_lsn,
                });
            }
            return Ok(JournalRead::Empty);
        }
        Ok(self.reads.pop_front().unwrap_or(JournalRead::Empty))
    }

    fn wait_for_data_or_shutdown(&self, _known_lsn: Lsn, _timeout_ms: i64) -> bool {
        !self.reads.is_empty()
    }
}

struct FakeScanner;
impl SnapshotScanner for FakeScanner {
    fn scan_snapshot(
        &self,
        _snap: &str,
        _plan: &LogicalPlan,
    ) -> Result<Vec<(usize, SourceMutation)>, String> {
        Ok(Vec::new())
    }
}

struct FakeCatalog {
    trace: Rc<RefCell<Trace>>,
    fail_update_cp: bool,
}

impl ViewCatalog for FakeCatalog {
    fn clear_checkpoint_for_resync(&self, _view_id: i64) -> Result<(), String> {
        Ok(())
    }
    fn update_checkpoint(&self, _view_id: i64, lsn: Lsn, uuid: Uuid) -> Result<(), String> {
        if self.fail_update_cp {
            return Err("injected PG catalog failure".to_string());
        }
        self.trace.borrow_mut().catalog_cps.push((lsn, uuid));
        Ok(())
    }
}

struct FakeSink {
    trace: Rc<RefCell<Trace>>,
}

impl DeltaSink for FakeSink {
    fn apply_initial_tx(
        &self,
        _view: &ViewRecord,
        _deltas: &[(Row, i64)],
        lsn: Lsn,
        _cp: Option<Uuid>,
    ) -> Result<(), String> {
        self.trace.borrow_mut().sink_initial.push(lsn);
        Ok(())
    }
    fn apply_deltas_tx(
        &self,
        _view: &ViewRecord,
        deltas: &[(Row, i64)],
        lsn: Lsn,
    ) -> Result<(), String> {
        self.trace.borrow_mut().sink_deltas.push((lsn, deltas.len()));
        Ok(())
    }
}

struct FakeStore {
    exists: bool,
}
impl StateStore for FakeStore {
    fn view_dir(&self, view_id: i64) -> PathBuf {
        PathBuf::from(format!("/fake/view_{view_id}"))
    }
    fn dir_exists(&self, _view_id: i64) -> bool {
        self.exists
    }
    fn prepare_clean_dir(&self, view_id: i64) -> Result<PathBuf, String> {
        Ok(self.view_dir(view_id))
    }
    fn remove_dir(&self, _view_id: i64) {}
}

struct FakeObserver {
    trace: Rc<RefCell<Trace>>,
    cfg: SessionConfig,
}

impl SessionObserver for FakeObserver {
    fn should_shutdown(&self) -> bool {
        false
    }
    fn poll_signals(&self) {}
    fn config(&self) -> SessionConfig {
        self.cfg
    }
    fn log(&self, msg: &str) {
        self.trace.borrow_mut().logs.push(msg.to_string());
    }
    fn warn(&self, msg: &str) {
        self.trace.borrow_mut().logs.push(format!("WARN: {msg}"));
    }
}

fn default_cfg(cp_tx: u64) -> SessionConfig {
    SessionConfig {
        min_spill_bytes: 1024,
        max_rss_bytes: None,
        checkpoint_interval_tx: cp_tx,
        checkpoint_interval_sec: 0,
        wait_timeout_ms: 10,
        max_batch_txs: 64,
    }
}

#[test]
fn warm_resume_silent_replays_gap_and_microbatches_live_commits() {
    let trace = Rc::new(RefCell::new(Trace::default()));
    let view = sample_view(
        ViewStatus::Active,
        Some(Lsn(200)),
        Some(Lsn(100)),
        Some(Uuid::from_u128(1)),
    );
    let mut journal = FakeJournalReader {
        reads: VecDeque::from([JournalRead::Batch {
            relations: vec![pgoutput_relation(REL_ID, "id")],
            txs: vec![
                // Silent replay tx (150 <= applied 200): must feed engine, NOT sink
                JournalTxRecord {
                    commit_lsn: Lsn(150),
                    rel_ids: vec![REL_ID],
                    payloads: vec![pgoutput_insert(REL_ID, "1")],
                },
                // Unrelated live tx (250): must skip decoding & DBSP
                JournalTxRecord {
                    commit_lsn: Lsn(250),
                    rel_ids: vec![UNRELATED_REL_ID],
                    payloads: vec![b"CORRUPT_IF_DECODED".to_vec()],
                },
                // Two relevant live txs (300, 350): must coalesce into ONE micro-batch!
                JournalTxRecord {
                    commit_lsn: Lsn(300),
                    rel_ids: vec![REL_ID],
                    payloads: vec![pgoutput_insert(REL_ID, "2")],
                },
                JournalTxRecord {
                    commit_lsn: Lsn(350),
                    rel_ids: vec![REL_ID],
                    payloads: vec![pgoutput_insert(REL_ID, "3")],
                },
            ],
        }]),
    };

    let mut deps = SessionDeps {
        engine_factory: &FakeEngineFactory {
            trace: trace.clone(),
            next_cp: Rc::new(RefCell::new(1)),
        },
        wal_factory: &FakeWalFactory {
            trace: trace.clone(),
        },
        journal: &mut journal,
        scanner: &FakeScanner,
        catalog: &FakeCatalog {
            trace: trace.clone(),
            fail_update_cp: false,
        },
        sink: &FakeSink {
            trace: trace.clone(),
        },
        state_store: &FakeStore { exists: true },
        observer: &FakeObserver {
            trace: trace.clone(),
            cfg: default_cfg(10),
        },
    };

    let outcome = run_view_session(&view, &mut deps).unwrap();
    assert_eq!(outcome, SessionOutcome::Shutdown);
    let t = trace.borrow();
    // Step 1: 1 mutation (silent replay at 150); Step 2: 2 mutations coalesced (300 + 350).
    assert_eq!(t.steps, vec![1, 2]);
    // Sink called ONCE for the whole micro-batch ending at LSN 350 (NOT for silent replay 150)!
    assert_eq!(t.sink_deltas, vec![(Lsn(350), 2)]);
    assert!(t.temp_slots_created.is_empty());
    assert!(t.logs.iter().any(|l| l.contains("silent-replayed tx")));
}

#[test]
fn trimmed_journal_triggers_auto_resync_and_cold_start_drops_temp_slot() {
    let trace = Rc::new(RefCell::new(Trace::default()));
    let view = sample_view(ViewStatus::Initializing, None, None, None);
    let mut journal = FakeJournalReader {
        reads: VecDeque::from([JournalRead::Trimmed {
            earliest_lsn: Lsn(900),
        }]),
    };

    let mut deps = SessionDeps {
        engine_factory: &FakeEngineFactory {
            trace: trace.clone(),
            next_cp: Rc::new(RefCell::new(0)),
        },
        wal_factory: &FakeWalFactory {
            trace: trace.clone(),
        },
        journal: &mut journal,
        scanner: &FakeScanner,
        catalog: &FakeCatalog {
            trace: trace.clone(),
            fail_update_cp: false,
        },
        sink: &FakeSink {
            trace: trace.clone(),
        },
        state_store: &FakeStore { exists: true },
        observer: &FakeObserver {
            trace: trace.clone(),
            cfg: default_cfg(10),
        },
    };

    let outcome = run_view_session(&view, &mut deps).unwrap();
    assert_eq!(outcome, SessionOutcome::NeedsResync);
    let t = trace.borrow();
    assert_eq!(t.sink_initial, vec![Lsn(500)]);
    assert_eq!(t.temp_slots_created, vec!["dogpaddle_snap_v7"]);
    assert!(t.temp_slots_dropped.contains(&"dogpaddle_snap_v7".to_string()));
    assert!(t.logs.iter().any(|l| l.contains("auto-resyncing")));
}

#[test]
fn two_phase_checkpoint_failure_does_not_gc_old_checkpoint() {
    let trace = Rc::new(RefCell::new(Trace::default()));
    let view = sample_view(
        ViewStatus::Active,
        Some(Lsn(100)),
        Some(Lsn(100)),
        Some(Uuid::from_u128(1)),
    );
    let mut journal = FakeJournalReader {
        reads: VecDeque::from([JournalRead::Batch {
            relations: vec![pgoutput_relation(REL_ID, "id")],
            txs: vec![JournalTxRecord {
                commit_lsn: Lsn(200),
                rel_ids: vec![REL_ID],
                payloads: vec![pgoutput_insert(REL_ID, "9")],
            }],
        }]),
    };

    let mut deps = SessionDeps {
        engine_factory: &FakeEngineFactory {
            trace: trace.clone(),
            next_cp: Rc::new(RefCell::new(1)),
        },
        wal_factory: &FakeWalFactory {
            trace: trace.clone(),
        },
        journal: &mut journal,
        scanner: &FakeScanner,
        catalog: &FakeCatalog {
            trace: trace.clone(),
            fail_update_cp: true,
        },
        sink: &FakeSink {
            trace: trace.clone(),
        },
        state_store: &FakeStore { exists: true },
        observer: &FakeObserver {
            trace: trace.clone(),
            cfg: default_cfg(1),
        },
    };

    let err = run_view_session(&view, &mut deps).unwrap_err();
    assert!(err.contains("injected PG catalog failure"));
    let t = trace.borrow();
    assert_eq!(t.checkpoints.len(), 1);
    assert!(t.gcs.is_empty(), "must NOT GC old checkpoint when catalog commit fails");
}

#[test]
fn schema_drift_and_truncate_outcomes() {
    for (payloads, expected) in [
        (
            vec![pgoutput_relation(REL_ID, "renamed_id")],
            SessionOutcome::Invalidated(String::new()),
        ),
        (
            vec![pgoutput_truncate(REL_ID)],
            SessionOutcome::NeedsResync,
        ),
    ] {
        let trace = Rc::new(RefCell::new(Trace::default()));
        let view = sample_view(
            ViewStatus::Active,
            Some(Lsn(100)),
            Some(Lsn(100)),
            Some(Uuid::from_u128(1)),
        );
        let mut journal = FakeJournalReader {
            reads: VecDeque::from([JournalRead::Batch {
                relations: vec![pgoutput_relation(REL_ID, "id")],
                txs: vec![JournalTxRecord {
                    commit_lsn: Lsn(200),
                    rel_ids: vec![REL_ID],
                    payloads,
                }],
            }]),
        };
        let mut deps = SessionDeps {
            engine_factory: &FakeEngineFactory {
                trace: trace.clone(),
                next_cp: Rc::new(RefCell::new(1)),
            },
            wal_factory: &FakeWalFactory {
                trace: trace.clone(),
            },
            journal: &mut journal,
            scanner: &FakeScanner,
            catalog: &FakeCatalog {
                trace: trace.clone(),
                fail_update_cp: false,
            },
            sink: &FakeSink {
                trace: trace.clone(),
            },
            state_store: &FakeStore { exists: true },
            observer: &FakeObserver {
                trace: trace.clone(),
                cfg: default_cfg(10),
            },
        };
        let out = run_view_session(&view, &mut deps).unwrap();
        match (out, expected) {
            (SessionOutcome::Invalidated(_), SessionOutcome::Invalidated(_))
            | (SessionOutcome::NeedsResync, SessionOutcome::NeedsResync) => {}
            (got, exp) => panic!("unexpected outcome: got {got:?}, expected {exp:?}"),
        }
    }
}
