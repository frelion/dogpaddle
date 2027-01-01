//! Pure-Rust fault-injection tests for `run_pool_worker` and `run_bootstrap_view`.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::rc::Rc;

use uuid::Uuid;

use super::*;
use crate::plan::{ColumnSpec, LogicalPlan, PlanNode, SourceMutation, SourceTableSpec};
use crate::ports::{CheckpointInfo, SlotSnapshot, SnapshotScanner, WalClient, WalClientFactory, WalEvent};
use crate::protocol::bootstrap::{BootstrapDeps, run_bootstrap_view};
use crate::types::{PgType, Row, Value};
use crate::wire::JournalTxRecord;

const REL_A: u32 = 16384;
const REL_B: u32 = 16385;
const REL_UNRELATED: u32 = 99999;

fn sample_view(
    view_id: i64,
    relid: u32,
    status: ViewStatus,
    applied: Option<Lsn>,
    cp_lsn: Option<Lsn>,
    cp_uuid: Option<Uuid>,
) -> ViewRecord {
    ViewRecord {
        view_id,
        view_name: format!("v_{view_id}"),
        target_schema: "public".to_string(),
        target_table: format!("v_{view_id}"),
        plan: LogicalPlan {
            plan_version: crate::plan::CURRENT_PLAN_VERSION,
            sources: vec![SourceTableSpec {
                source_id: 0,
                schema: "public".to_string(),
                table: format!("t_{relid}"),
                columns: vec![ColumnSpec {
                    name: "id".to_string(),
                    pg_type: PgType::Int8,
                }],
                pk_col_indices: Some(vec![0]),
                non_null_col_indices: Vec::new(),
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
    b.extend_from_slice(format!("t_{rel_id}\0").as_bytes());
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
    pushed: Vec<usize>,
    staged_count: usize,
    sink_initial: Vec<(i64, Lsn)>,
    sink_deltas: Vec<(i64, Lsn, usize)>,
    resyncs: Vec<i64>,
    statuses: Vec<(i64, ViewStatus)>,
    temp_slots_created: Vec<String>,
    temp_slots_dropped: Vec<String>,
    checkpoints: Vec<Uuid>,
    gcs: Vec<Uuid>,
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
    fn push_mutations(&self, mutations: Vec<(usize, SourceMutation)>) -> Result<(), String> {
        let mut t = self.trace.borrow_mut();
        t.pushed.push(mutations.len());
        t.staged_count += mutations.len();
        Ok(())
    }
    fn commit_step(&self) -> Result<Vec<(Row, i64)>, String> {
        let mut t = self.trace.borrow_mut();
        let n = std::mem::take(&mut t.staged_count);
        t.steps.push(n);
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

struct FakeJournalReader {
    reads: Rc<RefCell<VecDeque<JournalRead>>>,
}

impl JournalReader for FakeJournalReader {
    fn read_after(&mut self, _after_lsn: Lsn, max_txs: usize) -> Result<JournalRead, String> {
        let mut q = self.reads.borrow_mut();
        if max_txs == 0 {
            if let Some(JournalRead::Trimmed { earliest_lsn }) = q.front() {
                return Ok(JournalRead::Trimmed {
                    earliest_lsn: *earliest_lsn,
                });
            }
            return Ok(JournalRead::Empty);
        }
        Ok(q.pop_front().unwrap_or(JournalRead::Empty))
    }

    fn wait_for_data_or_shutdown(&self, _known_lsn: Lsn, _timeout_ms: i64) -> bool {
        false
    }
}

struct FakeJournalFactory {
    per_open: RefCell<VecDeque<Rc<RefCell<VecDeque<JournalRead>>>>>,
}

impl JournalReaderFactory for FakeJournalFactory {
    type Reader = FakeJournalReader;
    fn open_reader(&self) -> FakeJournalReader {
        let reads = self
            .per_open
            .borrow_mut()
            .pop_front()
            .unwrap_or_default();
        FakeJournalReader { reads }
    }
    fn wait_for_data_or_shutdown(&self, _min_known_lsn: Lsn, _timeout_ms: i64) -> bool {
        false
    }
}

struct FakeCatalog {
    views: RefCell<Vec<ViewRecord>>,
    trace: Rc<RefCell<Trace>>,
    fail_update_cp: bool,
}

impl ViewCatalog for FakeCatalog {
    fn list_active_views_for_shard(
        &self,
        _shard_id: usize,
        _pool_size: usize,
    ) -> Result<Vec<ViewRecord>, String> {
        Ok(self
            .views
            .borrow()
            .iter()
            .filter(|v| v.status == ViewStatus::Active)
            .cloned()
            .collect())
    }
    fn clear_checkpoint_for_resync(&self, view_id: i64) -> Result<(), String> {
        self.trace.borrow_mut().resyncs.push(view_id);
        for v in self.views.borrow_mut().iter_mut() {
            if v.view_id == view_id {
                v.status = ViewStatus::Resyncing;
                v.checkpoint_lsn = None;
                v.checkpoint_uuid = None;
            }
        }
        Ok(())
    }
    fn update_checkpoint(&self, _view_id: i64, _lsn: Lsn, _uuid: Uuid) -> Result<(), String> {
        if self.fail_update_cp {
            return Err("injected PG catalog failure".to_string());
        }
        Ok(())
    }
    fn set_view_status(
        &self,
        view_id: i64,
        status: ViewStatus,
        _err: Option<&str>,
    ) -> Result<(), String> {
        self.trace.borrow_mut().statuses.push((view_id, status));
        for v in self.views.borrow_mut().iter_mut() {
            if v.view_id == view_id {
                v.status = status;
            }
        }
        Ok(())
    }
}

struct FakeSink {
    trace: Rc<RefCell<Trace>>,
}

impl DeltaSink for FakeSink {
    fn run_initial_tx(
        &self,
        view: &ViewRecord,
        lsn: Lsn,
        populate: &mut crate::ports::InitialLoadPopulate<'_>,
    ) -> Result<(), String> {
        let mut write_chunk = |_deltas: &[(Row, i64)]| Ok(());
        let _cp = populate(&mut write_chunk)?;
        self.trace.borrow_mut().sink_initial.push((view.view_id, lsn));
        Ok(())
    }
    fn apply_deltas_tx(
        &self,
        view: &ViewRecord,
        deltas: &[(Row, i64)],
        lsn: Lsn,
    ) -> Result<(), String> {
        self.trace
            .borrow_mut()
            .sink_deltas
            .push((view.view_id, lsn, deltas.len()));
        Ok(())
    }
}

struct FakeStore {
    present: HashMap<i64, bool>,
}
impl StateStore for FakeStore {
    fn view_dir(&self, view_id: i64) -> PathBuf {
        PathBuf::from(format!("/fake/view_{view_id}"))
    }
    fn dir_exists(&self, view_id: i64) -> bool {
        self.present.get(&view_id).copied().unwrap_or(true)
    }
    fn prepare_clean_dir(&self, view_id: i64) -> Result<PathBuf, String> {
        Ok(self.view_dir(view_id))
    }
    fn remove_dir(&self, _view_id: i64) {}
}

struct FakeObserver {
    trace: Rc<RefCell<Trace>>,
    cfg: SessionConfig,
    shutdown: Cell<bool>,
}

impl SessionObserver for FakeObserver {
    fn should_shutdown(&self) -> bool {
        self.shutdown.get()
    }
    fn poll_signals(&self) {}
    fn config(&self) -> SessionConfig {
        self.cfg
    }
    fn coalesce_wait(&self, ms: u64) {
        self.trace.borrow_mut().logs.push(format!("coalesce_wait:{ms}"));
    }
    fn log(&self, msg: &str) {
        self.trace.borrow_mut().logs.push(msg.to_string());
    }
    fn warn(&self, msg: &str) {
        self.trace.borrow_mut().logs.push(format!("WARN: {msg}"));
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

struct FakeScanner;
impl SnapshotScanner for FakeScanner {
    fn scan_snapshot_chunks(
        &self,
        _snap: &str,
        _plan: &LogicalPlan,
        _chunk_size: usize,
        _on_chunk: &mut dyn FnMut(Vec<(usize, SourceMutation)>) -> Result<(), String>,
    ) -> Result<(), String> {
        Ok(())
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
        burst_coalesce_ms: 0,
    }
}

#[test]
fn pool_worker_mounts_multiple_views_microbatches_and_isolates_faults() {
    let trace = Rc::new(RefCell::new(Trace::default()));
    // View 1 (healthy): silent replays 150, skips unrelated 250, coalesces 300+350
    let v1 = sample_view(1, REL_A, ViewStatus::Active, Some(Lsn(200)), Some(Lsn(100)), Some(Uuid::from_u128(1)));
    // View 2 (hits Trimmed): must resync ONLY view 2 without disturbing view 1
    let v2 = sample_view(2, REL_B, ViewStatus::Active, Some(Lsn(100)), Some(Lsn(100)), Some(Uuid::from_u128(2)));
    // View 3 (hits SchemaDrift): must mark ONLY view 3 invalid
    let v3 = sample_view(3, REL_B, ViewStatus::Active, Some(Lsn(100)), Some(Lsn(100)), Some(Uuid::from_u128(3)));
    // View 4 (hits TRUNCATE): must trigger resync ONLY for view 4
    let v4 = sample_view(4, REL_B, ViewStatus::Active, Some(Lsn(100)), Some(Lsn(100)), Some(Uuid::from_u128(4)));

    let r1 = Rc::new(RefCell::new(VecDeque::from([JournalRead::Batch {
        relations: vec![
            pgoutput_relation(REL_A, "id"),
            pgoutput_relation(REL_UNRELATED, "id"),
        ],
        txs: vec![
            JournalTxRecord {
                commit_lsn: Lsn(150),
                rel_ids: vec![REL_A],
                payloads: vec![pgoutput_insert(REL_A, "1")],
            },
            JournalTxRecord {
                commit_lsn: Lsn(250),
                rel_ids: vec![REL_UNRELATED],
                payloads: vec![b"CORRUPT_IF_DECODED".to_vec()],
            },
            JournalTxRecord {
                commit_lsn: Lsn(300),
                rel_ids: vec![REL_A],
                payloads: vec![pgoutput_insert(REL_A, "2")],
            },
            JournalTxRecord {
                commit_lsn: Lsn(350),
                rel_ids: vec![REL_A],
                payloads: vec![pgoutput_insert(REL_A, "3")],
            },
        ],
    }])));
    let r2 = Rc::new(RefCell::new(VecDeque::from([JournalRead::Trimmed {
        earliest_lsn: Lsn(900),
    }])));
    let r3 = Rc::new(RefCell::new(VecDeque::from([JournalRead::Batch {
        relations: vec![pgoutput_relation(REL_B, "renamed_col")],
        txs: vec![],
    }])));
    let r4 = Rc::new(RefCell::new(VecDeque::from([JournalRead::Batch {
        relations: vec![pgoutput_relation(REL_B, "id")],
        txs: vec![JournalTxRecord {
            commit_lsn: Lsn(200),
            rel_ids: vec![REL_B],
            payloads: vec![pgoutput_truncate(REL_B)],
        }],
    }])));

    let deps = PoolWorkerDeps {
        engine_factory: &FakeEngineFactory {
            trace: trace.clone(),
            next_cp: Rc::new(RefCell::new(10)),
        },
        journal_factory: &FakeJournalFactory {
            per_open: RefCell::new(VecDeque::from([r1, r2, r3, r4])),
        },
        catalog: &FakeCatalog {
            views: RefCell::new(vec![v1, v2, v3, v4]),
            trace: trace.clone(),
            fail_update_cp: false,
        },
        sink: &FakeSink {
            trace: trace.clone(),
        },
        state_store: &FakeStore {
            present: HashMap::new(),
        },
        observer: &FakeObserver {
            trace: trace.clone(),
            cfg: default_cfg(10),
            shutdown: Cell::new(false),
        },
    };

    run_pool_worker(0, 1, &deps).unwrap();

    let t = trace.borrow();
    // View 1 succeeded with silent replay (1) + micro-batch (2) at LSN 350.
    assert_eq!(t.sink_deltas, vec![(1, Lsn(350), 2)]);
    assert_eq!(t.steps, vec![1, 2]);
    // View 2 (missing/trimmed during warm mount) and View 4 (TRUNCATE) requested resync.
    assert!(t.resyncs.contains(&2));
    assert!(t.resyncs.contains(&4));
    assert!(!t.resyncs.contains(&1));
    // View 3 was marked invalid.
    assert!(t.statuses.contains(&(3, ViewStatus::Invalid)));
    assert!(!t.statuses.iter().any(|(id, _)| *id == 1));
}

#[test]
fn pool_worker_checkpoint_failure_marks_only_failing_view_error() {
    let trace = Rc::new(RefCell::new(Trace::default()));
    let v1 = sample_view(1, REL_A, ViewStatus::Active, Some(Lsn(100)), Some(Lsn(100)), Some(Uuid::from_u128(1)));
    let r1 = Rc::new(RefCell::new(VecDeque::from([JournalRead::Batch {
        relations: vec![pgoutput_relation(REL_A, "id")],
        txs: vec![JournalTxRecord {
            commit_lsn: Lsn(200),
            rel_ids: vec![REL_A],
            payloads: vec![pgoutput_insert(REL_A, "7")],
        }],
    }])));
    let deps = PoolWorkerDeps {
        engine_factory: &FakeEngineFactory {
            trace: trace.clone(),
            next_cp: Rc::new(RefCell::new(1)),
        },
        journal_factory: &FakeJournalFactory {
            per_open: RefCell::new(VecDeque::from([r1])),
        },
        catalog: &FakeCatalog {
            views: RefCell::new(vec![v1]),
            trace: trace.clone(),
            fail_update_cp: true,
        },
        sink: &FakeSink {
            trace: trace.clone(),
        },
        state_store: &FakeStore {
            present: HashMap::new(),
        },
        observer: &FakeObserver {
            trace: trace.clone(),
            cfg: default_cfg(1),
            shutdown: Cell::new(false),
        },
    };
    run_pool_worker(0, 1, &deps).unwrap();
    let t = trace.borrow();
    assert_eq!(t.statuses, vec![(1, ViewStatus::Error)]);
    assert!(t.gcs.is_empty(), "must NOT GC old checkpoint when catalog commit fails");
}

struct FakeBootstrapPubs {
    allow: bool,
}
impl crate::ports::PublicationAdmin for FakeBootstrapPubs {
    fn ensure_shared_publication(&self, _: &str, _: &[(String, String)]) -> Result<(), String> {
        Ok(())
    }
    fn verify_tables_published(&self, pub_name: &str, tables: &[(String, String)]) -> Result<(), String> {
        if self.allow {
            Ok(())
        } else {
            Err(format!("missing tables {tables:?} in {pub_name}"))
        }
    }
    fn drop_shared_publication(&self, _: &str) -> Result<(), String> {
        Ok(())
    }
}

#[test]
fn bootstrap_view_creates_and_immediately_drops_temp_slot() {
    let trace = Rc::new(RefCell::new(Trace::default()));
    let view = sample_view(7, REL_A, ViewStatus::Initializing, None, None, None);
    let deps = BootstrapDeps {
        engine_factory: &FakeEngineFactory {
            trace: trace.clone(),
            next_cp: Rc::new(RefCell::new(0)),
        },
        wal_factory: &FakeWalFactory {
            trace: trace.clone(),
        },
        scanner: &FakeScanner,
        catalog: &FakeCatalog {
            views: RefCell::new(vec![view.clone()]),
            trace: trace.clone(),
            fail_update_cp: false,
        },
        publications: &FakeBootstrapPubs { allow: true },
        sink: &FakeSink {
            trace: trace.clone(),
        },
        state_store: &FakeStore {
            present: HashMap::new(),
        },
        observer: &FakeObserver {
            trace: trace.clone(),
            cfg: default_cfg(10),
            shutdown: Cell::new(false),
        },
    };

    run_bootstrap_view(&view, &deps).unwrap();
    let t = trace.borrow();
    assert_eq!(t.sink_initial, vec![(7, Lsn(500))]);
    assert_eq!(t.temp_slots_created, vec!["dogpaddle_snap_v7"]);
    assert_eq!(
        t.temp_slots_dropped,
        vec!["dogpaddle_snap_v7", "dogpaddle_snap_v7"]
    );
}

#[test]
fn bootstrap_view_aborts_before_snapshot_when_source_not_published() {
    let trace = Rc::new(RefCell::new(Trace::default()));
    let view = sample_view(8, REL_A, ViewStatus::Initializing, None, None, None);
    let deps = BootstrapDeps {
        engine_factory: &FakeEngineFactory {
            trace: trace.clone(),
            next_cp: Rc::new(RefCell::new(0)),
        },
        wal_factory: &FakeWalFactory {
            trace: trace.clone(),
        },
        scanner: &FakeScanner,
        catalog: &FakeCatalog {
            views: RefCell::new(vec![view.clone()]),
            trace: trace.clone(),
            fail_update_cp: false,
        },
        publications: &FakeBootstrapPubs { allow: false },
        sink: &FakeSink {
            trace: trace.clone(),
        },
        state_store: &FakeStore {
            present: HashMap::new(),
        },
        observer: &FakeObserver {
            trace: trace.clone(),
            cfg: default_cfg(10),
            shutdown: Cell::new(false),
        },
    };

    let err = run_bootstrap_view(&view, &deps).expect_err("must reject unpublished source");
    assert!(err.contains("dogpaddle_pub_shared"), "unexpected error: {err}");
    let t = trace.borrow();
    assert!(t.temp_slots_created.is_empty(), "must not export snapshot before pub fence");
    assert!(t.sink_initial.is_empty());
}

#[test]
fn pool_worker_throttles_unrelated_applied_lsn_writes() {
    fn run_unrelated_batches(count: u64) -> Vec<(i64, Lsn, usize)> {
        let trace = Rc::new(RefCell::new(Trace::default()));
        let v1 = sample_view(
            1,
            REL_A,
            ViewStatus::Active,
            Some(Lsn(100)),
            Some(Lsn(100)),
            Some(Uuid::from_u128(1)),
        );
        let batches: VecDeque<JournalRead> = (1..=count)
            .map(|i| JournalRead::Batch {
                relations: vec![],
                txs: vec![JournalTxRecord {
                    commit_lsn: Lsn(100 + i * 10),
                    rel_ids: vec![REL_UNRELATED],
                    payloads: vec![],
                }],
            })
            .collect();
        let deps = PoolWorkerDeps {
            engine_factory: &FakeEngineFactory {
                trace: trace.clone(),
                next_cp: Rc::new(RefCell::new(1)),
            },
            journal_factory: &FakeJournalFactory {
                per_open: RefCell::new(VecDeque::from([Rc::new(RefCell::new(batches))])),
            },
            catalog: &FakeCatalog {
                views: RefCell::new(vec![v1]),
                trace: trace.clone(),
                fail_update_cp: false,
            },
            sink: &FakeSink {
                trace: trace.clone(),
            },
            state_store: &FakeStore {
                present: HashMap::new(),
            },
            observer: &FakeObserver {
                trace: trace.clone(),
                cfg: default_cfg(100),
                shutdown: Cell::new(false),
            },
        };
        run_pool_worker(0, 1, &deps).unwrap();
        let out = trace.borrow().sink_deltas.clone();
        drop(trace);
        out
    }

    assert_eq!(run_unrelated_batches(5), vec![(1, Lsn(150), 0)]);
    assert_eq!(
        run_unrelated_batches(20),
        vec![(1, Lsn(260), 0), (1, Lsn(300), 0)]
    );
}

#[test]
fn pool_worker_streams_tx_chunks_into_engine_and_commits_once() {
    use crate::wire::JournalTxChunk;

    let trace = Rc::new(RefCell::new(Trace::default()));
    let v1 = sample_view(
        1,
        REL_A,
        ViewStatus::Active,
        Some(Lsn(100)),
        Some(Lsn(100)),
        Some(Uuid::from_u128(1)),
    );
    let stream = VecDeque::from([
        JournalRead::TxChunk {
            relations: vec![
                pgoutput_relation(REL_A, "id"),
                pgoutput_relation(REL_UNRELATED, "id"),
            ],
            commit_lsn: Lsn(500),
            chunk: JournalTxChunk {
                rel_ids: vec![REL_A],
                payloads: vec![pgoutput_insert(REL_A, "1"), pgoutput_insert(REL_A, "2")],
            },
        },
        JournalRead::TxChunk {
            relations: vec![],
            commit_lsn: Lsn(500),
            chunk: JournalTxChunk {
                rel_ids: vec![REL_UNRELATED],
                payloads: vec![b"SKIP_ME".to_vec()],
            },
        },
        JournalRead::Batch {
            relations: vec![],
            txs: vec![JournalTxRecord {
                commit_lsn: Lsn(500),
                rel_ids: vec![REL_A],
                payloads: vec![pgoutput_insert(REL_A, "3")],
            }],
        },
    ]);
    let deps = PoolWorkerDeps {
        engine_factory: &FakeEngineFactory {
            trace: trace.clone(),
            next_cp: Rc::new(RefCell::new(1)),
        },
        journal_factory: &FakeJournalFactory {
            per_open: RefCell::new(VecDeque::from([Rc::new(RefCell::new(stream))])),
        },
        catalog: &FakeCatalog {
            views: RefCell::new(vec![v1]),
            trace: trace.clone(),
            fail_update_cp: false,
        },
        sink: &FakeSink {
            trace: trace.clone(),
        },
        state_store: &FakeStore {
            present: HashMap::new(),
        },
        observer: &FakeObserver {
            trace: trace.clone(),
            cfg: default_cfg(100),
            shutdown: Cell::new(false),
        },
    };

    run_pool_worker(0, 1, &deps).unwrap();
    let t = trace.borrow();
    assert_eq!(t.pushed, vec![2, 1]);
    assert_eq!(t.steps, vec![3]);
    assert_eq!(t.sink_deltas, vec![(1, Lsn(500), 3)]);
}

#[test]
fn checkpoint_stagger_spreads_consecutive_view_ids() {
    use std::collections::HashSet;

    let tx_offsets: HashSet<u64> = (1..=8)
        .map(|id| initial_checkpoint_tx_offset(id, 2000))
        .collect();
    assert_eq!(tx_offsets.len(), 8);
    assert!(tx_offsets.iter().all(|&o| o < 1000));
    assert_eq!(initial_checkpoint_tx_offset(1, 5), 0);

    let time_offsets: HashSet<Duration> = (1..=8)
        .map(|id| initial_checkpoint_time_offset(id, 60))
        .collect();
    assert_eq!(time_offsets.len(), 8);
    assert!(time_offsets.iter().all(|&d| d < Duration::from_secs(30)));
    assert_eq!(initial_checkpoint_time_offset(1, 5), Duration::ZERO);
}

#[test]
fn adaptive_batch_shrinks_on_slow_step_and_recovers_on_fast_step() {
    assert_eq!(next_adaptive_batch(64, 60_000, 64), 32);
    assert_eq!(next_adaptive_batch(32, 60_000, 64), 16);
    assert_eq!(next_adaptive_batch(2, 60_000, 64), 1);
    assert_eq!(next_adaptive_batch(1, 60_000, 64), 1);
    assert_eq!(next_adaptive_batch(16, 30_000, 64), 16);
    assert_eq!(next_adaptive_batch(16, 5_000, 64), 32);
    assert_eq!(next_adaptive_batch(32, 5_000, 64), 64);
    assert_eq!(next_adaptive_batch(64, 5_000, 64), 64);
}

#[test]
fn fair_scheduler_prevents_heavy_view_from_starving_light_sibling() {
    struct DelayingEngine {
        delay: Duration,
        trace: Rc<RefCell<Trace>>,
    }
    impl ComputeEngine for DelayingEngine {
        fn step(&self, mutations: Vec<(usize, SourceMutation)>) -> Result<Vec<(Row, i64)>, String> {
            if !self.delay.is_zero() {
                std::thread::sleep(self.delay);
            }
            let n = mutations.len();
            self.trace.borrow_mut().steps.push(n);
            Ok((0..n)
                .map(|i| (Row(vec![Value::Int64(i as i64)]), 1))
                .collect())
        }
        fn push_mutations(&self, _m: Vec<(usize, SourceMutation)>) -> Result<(), String> {
            Ok(())
        }
        fn commit_step(&self) -> Result<Vec<(Row, i64)>, String> {
            Ok(vec![])
        }
        fn checkpoint(&self) -> Result<CheckpointInfo, String> {
            Ok(CheckpointInfo {
                uuid: Uuid::from_u128(99),
            })
        }
        fn gc_checkpoints(&self, _keep: Uuid) -> Result<(), String> {
            Ok(())
        }
        fn shutdown(self) {}
    }

    struct DelayingFactory {
        delays: RefCell<VecDeque<Duration>>,
        trace: Rc<RefCell<Trace>>,
    }
    impl ComputeEngineFactory for DelayingFactory {
        type Engine = DelayingEngine;
        fn spawn(&self, _cfg: EngineLaunchConfig) -> Result<DelayingEngine, String> {
            let delay = self.delays.borrow_mut().pop_front().unwrap_or(Duration::ZERO);
            Ok(DelayingEngine {
                delay,
                trace: self.trace.clone(),
            })
        }
    }

    let make_reads = || {
        let mut q = VecDeque::new();
        for i in 1..=6u64 {
            let rels = if i == 1 {
                vec![pgoutput_relation(REL_A, "id")]
            } else {
                vec![]
            };
            q.push_back(JournalRead::Batch {
                relations: rels,
                txs: vec![JournalTxRecord {
                    commit_lsn: Lsn(100 + i * 10),
                    rel_ids: vec![REL_A],
                    payloads: vec![pgoutput_insert(REL_A, &i.to_string())],
                }],
            });
        }
        Rc::new(RefCell::new(q))
    };

    let trace = Rc::new(RefCell::new(Trace::default()));
    let v1 = sample_view(
        1,
        REL_A,
        ViewStatus::Active,
        Some(Lsn(100)),
        Some(Lsn(100)),
        Some(Uuid::from_u128(1)),
    );
    let v2 = sample_view(
        2,
        REL_A,
        ViewStatus::Active,
        Some(Lsn(100)),
        Some(Lsn(100)),
        Some(Uuid::from_u128(2)),
    );

    let deps = PoolWorkerDeps {
        engine_factory: &DelayingFactory {
            delays: RefCell::new(VecDeque::from([Duration::from_millis(35), Duration::ZERO])),
            trace: trace.clone(),
        },
        journal_factory: &FakeJournalFactory {
            per_open: RefCell::new(VecDeque::from([make_reads(), make_reads()])),
        },
        catalog: &FakeCatalog {
            views: RefCell::new(vec![v1, v2]),
            trace: trace.clone(),
            fail_update_cp: false,
        },
        sink: &FakeSink {
            trace: trace.clone(),
        },
        state_store: &FakeStore {
            present: HashMap::new(),
        },
        observer: &FakeObserver {
            trace: trace.clone(),
            cfg: default_cfg(100),
            shutdown: Cell::new(false),
        },
    };

    run_pool_worker(0, 1, &deps).unwrap();
    let deltas = &trace.borrow().sink_deltas;
    let v2_last = deltas.iter().rposition(|d| d.0 == 2).unwrap();
    let v1_last = deltas.iter().rposition(|d| d.0 == 1).unwrap();
    assert!(
        v2_last < v1_last,
        "expected light view 2 to finish before heavy view 1, got order: {deltas:?}"
    );
}

struct RssObserver {
    rss_seq: RefCell<VecDeque<u64>>,
    trims: Cell<u32>,
    cfg: SessionConfig,
    trace: Rc<RefCell<Trace>>,
}

impl SessionObserver for RssObserver {
    fn should_shutdown(&self) -> bool {
        false
    }
    fn poll_signals(&self) {}
    fn config(&self) -> SessionConfig {
        self.cfg
    }
    fn process_rss_bytes(&self) -> Option<u64> {
        self.rss_seq.borrow_mut().pop_front()
    }
    fn trim_heap(&self) {
        self.trims.set(self.trims.get() + 1);
    }
    fn log(&self, msg: &str) {
        self.trace.borrow_mut().logs.push(msg.to_string());
    }
    fn warn(&self, msg: &str) {
        self.trace.borrow_mut().logs.push(msg.to_string());
    }
}

fn make_mounted_view(
    view_id: i64,
    applied: u64,
    cp: u64,
    vruntime_us: u64,
    trace: &Rc<RefCell<Trace>>,
    next_cp: &Rc<RefCell<u128>>,
) -> MountedView<FakeEngine, FakeJournalReader> {
    let view = sample_view(
        view_id,
        REL_A,
        ViewStatus::Active,
        Some(Lsn(applied)),
        Some(Lsn(cp)),
        Some(Uuid::from_u128(view_id as u128)),
    );
    MountedView {
        view,
        engine: FakeEngine {
            trace: trace.clone(),
            next_cp: next_cp.clone(),
        },
        reader: FakeJournalReader {
            reads: Rc::new(RefCell::new(VecDeque::new())),
        },
        watermark: LsnWatermark::from_persisted(Lsn(cp), Lsn(applied)).unwrap(),
        cursor_lsn: Lsn(applied),
        mounted_cp_uuid: Uuid::from_u128(view_id as u128),
        relations: RelationCache::default(),
        tx_since_checkpoint: 0,
        last_checkpoint_at: Instant::now(),
        pending_empty_lsn: None,
        skipped_empty_batches: 0,
        last_applied_flush_at: Instant::now(),
        now: Instant::now(),
        staged_chunk_tx: None,
        pending_chunk: None,
        vruntime_us,
        adaptive_batch_txs: 64,
    }
}

#[test]
fn memory_guard_soft_reclaims_via_checkpoint_and_trim() {
    let trace = Rc::new(RefCell::new(Trace::default()));
    let next_cp = Rc::new(RefCell::new(10));
    let limit = 100 * 1024 * 1024;
    let mut cfg = default_cfg(2000);
    cfg.max_rss_bytes = Some(limit);

    let obs = RssObserver {
        rss_seq: RefCell::new(VecDeque::from([
            limit * 95 / 100, // triggers soft checkpoint + trim
            limit * 80 / 100, // dropped well below 120% hard line
        ])),
        trims: Cell::new(0),
        cfg,
        trace: trace.clone(),
    };
    let deps = PoolWorkerDeps {
        engine_factory: &FakeEngineFactory {
            trace: trace.clone(),
            next_cp: next_cp.clone(),
        },
        journal_factory: &FakeJournalFactory {
            per_open: RefCell::new(VecDeque::new()),
        },
        catalog: &FakeCatalog {
            views: RefCell::new(vec![]),
            trace: trace.clone(),
            fail_update_cp: false,
        },
        sink: &FakeSink {
            trace: trace.clone(),
        },
        state_store: &FakeStore {
            present: HashMap::new(),
        },
        observer: &obs,
    };

    let mut mounted = BTreeMap::new();
    mounted.insert(1, make_mounted_view(1, 200, 100, 1_000, &trace, &next_cp));
    memory::enforce_memory_budget(&deps, cfg, &mut mounted);

    assert_eq!(obs.trims.get(), 1);
    assert_eq!(trace.borrow().checkpoints.len(), 1);
    assert!(trace.borrow().statuses.is_empty());
    assert!(mounted.contains_key(&1));
}

#[test]
fn memory_guard_hard_circuit_breaks_heaviest_view_at_120_pct() {
    let trace = Rc::new(RefCell::new(Trace::default()));
    let next_cp = Rc::new(RefCell::new(20));
    let limit = 100 * 1024 * 1024;
    let mut cfg = default_cfg(2000);
    cfg.max_rss_bytes = Some(limit);

    let obs = RssObserver {
        rss_seq: RefCell::new(VecDeque::from([
            limit * 130 / 100, // above soft line
            limit * 125 / 100, // still above 120% hard line after trim
        ])),
        trims: Cell::new(0),
        cfg,
        trace: trace.clone(),
    };
    let deps = PoolWorkerDeps {
        engine_factory: &FakeEngineFactory {
            trace: trace.clone(),
            next_cp: next_cp.clone(),
        },
        journal_factory: &FakeJournalFactory {
            per_open: RefCell::new(VecDeque::new()),
        },
        catalog: &FakeCatalog {
            views: RefCell::new(vec![]),
            trace: trace.clone(),
            fail_update_cp: false,
        },
        sink: &FakeSink {
            trace: trace.clone(),
        },
        state_store: &FakeStore {
            present: HashMap::new(),
        },
        observer: &obs,
    };

    let mut mounted = BTreeMap::new();
    mounted.insert(1, make_mounted_view(1, 200, 100, 90_000, &trace, &next_cp));
    mounted.insert(2, make_mounted_view(2, 200, 200, 5_000, &trace, &next_cp));
    memory::enforce_memory_budget(&deps, cfg, &mut mounted);

    assert_eq!(obs.trims.get(), 2);
    assert!(!mounted.contains_key(&1));
    assert!(mounted.contains_key(&2));
    assert_eq!(trace.borrow().statuses, vec![(1, ViewStatus::Error)]);
}

#[test]
fn pool_worker_binds_shifted_runtime_oid_and_detects_truncate() {
    let trace = Rc::new(RefCell::new(Trace::default()));
    let v1 = sample_view(
        1,
        REL_A,
        ViewStatus::Active,
        Some(Lsn(100)),
        Some(Lsn(100)),
        Some(Uuid::from_u128(1)),
    );
    let shifted_oid: u32 = 77777;
    let mut shifted_rel = vec![b'R'];
    shifted_rel.extend_from_slice(&shifted_oid.to_be_bytes());
    shifted_rel.extend_from_slice(b"public\0");
    shifted_rel.extend_from_slice(format!("t_{REL_A}\0").as_bytes());
    shifted_rel.push(b'd');
    shifted_rel.extend_from_slice(&1u16.to_be_bytes());
    shifted_rel.push(0x01);
    shifted_rel.extend_from_slice(b"id\0");
    shifted_rel.extend_from_slice(&20u32.to_be_bytes());
    shifted_rel.extend_from_slice(&(-1i32).to_be_bytes());

    let stream = Rc::new(RefCell::new(VecDeque::from([
        JournalRead::Batch {
            relations: vec![shifted_rel],
            txs: vec![JournalTxRecord {
                commit_lsn: Lsn(150),
                rel_ids: vec![shifted_oid],
                payloads: vec![pgoutput_insert(shifted_oid, "42")],
            }],
        },
        JournalRead::Batch {
            relations: vec![],
            txs: vec![JournalTxRecord {
                commit_lsn: Lsn(200),
                rel_ids: vec![shifted_oid],
                payloads: vec![pgoutput_truncate(shifted_oid)],
            }],
        },
    ])));
    let deps = PoolWorkerDeps {
        engine_factory: &FakeEngineFactory {
            trace: trace.clone(),
            next_cp: Rc::new(RefCell::new(2)),
        },
        journal_factory: &FakeJournalFactory {
            per_open: RefCell::new(VecDeque::from([stream])),
        },
        catalog: &FakeCatalog {
            views: RefCell::new(vec![v1]),
            trace: trace.clone(),
            fail_update_cp: false,
        },
        sink: &FakeSink {
            trace: trace.clone(),
        },
        state_store: &FakeStore {
            present: HashMap::new(),
        },
        observer: &FakeObserver {
            trace: trace.clone(),
            cfg: default_cfg(10),
            shutdown: Cell::new(false),
        },
    };
    run_pool_worker(0, 1, &deps).unwrap();
    let t = trace.borrow();
    assert_eq!(t.sink_deltas, vec![(1, Lsn(150), 1)]);
    assert_eq!(t.resyncs, vec![1]);
}

#[test]
fn burst_coalesce_preserves_following_chunked_large_tx() {
    use crate::wire::JournalTxChunk;

    let trace = Rc::new(RefCell::new(Trace::default()));
    let v1 = sample_view(
        1,
        REL_A,
        ViewStatus::Active,
        Some(Lsn(100)),
        Some(Lsn(100)),
        Some(Uuid::from_u128(1)),
    );
    let stream = Rc::new(RefCell::new(VecDeque::from([
        // Step 1 primary: small tx #1 (with Relation header so payloads decode).
        JournalRead::Batch {
            relations: vec![pgoutput_relation(REL_A, "id")],
            txs: vec![JournalTxRecord {
                commit_lsn: Lsn(120),
                rel_ids: vec![REL_A],
                payloads: vec![pgoutput_insert(REL_A, "1")],
            }],
        },
        // Step 1 secondary coalesce: Empty.
        JournalRead::Empty,
        // Step 2 primary: small tx #2 triggers burst coalescing.
        JournalRead::Batch {
            relations: vec![],
            txs: vec![JournalTxRecord {
                commit_lsn: Lsn(150),
                rel_ids: vec![REL_A],
                payloads: vec![pgoutput_insert(REL_A, "2")],
            }],
        },
        // Step 2 secondary coalesce returns TxChunk #1 of large tx (LSN 200)!
        JournalRead::TxChunk {
            relations: vec![],
            commit_lsn: Lsn(200),
            chunk: JournalTxChunk {
                rel_ids: vec![REL_A],
                payloads: vec![pgoutput_insert(REL_A, "10"), pgoutput_insert(REL_A, "11")],
            },
        },
        // Step 3 drains deferred pending_chunk (#1); Step 4 reads chunk #2; Step 5 reads commit tail.
        JournalRead::TxChunk {
            relations: vec![],
            commit_lsn: Lsn(200),
            chunk: JournalTxChunk {
                rel_ids: vec![REL_A],
                payloads: vec![pgoutput_insert(REL_A, "12")],
            },
        },
        JournalRead::Batch {
            relations: vec![],
            txs: vec![JournalTxRecord {
                commit_lsn: Lsn(200),
                rel_ids: vec![REL_A],
                payloads: vec![pgoutput_insert(REL_A, "13")],
            }],
        },
        // Step 6 primary: trailing small tx #3; secondary coalesce: Empty.
        JournalRead::Batch {
            relations: vec![],
            txs: vec![JournalTxRecord {
                commit_lsn: Lsn(250),
                rel_ids: vec![REL_A],
                payloads: vec![pgoutput_insert(REL_A, "99")],
            }],
        },
        JournalRead::Empty,
    ])));
    let mut cfg = default_cfg(100);
    cfg.burst_coalesce_ms = 1;
    let deps = PoolWorkerDeps {
        engine_factory: &FakeEngineFactory {
            trace: trace.clone(),
            next_cp: Rc::new(RefCell::new(2)),
        },
        journal_factory: &FakeJournalFactory {
            per_open: RefCell::new(VecDeque::from([stream])),
        },
        catalog: &FakeCatalog {
            views: RefCell::new(vec![v1]),
            trace: trace.clone(),
            fail_update_cp: false,
        },
        sink: &FakeSink { trace: trace.clone() },
        state_store: &FakeStore { present: HashMap::new() },
        observer: &FakeObserver {
            trace: trace.clone(),
            cfg,
            shutdown: Cell::new(false),
        },
    };
    run_pool_worker(0, 1, &deps).unwrap();
    let t = trace.borrow();
    assert!(t.logs.iter().any(|l| l == "coalesce_wait:1"), "expected burst coalesce wait: {:?}", t.logs);
    assert_eq!(
        t.sink_deltas,
        vec![(1, Lsn(120), 1), (1, Lsn(150), 1), (1, Lsn(200), 4), (1, Lsn(250), 1)]
    );
    assert_eq!(t.pushed, vec![2, 1, 1]);
    assert_eq!(t.steps, vec![1, 1, 4, 1]);
}


