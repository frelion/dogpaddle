//! DST: real segmented journal (simulated disk) -> real pool worker event loop
//! -> fake DBSP engine with durable checkpoints -> fake atomic PG sink/catalog.
//!
//! The view is `SELECT count(*) FROM t` over a PK table, so any engine state
//! that silently misses or double-counts a transaction produces a wrong target
//! row. The pool worker is crashed at random points (inside the sink before or
//! after the atomic commit, inside the engine) and restarted from the durable
//! catalog + checkpoint store, under random RSS pressure (memory guard) and
//! random checkpoint policies, with a simulated clock.
//!
//! Oracles:
//! 1. after every run, the target table equals `count(*)` of the PG history up
//!    to the catalog's `applied_lsn` (byte-exact row comparison);
//! 2. the view never leaves `active` (no spurious error / resync / invalid);
//! 3. the view catches up to the end of history (liveness).

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::rc::Rc;
use std::time::{Duration, Instant};

use uuid::Uuid;

use super::{Rng, SimCrash, SimFs, Supervised, run_seeds, supervise};
use crate::journal::{SegmentedJournalReader, SegmentedJournalWriter};
use crate::plan::{ColumnSpec, LogicalPlan, PlanNode, SourceMutation, SourceTableSpec};
use crate::ports::{
    CheckpointInfo, ComputeEngine, ComputeEngineFactory, DeltaSink, EngineLaunchConfig,
    InitialLoadPopulate, JournalReaderFactory, JournalWriter, StateStore, ViewCatalog, ViewRecord,
    ViewStatus,
};
use crate::protocol::pool_worker::{PoolWorkerDeps, SessionConfig, SessionObserver, run_pool_worker};
use crate::types::{Lsn, PgType, Row, Value};
use crate::wire::{JournalTxChunk, JournalTxRecord};

const REL: u32 = 16_384;
const VIEW_ID: i64 = 7;

fn relation_msg() -> Vec<u8> {
    let mut b = vec![b'R'];
    b.extend_from_slice(&REL.to_be_bytes());
    b.extend_from_slice(b"public\0t\0d");
    b.extend_from_slice(&1u16.to_be_bytes());
    b.push(0x01);
    b.extend_from_slice(b"id\0");
    b.extend_from_slice(&20u32.to_be_bytes());
    b.extend_from_slice(&(-1i32).to_be_bytes());
    b
}

fn dml_msg(insert: bool, id: i64) -> Vec<u8> {
    let text = id.to_string();
    let mut b = vec![if insert { b'I' } else { b'D' }];
    b.extend_from_slice(&REL.to_be_bytes());
    b.push(if insert { b'N' } else { b'K' });
    b.extend_from_slice(&1u16.to_be_bytes());
    b.push(b't');
    b.extend_from_slice(&(text.len() as i32).to_be_bytes());
    b.extend_from_slice(text.as_bytes());
    b
}

fn view_record(world: &World) -> ViewRecord {
    let col = ColumnSpec {
        name: "id".to_string(),
        pg_type: PgType::Int8,
    };
    ViewRecord {
        view_id: VIEW_ID,
        view_name: "v_count".to_string(),
        target_schema: "public".to_string(),
        target_table: "v_count".to_string(),
        plan: LogicalPlan {
            plan_version: crate::plan::CURRENT_PLAN_VERSION,
            sources: vec![SourceTableSpec {
                source_id: 0,
                schema: "public".to_string(),
                table: "t".to_string(),
                columns: vec![col.clone()],
                pk_col_indices: Some(vec![0]),
                non_null_col_indices: Vec::new(),
            }],
            output_columns: vec![col],
            root: PlanNode::Scan { source_id: 0 },
        },
        status: world.status,
        applied_lsn: Some(world.applied),
        checkpoint_lsn: Some(world.cp_lsn),
        checkpoint_uuid: Some(world.cp_uuid),
    }
}

/// Durable world state: PG catalog + target table + checkpoint store + history.
struct World {
    history: Vec<(Lsn, Vec<(bool, i64)>)>,
    applied: Lsn,
    cp_lsn: Lsn,
    cp_uuid: Uuid,
    status: ViewStatus,
    target: BTreeMap<String, i64>,
    checkpoints: HashMap<Uuid, BTreeSet<i64>>,
    next_uuid: u128,
    rng: Rng,
    crash_rate: u32,
    rss_pressure: u32,
    violation: Option<String>,
}

type Shared = Rc<RefCell<World>>;

fn maybe_crash(world: &Shared) {
    let mut w = world.borrow_mut();
    let rate = w.crash_rate;
    if w.rng.chance(rate) {
        drop(w);
        std::panic::panic_any(SimCrash);
    }
}

fn count_row(n: usize) -> Row {
    Row(vec![Value::Int64(n as i64)])
}

struct CountEngine {
    world: Shared,
    keys: RefCell<BTreeSet<i64>>,
    pending: RefCell<Vec<(usize, SourceMutation)>>,
}

impl CountEngine {
    fn apply(&self, muts: Vec<(usize, SourceMutation)>) -> Result<Vec<(Row, i64)>, String> {
        maybe_crash(&self.world);
        let mut keys = self.keys.borrow_mut();
        let before = keys.len();
        for (_, m) in muts {
            let Some(Value::Int64(id)) = (match &m {
                SourceMutation::MapInsert { pk, .. } | SourceMutation::MapDelete { pk } => pk.0.first(),
                _ => None,
            }) else {
                return Err(format!("unexpected mutation {m:?}"));
            };
            let ok = match m {
                SourceMutation::MapInsert { .. } => keys.insert(*id),
                _ => keys.remove(id),
            };
            if !ok {
                return Err(format!("engine state diverged from source at key {id}"));
            }
        }
        let mut out = Vec::new();
        if before > 0 {
            out.push((count_row(before), -1));
        }
        if !keys.is_empty() {
            out.push((count_row(keys.len()), 1));
        }
        Ok(out)
    }
}

impl ComputeEngine for CountEngine {
    fn step(&self, mutations: Vec<(usize, SourceMutation)>) -> Result<Vec<(Row, i64)>, String> {
        self.apply(mutations)
    }

    fn push_mutations(&self, mutations: Vec<(usize, SourceMutation)>) -> Result<(), String> {
        self.pending.borrow_mut().extend(mutations);
        Ok(())
    }

    fn commit_step(&self) -> Result<Vec<(Row, i64)>, String> {
        let pending = std::mem::take(&mut *self.pending.borrow_mut());
        self.apply(pending)
    }

    fn checkpoint(&self) -> Result<CheckpointInfo, String> {
        maybe_crash(&self.world);
        let mut w = self.world.borrow_mut();
        w.next_uuid += 1;
        let uuid = Uuid::from_u128(w.next_uuid);
        w.checkpoints.insert(uuid, self.keys.borrow().clone());
        Ok(CheckpointInfo { uuid })
    }

    fn gc_checkpoints(&self, keep: Uuid) -> Result<(), String> {
        self.world.borrow_mut().checkpoints.retain(|u, _| *u == keep);
        Ok(())
    }

    fn shutdown(self) {}
}

struct CountEngineFactory(Shared);

impl ComputeEngineFactory for CountEngineFactory {
    type Engine = CountEngine;

    fn spawn(&self, cfg: EngineLaunchConfig) -> Result<CountEngine, String> {
        let uuid = cfg
            .storage
            .and_then(|s| s.init_checkpoint)
            .ok_or("warm mount without checkpoint")?;
        let keys = self.0.borrow().checkpoints.get(&uuid).cloned().ok_or("checkpoint missing")?;
        Ok(CountEngine {
            world: self.0.clone(),
            keys: RefCell::new(keys),
            pending: RefCell::new(Vec::new()),
        })
    }
}

struct Catalog(Shared);

impl Catalog {
    fn violate(&self, msg: String) {
        self.0.borrow_mut().violation.get_or_insert(msg);
    }
}

impl ViewCatalog for Catalog {
    fn list_active_views_for_shard(&self, _shard: usize, _pool: usize) -> Result<Vec<ViewRecord>, String> {
        let w = self.0.borrow();
        Ok((w.status == ViewStatus::Active).then(|| view_record(&w)).into_iter().collect())
    }

    fn clear_checkpoint_for_resync(&self, _view_id: i64) -> Result<(), String> {
        self.violate("view unexpectedly required a cold resync".to_string());
        self.0.borrow_mut().status = ViewStatus::Resyncing;
        Ok(())
    }

    fn update_checkpoint(&self, _view_id: i64, lsn: Lsn, uuid: Uuid) -> Result<(), String> {
        maybe_crash(&self.0);
        let mut w = self.0.borrow_mut();
        w.cp_lsn = lsn;
        w.cp_uuid = uuid;
        Ok(())
    }

    fn set_view_status(&self, _view_id: i64, status: ViewStatus, err: Option<&str>) -> Result<(), String> {
        self.violate(format!("view status -> {status:?}: {err:?}"));
        self.0.borrow_mut().status = status;
        Ok(())
    }
}

struct Sink(Shared);

impl DeltaSink for Sink {
    fn run_initial_tx(&self, _v: &ViewRecord, _lsn: Lsn, _p: &mut InitialLoadPopulate<'_>) -> Result<(), String> {
        Err("bootstrap is outside this simulation".to_string())
    }

    fn apply_deltas_tx(&self, _view: &ViewRecord, deltas: &[(Row, i64)], lsn: Lsn) -> Result<(), String> {
        maybe_crash(&self.0);
        {
            // One atomic PG transaction: target rows + applied_lsn.
            let mut w = self.0.borrow_mut();
            for (row, weight) in deltas {
                *w.target.entry(format!("{row:?}")).or_default() += weight;
            }
            w.target.retain(|_, n| *n != 0);
            w.applied = lsn;
        }
        maybe_crash(&self.0);
        Ok(())
    }
}

struct Store;

impl StateStore for Store {
    fn view_dir(&self, view_id: i64) -> PathBuf {
        PathBuf::from(format!("/sim/view_{view_id}"))
    }
    fn dir_exists(&self, _view_id: i64) -> bool {
        true
    }
    fn prepare_clean_dir(&self, view_id: i64) -> Result<PathBuf, String> {
        Ok(self.view_dir(view_id))
    }
    fn remove_dir(&self, _view_id: i64) {}
}

struct Readers {
    fs: SimFs,
    dir: PathBuf,
    observer: Rc<Observer>,
}

impl JournalReaderFactory for Readers {
    type Reader = SegmentedJournalReader<SimFs>;

    fn open_reader(&self) -> Self::Reader {
        SegmentedJournalReader::with_byte_budget(self.fs.clone(), self.dir.clone(), 256)
    }

    fn wait_for_data_or_shutdown(&self, _min_known_lsn: Lsn, _timeout_ms: i64) -> bool {
        !self.observer.should_shutdown()
    }
}

struct Observer {
    world: Shared,
    base: Instant,
    ticks: Cell<u64>,
    budget: Cell<u64>,
    cfg: SessionConfig,
}

impl SessionObserver for Observer {
    fn should_shutdown(&self) -> bool {
        self.budget.get() == 0
    }
    fn poll_signals(&self) {
        self.budget.set(self.budget.get().saturating_sub(1));
    }
    fn config(&self) -> SessionConfig {
        self.cfg
    }
    fn now(&self) -> Instant {
        self.ticks.set(self.ticks.get() + 1);
        self.base + Duration::from_millis(150 * self.ticks.get())
    }
    fn process_rss_bytes(&self) -> Option<u64> {
        let mut w = self.world.borrow_mut();
        let p = w.rss_pressure;
        // Above the soft (90%) checkpoint threshold, below the hard (120%) circuit breaker.
        Some(if w.rng.chance(p) { 100 } else { 10 })
    }
    fn coalesce_wait(&self, _ms: u64) {}
    fn log(&self, _msg: &str) {}
    fn warn(&self, _msg: &str) {}
}

fn expected_target(world: &World) -> BTreeMap<String, i64> {
    let mut keys = BTreeSet::new();
    for (lsn, ops) in &world.history {
        if *lsn > world.applied {
            break;
        }
        for (insert, id) in ops {
            if *insert {
                keys.insert(*id);
            } else {
                keys.remove(id);
            }
        }
    }
    let mut out = BTreeMap::new();
    if !keys.is_empty() {
        out.insert(format!("{:?}", count_row(keys.len())), 1);
    }
    out
}

fn gen_history(rng: &mut Rng) -> Vec<(Lsn, Vec<(bool, i64)>)> {
    let mut live: Vec<i64> = Vec::new();
    let mut next_id = 1;
    let mut lsn = 1_000;
    (0..10 + rng.below(40))
        .map(|_| {
            lsn += 10 + rng.below(10);
            let ops = (0..1 + rng.below(4))
                .map(|_| {
                    if !live.is_empty() && rng.chance(3_500) {
                        let idx = rng.below(live.len() as u64) as usize;
                        (false, live.swap_remove(idx))
                    } else {
                        next_id += 1;
                        live.push(next_id);
                        (true, next_id)
                    }
                })
                .collect();
            (Lsn(lsn), ops)
        })
        .collect()
}

fn write_tx(writer: &mut SegmentedJournalWriter<SimFs>, rels: &[Vec<u8>], lsn: Lsn, ops: &[(bool, i64)], chunked: bool) {
    let mut payloads: Vec<Vec<u8>> = ops.iter().map(|(ins, id)| dml_msg(*ins, *id)).collect();
    if chunked && payloads.len() > 1 {
        let tail = payloads.split_off(payloads.len() - 1);
        for p in payloads {
            let chunk = JournalTxChunk { rel_ids: vec![REL], payloads: vec![p] };
            writer.append_tx_chunk(lsn, rels, &chunk).expect("sim journal chunk");
        }
        payloads = tail;
    }
    let rec = JournalTxRecord { commit_lsn: lsn, rel_ids: vec![REL], payloads };
    writer.append_batch(rels, &[rec]).expect("sim journal append");
}

fn simulate(seed: u64) -> Result<(), String> {
    let mut rng = Rng::new(seed);
    let history = gen_history(&mut rng);
    let origin = Lsn(1_000);
    let world: Shared = Rc::new(RefCell::new(World {
        history: history.clone(),
        applied: origin,
        cp_lsn: origin,
        cp_uuid: Uuid::from_u128(1),
        status: ViewStatus::Active,
        target: BTreeMap::new(),
        checkpoints: HashMap::from([(Uuid::from_u128(1), BTreeSet::new())]),
        next_uuid: 1,
        rng: Rng::new(rng.next_u64()),
        crash_rate: [0, 300, 1_500][rng.below(3) as usize],
        rss_pressure: [0, 2_000, 8_000][rng.below(3) as usize],
        violation: None,
    }));
    let fs = SimFs::new(rng.next_u64());
    let dir = PathBuf::from("/sim/journal");
    let (mut writer, _) = SegmentedJournalWriter::open(fs.clone(), dir.clone(), 256).expect("open sim journal");
    writer.reset_to_origin(origin).expect("journal origin");
    let rels = vec![relation_msg()];
    let cfg = SessionConfig {
        min_spill_bytes: 1024,
        max_rss_bytes: Some(100),
        checkpoint_interval_tx: [0, 1, 3][rng.below(3) as usize],
        checkpoint_interval_sec: [0, 1][rng.below(2) as usize],
        wait_timeout_ms: 0,
        max_batch_txs: 1 + rng.below(3) as usize,
        burst_coalesce_ms: 0,
    };
    let mut written = 0;
    for round in 0..200 {
        let batch = (rng.below(3) as usize).min(history.len() - written);
        for (lsn, ops) in &history[written..written + batch] {
            write_tx(&mut writer, &rels, *lsn, ops, rng.chance(3_000));
        }
        written += batch;
        if round >= 150 {
            world.borrow_mut().crash_rate = 0;
            world.borrow_mut().rss_pressure = 0;
        }
        let observer = Rc::new(Observer {
            world: world.clone(),
            base: Instant::now(),
            ticks: Cell::new(0),
            // Short crash-prone runs first, then long calm runs that must converge.
            budget: Cell::new(if round >= 150 { 2_000 } else { 1 + rng.below(12) }),
            cfg,
        });
        let readers = Readers { fs: fs.clone(), dir: dir.clone(), observer: observer.clone() };
        let deps = PoolWorkerDeps {
            engine_factory: &CountEngineFactory(world.clone()),
            journal_factory: &readers,
            catalog: &Catalog(world.clone()),
            sink: &Sink(world.clone()),
            state_store: &Store,
            observer: observer.as_ref(),
        };
        if let Supervised::Ran(Err(e)) = supervise(|| run_pool_worker(0, 1, &deps)) {
            return Err(format!("pool worker error: {e}"));
        }
        let w = world.borrow();
        if let Some(v) = &w.violation {
            return Err(v.clone());
        }
        if w.target != expected_target(&w) {
            return Err(format!(
                "target diverged at applied_lsn {}: got {:?}, want {:?} (checkpoint_lsn {})",
                w.applied,
                w.target,
                expected_target(&w),
                w.cp_lsn
            ));
        }
        if written == history.len() && w.applied == history.last().map_or(origin, |h| h.0) {
            return Ok(());
        }
    }
    let w = world.borrow();
    Err(format!(
        "liveness: view never caught up (applied {}, checkpoint {}, status {:?}, last {:?})",
        w.applied,
        w.cp_lsn,
        w.status,
        history.last().map(|h| h.0)
    ))
}

#[test]
fn dst_pool_worker_checkpoint_recovery() {
    run_seeds("pool_worker", 300, simulate);
}
