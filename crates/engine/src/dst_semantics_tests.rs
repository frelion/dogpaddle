//! Deterministic differential simulation over the DBSP execution engine.
//!
//! Each seed generates a randomized stream of inserts, updates, and deletes
//! across tricky `NUMERIC` scales (`0`, `-0.00`, `1.0`, `1.00`,
//! `100000000000000000`, `100000000000000000.00`), `JSONB` payloads with
//! embedded scaled numbers, `BYTEA`, `TEXT`, `INT8`, and `NULL`, and evaluates
//! `GROUP BY`, `DISTINCT`, `JOIN`, and `Window` (`MIN`/`MAX`/`SUM`).
//!
//! Oracle after every step (fresh synchronous full-recompute circuit on live snapshot):
//! 1. incremental engine reports a representation conflict iff full recompute does;
//! 2. when conflict-free, the output multiset matches byte-for-byte on every
//!    column's `to_pg_text()`.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use dbsp::Runtime;
use dbsp::circuit::CircuitConfig;
use dogpaddle_core::plan::{
    AggFunc, AggSpec, ColumnSpec, Expr, JoinKind, LogicalPlan, PlanNode, SortKeySpec,
    SourceMutation, SourceTableSpec, WindowFrame, WindowFrameBound, WindowFrameMode,
    WindowFuncSpec,
};
use dogpaddle_core::types::{PgJsonb, PgNumeric, PgType, Row, RowPatch, Value, strip_repr_conflict};

use crate::compiler::{DynamicCircuitHandles, build_dynamic_circuit};

#[derive(Clone)]
struct Rng(u64);

impl Rng {
    const fn new(seed: u64) -> Self {
        Self(seed ^ 0x9E37_79B9_7F4A_7C15)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n.max(1)
    }
}

fn num(s: &str) -> Value {
    Value::Numeric(PgNumeric::parse(s).unwrap())
}

fn jb(s: &str) -> Value {
    Value::Jsonb(PgJsonb::parse(s).unwrap())
}

fn format_row_exact(row: &Row) -> Vec<Option<String>> {
    row.0.iter().map(Value::to_pg_text).collect()
}

fn apply_deltas(state: &mut BTreeMap<Vec<Option<String>>, i64>, deltas: Vec<(Row, i64)>) {
    for (row, w) in deltas {
        let key = format_row_exact(&row);
        let entry = state.entry(key).or_default();
        *entry += w;
        if *entry == 0 {
            state.remove(&format_row_exact(&row));
        }
    }
}

fn src_table(source_id: usize, name: &str, cols: Vec<(&str, PgType)>) -> SourceTableSpec {
    SourceTableSpec {
        source_id,
        schema: "public".into(),
        table: name.into(),
        columns: cols.into_iter().map(|(n, ty)| ColumnSpec { name: n.into(), pg_type: ty }).collect(),
        pk_col_indices: Some(vec![0]),
        non_null_col_indices: Vec::new(),
    }
}

fn agg_spec(func: AggFunc, col: Option<usize>, distinct: bool) -> AggSpec {
    let (arg, input_type, output_type) = match (func, col) {
        (AggFunc::CountStar, _) => (None, None, PgType::Int8),
        (AggFunc::Count, Some(c)) => (Some(Expr::Column(c)), Some(PgType::Numeric), PgType::Int8),
        (_, Some(c)) => (Some(Expr::Column(c)), Some(PgType::Numeric), PgType::Numeric),
        _ => unreachable!(),
    };
    AggSpec { func, arg, input_type, output_type, distinct, filter: None }
}

fn build_plan(kind: u64) -> LogicalPlan {
    let base_cols = vec![
        ("id", PgType::Int8),
        ("grp", PgType::Text),
        ("amt", PgType::Numeric),
        ("payload", PgType::Jsonb),
        ("raw", PgType::Bytea),
    ];
    match kind {
        0 => LogicalPlan::new(
            vec![src_table(0, "s0", base_cols)],
            vec![
                ColumnSpec { name: "payload".into(), pg_type: PgType::Jsonb },
                ColumnSpec { name: "cnt".into(), pg_type: PgType::Int8 },
                ColumnSpec { name: "cd".into(), pg_type: PgType::Int8 },
                ColumnSpec { name: "mn".into(), pg_type: PgType::Numeric },
                ColumnSpec { name: "mx".into(), pg_type: PgType::Numeric },
            ],
            PlanNode::Aggregate {
                input: Box::new(PlanNode::Scan { source_id: 0 }),
                group_by: vec![Expr::Column(3)],
                aggs: vec![
                    agg_spec(AggFunc::CountStar, None, false),
                    agg_spec(AggFunc::Count, Some(2), true),
                    agg_spec(AggFunc::Min, Some(2), false),
                    agg_spec(AggFunc::Max, Some(2), false),
                ],
                output_exprs: (0..5).map(Expr::Column).collect(),
                having: None,
            },
        ),
        1 => LogicalPlan::new(
            vec![src_table(0, "s0", base_cols)],
            vec![
                ColumnSpec { name: "amt".into(), pg_type: PgType::Numeric },
                ColumnSpec { name: "payload".into(), pg_type: PgType::Jsonb },
                ColumnSpec { name: "raw".into(), pg_type: PgType::Bytea },
            ],
            PlanNode::Distinct {
                input: Box::new(PlanNode::Project {
                    input: Box::new(PlanNode::Scan { source_id: 0 }),
                    exprs: vec![Expr::Column(2), Expr::Column(3), Expr::Column(4)],
                }),
            },
        ),
        2 => LogicalPlan::new(
            vec![
                src_table(0, "sl", base_cols),
                src_table(1, "sr", vec![("id", PgType::Int8), ("k", PgType::Numeric)]),
            ],
            vec![
                ColumnSpec { name: "id".into(), pg_type: PgType::Int8 },
                ColumnSpec { name: "amt".into(), pg_type: PgType::Numeric },
                ColumnSpec { name: "k".into(), pg_type: PgType::Numeric },
            ],
            PlanNode::Project {
                input: Box::new(PlanNode::Join {
                    kind: JoinKind::Left,
                    left: Box::new(PlanNode::Scan { source_id: 0 }),
                    right: Box::new(PlanNode::Scan { source_id: 1 }),
                    left_keys: vec![Expr::Column(2)],
                    right_keys: vec![Expr::Column(1)],
                    left_arity: 5,
                    right_arity: 2,
                }),
                exprs: vec![Expr::Column(0), Expr::Column(2), Expr::Column(6)],
            },
        ),
        _ => LogicalPlan::new(
            vec![src_table(0, "s0", base_cols)],
            vec![
                ColumnSpec { name: "id".into(), pg_type: PgType::Int8 },
                ColumnSpec { name: "grp".into(), pg_type: PgType::Text },
                ColumnSpec { name: "amt".into(), pg_type: PgType::Numeric },
                ColumnSpec { name: "payload".into(), pg_type: PgType::Jsonb },
                ColumnSpec { name: "raw".into(), pg_type: PgType::Bytea },
                ColumnSpec { name: "mn".into(), pg_type: PgType::Numeric },
                ColumnSpec { name: "mx".into(), pg_type: PgType::Numeric },
            ],
            PlanNode::Window {
                input: Box::new(PlanNode::Scan { source_id: 0 }),
                partition_by: vec![Expr::Column(1)],
                order_by: vec![SortKeySpec { expr: Expr::Column(0), desc: false, nulls_first: false }],
                frame: WindowFrame {
                    mode: if kind == 3 { WindowFrameMode::Rows } else { WindowFrameMode::Range },
                    start: WindowFrameBound::UnboundedPreceding,
                    end: if kind == 3 { WindowFrameBound::UnboundedFollowing } else { WindowFrameBound::CurrentRow },
                },
                funcs: vec![
                    WindowFuncSpec::Agg(agg_spec(AggFunc::Min, Some(2), false)),
                    WindowFuncSpec::Agg(agg_spec(AggFunc::Max, Some(2), false)),
                ],
            },
        ),
    }
}

fn rand_num(rng: &mut Rng) -> Value {
    const LITS: &[&str] = &["0", "-0.00", "1.0", "1.00", "2.50", "100000000000000000", "100000000000000000.00"];
    if rng.below(10) == 0 { Value::Null } else { num(LITS[rng.below(LITS.len() as u64) as usize]) }
}

fn rand_jsonb(rng: &mut Rng) -> Value {
    const LITS: &[&str] = &[
        r#"{"amount": 1.0}"#,
        r#"{"amount": 1.00}"#,
        r#"{"amount": 100000000000000000.00}"#,
        r#"{"amount": 100000000000000000}"#,
        r#"{"amount": 2}"#,
    ];
    if rng.below(10) == 0 { Value::Null } else { jb(LITS[rng.below(LITS.len() as u64) as usize]) }
}

fn rand_row(rng: &mut Rng, id: i64) -> Row {
    const BYTES: &[&[u8]] = &[b"", b"\x00\xff", b"\\000", b"\x5c\x30\x30"];
    let grp = if rng.below(2) == 0 { "a" } else { "b" };
    Row::new(vec![
        Value::Int64(id),
        Value::Text(grp.to_string()),
        rand_num(rng),
        rand_jsonb(rng),
        Value::Bytea(BYTES[rng.below(BYTES.len() as u64) as usize].to_vec()),
    ])
}

fn upsert_mutation(source_id: usize, id: i64, row: Row, existed: bool) -> (usize, SourceMutation) {
    let pk = Row::new(vec![Value::Int64(id)]);
    if existed {
        let patch = RowPatch::new(row.0.into_iter().map(Some).collect());
        (source_id, SourceMutation::MapUpdate { pk, patch })
    } else {
        (source_id, SourceMutation::MapInsert { pk, row })
    }
}

fn gen_step_mutations(
    rng: &mut Rng,
    has_right: bool,
    left: &mut BTreeMap<i64, Row>,
    right: &mut BTreeMap<i64, Row>,
) -> Vec<(usize, SourceMutation)> {
    let n_ops = 1 + rng.below(3);
    let mut muts = Vec::with_capacity(n_ops as usize);
    for _ in 0..n_ops {
        let id = 1 + rng.below(5) as i64;
        if has_right && rng.below(3) == 0 {
            if right.contains_key(&id) && rng.below(3) == 0 {
                right.remove(&id);
                muts.push((1, SourceMutation::MapDelete { pk: Row::new(vec![Value::Int64(id)]) }));
            } else {
                let row = Row::new(vec![Value::Int64(id), rand_num(rng)]);
                let existed = right.insert(id, row.clone()).is_some();
                muts.push(upsert_mutation(1, id, row, existed));
            }
            continue;
        }
        if left.contains_key(&id) && rng.below(4) == 0 {
            left.remove(&id);
            muts.push((0, SourceMutation::MapDelete { pk: Row::new(vec![Value::Int64(id)]) }));
        } else {
            let row = rand_row(rng, id);
            let existed = left.insert(id, row.clone()).is_some();
            muts.push(upsert_mutation(0, id, row, existed));
        }
    }
    muts
}

fn init_circuit(plan: &LogicalPlan) -> (dbsp::DBSPHandle, DynamicCircuitHandles) {
    let p = plan.clone();
    Runtime::init_circuit(CircuitConfig::with_workers(1), move |c| {
        build_dynamic_circuit(c, &p)
            .map_err(|e| anyhow::Error::from(dbsp::Error::Constructor(anyhow::anyhow!(e))))
    })
    .unwrap()
}

fn full_recompute(
    plan: &LogicalPlan,
    left: &BTreeMap<i64, Row>,
    right: &BTreeMap<i64, Row>,
) -> (BTreeMap<Vec<Option<String>>, i64>, Option<String>) {
    let (mut dbsp, mut handles) = init_circuit(plan);
    let mut muts = Vec::with_capacity(left.len() + right.len());
    for (&id, row) in left {
        muts.push((0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(id)]), row: row.clone() }));
    }
    if plan.sources.len() > 1 {
        for (&id, row) in right {
            muts.push((1, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(id)]), row: row.clone() }));
        }
    }
    handles.push_mutations(muts).unwrap();
    handles.clear_conflict();
    dbsp.transaction().unwrap();
    let deltas = handles.take_output_deltas();
    let conflict = handles.take_conflict();
    // Best-effort teardown of single-step reference runtime.
    let _ = dbsp.kill();
    let mut out = BTreeMap::new();
    apply_deltas(&mut out, deltas);
    (out, conflict)
}

fn simulate(seed: u64) -> Result<(), String> {
    let mut rng = Rng::new(seed);
    let kind = rng.below(5);
    let plan = build_plan(kind);
    let (mut dbsp, mut handles) = init_circuit(&plan);
    let mut left = BTreeMap::new();
    let mut right = BTreeMap::new();
    let mut inc_out = BTreeMap::new();
    let has_right = plan.sources.len() > 1;
    let mut res = Ok(());

    for step in 0..8 {
        let muts = gen_step_mutations(&mut rng, has_right, &mut left, &mut right);
        handles.push_mutations(muts).unwrap();
        handles.clear_conflict();
        dbsp.transaction().unwrap();
        let inc_conflict = handles.take_conflict();
        apply_deltas(&mut inc_out, handles.take_output_deltas());

        let (ref_out, ref_conflict) = full_recompute(&plan, &left, &right);
        let inc_is_c = inc_conflict.as_deref().is_some_and(|e| strip_repr_conflict(e).is_some());
        let ref_is_c = ref_conflict.as_deref().is_some_and(|e| strip_repr_conflict(e).is_some());
        if inc_is_c != ref_is_c {
            res = Err(format!("step {step} kind {kind}: conflict mismatch inc={inc_conflict:?} ref={ref_conflict:?}"));
            break;
        }
        if inc_is_c {
            break;
        }
        if inc_out != ref_out {
            res = Err(format!("step {step} kind {kind}: byte-exact mismatch\ninc={inc_out:?}\nref={ref_out:?}"));
            break;
        }
    }
    // Best-effort teardown of incremental test runtime.
    let _ = dbsp.kill();
    res
}

#[test]
fn dst_semantics_byte_exact_and_repr_conflicts() {
    let (start, total) = match std::env::var("DST_SEED").ok().and_then(|v| v.parse().ok()) {
        Some(seed) => (seed, 1u64),
        None => (
            0u64,
            std::env::var("DST_SEEDS").ok().and_then(|v| v.parse().ok()).unwrap_or(200),
        ),
    };
    let workers = std::thread::available_parallelism().map_or(1, usize::from).min(total.max(1) as usize);
    let next_idx = AtomicU64::new(0);
    let stop = AtomicBool::new(false);
    let failures: Mutex<Vec<(u64, String)>> = Mutex::new(Vec::new());

    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    let idx = next_idx.fetch_add(1, Ordering::Relaxed);
                    if idx >= total {
                        break;
                    }
                    let seed = start + idx;
                    if let Err(err) = simulate(seed) {
                        let mut guard = failures.lock().unwrap_or_else(|e| e.into_inner());
                        guard.push((seed, err));
                        if guard.len() >= 5 {
                            stop.store(true, Ordering::Relaxed);
                        }
                    }
                }
            });
        }
    });

    let mut failed = failures.into_inner().unwrap_or_else(|e| e.into_inner());
    failed.sort_by_key(|(s, _)| *s);
    assert!(
        failed.is_empty(),
        "DST 'semantics' violated invariants:\n{}",
        failed.into_iter().map(|(s, e)| format!("seed {s}: {e}")).collect::<Vec<_>>().join("\n")
    );
}
