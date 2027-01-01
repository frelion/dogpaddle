//! Isolated DBSP runtime adapter implementing [`ComputeEngine`] and
//! [`ComputeEngineFactory`] from `dogpaddle-core`.

mod signal;
mod worker;

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::thread::JoinHandle;

use crossbeam_channel::{Receiver, Sender, bounded};
use dogpaddle_core::plan::SourceMutation;
use dogpaddle_core::ports::{
    CheckpointInfo, ComputeEngine, ComputeEngineFactory, DeltaConsumer, EngineLaunchConfig,
};
use dogpaddle_core::types::Row;
use thiserror::Error;
use uuid::Uuid;

use worker::{EngineCommand, EngineEvent, panic_payload_to_string, worker_main};

const CMD_CHANNEL_CAPACITY: usize = 8;
const EVT_CHANNEL_CAPACITY: usize = 2;

/// Errors returned when spawning or communicating with the isolated DBSP worker.
#[derive(Debug, Error)]
pub enum EngineError {
    #[error("failed to mask POSIX signals before spawning worker: errno {0}")]
    SignalMask(i32),
    #[error("failed to spawn isolated DBSP worker thread: {0}")]
    Spawn(#[from] std::io::Error),
    #[error("failed to send command to DBSP worker: channel disconnected")]
    SendDisconnected,
    #[error("failed to receive event from DBSP worker: channel disconnected")]
    RecvDisconnected,
    #[error("DBSP circuit initialization failed: {0}")]
    CircuitInit(String),
}

/// Handle owned exclusively by the PG BGW main thread.
pub struct EngineHandle {
    cmd_tx: Sender<EngineCommand>,
    evt_rx: Receiver<EngineEvent>,
    join_handle: Option<JoinHandle<()>>,
}

impl EngineHandle {
    pub fn spawn(config: EngineLaunchConfig) -> Result<Self, EngineError> {
        let (cmd_tx, cmd_rx) = bounded(CMD_CHANNEL_CAPACITY);
        let (evt_tx, evt_rx) = bounded(EVT_CHANNEL_CAPACITY);
        let (ready_tx, ready_rx) = bounded(1);

        let join_handle = signal::spawn_with_signals_blocked("dogpaddle-dbsp", move || {
            let outcome = catch_unwind(AssertUnwindSafe(|| {
                worker_main(config, cmd_rx, &evt_tx, ready_tx.clone());
            }));
            if let Err(payload) = outcome {
                let msg = panic_payload_to_string(payload);
                let _ = ready_tx.send(Err(format!("DBSP worker panicked during init: {msg}")));
                let _ = evt_tx.send(EngineEvent::Panicked(msg));
            }
        })?;

        match ready_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                cmd_tx,
                evt_rx,
                join_handle: Some(join_handle),
            }),
            Ok(Err(msg)) => {
                let _ = join_handle.join();
                Err(EngineError::CircuitInit(msg))
            }
            Err(_) => {
                let _ = join_handle.join();
                Err(EngineError::RecvDisconnected)
            }
        }
    }

    fn send(&self, cmd: EngineCommand) -> Result<(), String> {
        self.cmd_tx
            .send(cmd)
            .map_err(|_| EngineError::SendDisconnected.to_string())
    }

    fn recv(&self) -> Result<EngineEvent, String> {
        self.evt_rx
            .recv()
            .map_err(|_| EngineError::RecvDisconnected.to_string())
    }

    fn recv_delta_stream(&self, on_chunk: &mut DeltaConsumer<'_>) -> Result<(), String> {
        let mut first_err: Option<String> = None;
        loop {
            match self.recv()? {
                EngineEvent::DeltaChunk(chunk) => {
                    if first_err.is_none()
                        && let Err(e) = on_chunk(chunk)
                    {
                        first_err = Some(e);
                    }
                }
                EngineEvent::StepDone => {
                    return match first_err {
                        Some(e) => Err(e),
                        None => Ok(()),
                    };
                }
                EngineEvent::Error(e) => return Err(first_err.unwrap_or(e)),
                EngineEvent::Panicked(p) => {
                    return Err(first_err.unwrap_or_else(|| format!("DBSP worker panicked: {p}")));
                }
                other => return Err(format!("unexpected engine event: {other:?}")),
            }
        }
    }

    fn shutdown_inner(&mut self) {
        let _ = self.cmd_tx.send(EngineCommand::Shutdown);
        if let Some(handle) = self.join_handle.take() {
            let _ = handle.join();
        }
    }
}

impl ComputeEngine for EngineHandle {
    fn step(&self, mutations: Vec<(usize, SourceMutation)>) -> Result<Vec<(Row, i64)>, String> {
        self.send(EngineCommand::Step { mutations })?;
        match self.recv()? {
            EngineEvent::StepOutput { deltas } => Ok(deltas),
            EngineEvent::Error(e) => Err(e),
            EngineEvent::Panicked(p) => Err(format!("DBSP worker panicked: {p}")),
            other => Err(format!("unexpected engine event: {other:?}")),
        }
    }

    fn step_stream(
        &self,
        mutations: Vec<(usize, SourceMutation)>,
        on_chunk: &mut DeltaConsumer<'_>,
    ) -> Result<(), String> {
        self.send(EngineCommand::StepStream { mutations })?;
        self.recv_delta_stream(on_chunk)
    }

    fn push_mutations(&self, mutations: Vec<(usize, SourceMutation)>) -> Result<(), String> {
        self.send(EngineCommand::Push { mutations })?;
        match self.recv()? {
            EngineEvent::Pushed => Ok(()),
            EngineEvent::Error(e) => Err(e),
            EngineEvent::Panicked(p) => Err(format!("DBSP worker panicked: {p}")),
            other => Err(format!("unexpected engine event: {other:?}")),
        }
    }

    fn commit_step(&self) -> Result<Vec<(Row, i64)>, String> {
        self.send(EngineCommand::CommitStep)?;
        match self.recv()? {
            EngineEvent::StepOutput { deltas } => Ok(deltas),
            EngineEvent::Error(e) => Err(e),
            EngineEvent::Panicked(p) => Err(format!("DBSP worker panicked: {p}")),
            other => Err(format!("unexpected engine event: {other:?}")),
        }
    }

    fn commit_step_stream(&self, on_chunk: &mut DeltaConsumer<'_>) -> Result<(), String> {
        self.send(EngineCommand::CommitStepStream)?;
        self.recv_delta_stream(on_chunk)
    }

    fn checkpoint(&self) -> Result<CheckpointInfo, String> {
        self.send(EngineCommand::Checkpoint)?;
        match self.recv()? {
            EngineEvent::Checkpointed(info) => Ok(info),
            EngineEvent::Error(e) => Err(e),
            EngineEvent::Panicked(p) => Err(format!("DBSP worker panicked: {p}")),
            other => Err(format!("unexpected engine event: {other:?}")),
        }
    }

    fn gc_checkpoints(&self, keep: Uuid) -> Result<(), String> {
        self.send(EngineCommand::GcCheckpoints { keep })?;
        match self.recv()? {
            EngineEvent::GcComplete => Ok(()),
            EngineEvent::Error(e) => Err(e),
            EngineEvent::Panicked(p) => Err(format!("DBSP worker panicked: {p}")),
            other => Err(format!("unexpected engine event: {other:?}")),
        }
    }

    fn shutdown(mut self) {
        self.shutdown_inner();
    }
}

impl Drop for EngineHandle {
    fn drop(&mut self) {
        self.shutdown_inner();
    }
}

/// Default [`ComputeEngineFactory`] spawning isolated DBSP worker threads.
#[derive(Debug, Default, Clone, Copy)]
pub struct DbspEngineFactory;

impl ComputeEngineFactory for DbspEngineFactory {
    type Engine = EngineHandle;

    fn spawn(&self, config: EngineLaunchConfig) -> Result<Self::Engine, String> {
        EngineHandle::spawn(config).map_err(|e| format!("failed to spawn DBSP engine: {e}"))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use dogpaddle_core::plan::{
        AggFunc, AggSpec, ColumnSpec, Expr, LogicalPlan, PlanNode, SourceTableSpec,
    };
    use dogpaddle_core::ports::StorageSpec;
    use dogpaddle_core::types::{PgNumeric, PgType, Value};

    fn sample_group_plan() -> LogicalPlan {
        LogicalPlan {
            plan_version: dogpaddle_core::plan::CURRENT_PLAN_VERSION,
            sources: vec![SourceTableSpec {
                source_id: 0,
                schema: "public".into(),
                table: "items".into(),
                columns: vec![
                    ColumnSpec { name: "id".into(), pg_type: PgType::Int8 },
                    ColumnSpec { name: "grp".into(), pg_type: PgType::Text },
                    ColumnSpec { name: "val".into(), pg_type: PgType::Numeric },
                ],
                pk_col_indices: Some(vec![0]),
                non_null_col_indices: Vec::new(),
            }],
            output_columns: vec![
                ColumnSpec { name: "grp".into(), pg_type: PgType::Text },
                ColumnSpec { name: "cnt".into(), pg_type: PgType::Int8 },
                ColumnSpec { name: "sum_v".into(), pg_type: PgType::Numeric },
                ColumnSpec { name: "min_v".into(), pg_type: PgType::Numeric },
                ColumnSpec { name: "max_v".into(), pg_type: PgType::Numeric },
            ],
            root: PlanNode::Aggregate {
                input: Box::new(PlanNode::Scan { source_id: 0 }),
                group_by: vec![Expr::Column(1)],
                aggs: vec![
                    AggSpec {
                        func: AggFunc::CountStar,
                        arg: None,
                        input_type: None,
                        output_type: PgType::Int8,
                        distinct: false,
                        filter: None,
                    },
                    AggSpec {
                        func: AggFunc::Sum,
                        arg: Some(Expr::Column(2)),
                        input_type: Some(PgType::Numeric),
                        output_type: PgType::Numeric,
                        distinct: false,
                        filter: None,
                    },
                    AggSpec {
                        func: AggFunc::Min,
                        arg: Some(Expr::Column(2)),
                        input_type: Some(PgType::Numeric),
                        output_type: PgType::Numeric,
                        distinct: false,
                        filter: None,
                    },
                    AggSpec {
                        func: AggFunc::Max,
                        arg: Some(Expr::Column(2)),
                        input_type: Some(PgType::Numeric),
                        output_type: PgType::Numeric,
                        distinct: false,
                        filter: None,
                    },
                ],
                output_exprs: vec![
                    Expr::Column(0),
                    Expr::Column(1),
                    Expr::Column(2),
                    Expr::Column(3),
                    Expr::Column(4),
                ],
                having: None,
            },
        }
    }

    #[test]
    fn panic_contained_in_worker() {
        let engine = EngineHandle::spawn(EngineLaunchConfig {
            plan: sample_group_plan(),
            workers: 1,
            max_rss_bytes: None,
            storage: None,
        })
        .expect("spawn engine");
        engine.send(EngineCommand::SimulatePanic).unwrap();
        match engine.recv().unwrap() {
            EngineEvent::Panicked(msg) => assert!(msg.contains("simulated worker panic")),
            other => panic!("expected Panicked, got {other:?}"),
        }
    }

    #[test]
    fn dynamic_plan_spill_checkpoint_and_silent_replay_restore() {
        let tmp = tempfile::tempdir().unwrap();
        let storage_dir = tmp.path().join("dynamic-plan-state");
        let plan = sample_group_plan();

        let apply = |mv: &mut BTreeMap<Row, i64>, deltas: Vec<(Row, i64)>| {
            for (r, w) in deltas {
                let e = mv.entry(r.clone()).or_insert(0);
                *e += w;
                if *e == 0 {
                    mv.remove(&r);
                }
                assert!(*mv.get(&r).unwrap_or(&0) >= 0);
            }
        };

        let batch1 = vec![
            (
                0,
                SourceMutation::MapInsert {
                    pk: Row::new(vec![Value::Int64(1)]),
                    row: Row::new(vec![
                        Value::Int64(1),
                        Value::Text("a".into()),
                        Value::Numeric(PgNumeric::parse("10.50").unwrap()),
                    ]),
                },
            ),
            (
                0,
                SourceMutation::MapInsert {
                    pk: Row::new(vec![Value::Int64(2)]),
                    row: Row::new(vec![
                        Value::Int64(2),
                        Value::Text("a".into()),
                        Value::Numeric(PgNumeric::parse("20.00").unwrap()),
                    ]),
                },
            ),
        ];
        let batch2 = vec![(
            0,
            SourceMutation::MapInsert {
                pk: Row::new(vec![Value::Int64(3)]),
                row: Row::new(vec![
                    Value::Int64(3),
                    Value::Text("a".into()),
                    Value::Numeric(PgNumeric::parse("5.25").unwrap()),
                ]),
            },
        )];

        let mut pg_target = BTreeMap::new();
        let cp1_uuid = {
            let engine = EngineHandle::spawn(EngineLaunchConfig {
                plan: plan.clone(),
                workers: 1,
                max_rss_bytes: Some(256 * 1024 * 1024),
                storage: Some(StorageSpec {
                    dir: storage_dir.clone(),
                    min_spill_bytes: 0,
                    init_checkpoint: None,
                }),
            })
            .unwrap();
            apply(&mut pg_target, engine.step(batch1).unwrap());
            let cp1 = engine.checkpoint().unwrap();
            engine.gc_checkpoints(cp1.uuid).unwrap();
            apply(&mut pg_target, engine.step(batch2.clone()).unwrap());
            engine.shutdown();
            cp1.uuid
        };

        let engine = EngineHandle::spawn(EngineLaunchConfig {
            plan: plan.clone(),
            workers: 1,
            max_rss_bytes: Some(256 * 1024 * 1024),
            storage: Some(StorageSpec {
                dir: storage_dir.clone(),
                min_spill_bytes: 0,
                init_checkpoint: Some(cp1_uuid),
            }),
        })
        .unwrap();
        let _discarded = engine.step(batch2).unwrap();
        apply(
            &mut pg_target,
            engine
                .step(vec![(
                    0,
                    SourceMutation::MapDelete {
                        pk: Row::new(vec![Value::Int64(2)]),
                    },
                )])
                .unwrap(),
        );
        let cp2 = engine.checkpoint().unwrap();
        assert_ne!(cp1_uuid, cp2.uuid);
        engine.gc_checkpoints(cp2.uuid).unwrap();
        engine.shutdown();

        // Missing or mismatched checkpoint format stamp must fail warm restore cleanly.
        let stamp_path = storage_dir.join(worker::CP_FORMAT_FILE);
        std::fs::remove_file(&stamp_path).unwrap();
        assert!(
            EngineHandle::spawn(EngineLaunchConfig {
                plan: plan.clone(),
                workers: 1,
                max_rss_bytes: Some(256 * 1024 * 1024),
                storage: Some(StorageSpec {
                    dir: storage_dir.clone(),
                    min_spill_bytes: 0,
                    init_checkpoint: Some(cp2.uuid),
                }),
            })
            .is_err()
        );
        std::fs::write(&stamp_path, "999").unwrap();
        assert!(
            EngineHandle::spawn(EngineLaunchConfig {
                plan,
                workers: 1,
                max_rss_bytes: Some(256 * 1024 * 1024),
                storage: Some(StorageSpec {
                    dir: storage_dir,
                    min_spill_bytes: 0,
                    init_checkpoint: Some(cp2.uuid),
                }),
            })
            .is_err()
        );

        assert_eq!(
            pg_target.keys().cloned().collect::<Vec<_>>(),
            vec![Row::new(vec![
                Value::Text("a".into()),
                Value::Int64(2),
                Value::Numeric(PgNumeric::parse("15.75").unwrap()),
                Value::Numeric(PgNumeric::parse("5.25").unwrap()),
                Value::Numeric(PgNumeric::parse("10.50").unwrap()),
            ])]
        );
    }
}
