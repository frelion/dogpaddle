//! Isolated DBSP worker thread and bounded-channel bridge.
//!
//! All PostgreSQL server interactions stay on the BGW main thread. This module
//! spawns a dedicated Rust thread whose POSIX signal mask blocks every signal
//! *before* the thread is created (so PostgreSQL's `SIGTERM`/`SIGHUP`/`SIGUSR1`
//! handlers and `MyLatch` wakeups are never stolen by DBSP or its internal
//! worker/storage threads). All panics inside the DBSP thread are caught via
//! `catch_unwind` and surfaced as `EngineEvent::Panicked`.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::thread::{self, JoinHandle};

use crossbeam_channel::{Receiver, Sender, bounded};
use dbsp::circuit::{CircuitConfig, CircuitStorageConfig};
use dbsp::typed_batch::SpineSnapshot;
use dbsp::utils::Tup2;
use dbsp::{IndexedZSetReader, OrdZSet, Runtime, ZWeight};
use feldera_types::config::{
    StorageBackendConfig, StorageCacheConfig, StorageConfig, StorageOptions,
};
use feldera_types::size::ConfigSize;
use thiserror::Error;
use uuid::Uuid;

use crate::circuit::{MvpCircuitHandles, MvpTable, TableMutation, build_mvp_circuit};
use crate::dynamic_circuit::{DynamicCircuitHandles, build_dynamic_circuit};
use crate::plan::{LogicalPlan, SourceMutation};
use crate::value::Row;

/// Which circuit topology the isolated DBSP worker runs.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum CircuitKind {
    /// Phase 0 minimal `DISTINCT` over `i64` smoke test circuit.
    #[default]
    SmokeDistinct,
    /// Phase 1 hardcoded 2-table `INNER JOIN + WHERE + GROUP BY` MVP circuit.
    MvpCustomersOrders,
    /// Phase 2 runtime-compiled dynamic [`LogicalPlan`] circuit.
    DynamicPlan(Box<LogicalPlan>),
}

/// Storage and spill configuration for a DBSP circuit.
#[derive(Debug, Clone)]
pub struct StorageSpec {
    /// Directory where DBSP writes spilled batches and checkpoints.
    pub dir: PathBuf,
    /// Minimum batch size (bytes) eligible to spill to disk.
    /// `0` forces spilling for testing / aggressive memory protection.
    pub min_spill_bytes: u64,
    /// Optional checkpoint UUID to resume from.
    pub init_checkpoint: Option<Uuid>,
}

/// Configuration for spawning an isolated DBSP worker.
#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// Circuit to instantiate inside the isolated worker thread.
    pub circuit: CircuitKind,
    /// Bounded capacity for command and event channels (backpressure).
    pub channel_capacity: usize,
    /// Number of DBSP worker threads (default `1` per view BGW).
    pub workers: usize,
    /// Optional soft memory cap in bytes passed to DBSP `max_rss_bytes`.
    pub max_rss_bytes: Option<u64>,
    /// Optional disk storage / spill / checkpoint configuration.
    pub storage: Option<StorageSpec>,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            circuit: CircuitKind::SmokeDistinct,
            channel_capacity: 64,
            workers: 1,
            max_rss_bytes: None,
            storage: None,
        }
    }
}

/// Commands sent from the PG BGW main thread to the isolated DBSP thread.
#[derive(Debug)]
pub enum EngineCommand {
    /// Feed a batch of `(key, weight)` deltas into the Phase 0 smoke circuit
    /// (`DISTINCT` over `i64`) and execute one synchronous DBSP transaction.
    StepDistinct { deltas: Vec<(i64, i64)> },
    /// Feed a batch of PK-keyed source table mutations into the Phase 1 MVP
    /// circuit and execute one synchronous DBSP transaction.
    StepMvp {
        mutations: Vec<(MvpTable, TableMutation)>,
    },
    /// Feed a batch of `(source_id, SourceMutation)` updates into a dynamic
    /// Phase 2 [`LogicalPlan`] circuit and execute one DBSP transaction.
    StepPlan {
        mutations: Vec<(usize, SourceMutation)>,
    },
    /// Persist a consistent DBSP checkpoint to the configured storage dir.
    Checkpoint,
    /// Garbage-collect all checkpoints except `keep` after PG catalog has
    /// durably committed `keep` as the active checkpoint UUID.
    GcCheckpoints { keep: Uuid },
    /// Persist a consistent DBSP checkpoint and garbage-collect older
    /// checkpoints on disk so storage usage stays bounded.
    CheckpointAndGc,
    /// Trigger a deliberate panic inside the DBSP thread (tests only).
    #[cfg(test)]
    SimulatePanic,
    /// Gracefully stop the DBSP circuit and exit the worker thread.
    Shutdown,
}

/// Metadata returned when a DBSP checkpoint succeeds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointInfo {
    pub uuid: Uuid,
}

/// Events sent from the isolated DBSP thread back to the PG BGW main thread.
#[derive(Debug, PartialEq, Eq)]
pub enum EngineEvent {
    /// Output ZSet deltas produced by `StepDistinct`.
    StepOutput { deltas: Vec<(i64, i64)> },
    /// Output ZSet row deltas produced by `StepMvp`.
    MvpOutput { deltas: Vec<(Row, i64)> },
    /// Output ZSet row deltas produced by `StepPlan`.
    PlanOutput { deltas: Vec<(Row, i64)> },
    /// Checkpoint succeeded.
    Checkpointed(CheckpointInfo),
    /// Checkpoint garbage collection finished.
    GcComplete,
    /// Non-fatal engine error (e.g., storage disabled or wrong command).
    Error(String),
    /// A Rust panic was caught inside the DBSP worker thread.
    Panicked(String),
    /// Worker acknowledged `Shutdown` and exited cleanly.
    ShutdownComplete,
}

/// Errors returned by [`EngineHandle`] operations.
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
    /// Spawn the isolated DBSP worker thread with all POSIX signals blocked
    /// in the spawned thread (and all threads DBSP spawns from it).
    pub fn spawn(config: EngineConfig) -> Result<Self, EngineError> {
        let cap = config.channel_capacity.max(1);
        let (cmd_tx, cmd_rx) = bounded::<EngineCommand>(cap);
        let (evt_tx, evt_rx) = bounded::<EngineEvent>(cap);
        let (ready_tx, ready_rx) = bounded::<Result<(), String>>(1);

        let join_handle = spawn_with_signals_blocked("dogpaddle-dbsp", move || {
            let outcome = catch_unwind(AssertUnwindSafe(|| {
                worker_main(config, cmd_rx, &evt_tx, ready_tx);
            }));
            if let Err(payload) = outcome {
                let msg = panic_payload_to_string(payload);
                let _ = evt_tx.send(EngineEvent::Panicked(msg));
            }
        })?;

        match ready_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                cmd_tx,
                evt_rx,
                join_handle: Some(join_handle),
            }),
            Ok(Err(err)) => {
                let _ = join_handle.join();
                Err(EngineError::CircuitInit(err))
            }
            Err(_) => {
                let _ = join_handle.join();
                Err(EngineError::CircuitInit(
                    "worker exited before reporting readiness".to_string(),
                ))
            }
        }
    }

    /// Send a command to the DBSP thread (blocks on backpressure if full).
    pub fn send(&self, cmd: EngineCommand) -> Result<(), EngineError> {
        self.cmd_tx
            .send(cmd)
            .map_err(|_| EngineError::SendDisconnected)
    }

    /// Receive the next event from the DBSP thread.
    pub fn recv(&self) -> Result<EngineEvent, EngineError> {
        self.evt_rx.recv().map_err(|_| EngineError::RecvDisconnected)
    }

    /// Convenience helper: send a Phase 1 MVP mutation batch and wait for output.
    pub fn step_mvp(
        &self,
        mutations: Vec<(MvpTable, TableMutation)>,
    ) -> Result<Vec<(Row, i64)>, String> {
        self.send(EngineCommand::StepMvp { mutations })
            .map_err(|e| e.to_string())?;
        match self.recv().map_err(|e| e.to_string())? {
            EngineEvent::MvpOutput { deltas } => Ok(deltas),
            EngineEvent::Error(e) => Err(e),
            EngineEvent::Panicked(p) => Err(format!("DBSP worker panicked: {p}")),
            other => Err(format!("unexpected engine event: {other:?}")),
        }
    }

    /// Convenience helper: send a Phase 2 dynamic plan mutation batch and wait for output.
    pub fn step_plan(
        &self,
        mutations: Vec<(usize, SourceMutation)>,
    ) -> Result<Vec<(Row, i64)>, String> {
        self.send(EngineCommand::StepPlan { mutations })
            .map_err(|e| e.to_string())?;
        match self.recv().map_err(|e| e.to_string())? {
            EngineEvent::PlanOutput { deltas } => Ok(deltas),
            EngineEvent::Error(e) => Err(e),
            EngineEvent::Panicked(p) => Err(format!("DBSP worker panicked: {p}")),
            other => Err(format!("unexpected engine event: {other:?}")),
        }
    }

    /// Persist a consistent DBSP checkpoint to disk without deleting older
    /// checkpoints yet (allows PG catalog commit before GC).
    pub fn checkpoint(&self) -> Result<CheckpointInfo, String> {
        self.send(EngineCommand::Checkpoint)
            .map_err(|e| e.to_string())?;
        match self.recv().map_err(|e| e.to_string())? {
            EngineEvent::Checkpointed(info) => Ok(info),
            EngineEvent::Error(e) => Err(e),
            EngineEvent::Panicked(p) => Err(format!("DBSP worker panicked: {p}")),
            other => Err(format!("unexpected engine event: {other:?}")),
        }
    }

    /// Garbage-collect superseded DBSP checkpoints on disk, retaining `keep`.
    pub fn gc_checkpoints(&self, keep: Uuid) -> Result<(), String> {
        self.send(EngineCommand::GcCheckpoints { keep })
            .map_err(|e| e.to_string())?;
        match self.recv().map_err(|e| e.to_string())? {
            EngineEvent::GcComplete => Ok(()),
            EngineEvent::Error(e) => Err(e),
            EngineEvent::Panicked(p) => Err(format!("DBSP worker panicked: {p}")),
            other => Err(format!("unexpected engine event: {other:?}")),
        }
    }

    /// Persist a consistent DBSP checkpoint and garbage-collect older checkpoints.
    pub fn checkpoint_and_gc(&self) -> Result<CheckpointInfo, String> {
        self.send(EngineCommand::CheckpointAndGc)
            .map_err(|e| e.to_string())?;
        match self.recv().map_err(|e| e.to_string())? {
            EngineEvent::Checkpointed(info) => Ok(info),
            EngineEvent::Error(e) => Err(e),
            EngineEvent::Panicked(p) => Err(format!("DBSP worker panicked: {p}")),
            other => Err(format!("unexpected engine event: {other:?}")),
        }
    }

    /// Request graceful shutdown and join the worker thread.
    pub fn shutdown(mut self) -> Result<(), EngineError> {
        let _ = self.cmd_tx.send(EngineCommand::Shutdown);
        if let Some(handle) = self.join_handle.take() {
            let _ = handle.join();
        }
        Ok(())
    }
}

impl Drop for EngineHandle {
    fn drop(&mut self) {
        let _ = self.cmd_tx.send(EngineCommand::Shutdown);
        if let Some(handle) = self.join_handle.take() {
            let _ = handle.join();
        }
    }
}

enum ActiveCircuit {
    SmokeDistinct {
        input: dbsp::ZSetHandle<i64>,
        output: dbsp::OutputHandle<SpineSnapshot<OrdZSet<i64>>>,
    },
    Mvp(MvpCircuitHandles),
    Dynamic(DynamicCircuitHandles),
}

fn worker_main(
    config: EngineConfig,
    cmd_rx: Receiver<EngineCommand>,
    evt_tx: &Sender<EngineEvent>,
    ready_tx: Sender<Result<(), String>>,
) {
    let circuit_config = match build_circuit_config(&config) {
        Ok(cfg) => cfg,
        Err(err) => {
            let _ = ready_tx.send(Err(err));
            return;
        }
    };

    let init = match config.circuit {
        CircuitKind::SmokeDistinct => Runtime::init_circuit(circuit_config, |circuit| {
            let (stream, input) = circuit.add_input_zset::<i64>();
            let output = stream.distinct().accumulate_output();
            Ok(ActiveCircuit::SmokeDistinct { input, output })
        }),
        CircuitKind::MvpCustomersOrders => Runtime::init_circuit(circuit_config, |circuit| {
            let handles = build_mvp_circuit(circuit);
            Ok(ActiveCircuit::Mvp(handles))
        }),
        CircuitKind::DynamicPlan(plan) => Runtime::init_circuit(circuit_config, move |circuit| {
            let handles = build_dynamic_circuit(circuit, &plan)
                .map_err(|e| dbsp::Error::Constructor(anyhow::anyhow!(e)))?;
            Ok(ActiveCircuit::Dynamic(handles))
        }),
    };

    let (mut dbsp_handle, mut active) = match init {
        Ok(res) => {
            let _ = ready_tx.send(Ok(()));
            res
        }
        Err(err) => {
            let _ = ready_tx.send(Err(err.to_string()));
            return;
        }
    };

    while let Ok(cmd) = cmd_rx.recv() {
        match cmd {
            EngineCommand::StepDistinct { deltas } => {
                let ActiveCircuit::SmokeDistinct { input, output } = &active else {
                    if evt_tx
                        .send(EngineEvent::Error(
                            "StepDistinct sent to non-SmokeDistinct circuit".to_string(),
                        ))
                        .is_err()
                    {
                        break;
                    }
                    continue;
                };
                let mut batch: Vec<Tup2<i64, ZWeight>> =
                    deltas.into_iter().map(|(k, w)| Tup2(k, w)).collect();
                input.append(&mut batch);

                if let Err(err) = dbsp_handle.transaction() {
                    let _ = evt_tx.send(EngineEvent::Error(format!(
                        "dbsp transaction error: {err}"
                    )));
                    continue;
                }

                let snapshot =
                    SpineSnapshot::<OrdZSet<i64>>::concat(&output.take_from_all()).consolidate();
                let out: Vec<(i64, i64)> = snapshot.iter().map(|(k, (), w)| (k, w)).collect();

                if evt_tx.send(EngineEvent::StepOutput { deltas: out }).is_err() {
                    break;
                }
            }
            EngineCommand::StepMvp { mutations } => {
                let ActiveCircuit::Mvp(handles) = &mut active else {
                    if evt_tx
                        .send(EngineEvent::Error(
                            "StepMvp sent to non-MVP circuit".to_string(),
                        ))
                        .is_err()
                    {
                        break;
                    }
                    continue;
                };
                handles.push_mutations(mutations);

                if let Err(err) = dbsp_handle.transaction() {
                    let _ = evt_tx.send(EngineEvent::Error(format!(
                        "dbsp transaction error: {err}"
                    )));
                    continue;
                }

                let deltas = handles.take_output_deltas();
                if evt_tx.send(EngineEvent::MvpOutput { deltas }).is_err() {
                    break;
                }
            }
            EngineCommand::StepPlan { mutations } => {
                let ActiveCircuit::Dynamic(handles) = &mut active else {
                    if evt_tx
                        .send(EngineEvent::Error(
                            "StepPlan sent to non-DynamicPlan circuit".to_string(),
                        ))
                        .is_err()
                    {
                        break;
                    }
                    continue;
                };
                if let Err(err) = handles.push_mutations(mutations) {
                    if evt_tx.send(EngineEvent::Error(err)).is_err() {
                        break;
                    }
                    continue;
                }

                if let Err(err) = dbsp_handle.transaction() {
                    let _ = evt_tx.send(EngineEvent::Error(format!(
                        "dbsp transaction error: {err}"
                    )));
                    continue;
                }

                let deltas = handles.take_output_deltas();
                if evt_tx.send(EngineEvent::PlanOutput { deltas }).is_err() {
                    break;
                }
            }
            EngineCommand::Checkpoint => match dbsp_handle.checkpoint().run() {
                Ok(meta) => {
                    if evt_tx
                        .send(EngineEvent::Checkpointed(CheckpointInfo {
                            uuid: meta.uuid,
                        }))
                        .is_err()
                    {
                        break;
                    }
                }
                Err(err) => {
                    if evt_tx
                        .send(EngineEvent::Error(format!("dbsp checkpoint error: {err}")))
                        .is_err()
                    {
                        break;
                    }
                }
            },
            EngineCommand::GcCheckpoints { keep } => {
                let retain = std::collections::HashSet::from([keep]);
                match dbsp_handle.gc_checkpoint(retain, false) {
                    Ok(_) => {
                        if evt_tx.send(EngineEvent::GcComplete).is_err() {
                            break;
                        }
                    }
                    Err(err) => {
                        if evt_tx
                            .send(EngineEvent::Error(format!(
                                "dbsp checkpoint GC error: {err}"
                            )))
                            .is_err()
                        {
                            break;
                        }
                    }
                }
            }
            EngineCommand::CheckpointAndGc => match dbsp_handle.checkpoint().run() {
                Ok(meta) => {
                    let keep = std::collections::HashSet::from([meta.uuid]);
                    // Best-effort GC of superseded checkpoints; keep the new checkpoint intact.
                    let _ = dbsp_handle.gc_checkpoint(keep, false);
                    if evt_tx
                        .send(EngineEvent::Checkpointed(CheckpointInfo {
                            uuid: meta.uuid,
                        }))
                        .is_err()
                    {
                        break;
                    }
                }
                Err(err) => {
                    if evt_tx
                        .send(EngineEvent::Error(format!("dbsp checkpoint error: {err}")))
                        .is_err()
                    {
                        break;
                    }
                }
            },
            #[cfg(test)]
            EngineCommand::SimulatePanic => {
                panic!("simulated worker panic");
            }
            EngineCommand::Shutdown => {
                let _ = dbsp_handle.kill();
                let _ = evt_tx.send(EngineEvent::ShutdownComplete);
                return;
            }
        }
    }

    let _ = dbsp_handle.kill();
}

fn build_circuit_config(config: &EngineConfig) -> Result<CircuitConfig, String> {
    let mut cfg = CircuitConfig::with_workers(config.workers.max(1))
        .with_max_rss_bytes(config.max_rss_bytes);

    if let Some(spec) = &config.storage {
        std::fs::create_dir_all(&spec.dir)
            .map_err(|e| format!("failed to create storage dir {:?}: {e}", spec.dir))?;
        let storage_cfg = CircuitStorageConfig::for_config(
            StorageConfig {
                path: spec.dir.to_string_lossy().into_owned(),
                cache: StorageCacheConfig::default(),
            },
            StorageOptions {
                min_spill_size: Some(ConfigSize::from_bytes(spec.min_spill_bytes)),
                backend: StorageBackendConfig::File(Box::default()),
                ..StorageOptions::default()
            },
        )
        .map_err(|e| format!("failed to initialize DBSP storage backend: {e}"))?
        .with_init_checkpoint(spec.init_checkpoint);

        cfg = cfg.with_storage(Some(storage_cfg));
    }

    Ok(cfg)
}

fn panic_payload_to_string(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&'static str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

/// Temporarily blocks all POSIX signals on the calling thread while spawning a
/// child thread, then immediately restores the caller's original signal mask.
#[cfg(unix)]
fn spawn_with_signals_blocked<F>(name: &str, f: F) -> Result<JoinHandle<()>, EngineError>
where
    F: FnOnce() + Send + 'static,
{
    struct SigMaskGuard {
        old_mask: libc::sigset_t,
    }

    impl Drop for SigMaskGuard {
        fn drop(&mut self) {
            // SAFETY: `old_mask` was initialized by `pthread_sigmask` below.
            unsafe {
                let _ = libc::pthread_sigmask(
                    libc::SIG_SETMASK,
                    &self.old_mask,
                    std::ptr::null_mut(),
                );
            }
        }
    }

    let _guard = unsafe {
        let mut full_mask = std::mem::MaybeUninit::<libc::sigset_t>::uninit();
        let mut old_mask = std::mem::MaybeUninit::<libc::sigset_t>::uninit();
        if libc::sigfillset(full_mask.as_mut_ptr()) != 0 {
            return Err(EngineError::SignalMask(
                std::io::Error::last_os_error().raw_os_error().unwrap_or(0),
            ));
        }
        let rc = libc::pthread_sigmask(
            libc::SIG_BLOCK,
            full_mask.as_ptr(),
            old_mask.as_mut_ptr(),
        );
        if rc != 0 {
            return Err(EngineError::SignalMask(rc));
        }
        SigMaskGuard {
            old_mask: old_mask.assume_init(),
        }
    };

    let handle = thread::Builder::new().name(name.to_string()).spawn(f)?;
    Ok(handle)
}

#[cfg(not(unix))]
fn spawn_with_signals_blocked<F>(name: &str, f: F) -> Result<JoinHandle<()>, EngineError>
where
    F: FnOnce() + Send + 'static,
{
    Ok(thread::Builder::new().name(name.to_string()).spawn(f)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn smoke_channel_isolation_and_distinct() {
        let engine = EngineHandle::spawn(EngineConfig::default()).expect("spawn engine");

        engine
            .send(EngineCommand::StepDistinct {
                deltas: vec![(10, 1), (10, 1), (20, 1)],
            })
            .unwrap();
        assert_eq!(
            engine.recv().unwrap(),
            EngineEvent::StepOutput {
                deltas: vec![(10, 1), (20, 1)]
            }
        );

        engine
            .send(EngineCommand::StepDistinct {
                deltas: vec![(10, -1)],
            })
            .unwrap();
        assert_eq!(
            engine.recv().unwrap(),
            EngineEvent::StepOutput { deltas: vec![] }
        );

        engine
            .send(EngineCommand::StepDistinct {
                deltas: vec![(10, -1)],
            })
            .unwrap();
        assert_eq!(
            engine.recv().unwrap(),
            EngineEvent::StepOutput {
                deltas: vec![(10, -1)]
            }
        );

        engine.shutdown().unwrap();
    }

    #[test]
    fn smoke_spill_and_checkpoint_restore() {
        let tmp = tempfile::tempdir().unwrap();
        let storage_dir = tmp.path().join("dbsp-state");

        let checkpoint_uuid = {
            let engine = EngineHandle::spawn(EngineConfig {
                workers: 1,
                storage: Some(StorageSpec {
                    dir: storage_dir.clone(),
                    min_spill_bytes: 0,
                    init_checkpoint: None,
                }),
                ..EngineConfig::default()
            })
            .expect("spawn engine with storage");

            let batch: Vec<(i64, i64)> = (0..512).map(|k| (k, 2)).collect();
            engine
                .send(EngineCommand::StepDistinct { deltas: batch })
                .unwrap();
            match engine.recv().unwrap() {
                EngineEvent::StepOutput { deltas } => {
                    assert_eq!(deltas.len(), 512);
                }
                other => panic!("unexpected event: {other:?}"),
            }

            engine.send(EngineCommand::Checkpoint).unwrap();
            let uuid = match engine.recv().unwrap() {
                EngineEvent::Checkpointed(info) => info.uuid,
                other => panic!("expected Checkpointed, got {other:?}"),
            };

            engine.shutdown().unwrap();
            uuid
        };

        let engine = EngineHandle::spawn(EngineConfig {
            workers: 1,
            storage: Some(StorageSpec {
                dir: storage_dir,
                min_spill_bytes: 0,
                init_checkpoint: Some(checkpoint_uuid),
            }),
            ..EngineConfig::default()
        })
        .expect("restart engine from checkpoint");

        engine
            .send(EngineCommand::StepDistinct {
                deltas: vec![(42, -1)],
            })
            .unwrap();
        assert_eq!(
            engine.recv().unwrap(),
            EngineEvent::StepOutput { deltas: vec![] }
        );

        engine
            .send(EngineCommand::StepDistinct {
                deltas: vec![(42, -1), (999, 1)],
            })
            .unwrap();
        match engine.recv().unwrap() {
            EngineEvent::StepOutput { deltas } => {
                let map: BTreeMap<i64, i64> = deltas.into_iter().collect();
                assert_eq!(map.get(&42), Some(&-1));
                assert_eq!(map.get(&999), Some(&1));
                assert_eq!(map.len(), 2);
            }
            other => panic!("unexpected event: {other:?}"),
        }

        engine.shutdown().unwrap();
    }

    #[test]
    fn smoke_panic_contained_in_worker() {
        let engine = EngineHandle::spawn(EngineConfig::default()).expect("spawn engine");
        engine.send(EngineCommand::SimulatePanic).unwrap();
        match engine.recv().unwrap() {
            EngineEvent::Panicked(msg) => {
                assert!(msg.contains("simulated worker panic"), "got: {msg}");
            }
            other => panic!("expected Panicked, got {other:?}"),
        }
    }

    #[test]
    fn dynamic_plan_spill_checkpoint_and_silent_replay_restore() {
        use crate::plan::{AggFunc, AggSpec, ColumnSpec, Expr, PlanNode, SourceTableSpec};
        use crate::value::{PgNumeric, PgType, Value};

        let tmp = tempfile::tempdir().unwrap();
        let storage_dir = tmp.path().join("dynamic-plan-state");

        // SELECT grp, COUNT(*), SUM(val), MIN(val), MAX(val) FROM items GROUP BY grp
        let plan = LogicalPlan {
            sources: vec![SourceTableSpec {
                source_id: 0,
                relid: 1,
                schema: "public".into(),
                table: "items".into(),
                columns: vec![
                    ColumnSpec {
                        name: "id".into(),
                        pg_type: PgType::Int8,
                    },
                    ColumnSpec {
                        name: "grp".into(),
                        pg_type: PgType::Text,
                    },
                    ColumnSpec {
                        name: "val".into(),
                        pg_type: PgType::Numeric,
                    },
                ],
                pk_col_indices: Some(vec![0]),
            }],
            output_columns: vec![
                ColumnSpec {
                    name: "grp".into(),
                    pg_type: PgType::Text,
                },
                ColumnSpec {
                    name: "cnt".into(),
                    pg_type: PgType::Int8,
                },
                ColumnSpec {
                    name: "sum_v".into(),
                    pg_type: PgType::Numeric,
                },
                ColumnSpec {
                    name: "min_v".into(),
                    pg_type: PgType::Numeric,
                },
                ColumnSpec {
                    name: "max_v".into(),
                    pg_type: PgType::Numeric,
                },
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
                    },
                    AggSpec {
                        func: AggFunc::Sum,
                        arg: Some(Expr::Column(2)),
                        input_type: Some(PgType::Numeric),
                        output_type: PgType::Numeric,
                        distinct: false,
                    },
                    AggSpec {
                        func: AggFunc::Min,
                        arg: Some(Expr::Column(2)),
                        input_type: Some(PgType::Numeric),
                        output_type: PgType::Numeric,
                        distinct: false,
                    },
                    AggSpec {
                        func: AggFunc::Max,
                        arg: Some(Expr::Column(2)),
                        input_type: Some(PgType::Numeric),
                        output_type: PgType::Numeric,
                        distinct: false,
                    },
                ],
                output_exprs: vec![
                    Expr::Column(0),
                    Expr::Column(1),
                    Expr::Column(2),
                    Expr::Column(3),
                    Expr::Column(4),
                ],
            },
        };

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

        // Batch 2 happens AFTER cp1 is taken and BEFORE crash (applied to PG, not checkpointed).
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

        // Run 1: apply batch1 -> checkpoint cp1 -> apply batch2 -> simulate crash.
        let cp1_uuid = {
            let engine = EngineHandle::spawn(EngineConfig {
                circuit: CircuitKind::DynamicPlan(Box::new(plan.clone())),
                workers: 1,
                max_rss_bytes: Some(256 * 1024 * 1024),
                storage: Some(StorageSpec {
                    dir: storage_dir.clone(),
                    min_spill_bytes: 0,
                    init_checkpoint: None,
                }),
                ..EngineConfig::default()
            })
            .expect("spawn run 1");

            apply(&mut pg_target, engine.step_plan(batch1).unwrap());
            let cp1 = engine.checkpoint_and_gc().unwrap();
            apply(&mut pg_target, engine.step_plan(batch2.clone()).unwrap());
            engine.shutdown().unwrap();
            cp1.uuid
        };

        // Run 2: warm resume from cp1 -> silently replay batch2 -> apply batch3 (delete id=2)!
        let engine = EngineHandle::spawn(EngineConfig {
            circuit: CircuitKind::DynamicPlan(Box::new(plan)),
            workers: 1,
            max_rss_bytes: Some(256 * 1024 * 1024),
            storage: Some(StorageSpec {
                dir: storage_dir.clone(),
                min_spill_bytes: 0,
                init_checkpoint: Some(cp1_uuid),
            }),
            ..EngineConfig::default()
        })
        .expect("spawn run 2 from checkpoint");

        // Silent replay of batch2: update DBSP state, DO NOT apply to pg_target!
        let _discarded = engine.step_plan(batch2).unwrap();

        // Normal steady-state batch3: delete id=2 (value 20.00). Remaining: {10.50, 5.25}.
        let batch3 = vec![(
            0,
            SourceMutation::MapDelete {
                pk: Row::new(vec![Value::Int64(2)]),
            },
        )];
        apply(&mut pg_target, engine.step_plan(batch3).unwrap());

        let cp2 = engine.checkpoint_and_gc().unwrap();
        assert_ne!(cp1_uuid, cp2.uuid);
        engine.shutdown().unwrap();

        // Verify pg_target matches {id=1 (10.50), id=3 (5.25)} => cnt=2, sum=15.75, min=5.25, max=10.50.
        assert_eq!(
            pg_target.keys().cloned().collect::<Vec<_>>(),
            vec![Row::new(vec![
                Value::Text("a".into()),
                Value::Int64(2),
                Value::Numeric(PgNumeric::parse("15.75").unwrap()),
                Value::Numeric(PgNumeric::parse("5.25").unwrap()),
                Value::Numeric(PgNumeric::parse("10.5").unwrap()),
            ])]
        );
    }
}
