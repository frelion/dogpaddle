//! Isolated DBSP worker loop with disk spill, two-phase checkpoint/GC, and
//! panic containment.

use std::collections::HashSet;

use crossbeam_channel::{Receiver, Sender};
use dbsp::Runtime;
use dbsp::circuit::{CircuitConfig, CircuitStorageConfig};
use dogpaddle_core::plan::SourceMutation;
use dogpaddle_core::ports::{CheckpointInfo, EngineLaunchConfig};
use dogpaddle_core::types::Row;
use feldera_types::config::dev_tweaks::{BufferCacheAllocationStrategy, DevTweaks};
use feldera_types::config::{
    StorageBackendConfig, StorageCacheConfig, StorageConfig, StorageOptions,
};
use feldera_types::size::ConfigSize;
use uuid::Uuid;

use dbsp::IndexedZSetReader;
use dbsp::typed_batch::SpineSnapshot;
use dbsp::OrdZSet;

use crate::compiler::build_dynamic_circuit;
use crate::types::DbspRow;

const OUTPUT_CHUNK_ROWS: usize = 16_384;

#[derive(Clone, Copy)]
enum OutputChunkMode {
    Unkeyed,
    PrefixKey(usize),
    SingleBatch,
}

impl OutputChunkMode {
    fn from_unique_key(keys: Option<&[usize]>) -> Self {
        match keys {
            None => Self::Unkeyed,
            Some(ks) if ks.iter().enumerate().all(|(i, &c)| i == c) => Self::PrefixKey(ks.len()),
            Some(_) => Self::SingleBatch,
        }
    }

    fn should_flush(&self, chunk: &[(Row, i64)], next_row: &Row) -> bool {
        if chunk.len() < OUTPUT_CHUNK_ROWS {
            return false;
        }
        match *self {
            Self::Unkeyed => true,
            Self::PrefixKey(k) => chunk
                .last()
                .is_some_and(|(prev, _)| prev.0[..k] != next_row.0[..k]),
            Self::SingleBatch => false,
        }
    }
}

/// Commands sent from the PG BGW main thread to the isolated DBSP thread.
#[derive(Debug)]
pub(super) enum EngineCommand {
    Step {
        mutations: Vec<(usize, SourceMutation)>,
    },
    StepStream {
        mutations: Vec<(usize, SourceMutation)>,
    },
    Push {
        mutations: Vec<(usize, SourceMutation)>,
    },
    CommitStep,
    CommitStepStream,
    Checkpoint,
    GcCheckpoints {
        keep: Uuid,
    },
    #[cfg(test)]
    SimulatePanic,
    Shutdown,
}

/// Events sent from the isolated DBSP thread back to the PG BGW main thread.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum EngineEvent {
    StepOutput { deltas: Vec<(Row, i64)> },
    DeltaChunk(Vec<(Row, i64)>),
    StepDone,
    Pushed,
    Checkpointed(CheckpointInfo),
    GcComplete,
    Error(String),
    Panicked(String),
    ShutdownComplete,
}

fn send_output_stream(
    snapshot: SpineSnapshot<OrdZSet<DbspRow>>,
    mode: OutputChunkMode,
    evt_tx: &Sender<EngineEvent>,
) -> (bool, usize) {
    let mut chunk: Vec<(Row, i64)> = Vec::new();
    let mut emitted = 0usize;
    for (row, (), w) in snapshot.iter().filter(|(_, (), w)| *w != 0) {
        let inner = row.into_inner();
        if mode.should_flush(&chunk, &inner) {
            let batch = std::mem::take(&mut chunk);
            emitted += batch.len();
            if evt_tx.send(EngineEvent::DeltaChunk(batch)).is_err() {
                return (false, emitted);
            }
        }
        chunk.push((inner, w));
    }
    if !chunk.is_empty() {
        emitted += chunk.len();
        if evt_tx.send(EngineEvent::DeltaChunk(chunk)).is_err() {
            return (false, emitted);
        }
    }
    (evt_tx.send(EngineEvent::StepDone).is_ok(), emitted)
}

fn run_commit_stream(
    dbsp_handle: &mut dbsp::DBSPHandle,
    handles: &crate::compiler::DynamicCircuitHandles,
    chunk_mode: OutputChunkMode,
    evt_tx: &Sender<EngineEvent>,
    always_trim: bool,
) -> bool {
    handles.clear_conflict();
    if let Err(err) = dbsp_handle.transaction() {
        return evt_tx
            .send(EngineEvent::Error(format!("dbsp transaction error: {err}")))
            .is_ok();
    }
    let snapshot = handles.take_output_snapshot();
    if let Some(conflict) = handles.take_conflict() {
        return evt_tx.send(EngineEvent::Error(conflict)).is_ok();
    }
    let (ok, emitted) = send_output_stream(snapshot, chunk_mode, evt_tx);
    if !ok {
        return false;
    }
    if always_trim || emitted >= OUTPUT_CHUNK_ROWS {
        super::signal::trim_heap_memory();
    }
    true
}

pub(super) fn worker_main(
    config: EngineLaunchConfig,
    cmd_rx: Receiver<EngineCommand>,
    evt_tx: &Sender<EngineEvent>,
    ready_tx: Sender<Result<(), String>>,
) {
    let storage_dir = config.storage.as_ref().map(|s| s.dir.clone());
    let circuit_config = match build_circuit_config(&config) {
        Ok(cfg) => cfg,
        Err(err) => {
            let _ = ready_tx.send(Err(err));
            return;
        }
    };

    let chunk_mode = OutputChunkMode::from_unique_key(config.plan.unique_key_columns().as_deref());
    let plan = config.plan;
    let init = Runtime::init_circuit(circuit_config, move |circuit| {
        build_dynamic_circuit(circuit, &plan)
            .map_err(|e| anyhow::Error::from(dbsp::Error::Constructor(anyhow::anyhow!(e))))
    });

    let (mut dbsp_handle, mut handles) = match init {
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
            EngineCommand::Step { mutations } => {
                if let Err(err) = handles.push_mutations(mutations) {
                    if evt_tx.send(EngineEvent::Error(err)).is_err() {
                        break;
                    }
                    continue;
                }
                handles.clear_conflict();
                if let Err(err) = dbsp_handle.transaction() {
                    if evt_tx
                        .send(EngineEvent::Error(format!("dbsp transaction error: {err}")))
                        .is_err()
                    {
                        break;
                    }
                    continue;
                }
                let deltas = handles.take_output_deltas();
                let evt = match handles.take_conflict() {
                    Some(conflict) => EngineEvent::Error(conflict),
                    None => EngineEvent::StepOutput { deltas },
                };
                if evt_tx.send(evt).is_err() {
                    break;
                }
            }
            EngineCommand::StepStream { mutations } => {
                if let Err(err) = handles.push_mutations(mutations) {
                    if evt_tx.send(EngineEvent::Error(err)).is_err() {
                        break;
                    }
                    continue;
                }
                if !run_commit_stream(&mut dbsp_handle, &handles, chunk_mode, evt_tx, false) {
                    break;
                }
            }
            EngineCommand::Push { mutations } => {
                let evt = match handles.push_mutations(mutations) {
                    Ok(()) => EngineEvent::Pushed,
                    Err(err) => EngineEvent::Error(err),
                };
                if evt_tx.send(evt).is_err() {
                    break;
                }
            }
            EngineCommand::CommitStep => {
                handles.clear_conflict();
                let evt = match dbsp_handle.transaction() {
                    Ok(()) => {
                        let deltas = handles.take_output_deltas();
                        match handles.take_conflict() {
                            Some(conflict) => EngineEvent::Error(conflict),
                            None => EngineEvent::StepOutput { deltas },
                        }
                    }
                    Err(err) => EngineEvent::Error(format!("dbsp transaction error: {err}")),
                };
                if evt_tx.send(evt).is_err() {
                    break;
                }
                super::signal::trim_heap_memory();
            }
            EngineCommand::CommitStepStream => {
                if !run_commit_stream(&mut dbsp_handle, &handles, chunk_mode, evt_tx, true) {
                    break;
                }
            }
            EngineCommand::Checkpoint => {
                let evt = match dbsp_handle.checkpoint().run() {
                    Ok(meta) => {
                        if let Some(dir) = storage_dir.as_deref()
                            && let Err(err) = write_cp_format_stamp(dir)
                        {
                            EngineEvent::Error(err)
                        } else {
                            EngineEvent::Checkpointed(CheckpointInfo { uuid: meta.uuid })
                        }
                    }
                    Err(err) => EngineEvent::Error(format!("dbsp checkpoint error: {err}")),
                };
                if evt_tx.send(evt).is_err() {
                    break;
                }
            }
            EngineCommand::GcCheckpoints { keep } => {
                let retain = HashSet::from([keep]);
                let evt = match dbsp_handle.gc_checkpoint(retain, false) {
                    Ok(_) => EngineEvent::GcComplete,
                    Err(err) => EngineEvent::Error(format!("dbsp checkpoint GC error: {err}")),
                };
                if evt_tx.send(evt).is_err() {
                    break;
                }
            }
            #[cfg(test)]
            EngineCommand::SimulatePanic => panic!("simulated worker panic"),
            EngineCommand::Shutdown => {
                let _ = dbsp_handle.kill();
                let _ = evt_tx.send(EngineEvent::ShutdownComplete);
                return;
            }
        }
    }

    let _ = dbsp_handle.kill();
}

const MIN_CACHE_BYTES: u64 = 2 * 1024 * 1024;
const MAX_CACHE_BYTES: u64 = 8 * 1024 * 1024;
const DEFAULT_CACHE_BYTES: u64 = 4 * 1024 * 1024;
const FBUF_SLAB_BYTES_PER_CLASS: u64 = 512 * 1024;
const CHECKPOINT_FORMAT_VERSION: u32 = 4;
pub(super) const CP_FORMAT_FILE: &str = "dogpaddle_cp_format";

fn write_cp_format_stamp(dir: &std::path::Path) -> Result<(), String> {
    let path = dir.join(CP_FORMAT_FILE);
    std::fs::write(&path, CHECKPOINT_FORMAT_VERSION.to_string()).map_err(|e| {
        format!("failed to write checkpoint format stamp {:?}: {e}", path)
    })
}

fn verify_cp_format_stamp(dir: &std::path::Path) -> Result<(), String> {
    let path = dir.join(CP_FORMAT_FILE);
    let raw = std::fs::read_to_string(&path).map_err(|_| {
        "checkpoint format version mismatch (missing stamp); triggering cold resync".to_string()
    })?;
    if raw.trim() != CHECKPOINT_FORMAT_VERSION.to_string() {
        return Err(format!(
            "checkpoint format version mismatch (got '{}', expected '{CHECKPOINT_FORMAT_VERSION}'); triggering cold resync",
            raw.trim()
        ));
    }
    Ok(())
}

fn build_circuit_config(config: &EngineLaunchConfig) -> Result<CircuitConfig, String> {
    let cache_bytes = config
        .max_rss_bytes
        .map_or(DEFAULT_CACHE_BYTES, |max_rss| {
            (max_rss / 32).clamp(MIN_CACHE_BYTES, MAX_CACHE_BYTES)
        });
    let dev_tweaks = DevTweaks {
        buffer_cache_allocation_strategy: Some(BufferCacheAllocationStrategy::Global),
        fbuf_slab_size_per_class: Some(ConfigSize::from_bytes(FBUF_SLAB_BYTES_PER_CLASS)),
        ..DevTweaks::default()
    };
    let mut cfg = CircuitConfig::with_workers(config.workers.max(1))
        .with_max_rss_bytes(config.max_rss_bytes)
        .with_dev_tweaks(dev_tweaks);

    if let Some(spec) = &config.storage {
        std::fs::create_dir_all(&spec.dir)
            .map_err(|e| format!("failed to create storage dir {:?}: {e}", spec.dir))?;
        if spec.init_checkpoint.is_some() {
            verify_cp_format_stamp(&spec.dir)?;
        } else {
            write_cp_format_stamp(&spec.dir)?;
        }
        let storage_cfg = CircuitStorageConfig::for_config(
            StorageConfig {
                path: spec.dir.to_string_lossy().into_owned(),
                cache: StorageCacheConfig::default(),
            },
            StorageOptions {
                min_spill_size: Some(ConfigSize::from_bytes(spec.min_spill_bytes)),
                cache_size: Some(ConfigSize::from_bytes(cache_bytes)),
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

pub(super) fn panic_payload_to_string(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&'static str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "non-string panic payload".to_string()
    }
}
