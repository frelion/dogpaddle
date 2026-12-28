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

use crate::compiler::build_dynamic_circuit;

/// Commands sent from the PG BGW main thread to the isolated DBSP thread.
#[derive(Debug)]
pub(super) enum EngineCommand {
    Step {
        mutations: Vec<(usize, SourceMutation)>,
    },
    Push {
        mutations: Vec<(usize, SourceMutation)>,
    },
    CommitStep,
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
    Pushed,
    Checkpointed(CheckpointInfo),
    GcComplete,
    Error(String),
    Panicked(String),
    ShutdownComplete,
}

pub(super) fn worker_main(
    config: EngineLaunchConfig,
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
                if evt_tx.send(EngineEvent::StepOutput { deltas }).is_err() {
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
                let evt = match dbsp_handle.transaction() {
                    Ok(()) => EngineEvent::StepOutput {
                        deltas: handles.take_output_deltas(),
                    },
                    Err(err) => EngineEvent::Error(format!("dbsp transaction error: {err}")),
                };
                if evt_tx.send(evt).is_err() {
                    break;
                }
            }
            EngineCommand::Checkpoint => {
                let evt = match dbsp_handle.checkpoint().run() {
                    Ok(meta) => EngineEvent::Checkpointed(CheckpointInfo { uuid: meta.uuid }),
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
