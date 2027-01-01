//! Checkpoint policy and crash-atomic two-phase checkpoint rotation.
//!
//! A DBSP checkpoint is labelled with an LSN that hot recovery trusts blindly:
//! after a crash the engine restarts from the checkpoint and silently replays
//! `(checkpoint_lsn, applied_lsn]`. The label must therefore be exactly the LSN
//! whose state the engine holds. [`CheckpointPermit`] is the only way to call
//! [`persist_checkpoint_and_gc`] and can only be minted when that holds, so no
//! caller (commit path, idle timer, memory guard) can checkpoint mid-replay or
//! with a half-staged chunked transaction.

use std::time::Duration;

use crate::ports::{ComputeEngine, JournalReader, ViewCatalog};

use super::super::{Lsn, LsnWatermark};
use super::{MountedView, SessionConfig, SessionObserver};

/// Proof that the engine state equals the target table state at `lsn`.
pub(super) struct CheckpointPermit {
    lsn: Lsn,
}

impl<E: ComputeEngine, R: JournalReader> MountedView<E, R> {
    /// Mint a permit iff there is uncheckpointed progress and the engine has
    /// absorbed exactly the transactions up to `applied_lsn`: silent replay is
    /// finished (`cursor_lsn` only moves past `applied_lsn` over empty
    /// transactions, which carry no engine mutation) and no chunked transaction
    /// is staged or deferred inside the engine.
    pub(super) fn checkpoint_permit(&self) -> Option<CheckpointPermit> {
        let applied = self.watermark.applied();
        let engine_at_applied = self.cursor_lsn >= applied
            && self.staged_chunk_tx.is_none()
            && self.pending_chunk.is_none();
        (engine_at_applied && self.watermark.has_uncheckpointed()).then_some(CheckpointPermit { lsn: applied })
    }
}

pub(super) fn should_checkpoint(
    watermark: LsnWatermark,
    tx_since_checkpoint: u64,
    since_checkpoint: Duration,
    cfg: SessionConfig,
) -> bool {
    (cfg.checkpoint_interval_tx > 0 && tx_since_checkpoint >= cfg.checkpoint_interval_tx)
        || (cfg.checkpoint_interval_sec > 0
            && watermark.has_uncheckpointed()
            && since_checkpoint >= Duration::from_secs(cfg.checkpoint_interval_sec))
}

/// Crash-atomic two-phase checkpoint rotation:
/// 1. Write new checkpoint to disk (old checkpoint remains intact).
/// 2. Durably commit `(checkpoint_lsn, checkpoint_uuid)` in catalog.
/// 3. GC superseded checkpoints.
pub(super) fn persist_checkpoint_and_gc<E, R, K, O>(
    mv: &mut MountedView<E, R>,
    permit: CheckpointPermit,
    catalog: &K,
    observer: &O,
) -> Result<(), String>
where
    E: ComputeEngine,
    R: JournalReader,
    K: ViewCatalog,
    O: SessionObserver,
{
    let cp = mv.engine.checkpoint()?;
    let cp_lsn = permit.lsn;
    catalog.update_checkpoint(mv.view.view_id, cp_lsn, cp.uuid)?;

    mv.mounted_cp_uuid = cp.uuid;
    mv.watermark.advance_checkpoint();
    mv.tx_since_checkpoint = 0;
    mv.last_checkpoint_at = mv.now;

    if let Err(err) = mv.engine.gc_checkpoints(cp.uuid) {
        observer.warn(&format!(
            "dogpaddle[view={}]: non-fatal checkpoint GC warning: {err}",
            mv.view.view_name
        ));
    }

    observer.log(&format!(
        "dogpaddle[view={}]: checkpointed {} at checkpoint_lsn={cp_lsn}",
        mv.view.view_name, cp.uuid
    ));
    Ok(())
}
