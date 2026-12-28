//! Pure-Rust one-shot cold-start bootstrap protocol for a single streaming table.
//!
//! Runs inside a short-lived Bootstrap Worker BGW:
//! 1. Clears any previous checkpoint and prepares a clean storage directory.
//! 2. Creates a short-lived temporary replication slot (`dogpaddle_snap_v<id>`)
//!    with `SNAPSHOT 'export'` to obtain consistent point `C`.
//! 3. Scans the exported snapshot, drops the temporary slot immediately,
//!    populates a fresh DBSP engine, writes the initial checkpoint, and commits
//!    the initial target table + `status = 'active'` + `applied_lsn = C` +
//!    `checkpoint_lsn = C` atomically via [`DeltaSink::apply_initial_tx`].
//! 4. Shuts down the engine and exits; the shard's resident Pool Worker picks
//!    up the newly `active` view on its next tick.

use crate::ports::{
    ComputeEngine, ComputeEngineFactory, DeltaSink, EngineLaunchConfig, SnapshotScanner,
    StateStore, StorageSpec, ViewCatalog, ViewRecord, WalClient, WalClientFactory,
};

use super::SessionObserver;

/// All outer-adapter ports required to execute one cold-start bootstrap.
pub struct BootstrapDeps<'a, C, W, S, K, D, O>
where
    C: ComputeEngineFactory,
    W: WalClientFactory,
    S: SnapshotScanner,
    K: ViewCatalog,
    D: DeltaSink,
    O: SessionObserver,
{
    pub engine_factory: &'a C,
    pub wal_factory: &'a W,
    pub scanner: &'a S,
    pub catalog: &'a K,
    pub sink: &'a D,
    pub state_store: &'a dyn StateStore,
    pub observer: &'a O,
}

/// Execute one cold-start snapshot alignment for `view`.
pub fn run_bootstrap_view<C, W, S, K, D, O>(
    view: &ViewRecord,
    deps: &BootstrapDeps<'_, C, W, S, K, D, O>,
) -> Result<(), String>
where
    C: ComputeEngineFactory,
    W: WalClientFactory,
    S: SnapshotScanner,
    K: ViewCatalog,
    D: DeltaSink,
    O: SessionObserver,
{
    let cfg = deps.observer.config();
    deps.catalog.clear_checkpoint_for_resync(view.view_id)?;
    let view_dir = deps.state_store.prepare_clean_dir(view.view_id)?;

    let temp_slot = format!("dogpaddle_snap_v{}", view.view_id);
    let wal = deps.wal_factory.connect()?;
    wal.drop_slot_if_exists(&temp_slot)?;
    let slot = wal.create_slot_export_snapshot(&temp_slot)?;

    deps.observer.log(&format!(
        "dogpaddle[view={}]: created snapshot slot '{}' at consistent_point={} (snapshot={})",
        view.view_name, slot.slot_name, slot.consistent_point, slot.snapshot_name
    ));

    let scan_res = deps.scanner.scan_snapshot(&slot.snapshot_name, &view.plan);
    // Always release the temporary snapshot slot immediately after scanning.
    if let Err(err) = wal.drop_slot_if_exists(&temp_slot) {
        deps.observer.warn(&format!(
            "dogpaddle[view={}]: failed to drop temporary snapshot slot '{temp_slot}': {err}",
            view.view_name
        ));
    }
    drop(wal);

    let initial_mutations = scan_res?;
    let engine = deps.engine_factory.spawn(EngineLaunchConfig {
        plan: view.plan.clone(),
        workers: 1,
        max_rss_bytes: cfg.max_rss_bytes,
        storage: Some(StorageSpec {
            dir: view_dir,
            min_spill_bytes: cfg.min_spill_bytes,
            init_checkpoint: None,
        }),
    })?;

    let initial_deltas = engine.step(initial_mutations)?;
    let initial_cp = engine.checkpoint()?;

    deps.sink.apply_initial_tx(
        view,
        &initial_deltas,
        slot.consistent_point,
        Some(initial_cp.uuid),
    )?;

    engine.shutdown();
    deps.observer.log(&format!(
        "dogpaddle[view={}]: initial snapshot committed ({} delta rows) at applied_lsn={}, checkpoint={}",
        view.view_name,
        initial_deltas.len(),
        slot.consistent_point,
        initial_cp.uuid
    ));
    Ok(())
}
