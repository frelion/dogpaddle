//! Pure-Rust one-shot cold-start bootstrap protocol for a single streaming table.
//!
//! Runs inside a short-lived Bootstrap Worker BGW:
//! 1. Clears any previous checkpoint and prepares a clean storage directory.
//! 2. Creates a short-lived temporary replication slot (`dogpaddle_snap_v<id>`)
//!    with `SNAPSHOT 'export'` to obtain consistent point `C`.
//! 3. Scans the exported snapshot, drops the temporary slot immediately,
//!    populates a fresh DBSP engine, writes the initial checkpoint, and commits
//!    the initial target table + `status = 'active'` + `applied_lsn = C` +
//!    `checkpoint_lsn = C` atomically via [`DeltaSink::run_initial_tx`].
//! 4. Shuts down the engine and exits; the shard's resident Pool Worker picks
//!    up the newly `active` view on its next tick.

use crate::ports::{
    ComputeEngine, ComputeEngineFactory, DeltaSink, EngineLaunchConfig, PublicationAdmin,
    SHARED_PUBLICATION_NAME, SnapshotScanner, StateStore, StorageSpec, ViewCatalog, ViewRecord,
    WalClient, WalClientFactory,
};

use super::SessionObserver;

/// All outer-adapter ports required to execute one cold-start bootstrap.
pub struct BootstrapDeps<'a, C, W, S, K, P, D, O>
where
    C: ComputeEngineFactory,
    W: WalClientFactory,
    S: SnapshotScanner,
    K: ViewCatalog,
    P: PublicationAdmin,
    D: DeltaSink,
    O: SessionObserver,
{
    pub engine_factory: &'a C,
    pub wal_factory: &'a W,
    pub scanner: &'a S,
    pub catalog: &'a K,
    pub publications: &'a P,
    pub sink: &'a D,
    pub state_store: &'a dyn StateStore,
    pub observer: &'a O,
}

/// Execute one streaming chunked cold-start snapshot alignment for `view`.
pub fn run_bootstrap_view<C, W, S, K, P, D, O>(
    view: &ViewRecord,
    deps: &BootstrapDeps<'_, C, W, S, K, P, D, O>,
) -> Result<(), String>
where
    C: ComputeEngineFactory,
    W: WalClientFactory,
    S: SnapshotScanner,
    K: ViewCatalog,
    P: PublicationAdmin,
    D: DeltaSink,
    O: SessionObserver,
{
    const SNAPSHOT_CHUNK_ROWS: usize = 50_000;

    let cfg = deps.observer.config();
    let source_pairs: Vec<(String, String)> = view
        .plan
        .sources
        .iter()
        .map(|s| (s.schema.clone(), s.table.clone()))
        .collect();
    deps.publications
        .verify_tables_published(SHARED_PUBLICATION_NAME, &source_pairs)?;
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

    let engine = match deps.engine_factory.spawn(EngineLaunchConfig {
        plan: view.plan.clone(),
        workers: 1,
        max_rss_bytes: cfg.max_rss_bytes,
        storage: Some(StorageSpec {
            dir: view_dir,
            min_spill_bytes: cfg.min_spill_bytes,
            init_checkpoint: None,
        }),
    }) {
        Ok(e) => e,
        Err(err) => {
            let _ = wal.drop_slot_if_exists(&temp_slot);
            return Err(err);
        }
    };

    let mut slot_dropped = false;
    let mut total_deltas = 0usize;
    let mut scanned_rows = 0u64;
    let mut initial_cp_uuid = None;

    deps.observer
        .on_bootstrap_progress(view.view_id, "scanning", 0);

    let load_res = deps
        .sink
        .run_initial_tx(view, slot.consistent_point, &mut |write_chunk| {
            let mut any_chunk = false;
            let scan_res = deps.scanner.scan_snapshot_chunks(
                &slot.snapshot_name,
                &view.plan,
                SNAPSHOT_CHUNK_ROWS,
                &mut |chunk| {
                    any_chunk = true;
                    scanned_rows += chunk.len() as u64;
                    let deltas = engine.step(chunk)?;
                    total_deltas += deltas.len();
                    if !deltas.is_empty() {
                        write_chunk(&deltas)?;
                    }
                    deps.observer
                        .on_bootstrap_progress(view.view_id, "scanning", scanned_rows);
                    Ok(())
                },
            );
            // Always release the temporary snapshot slot immediately after scanning.
            slot_dropped = true;
            if let Err(err) = wal.drop_slot_if_exists(&temp_slot) {
                deps.observer.warn(&format!(
                    "dogpaddle[view={}]: failed to drop temporary snapshot slot '{temp_slot}': {err}",
                    view.view_name
                ));
            }
            scan_res?;
            if !any_chunk {
                // Ensure global aggregates on empty tables still emit their initial row (e.g. COUNT=0).
                let deltas = engine.step(Vec::new())?;
                total_deltas += deltas.len();
                if !deltas.is_empty() {
                    write_chunk(&deltas)?;
                }
            }
            deps.observer
                .on_bootstrap_progress(view.view_id, "checkpointing", scanned_rows);
            let cp = engine.checkpoint()?;
            initial_cp_uuid = Some(cp.uuid);
            Ok(Some(cp.uuid))
        });

    if !slot_dropped {
        let _ = wal.drop_slot_if_exists(&temp_slot);
    }
    drop(wal);
    engine.shutdown();
    load_res?;

    deps.observer.log(&format!(
        "dogpaddle[view={}]: initial snapshot committed ({total_deltas} delta rows) at applied_lsn={}, checkpoint={:?}",
        view.view_name, slot.consistent_point, initial_cp_uuid
    ));
    Ok(())
}
