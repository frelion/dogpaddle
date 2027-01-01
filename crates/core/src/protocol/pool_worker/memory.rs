//! Two-tier Pool Worker RSS memory guard:
//! - Soft (>=90%): checkpoint all dirty views and return freed glibc heap pages.
//! - Hard (>=120% after reclamation): circuit-break the heaviest view to protect PG from OOM.

use std::collections::BTreeMap;

use crate::ports::{
    ComputeEngine, ComputeEngineFactory, DeltaSink, JournalReaderFactory, ViewCatalog, ViewStatus,
};

use super::checkpoint::persist_checkpoint_and_gc;
use super::{MountedView, PoolWorkerDeps, SessionConfig, SessionObserver};

const SOFT_RSS_PCT: u64 = 90;
const HARD_RSS_PCT: u64 = 120;

pub(super) fn enforce_memory_budget<C, J, K, D, O>(
    deps: &PoolWorkerDeps<'_, C, J, K, D, O>,
    cfg: SessionConfig,
    mounted: &mut BTreeMap<i64, MountedView<C::Engine, J::Reader>>,
) where
    C: ComputeEngineFactory,
    J: JournalReaderFactory,
    K: ViewCatalog,
    D: DeltaSink,
    O: SessionObserver,
{
    if mounted.is_empty() {
        return;
    }
    let Some(limit) = cfg.max_rss_bytes.filter(|&b| b > 0) else {
        return;
    };
    let Some(rss) = deps.observer.process_rss_bytes() else {
        return;
    };
    let soft_limit = limit.saturating_mul(SOFT_RSS_PCT) / 100;
    if rss < soft_limit {
        return;
    }

    for mv in mounted.values_mut() {
        if let Some(permit) = mv.checkpoint_permit()
            && let Err(err) = persist_checkpoint_and_gc(mv, permit, deps.catalog, deps.observer)
        {
            deps.observer.warn(&format!(
                "dogpaddle[view={}]: soft RSS checkpoint failed: {err}",
                mv.view.view_name
            ));
        }
    }
    deps.observer.trim_heap();

    let post_rss = deps.observer.process_rss_bytes().unwrap_or(rss);
    let hard_limit = limit.saturating_mul(HARD_RSS_PCT) / 100;
    if post_rss < hard_limit {
        return;
    }

    let Some(victim_id) = mounted
        .iter()
        .max_by_key(|&(&id, m)| (m.vruntime_us, id))
        .map(|(&id, _)| id)
    else {
        return;
    };
    let Some(victim) = mounted.remove(&victim_id) else {
        return;
    };
    let reason = format!(
        "pool worker RSS ({} MiB) exceeded 120% of dogpaddle.max_memory_mb ({} MiB) after checkpoint & heap trim; circuit-broken to protect PostgreSQL from OOM",
        post_rss / (1024 * 1024),
        limit / (1024 * 1024)
    );
    deps.observer.warn(&format!(
        "dogpaddle[view={}]: {reason}",
        victim.view.view_name
    ));
    if let Err(err) = deps
        .catalog
        .set_view_status(victim_id, ViewStatus::Error, Some(&reason))
    {
        deps.observer.warn(&format!(
            "dogpaddle[view={}]: failed to mark OOM-tripped view error: {err}",
            victim.view.view_name
        ));
    }
    victim.engine.shutdown();
    deps.observer.trim_heap();
}
