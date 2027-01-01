//! Multi-hop topological `wait_for_sync` barrier across cascading streaming tables.

use std::time::{Duration, Instant};

use dogpaddle_core::protocol::Lsn;
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

use super::schema::normalize_view_lookup;

struct ViewSyncState {
    status: String,
    applied_lsn: Option<Lsn>,
    last_error: Option<String>,
}

fn query_sync_stages(view_name: &str) -> Result<Vec<Vec<String>>, String> {
    let raw: Vec<(String, i32)> = crate::kernel::spi_tx::with_latest_snapshot(|| {
        Spi::connect(|client| {
            let rows = client.select(
                "WITH RECURSIVE anc(view_id, view_name, depth) AS (
                    SELECT v.view_id, v.view_name, 0
                    FROM dogpaddle.views v
                    WHERE v.view_name = $1
                  UNION ALL
                    SELECT p.view_id, p.view_name, a.depth + 1
                    FROM anc a
                    JOIN dogpaddle.view_sources s ON s.view_id = a.view_id
                    JOIN dogpaddle.views p
                      ON p.target_schema = s.source_schema
                     AND p.target_table = s.source_table
                    WHERE a.depth < 64
                )
                SELECT view_name, MAX(depth)::int AS d
                FROM anc
                GROUP BY view_name
                ORDER BY d DESC, view_name ASC",
                None,
                &[DatumWithOid::from(view_name)],
            )?;
            let mut out = Vec::new();
            for row in rows {
                if let (Some(name), Some(depth)) = (row.get::<String>(1)?, row.get::<i32>(2)?) {
                    out.push((name, depth));
                }
            }
            Ok::<_, spi::Error>(out)
        })
    })
    .map_err(|e| format!("failed to resolve dependency stages for '{view_name}': {e}"))?;

    if raw.is_empty() {
        return Err(format!("streaming table '{view_name}' not found"));
    }

    let mut stages: Vec<Vec<String>> = Vec::new();
    let mut cur_depth: Option<i32> = None;
    for (name, depth) in raw {
        if cur_depth != Some(depth) {
            stages.push(Vec::new());
            cur_depth = Some(depth);
        }
        stages.last_mut().unwrap().push(name);
    }
    Ok(stages)
}

fn query_sync_state(view_name: &str) -> Result<Option<ViewSyncState>, String> {
    let raw = crate::kernel::spi_tx::with_latest_snapshot(|| {
        Spi::connect(|client| {
            let mut rows = client.select(
                "SELECT status,
                        applied_lsn::text,
                        CASE WHEN pg_catalog.pg_has_role(session_user, 'pg_read_all_stats', 'MEMBER')
                             THEN last_error
                             ELSE NULL
                        END
                 FROM dogpaddle.views
                 WHERE view_name = $1",
                Some(1),
                &[DatumWithOid::from(view_name)],
            )?;
            let Some(row) = rows.next() else {
                return Ok(None);
            };
            Ok::<_, spi::Error>(Some((
                row.get::<String>(1)?.unwrap_or_default(),
                row.get::<String>(2)?,
                row.get::<String>(3)?,
            )))
        })
    })
    .map_err(|e| format!("failed to query status for streaming table '{view_name}': {e}"))?;

    let Some((status, applied_str, last_error)) = raw else {
        return Ok(None);
    };
    let applied_lsn = applied_str.as_deref().map(Lsn::parse).transpose()?;
    Ok(Some(ViewSyncState {
        status,
        applied_lsn,
        last_error,
    }))
}

fn evaluate_sync_state(
    view_name: &str,
    state: Option<ViewSyncState>,
    target: BarrierTarget,
) -> Result<bool, String> {
    let target_lsn = target.0;
    let Some(ViewSyncState {
        status,
        applied_lsn,
        last_error,
    }) = state
    else {
        return Err(format!("streaming table '{view_name}' not found"));
    };
    if matches!(
        status.as_str(),
        "error" | "invalid" | "dropping" | "paused"
    ) {
        let detail = last_error.unwrap_or_default();
        if detail.is_empty() {
            return Err(format!(
                "streaming table '{view_name}' is in status '{status}'"
            ));
        }
        return Err(format!(
            "streaming table '{view_name}' is in status '{status}': {detail}"
        ));
    }
    if status != "active" {
        return Ok(false);
    }
    let Some(app) = applied_lsn else {
        return Ok(false);
    };
    if app >= target_lsn {
        return Ok(true);
    }
    // Acquire `safe_lsn` before `flushed_lsn` so a non-tx WAL tail past `target_lsn`
    // is never mistaken for caught-up before the preceding journal batch is flushed.
    let safe_lsn = Lsn(crate::kernel::shmem::decoder_safe_lsn());
    let flushed_lsn = Lsn(crate::kernel::shmem::journal_flushed_lsn());
    Ok(safe_lsn >= target_lsn && app >= flushed_lsn)
}

fn stage_synced(stage: &[String], target: BarrierTarget) -> Result<bool, String> {
    let mut all_ready = true;
    for name in stage {
        if !evaluate_sync_state(name, query_sync_state(name)?, target)? {
            all_ready = false;
        }
    }
    Ok(all_ready)
}

/// Barrier target: the WAL *insert* position, which is at or past the commit
/// record of every transaction committed before the call — including
/// `synchronous_commit = off` commits whose record is not yet written or
/// flushed (`pg_current_wal_lsn()` is only the write position and can lag
/// behind them). Only [`BarrierTarget::capture`] constructs it.
#[derive(Clone, Copy)]
struct BarrierTarget(Lsn);

impl BarrierTarget {
    fn capture() -> Result<Self, String> {
        let target_str = Spi::get_one::<String>("SELECT pg_current_wal_insert_lsn()::text")
            .map_err(|e| format!("failed to read pg_current_wal_insert_lsn(): {e}"))?
            .ok_or_else(|| "pg_current_wal_insert_lsn() returned NULL".to_string())?;
        Lsn::parse(&target_str).map(Self)
    }
}

/// Block until `table_name` and all upstream streaming tables have applied every
/// WAL commit produced across the DAG (stage by stage, roots first), or until `timeout_ms`.
///
/// Returns `Ok(true)` once converged, `Ok(false)` on timeout, or `Err` if the view
/// or any upstream streaming table is missing or in `error` / `invalid` / `dropping` / `paused`.
pub fn wait_for_sync_view(table_name_raw: &str, timeout_ms: i32) -> Result<bool, String> {
    let view_name = normalize_view_lookup(table_name_raw)?;
    let clamped_ms = timeout_ms.max(0) as u64;
    let deadline = Instant::now() + Duration::from_millis(clamped_ms);

    let stages = query_sync_stages(&view_name)?;
    for stage in stages {
        let target = BarrierTarget::capture()?;
        if stage_synced(&stage, target)? {
            continue;
        }
        if clamped_ms == 0 {
            return Ok(false);
        }
        // Emit a flushed non-transactional wakeup record past `target` so walsender
        // (which streams only flushed WAL) advances keepalive `wal_end` beyond it even
        // when only asynchronous commits or non-tx WAL records intervened.
        Spi::run("SELECT pg_logical_emit_message(false, 'dogpaddle_barrier', '', true)")
            .map_err(|e| format!("failed to emit sync wakeup message: {e}"))?;

        let mut synced = false;
        while Instant::now() < deadline {
            pgrx::check_for_interrupts();
            std::thread::sleep(Duration::from_millis(5));
            if stage_synced(&stage, target)? {
                synced = true;
                break;
            }
        }
        if !synced {
            return Ok(false);
        }
    }
    Ok(true)
}
