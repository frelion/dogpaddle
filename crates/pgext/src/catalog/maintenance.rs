//! Upgrade recompilation and cluster-wide orphan replication slot cleanup.

use dogpaddle_core::plan::LogicalPlan;
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

use crate::frontend::compile_sql_to_plan;

/// Recompile `query_sql` and persist the resulting `LogicalPlan` JSON for `view_id`.
/// When `reset_state` is `true`, clears LSN/checkpoint fields so the view cleanly resyncs.
pub(super) fn recompile_and_persist_plan(
    view_id: i64,
    query_sql: &str,
    reset_state: bool,
) -> Result<LogicalPlan, String> {
    let recompiled = compile_sql_to_plan(query_sql).map_err(|e| {
        format!(
            "legacy NUMERIC literal plan for view {view_id} lacks original dscale and recompilation failed: {e}"
        )
    })?;
    let new_json = serde_json::to_string(&recompiled)
        .map_err(|e| format!("failed to serialize recompiled plan for view {view_id}: {e}"))?;
    let sql = if reset_state {
        "UPDATE dogpaddle.views
         SET definition_json = $1::jsonb,
             applied_lsn = NULL,
             checkpoint_lsn = NULL,
             checkpoint_uuid = NULL,
             status = CASE WHEN status = 'paused' THEN 'paused' ELSE 'resyncing' END,
             last_error = NULL,
             updated_at = now()
         WHERE view_id = $2"
    } else {
        "UPDATE dogpaddle.views SET definition_json = $1::jsonb, updated_at = now() WHERE view_id = $2"
    };
    Spi::connect_mut(|client| {
        client.update(
            sql,
            None,
            &[
                DatumWithOid::from(new_json.as_str()),
                DatumWithOid::from(view_id),
            ],
        )?;
        Ok::<_, spi::Error>(())
    })
    .map_err(|e| format!("failed to persist recompiled plan for view {view_id}: {e}"))?;
    Ok(recompiled)
}

/// Recompile any persisted `v0.1.1` plans whose `NUMERIC` literals lack original `dscale`.
/// Views that can be recompiled are updated and reset to `resyncing` (or kept `paused`).
/// Views that fail recompilation are marked `error` (fail-closed).
pub fn recompile_legacy_numeric_plans() -> Result<i64, String> {
    let candidates: Vec<(i64, String)> = Spi::connect(|client| {
        let rows = client.select(
            "SELECT view_id, query_sql, definition_json::text
             FROM dogpaddle.views
             WHERE status NOT IN ('dropping', 'invalid')",
            None,
            &[],
        )?;
        let mut out = Vec::new();
        for row in rows {
            if let (Some(id), Some(sql), Some(def)) = (
                row.get::<i64>(1)?,
                row.get::<String>(2)?,
                row.get::<String>(3)?,
            ) && dogpaddle_core::plan::json_has_legacy_numeric_literal(&def)
            {
                out.push((id, sql));
            }
        }
        Ok::<_, spi::Error>(out)
    })
    .map_err(|e| format!("failed to scan legacy NUMERIC plans: {e}"))?;

    let mut recompiled_cnt = 0i64;
    for (view_id, query_sql) in candidates {
        match recompile_and_persist_plan(view_id, &query_sql, true) {
            Ok(_) => recompiled_cnt += 1,
            Err(msg) => {
                if let Err(e2) = Spi::connect_mut(|client| {
                    client.update(
                        "UPDATE dogpaddle.views
                         SET status = 'error', last_error = $1, updated_at = now()
                         WHERE view_id = $2",
                        None,
                        &[DatumWithOid::from(msg.as_str()), DatumWithOid::from(view_id)],
                    )?;
                    Ok::<_, spi::Error>(())
                }) {
                    pgrx::warning!(
                        "dogpaddle: failed to mark view {view_id} as error after recompilation failure: {e2}"
                    );
                }
            }
        }
    }
    if recompiled_cnt > 0 {
        crate::kernel::shmem::bump_catalog_epoch();
    }
    Ok(recompiled_cnt)
}

/// Drop provably orphaned persistent `pgoutput` DogPaddle replication slots
/// (`dogpaddle.cluster_slots WHERE is_orphan`), enforcing managed-database context
/// and atomic re-verification at drop time.
pub fn drop_orphan_slots() -> Result<Vec<String>, String> {
    let candidates: Vec<String> = Spi::connect(|client| {
        let managed = crate::kernel::config::configured_database();
        let cur_db = client
            .select("SELECT current_database()::text", Some(1), &[])?
            .next()
            .and_then(|r| r.get::<String>(1).ok().flatten())
            .unwrap_or_default();
        if cur_db != managed {
            return Ok(Err(format!(
                "drop_orphan_slots() must be executed in configured dogpaddle.database '{managed}' (connected to '{cur_db}')"
            )));
        }
        let rows = client.select(
            "SELECT slot_name
             FROM dogpaddle.cluster_slots
             WHERE is_orphan
             ORDER BY slot_name",
            None,
            &[],
        )?;
        let mut out = Vec::new();
        for row in rows {
            if let Some(name) = row.get::<String>(1)? {
                out.push(name);
            }
        }
        Ok::<_, spi::Error>(Ok(out))
    })
    .map_err(|e| format!("failed to list orphan replication slots: {e}"))??;

    let mut dropped = Vec::with_capacity(candidates.len());
    for name in candidates {
        let did_drop = Spi::connect_mut(|client| {
            let mut rows = client.select(
                "SELECT cs.slot_name, pg_catalog.pg_drop_replication_slot(cs.slot_name)
                 FROM dogpaddle.cluster_slots cs
                 WHERE cs.slot_name = $1 AND cs.is_orphan",
                Some(1),
                &[DatumWithOid::from(name.as_str())],
            )?;
            Ok::<_, spi::Error>(rows.next().is_some())
        })
        .map_err(|e| format!("failed to drop orphan replication slot '{name}': {e}"))?;
        if did_drop {
            dropped.push(name);
        }
    }
    Ok(dropped)
}
