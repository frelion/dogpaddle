//! User-facing streaming table DDL operations and `wait_for_sync` barrier.

use dogpaddle_core::ports::ViewStatus;
use dogpaddle_core::protocol::Lsn;
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

use crate::frontend::compile_sql_to_plan;
use crate::kernel::{quote_ident, quote_qualified};

use super::schema::{normalize_view_lookup, parse_qualified_name};

/// Create a DBSP-backed streaming table from a supported SQL `SELECT` query.
///
/// Never creates a logical replication slot inside the caller's XID-bearing
/// transaction (avoiding PG SnapBuild self-deadlock).
pub fn create_streaming_table(target_name_raw: &str, query_sql: &str) -> Result<i64, String> {
    let (tgt_schema, tgt_table) = parse_qualified_name(target_name_raw)?;
    let view_name = if tgt_schema == "public" {
        tgt_table.clone()
    } else {
        format!("{tgt_schema}__{tgt_table}")
    };

    let plan = compile_sql_to_plan(query_sql)?;
    let def_json = serde_json::to_string(&plan)
        .map_err(|e| format!("failed to serialize LogicalPlan: {e}"))?;

    let target_q = quote_qualified(&tgt_schema, &tgt_table);
    let col_defs: Vec<String> = plan
        .output_columns
        .iter()
        .map(|c| format!("{} {}", quote_ident(&c.name), c.pg_type.sql_name()))
        .collect();
    let create_table_sql = format!("CREATE TABLE {target_q} ({})", col_defs.join(", "));
    let create_idx_sql = if let Some(key_cols) = plan.unique_key_columns() {
        let key_idents: Vec<String> = key_cols
            .iter()
            .map(|&i| quote_ident(&plan.output_columns[i].name))
            .collect();
        format!(
            "CREATE UNIQUE INDEX ON {target_q} ({}) NULLS NOT DISTINCT",
            key_idents.join(", ")
        )
    } else {
        let first_col_q = quote_ident(&plan.output_columns[0].name);
        format!("CREATE INDEX ON {target_q} ({first_col_q})")
    };

    let view_id: i64 = Spi::connect_mut(|client| {
        client.update(&create_table_sql, None, &[])?;
        client.update(&create_idx_sql, None, &[])?;
        client.update(
            &format!(
                "CREATE TRIGGER dogpaddle_guard_dml
                 BEFORE INSERT OR UPDATE OR DELETE ON {target_q}
                 FOR EACH STATEMENT EXECUTE FUNCTION dogpaddle._block_direct_dml()"
            ),
            None,
            &[],
        )?;
        client.update(
            &format!(
                "CREATE TRIGGER dogpaddle_guard_truncate
                 BEFORE TRUNCATE ON {target_q}
                 FOR EACH STATEMENT EXECUTE FUNCTION dogpaddle._block_direct_truncate()"
            ),
            None,
            &[],
        )?;

        let write_mode = if plan.unique_key_columns().is_some() {
            "keyed_upsert"
        } else {
            "bag_unnest"
        };
        let mut rows = client.update(
            "INSERT INTO dogpaddle.views (
                view_name, target_schema, target_table,
                query_sql, definition_json, status, write_mode
             )
             VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7)
             RETURNING view_id",
            Some(1),
            &[
                DatumWithOid::from(view_name.as_str()),
                DatumWithOid::from(tgt_schema.as_str()),
                DatumWithOid::from(tgt_table.as_str()),
                DatumWithOid::from(query_sql),
                DatumWithOid::from(def_json.as_str()),
                DatumWithOid::from(ViewStatus::Initializing.as_str()),
                DatumWithOid::from(write_mode),
            ],
        )?;
        let id = rows
            .next()
            .and_then(|r| r.get::<i64>(1).ok().flatten())
            .expect("INSERT ... RETURNING view_id must return a row");

        for src in &plan.sources {
            client.update(
                "INSERT INTO dogpaddle.view_sources (view_id, source_schema, source_table)
                 VALUES ($1, $2, $3)
                 ON CONFLICT DO NOTHING",
                None,
                &[
                    DatumWithOid::from(id),
                    DatumWithOid::from(src.schema.as_str()),
                    DatumWithOid::from(src.table.as_str()),
                ],
            )?;
        }
        Ok::<_, spi::Error>(id)
    })
    .map_err(|e| format!("failed to create streaming table '{view_name}': {e}"))?;

    Ok(view_id)
}

pub fn request_drop_view(view_name_raw: &str) -> Result<bool, String> {
    let view_name = normalize_view_lookup(view_name_raw)?;
    Spi::connect_mut(|client| {
        let rows = client.update(
            "UPDATE dogpaddle.views
             SET status = $1, updated_at = now()
             WHERE view_name = $2",
            None,
            &[
                DatumWithOid::from(ViewStatus::Dropping.as_str()),
                DatumWithOid::from(view_name.as_str()),
            ],
        )?;
        Ok::<_, spi::Error>(!rows.is_empty())
    })
    .map_err(|e| format!("failed to request drop for streaming table '{view_name}': {e}"))
}

pub fn request_refresh_view(view_name_raw: &str) -> Result<bool, String> {
    let view_name = normalize_view_lookup(view_name_raw)?;
    Spi::connect_mut(|client| {
        let rows = client.update(
            "UPDATE dogpaddle.views
             SET status = $1,
                 checkpoint_lsn = NULL,
                 checkpoint_uuid = NULL,
                 last_error = NULL,
                 updated_at = now()
             WHERE view_name = $2 AND status NOT IN ('dropping', 'invalid')",
            None,
            &[
                DatumWithOid::from(ViewStatus::RefreshRequested.as_str()),
                DatumWithOid::from(view_name.as_str()),
            ],
        )?;
        Ok::<_, spi::Error>(!rows.is_empty())
    })
    .map_err(|e| format!("failed to request refresh for streaming table '{view_name}': {e}"))
}

pub fn request_pause_view(view_name_raw: &str) -> Result<bool, String> {
    let view_name = normalize_view_lookup(view_name_raw)?;
    Spi::connect_mut(|client| {
        let rows = client.update(
            "UPDATE dogpaddle.views
             SET status = $1, updated_at = now()
             WHERE view_name = $2
               AND status IN ('active', 'initializing', 'resyncing', 'refresh_requested')",
            None,
            &[
                DatumWithOid::from(ViewStatus::Paused.as_str()),
                DatumWithOid::from(view_name.as_str()),
            ],
        )?;
        Ok::<_, spi::Error>(!rows.is_empty())
    })
    .map_err(|e| format!("failed to pause streaming table '{view_name}': {e}"))
}

pub fn request_resume_view(view_name_raw: &str) -> Result<bool, String> {
    let view_name = normalize_view_lookup(view_name_raw)?;
    Spi::connect_mut(|client| {
        let rows = client.update(
            "UPDATE dogpaddle.views
             SET status = CASE
                     WHEN checkpoint_lsn IS NOT NULL
                      AND checkpoint_uuid IS NOT NULL
                      AND applied_lsn IS NOT NULL
                      AND EXISTS (
                          SELECT 1 FROM pg_catalog.pg_replication_slots
                          WHERE slot_name = 'dogpaddle_slot_shared' AND slot_type = 'logical'
                      )
                     THEN 'active'
                     ELSE 'resyncing'
                 END,
                 checkpoint_lsn = CASE
                     WHEN checkpoint_lsn IS NOT NULL
                      AND checkpoint_uuid IS NOT NULL
                      AND applied_lsn IS NOT NULL
                      AND EXISTS (
                          SELECT 1 FROM pg_catalog.pg_replication_slots
                          WHERE slot_name = 'dogpaddle_slot_shared' AND slot_type = 'logical'
                      )
                     THEN checkpoint_lsn
                     ELSE NULL
                 END,
                 checkpoint_uuid = CASE
                     WHEN checkpoint_lsn IS NOT NULL
                      AND checkpoint_uuid IS NOT NULL
                      AND applied_lsn IS NOT NULL
                      AND EXISTS (
                          SELECT 1 FROM pg_catalog.pg_replication_slots
                          WHERE slot_name = 'dogpaddle_slot_shared' AND slot_type = 'logical'
                      )
                     THEN checkpoint_uuid
                     ELSE NULL
                 END,
                 last_error = NULL,
                 updated_at = now()
             WHERE view_name = $1 AND status = 'paused'",
            None,
            &[DatumWithOid::from(view_name.as_str())],
        )?;
        Ok::<_, spi::Error>(!rows.is_empty())
    })
    .map_err(|e| format!("failed to resume streaming table '{view_name}': {e}"))
}

struct ViewSyncState {
    status: String,
    applied_lsn: Option<Lsn>,
    last_error: Option<String>,
}

fn query_sync_state(view_name: &str) -> Result<Option<ViewSyncState>, String> {
    let raw = crate::kernel::spi_tx::with_latest_snapshot(|| {
        Spi::connect(|client| {
            let mut rows = client.select(
                "SELECT status, applied_lsn::text, last_error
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
    target_lsn: Lsn,
) -> Result<bool, String> {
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

fn poll_sync_until(
    view_name: &str,
    target_lsn: Lsn,
    deadline: std::time::Instant,
) -> Result<bool, String> {
    while std::time::Instant::now() < deadline {
        pgrx::check_for_interrupts();
        std::thread::sleep(std::time::Duration::from_millis(5));
        if evaluate_sync_state(view_name, query_sync_state(view_name)?, target_lsn)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Block until `table_name` has applied all WAL committed at call time, or until `timeout_ms`.
///
/// Returns `Ok(true)` once caught up, `Ok(false)` on timeout, or `Err` if the view
/// is missing or enters `error` / `invalid` / `dropping`.
pub fn wait_for_sync_view(table_name_raw: &str, timeout_ms: i32) -> Result<bool, String> {
    let view_name = normalize_view_lookup(table_name_raw)?;
    let clamped_ms = timeout_ms.max(0) as u64;
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(clamped_ms);

    let target_str = Spi::get_one::<String>("SELECT pg_current_wal_lsn()::text")
        .map_err(|e| format!("failed to read pg_current_wal_lsn(): {e}"))?
        .ok_or_else(|| "pg_current_wal_lsn() returned NULL".to_string())?;
    let target_lsn = Lsn::parse(&target_str)?;

    if evaluate_sync_state(&view_name, query_sync_state(&view_name)?, target_lsn)? {
        return Ok(true);
    }
    if clamped_ms == 0 {
        return Ok(false);
    }

    // Emit a lightweight non-transactional wakeup nudge so walsender advances
    // keepalive `wal_end >= target_lsn` even when only non-tx WAL records intervened.
    Spi::run("SELECT pg_logical_emit_message(false, 'dogpaddle_barrier', '')")
        .map_err(|e| format!("failed to emit sync wakeup message: {e}"))?;

    poll_sync_until(&view_name, target_lsn, deadline)
}

fn is_single_source_compatible(
    src: &dogpaddle_core::plan::SourceTableSpec,
    meta: &crate::frontend::RelationMeta,
    raw_cols: &[(i16, String, u32)],
) -> bool {
    use dogpaddle_core::types::PgType;

    if meta.relkind != "r"
        || meta.relpersistence != "p"
        || meta.schema != src.schema
        || meta.table != src.table
    {
        return false;
    }
    for expected in &src.columns {
        let Some((_, _, typoid)) = raw_cols.iter().find(|(_, name, _)| name == &expected.name)
        else {
            return false;
        };
        if PgType::from_pg_oid(*typoid) != Some(expected.pg_type) {
            return false;
        }
    }
    let Some(pk_idxs) = &src.pk_col_indices else {
        return meta.relreplident == "f";
    };
    if meta.relreplident == "f" {
        return true;
    }
    if meta.relreplident != "d" || meta.pk_attnums.len() != pk_idxs.len() {
        return false;
    }
    meta.pk_attnums.iter().zip(pk_idxs.iter()).all(|(&att, &idx)| {
        raw_cols
            .iter()
            .find(|(a, _, _)| *a == att)
            .is_some_and(|(_, name, _)| name == &src.columns[idx].name)
    })
}

fn check_source_ddl_compatible(def_json_str: &str, relid: u32) -> Result<bool, String> {
    use dogpaddle_core::plan::LogicalPlan;

    let plan: LogicalPlan = serde_json::from_str(def_json_str).map_err(|e| e.to_string())?;
    let meta = crate::frontend::load_relation_meta(relid)?;
    let raw_cols = crate::frontend::load_raw_table_columns(relid)?;
    let matching: Vec<_> = plan
        .sources
        .iter()
        .filter(|s| s.schema == meta.schema && s.table == meta.table)
        .collect();
    if matching.is_empty() {
        return Ok(false);
    }
    Ok(matching
        .into_iter()
        .all(|src| is_single_source_compatible(src, &meta, &raw_cols)))
}

/// Fail-closed check whether an `ALTER TABLE` on `relid` keeps `def_json_str` compatible.
pub fn is_source_ddl_compatible(def_json_str: &str, relid: u32) -> bool {
    check_source_ddl_compatible(def_json_str, relid).unwrap_or(false)
}

