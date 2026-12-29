//! Catalog DDL operations and [`PgCatalogRepo`] implementing `ViewCatalog` and
//! `SupervisorCatalog` ports from `dogpaddle-core`.

use dogpaddle_core::Uuid;
use dogpaddle_core::plan::LogicalPlan;
use dogpaddle_core::ports::{
    SupervisorCatalog, ViewCatalog, ViewRecord, ViewScheduleEntry, ViewStatus,
};
use dogpaddle_core::protocol::Lsn;
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

use crate::frontend::compile_sql_to_plan;
use crate::kernel::spi_tx::run_bgw_tx_fallible;

use super::schema::{normalize_view_lookup, parse_qualified_name};
use crate::kernel::{quote_ident, quote_qualified};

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
                "INSERT INTO dogpaddle.view_sources (view_id, source_relid)
                 VALUES ($1, $2::oid)
                 ON CONFLICT DO NOTHING",
                None,
                &[
                    DatumWithOid::from(id),
                    DatumWithOid::from(pg_sys::Oid::from(src.relid)),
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
    if matches!(status.as_str(), "error" | "invalid" | "dropping") {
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

pub fn catalog_exists() -> Result<bool, spi::Error> {
    Ok(Spi::get_one::<bool>("SELECT to_regclass('dogpaddle.views') IS NOT NULL")?.unwrap_or(false))
}

pub fn load_view_record(view_id: i64) -> Result<Option<ViewRecord>, String> {
    let raw = Spi::connect(|client| {
        let mut rows = client.select(
            "SELECT view_id, view_name, target_schema, target_table,
                    definition_json::text, status,
                    applied_lsn::text, checkpoint_lsn::text, checkpoint_uuid
             FROM dogpaddle.views
             WHERE view_id = $1",
            Some(1),
            &[DatumWithOid::from(view_id)],
        )?;
        let Some(row) = rows.next() else {
            return Ok(None);
        };
        Ok::<_, spi::Error>(Some((
            row.get::<i64>(1)?.unwrap(),
            row.get::<String>(2)?.unwrap(),
            row.get::<String>(3)?.unwrap(),
            row.get::<String>(4)?.unwrap(),
            row.get::<String>(5)?.unwrap(),
            row.get::<String>(6)?.unwrap(),
            row.get::<String>(7)?,
            row.get::<String>(8)?,
            row.get::<String>(9)?,
        )))
    })
    .map_err(|e| format!("failed to load view {view_id}: {e}"))?;

    let Some((
        view_id,
        view_name,
        target_schema,
        target_table,
        def_str,
        status_str,
        applied_lsn_str,
        cp_lsn_str,
        cp_uuid_str,
    )) = raw
    else {
        return Ok(None);
    };

    let plan: LogicalPlan = serde_json::from_str(&def_str)
        .map_err(|e| format!("invalid LogicalPlan JSON for view {view_id}: {e}"))?;
    let status = ViewStatus::parse(&status_str)?;
    let applied_lsn = applied_lsn_str.as_deref().map(Lsn::parse).transpose()?;
    let checkpoint_lsn = cp_lsn_str.as_deref().map(Lsn::parse).transpose()?;
    let checkpoint_uuid = cp_uuid_str
        .as_deref()
        .map(|u| Uuid::parse_str(u).map_err(|e| format!("invalid checkpoint UUID '{u}': {e}")))
        .transpose()?;

    Ok(Some(ViewRecord {
        view_id,
        view_name,
        target_schema,
        target_table,
        plan,
        status,
        applied_lsn,
        checkpoint_lsn,
        checkpoint_uuid,
    }))
}

/// PostgreSQL SPI repository implementing `ViewCatalog` and `SupervisorCatalog`.
#[derive(Debug, Default, Clone, Copy)]
pub struct PgCatalogRepo;

impl PgCatalogRepo {
    fn clear_cp_in_tx(view_id: i64) -> Result<(), String> {
        let res = run_bgw_tx_fallible(|| {
            Spi::connect_mut(|client| {
                client.update(
                    "UPDATE dogpaddle.views
                     SET status = $1,
                         checkpoint_lsn = NULL,
                         checkpoint_uuid = NULL,
                         resync_count = resync_count + CASE WHEN applied_lsn IS NOT NULL AND status <> 'resyncing' THEN 1 ELSE 0 END,
                         last_error = NULL,
                         updated_at = now()
                     WHERE view_id = $2",
                    None,
                    &[
                        DatumWithOid::from(ViewStatus::Resyncing.as_str()),
                        DatumWithOid::from(view_id),
                    ],
                )?;
                Ok::<_, spi::Error>(())
            })
            .map_err(|e| e.to_string())
        });
        if res.is_ok() {
            crate::kernel::shmem::bump_catalog_epoch();
        }
        res
    }

    fn query_confirmed_flush_in_tx(slot_name: &str) -> Result<Option<Lsn>, String> {
        let raw = run_bgw_tx_fallible(|| {
            Spi::connect(|client| {
                let mut rows = client.select(
                    "SELECT confirmed_flush_lsn::text
                     FROM pg_replication_slots
                     WHERE slot_name = $1 AND slot_type = 'logical'",
                    Some(1),
                    &[DatumWithOid::from(slot_name)],
                )?;
                let Some(row) = rows.next() else {
                    return Ok(None);
                };
                row.get::<String>(1)
            })
            .map_err(|e| e.to_string())
        })?;
        raw.as_deref().map(Lsn::parse).transpose()
    }
}

impl ViewCatalog for PgCatalogRepo {
    fn list_active_views_for_shard(
        &self,
        shard_id: usize,
        pool_size: usize,
    ) -> Result<Vec<ViewRecord>, String> {
        let pool_i64 = pool_size.max(1) as i64;
        let shard_i64 = shard_id as i64;
        let raw_rows = run_bgw_tx_fallible(|| {
            if !catalog_exists().map_err(|e| e.to_string())? {
                return Ok(Vec::new());
            }
            Spi::connect(|client| {
                let rows = client.select(
                    "SELECT view_id, view_name, target_schema, target_table,
                            definition_json::text, status,
                            applied_lsn::text, checkpoint_lsn::text, checkpoint_uuid
                     FROM dogpaddle.views
                     WHERE status = 'active' AND mod(view_id, $1) = $2
                     ORDER BY view_id",
                    None,
                    &[DatumWithOid::from(pool_i64), DatumWithOid::from(shard_i64)],
                )?;
                let mut out = Vec::new();
                for row in rows {
                    out.push((
                        row.get::<i64>(1)?.unwrap(),
                        row.get::<String>(2)?.unwrap(),
                        row.get::<String>(3)?.unwrap(),
                        row.get::<String>(4)?.unwrap(),
                        row.get::<String>(5)?.unwrap(),
                        row.get::<String>(6)?.unwrap(),
                        row.get::<String>(7)?,
                        row.get::<String>(8)?,
                        row.get::<String>(9)?,
                    ));
                }
                Ok::<_, spi::Error>(out)
            })
            .map_err(|e| e.to_string())
        })?;

        let mut views = Vec::with_capacity(raw_rows.len());
        for (
            view_id,
            view_name,
            target_schema,
            target_table,
            def_str,
            status_str,
            applied_lsn_str,
            cp_lsn_str,
            cp_uuid_str,
        ) in raw_rows
        {
            let plan: LogicalPlan = serde_json::from_str(&def_str)
                .map_err(|e| format!("invalid LogicalPlan JSON for view {view_id}: {e}"))?;
            let status = ViewStatus::parse(&status_str)?;
            let applied_lsn = applied_lsn_str.as_deref().map(Lsn::parse).transpose()?;
            let checkpoint_lsn = cp_lsn_str.as_deref().map(Lsn::parse).transpose()?;
            let checkpoint_uuid = cp_uuid_str
                .as_deref()
                .map(|u| {
                    Uuid::parse_str(u).map_err(|e| format!("invalid checkpoint UUID '{u}': {e}"))
                })
                .transpose()?;
            views.push(ViewRecord {
                view_id,
                view_name,
                target_schema,
                target_table,
                plan,
                status,
                applied_lsn,
                checkpoint_lsn,
                checkpoint_uuid,
            });
        }
        Ok(views)
    }

    fn clear_checkpoint_for_resync(&self, view_id: i64) -> Result<(), String> {
        Self::clear_cp_in_tx(view_id)
    }

    fn update_checkpoint(
        &self,
        view_id: i64,
        checkpoint_lsn: Lsn,
        checkpoint_uuid: Uuid,
    ) -> Result<(), String> {
        let lsn_str = checkpoint_lsn.to_string();
        let uuid_str = checkpoint_uuid.to_string();
        run_bgw_tx_fallible(|| {
            Spi::connect_mut(|client| {
                client.update(
                    "UPDATE dogpaddle.views
                     SET checkpoint_lsn = $1::pg_lsn,
                         checkpoint_uuid = $2,
                         last_checkpoint_at = now(),
                         updated_at = now()
                     WHERE view_id = $3",
                    None,
                    &[
                        DatumWithOid::from(lsn_str.as_str()),
                        DatumWithOid::from(uuid_str.as_str()),
                        DatumWithOid::from(view_id),
                    ],
                )?;
                Ok::<_, spi::Error>(())
            })
            .map_err(|e| e.to_string())
        })
    }

    fn set_view_status(
        &self,
        view_id: i64,
        status: ViewStatus,
        last_error: Option<&str>,
    ) -> Result<(), String> {
        <Self as SupervisorCatalog>::set_view_status(self, view_id, status, last_error)
    }
}

impl SupervisorCatalog for PgCatalogRepo {
    fn list_schedule_entries(&self) -> Result<Vec<ViewScheduleEntry>, String> {
        run_bgw_tx_fallible(|| {
            if !catalog_exists().map_err(|e| e.to_string())? {
                return Ok(Vec::new());
            }
            let raw = Spi::connect(|client| {
                let rows = client.select(
                    "SELECT view_id, view_name, status, target_schema, target_table,
                            checkpoint_lsn::text, definition_json::text
                     FROM dogpaddle.views
                     ORDER BY view_id",
                    None,
                    &[],
                )?;
                let mut out = Vec::new();
                for row in rows {
                    out.push((
                        row.get::<i64>(1)?.unwrap(),
                        row.get::<String>(2)?.unwrap(),
                        row.get::<String>(3)?.unwrap(),
                        row.get::<String>(4)?.unwrap(),
                        row.get::<String>(5)?.unwrap(),
                        row.get::<String>(6)?,
                        row.get::<String>(7)?.unwrap(),
                    ));
                }
                Ok::<_, spi::Error>(out)
            })
            .map_err(|e| e.to_string())?;

            let mut entries = Vec::with_capacity(raw.len());
            for (view_id, view_name, status_s, target_schema, target_table, cp_lsn_s, def_s) in raw
            {
                let checkpoint_lsn = cp_lsn_s.as_deref().map(Lsn::parse).transpose()?;
                let source_tables = serde_json::from_str::<LogicalPlan>(&def_s)
                    .map(|p| {
                        p.sources
                            .into_iter()
                            .map(|s| (s.schema, s.table))
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();
                entries.push(ViewScheduleEntry {
                    view_id,
                    view_name,
                    status: ViewStatus::parse(&status_s)?,
                    target_schema,
                    target_table,
                    checkpoint_lsn,
                    source_tables,
                });
            }
            Ok(entries)
        })
    }

    fn clear_checkpoint_for_resync(&self, view_id: i64) -> Result<(), String> {
        Self::clear_cp_in_tx(view_id)
    }

    fn set_view_status(
        &self,
        view_id: i64,
        status: ViewStatus,
        last_error: Option<&str>,
    ) -> Result<(), String> {
        let res = run_bgw_tx_fallible(|| {
            Spi::connect_mut(|client| {
                client.update(
                    "UPDATE dogpaddle.views
                     SET status = $1, last_error = $2, updated_at = now()
                     WHERE view_id = $3",
                    None,
                    &[
                        DatumWithOid::from(status.as_str()),
                        DatumWithOid::from(last_error),
                        DatumWithOid::from(view_id),
                    ],
                )?;
                Ok::<_, spi::Error>(())
            })
            .map_err(|e| e.to_string())
        });
        if res.is_ok() {
            crate::kernel::shmem::bump_catalog_epoch();
        }
        res
    }

    fn query_slot_confirmed_flush(&self, slot_name: &str) -> Result<Option<Lsn>, String> {
        Self::query_confirmed_flush_in_tx(slot_name)
    }

    fn query_slot_lag_bytes(&self, slot_name: &str) -> Result<Option<i64>, String> {
        run_bgw_tx_fallible(|| {
            Spi::connect(|client| {
                let mut rows = client.select(
                    "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), COALESCE(restart_lsn, confirmed_flush_lsn))::bigint
                     FROM pg_replication_slots
                     WHERE slot_name = $1 AND slot_type = 'logical'",
                    Some(1),
                    &[DatumWithOid::from(slot_name)],
                )?;
                let Some(row) = rows.next() else {
                    return Ok(None);
                };
                row.get::<i64>(1)
            })
            .map_err(|e| e.to_string())
        })
    }

    fn finalize_drop_view_sql(&self, entry: &ViewScheduleEntry) -> Result<(), String> {
        let target_q = quote_qualified(&entry.target_schema, &entry.target_table);
        let res = run_bgw_tx_fallible(|| {
            Spi::connect_mut(|client| {
                client.update(&format!("DROP TABLE IF EXISTS {target_q}"), None, &[])?;
                client.update(
                    "DELETE FROM dogpaddle.views WHERE view_id = $1",
                    None,
                    &[DatumWithOid::from(entry.view_id)],
                )?;
                Ok::<_, spi::Error>(())
            })
            .map_err(|e| e.to_string())
        });
        if res.is_ok() {
            crate::kernel::shmem::bump_catalog_epoch();
        }
        res
    }
}
