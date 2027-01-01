//! [`PgCatalogRepo`] implementing `ViewCatalog` and `SupervisorCatalog` ports.

use dogpaddle_core::Uuid;
use dogpaddle_core::plan::LogicalPlan;
use dogpaddle_core::ports::{
    SupervisorCatalog, ViewCatalog, ViewRecord, ViewScheduleEntry, ViewStatus,
};
use dogpaddle_core::protocol::Lsn;
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

use crate::kernel::quote_qualified;
use crate::kernel::spi_tx::run_bgw_tx_fallible;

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

    let plan = LogicalPlan::from_json(&def_str)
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
                     WHERE view_id = $2 AND status NOT IN ('dropping', 'invalid', 'paused')",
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
                     WHERE slot_name = $1 AND slot_type = 'logical'
                       AND database = current_database()",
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
            let plan = match LogicalPlan::from_json(&def_str) {
                Ok(p) => p,
                Err(e) => {
                    let msg = format!("invalid LogicalPlan JSON for view {view_id}: {e}");
                    let _ = <Self as SupervisorCatalog>::set_view_status( // best-effort isolation
                        self,
                        view_id,
                        ViewStatus::Error,
                        Some(&msg),
                    );
                    continue;
                }
            };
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
                     WHERE view_id = $3 AND status = 'active'",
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
                let source_tables = LogicalPlan::from_json(&def_s)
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

    fn invalidate_paused_checkpoint(&self, view_id: i64) -> Result<(), String> {
        let res = run_bgw_tx_fallible(|| {
            Spi::connect_mut(|client| {
                client.update(
                    "UPDATE dogpaddle.views
                     SET checkpoint_lsn = NULL, checkpoint_uuid = NULL,
                         applied_lsn = NULL, updated_at = now()
                     WHERE view_id = $1 AND status = 'paused'",
                    None,
                    &[DatumWithOid::from(view_id)],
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

    fn set_view_status(
        &self,
        view_id: i64,
        status: ViewStatus,
        last_error: Option<&str>,
    ) -> Result<(), String> {
        let sql = if matches!(status, ViewStatus::Invalid | ViewStatus::Dropping) {
            "UPDATE dogpaddle.views
             SET status = $1, last_error = $2, updated_at = now()
             WHERE view_id = $3"
        } else {
            "UPDATE dogpaddle.views
             SET status = $1, last_error = $2, updated_at = now()
             WHERE view_id = $3 AND status NOT IN ('dropping', 'invalid', 'paused')"
        };
        let res = run_bgw_tx_fallible(|| {
            Spi::connect_mut(|client| {
                client.update(
                    sql,
                    None,
                    &[
                        DatumWithOid::from(status.as_str()),
                        DatumWithOid::from(last_error),
                        DatumWithOid::from(view_id),
                    ],
                )?;
                if status == ViewStatus::Invalid {
                    client.update("SELECT dogpaddle._cascade_invalid_dependents()", None, &[])?;
                }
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
        const STALE_RESTART_BYTES: i64 = 16 * 1024 * 1024;
        const SNAP_COOLDOWN_SECS: u64 = 5;

        let pair = run_bgw_tx_fallible(|| {
            Spi::connect(|client| {
                let mut rows = client.select(
                    "SELECT
                        pg_wal_lsn_diff(pg_current_wal_lsn(), COALESCE(restart_lsn, confirmed_flush_lsn))::bigint,
                        pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint
                     FROM pg_replication_slots
                     WHERE slot_name = $1 AND slot_type = 'logical'
                       AND database = current_database()",
                    Some(1),
                    &[DatumWithOid::from(slot_name)],
                )?;
                let Some(row) = rows.next() else {
                    return Ok(None);
                };
                Ok::<_, spi::Error>(Some((
                    row.get::<i64>(1)?.unwrap_or(0),
                    row.get::<i64>(2)?.unwrap_or(0),
                )))
            })
            .map_err(|e| e.to_string())
        })?;

        let Some((restart_lag, flush_lag)) = pair else {
            return Ok(None);
        };
        if restart_lag > STALE_RESTART_BYTES && flush_lag < restart_lag / 2 {
            crate::kernel::spi_tx::maybe_log_standby_snapshot(SNAP_COOLDOWN_SECS);
        }
        Ok(Some(restart_lag))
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
