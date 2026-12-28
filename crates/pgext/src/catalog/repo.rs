//! Catalog DDL operations and [`PgCatalogRepo`] implementing `ViewCatalog` and
//! `SupervisorCatalog` ports from `dogpaddle-core`.

use dogpaddle_core::Uuid;
use dogpaddle_core::plan::LogicalPlan;
use dogpaddle_core::ports::{
    PublicationAdmin, SupervisorCatalog, ViewCatalog, ViewRecord, ViewScheduleEntry, ViewStatus,
};
use dogpaddle_core::protocol::Lsn;
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

use crate::frontend::compile_sql_to_plan;
use crate::kernel::spi_tx::run_bgw_tx_fallible;

use super::schema::{normalize_view_lookup, parse_qualified_name, quote_ident, quote_qualified};

/// Create a DBSP-backed streaming table from a supported SQL `SELECT` query.
///
/// Never creates the logical replication slot inside the caller's XID-bearing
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

    let slot_name = dogpaddle_core::ports::SHARED_SLOT_NAME;
    let pub_name = dogpaddle_core::ports::SHARED_PUBLICATION_NAME;

    let target_q = quote_qualified(&tgt_schema, &tgt_table);
    let col_defs: Vec<String> = plan
        .output_columns
        .iter()
        .map(|c| format!("{} {}", quote_ident(&c.name), c.pg_type.sql_name()))
        .collect();
    let create_table_sql = format!("CREATE TABLE {target_q} ({})", col_defs.join(", "));
    let first_col_q = quote_ident(&plan.output_columns[0].name);
    let create_idx_sql = format!("CREATE INDEX ON {target_q} ({first_col_q})");

    let view_id: i64 = Spi::connect_mut(|client| {
        client.update(&create_table_sql, None, &[])?;
        client.update(&create_idx_sql, None, &[])?;
        client.update(
            &format!(
                "CREATE TRIGGER dogpaddle_guard_dml
                 BEFORE INSERT OR UPDATE OR DELETE ON {target_q}
                 FOR EACH ROW EXECUTE FUNCTION dogpaddle._block_direct_dml()"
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

        let mut rows = client.update(
            "INSERT INTO dogpaddle.views (
                view_name, target_schema, target_table, slot_name, publication_name,
                query_sql, definition_json, status
             )
             VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8)
             RETURNING view_id",
            Some(1),
            &[
                DatumWithOid::from(view_name.as_str()),
                DatumWithOid::from(tgt_schema.as_str()),
                DatumWithOid::from(tgt_table.as_str()),
                DatumWithOid::from(slot_name),
                DatumWithOid::from(pub_name),
                DatumWithOid::from(query_sql),
                DatumWithOid::from(def_json.as_str()),
                DatumWithOid::from(ViewStatus::Initializing.as_str()),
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

pub fn catalog_exists() -> Result<bool, spi::Error> {
    Ok(Spi::get_one::<bool>("SELECT to_regclass('dogpaddle.views') IS NOT NULL")?.unwrap_or(false))
}

pub fn load_view_record(view_id: i64) -> Result<Option<ViewRecord>, String> {
    let raw = Spi::connect(|client| {
        let mut rows = client.select(
            "SELECT view_id, view_name, target_schema, target_table, slot_name,
                    publication_name, definition_json::text, status,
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
            row.get::<String>(7)?.unwrap(),
            row.get::<String>(8)?.unwrap(),
            row.get::<String>(9)?,
            row.get::<String>(10)?,
            row.get::<String>(11)?,
        )))
    })
    .map_err(|e| format!("failed to load view {view_id}: {e}"))?;

    let Some((
        view_id,
        view_name,
        target_schema,
        target_table,
        slot_name,
        publication_name,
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
        slot_name,
        publication_name,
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
        run_bgw_tx_fallible(|| {
            Spi::connect_mut(|client| {
                client.update(
                    "UPDATE dogpaddle.views
                     SET status = $1,
                         checkpoint_lsn = NULL,
                         checkpoint_uuid = NULL,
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
        })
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
        run_bgw_tx_fallible(|| {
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
        })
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
        run_bgw_tx_fallible(|| {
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
        })
    }
}

impl PublicationAdmin for PgCatalogRepo {
    fn ensure_shared_publication(
        &self,
        pub_name: &str,
        tables: &[(String, String)],
    ) -> Result<(), String> {
        use std::collections::BTreeSet;
        let pub_q = quote_ident(pub_name);
        let desired: BTreeSet<(String, String)> = tables.iter().cloned().collect();

        run_bgw_tx_fallible(|| {
            let exists = Spi::connect(|client| {
                let mut rows = client.select(
                    "SELECT 1 FROM pg_publication WHERE pubname = $1",
                    Some(1),
                    &[DatumWithOid::from(pub_name)],
                )?;
                Ok::<_, spi::Error>(rows.next().is_some())
            })
            .map_err(|e| e.to_string())?;

            if !exists {
                let sql = if desired.is_empty() {
                    format!("CREATE PUBLICATION {pub_q}")
                } else {
                    let list: Vec<String> = desired
                        .iter()
                        .map(|(s, t)| quote_qualified(s, t))
                        .collect();
                    format!("CREATE PUBLICATION {pub_q} FOR TABLE {}", list.join(", "))
                };
                return Spi::connect_mut(|client| {
                    client.update(&sql, None, &[])?;
                    Ok::<_, spi::Error>(())
                })
                .map_err(|e| e.to_string());
            }

            let current: BTreeSet<(String, String)> = Spi::connect(|client| {
                let rows = client.select(
                    "SELECT schemaname::text, tablename::text
                     FROM pg_publication_tables
                     WHERE pubname = $1",
                    None,
                    &[DatumWithOid::from(pub_name)],
                )?;
                let mut set = BTreeSet::new();
                for row in rows {
                    if let (Some(s), Some(t)) = (row.get::<String>(1)?, row.get::<String>(2)?) {
                        set.insert((s, t));
                    }
                }
                Ok::<_, spi::Error>(set)
            })
            .map_err(|e| e.to_string())?;

            let to_add: Vec<String> = desired
                .difference(&current)
                .map(|(s, t)| quote_qualified(s, t))
                .collect();
            let to_drop: Vec<String> = current
                .difference(&desired)
                .map(|(s, t)| quote_qualified(s, t))
                .collect();

            if to_add.is_empty() && to_drop.is_empty() {
                return Ok(());
            }

            Spi::connect_mut(|client| {
                if !to_add.is_empty() {
                    let sql = format!("ALTER PUBLICATION {pub_q} ADD TABLE {}", to_add.join(", "));
                    client.update(&sql, None, &[])?;
                }
                if !to_drop.is_empty() {
                    let sql = format!(
                        "ALTER PUBLICATION {pub_q} DROP TABLE {}",
                        to_drop.join(", ")
                    );
                    client.update(&sql, None, &[])?;
                }
                Ok::<_, spi::Error>(())
            })
            .map_err(|e| e.to_string())
        })
    }

    fn drop_shared_publication(&self, pub_name: &str) -> Result<(), String> {
        let pub_q = quote_ident(pub_name);
        run_bgw_tx_fallible(|| {
            Spi::connect_mut(|client| {
                client.update(&format!("DROP PUBLICATION IF EXISTS {pub_q}"), None, &[])?;
                Ok::<_, spi::Error>(())
            })
            .map_err(|e| e.to_string())
        })
    }
}
