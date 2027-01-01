//! User-facing streaming table DDL operations and `wait_for_sync` barrier.

use dogpaddle_core::ports::ViewStatus;
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

use crate::frontend::compile_sql_to_plan;
use crate::kernel::{quote_ident, quote_qualified};

use super::publication::ensure_streaming_sources_replica_identity_full;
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
    let pk_cols = plan.non_null_unique_key_columns();
    let nn_cols = plan.non_null_output_columns();
    let mut col_defs: Vec<String> = plan
        .output_columns
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let nn = if nn_cols.contains(&i) || pk_cols.as_ref().is_some_and(|pk| pk.contains(&i)) {
                " NOT NULL"
            } else {
                ""
            };
            format!("{} {}{nn}", quote_ident(&c.name), c.pg_type.sql_name())
        })
        .collect();
    let create_idx_sql = if let Some(pk) = &pk_cols {
        let key_idents: Vec<String> = pk
            .iter()
            .map(|&i| quote_ident(&plan.output_columns[i].name))
            .collect();
        col_defs.push(format!("PRIMARY KEY ({})", key_idents.join(", ")));
        None
    } else if let Some(key_cols) = plan.unique_key_columns() {
        let key_idents: Vec<String> = key_cols
            .iter()
            .map(|&i| quote_ident(&plan.output_columns[i].name))
            .collect();
        Some(format!(
            "CREATE UNIQUE INDEX ON {target_q} ({}) NULLS NOT DISTINCT",
            key_idents.join(", ")
        ))
    } else {
        let first_col_q = quote_ident(&plan.output_columns[0].name);
        Some(format!("CREATE INDEX ON {target_q} ({first_col_q})"))
    };
    let create_table_sql = format!(
        "CREATE TABLE {target_q} ({}) WITH (fillfactor = 75)",
        col_defs.join(", ")
    );

    let source_pairs: Vec<(String, String)> = plan
        .sources
        .iter()
        .map(|s| (s.schema.clone(), s.table.clone()))
        .collect();

    let view_id: i64 = Spi::connect_mut(|client| {
        ensure_streaming_sources_replica_identity_full(client, &source_pairs)?;
        client.update(&create_table_sql, None, &[])?;
        if let Some(idx_sql) = &create_idx_sql {
            client.update(idx_sql, None, &[])?;
        }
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
    let dependents: Vec<String> = Spi::connect(|client| {
        let rows = client.select(
            "SELECT c.view_name
             FROM dogpaddle.views p
             JOIN dogpaddle.view_sources s
               ON s.source_schema = p.target_schema
              AND s.source_table = p.target_table
             JOIN dogpaddle.views c ON c.view_id = s.view_id
             WHERE p.view_name = $1 AND c.status <> 'dropping'
             ORDER BY c.view_name",
            None,
            &[DatumWithOid::from(view_name.as_str())],
        )?;
        let mut out = Vec::new();
        for row in rows {
            if let Some(name) = row.get::<String>(1)? {
                out.push(name);
            }
        }
        Ok::<_, spi::Error>(out)
    })
    .map_err(|e| format!("failed to check dependents for streaming table '{view_name}': {e}"))?;
    if !dependents.is_empty() {
        return Err(format!(
            "cannot drop streaming table '{view_name}' because dependent streaming table(s) reference it: {} (drop dependents first)",
            dependents.join(", ")
        ));
    }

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
                          WHERE slot_name IN (
                              'dogpaddle_slot_shared',
                              'dogpaddle_slot_' || (SELECT oid::text FROM pg_catalog.pg_database WHERE datname = current_database())
                          ) AND slot_type = 'logical'
                            AND database = current_database()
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
                          WHERE slot_name IN (
                              'dogpaddle_slot_shared',
                              'dogpaddle_slot_' || (SELECT oid::text FROM pg_catalog.pg_database WHERE datname = current_database())
                          ) AND slot_type = 'logical'
                            AND database = current_database()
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
                          WHERE slot_name IN (
                              'dogpaddle_slot_shared',
                              'dogpaddle_slot_' || (SELECT oid::text FROM pg_catalog.pg_database WHERE datname = current_database())
                          ) AND slot_type = 'logical'
                            AND database = current_database()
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

fn is_single_source_compatible(
    src: &dogpaddle_core::plan::SourceTableSpec,
    meta: &crate::frontend::RelationMeta,
    raw_cols: &[crate::frontend::RawTableCol],
) -> bool {
    use dogpaddle_core::types::PgType;

    if meta.relkind != "r"
        || meta.relpersistence != "p"
        || meta.has_inh_children
        || meta.schema != src.schema
        || meta.table != src.table
    {
        return false;
    }
    for expected in &src.columns {
        let Some(rc) = raw_cols.iter().find(|c| c.name == expected.name) else {
            return false;
        };
        if !rc.deterministic_collation || PgType::from_pg_oid(rc.typoid) != Some(expected.pg_type) {
            return false;
        }
    }
    let Some(pk_idxs) = &src.pk_col_indices else {
        return meta.relreplident == "f";
    };
    if meta.pk_is_deferrable
        || !matches!(meta.relreplident.as_str(), "d" | "f")
        || meta.pk_attnums.len() != pk_idxs.len()
    {
        return false;
    }
    meta.pk_attnums.iter().zip(pk_idxs.iter()).all(|(&att, &idx)| {
        raw_cols
            .iter()
            .find(|c| c.attnum == att)
            .is_some_and(|c| c.name == src.columns[idx].name)
    })
}

fn check_source_ddl_compatible(def_json_str: &str, relid: u32) -> Result<bool, String> {
    use dogpaddle_core::plan::LogicalPlan;

    let plan = LogicalPlan::from_json(def_json_str)?;
    let meta = crate::frontend::load_relation_meta(relid)?;
    let raw_cols = crate::frontend::load_raw_table_columns(relid)?;
    let mut live_plan = plan.clone();
    let mut matched = false;
    for src in &mut live_plan.sources {
        if src.schema == meta.schema && src.table == meta.table {
            matched = true;
            if !is_single_source_compatible(src, &meta, &raw_cols) {
                return Ok(false);
            }
            src.non_null_col_indices = src
                .columns
                .iter()
                .enumerate()
                .filter_map(|(i, col)| {
                    raw_cols
                        .iter()
                        .find(|c| c.name == col.name)
                        .and_then(|c| c.not_null.then_some(i))
                })
                .collect();
        }
    }
    if !matched {
        return Ok(false);
    }
    if let Some(expected_pk) = plan.non_null_unique_key_columns()
        && live_plan.non_null_unique_key_columns().as_ref() != Some(&expected_pk)
    {
        return Ok(false);
    }
    Ok(plan
        .non_null_output_columns()
        .is_subset(&live_plan.non_null_output_columns()))
}

/// Fail-closed check whether an `ALTER TABLE` on `relid` keeps `def_json_str` compatible.
pub fn is_source_ddl_compatible(def_json_str: &str, relid: u32) -> bool {
    check_source_ddl_compatible(def_json_str, relid).unwrap_or(false)
}

