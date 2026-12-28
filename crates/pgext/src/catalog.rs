//! Extension metadata catalog (`dogpaddle.views`, `dogpaddle.view_sources`),
//! target table write protection, Event Trigger DDL invalidation fuse, and
//! streaming table lifecycle SQL operations.

use dogpaddle_engine::LogicalPlan;
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

use crate::planner::{compile_sql_to_plan, pg_type_to_sql};

pgrx::extension_sql!(
    r#"
CREATE SCHEMA IF NOT EXISTS dogpaddle;

CREATE TABLE IF NOT EXISTS dogpaddle.views (
    view_id          BIGSERIAL PRIMARY KEY,
    view_name        TEXT NOT NULL UNIQUE,
    target_schema    TEXT NOT NULL,
    target_table     TEXT NOT NULL,
    slot_name        TEXT NOT NULL UNIQUE,
    publication_name TEXT NOT NULL UNIQUE,
    query_sql        TEXT NOT NULL,
    definition_json  JSONB NOT NULL,
    status           TEXT NOT NULL,
    applied_lsn      PG_LSN,
    checkpoint_lsn   PG_LSN,
    checkpoint_uuid  TEXT,
    last_error       TEXT,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (target_schema, target_table)
);

CREATE TABLE IF NOT EXISTS dogpaddle.view_sources (
    view_id      BIGINT NOT NULL REFERENCES dogpaddle.views(view_id) ON DELETE CASCADE,
    source_relid OID NOT NULL,
    PRIMARY KEY (view_id, source_relid)
);

CREATE INDEX IF NOT EXISTS idx_dogpaddle_view_sources_relid
    ON dogpaddle.view_sources (source_relid);

CREATE OR REPLACE FUNCTION dogpaddle._block_direct_dml()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF current_setting('dogpaddle.internal_apply', true) IS DISTINCT FROM 'on' THEN
        RAISE EXCEPTION 'cannot modify DogPaddle streaming table "%" directly; it is maintained incrementally from its source query', TG_TABLE_NAME
            USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION dogpaddle._block_direct_truncate()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF current_setting('dogpaddle.internal_apply', true) IS DISTINCT FROM 'on' THEN
        RAISE EXCEPTION 'cannot TRUNCATE DogPaddle streaming table "%" directly; use dogpaddle.refresh_streaming_table()', TG_TABLE_NAME
            USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION dogpaddle._on_ddl_command_end()
RETURNS event_trigger
LANGUAGE plpgsql
AS $$
DECLARE
    cmd RECORD;
BEGIN
    IF to_regclass('dogpaddle.views') IS NULL THEN
        RETURN;
    END IF;
    FOR cmd IN SELECT command_tag, objid, object_identity
               FROM pg_event_trigger_ddl_commands()
               WHERE objid IS NOT NULL
    LOOP
        UPDATE dogpaddle.views v
        SET status = 'invalid',
            last_error = 'source table modified by DDL (' || cmd.command_tag || ' on ' || COALESCE(cmd.object_identity, cmd.objid::text) || ')',
            updated_at = now()
        FROM dogpaddle.view_sources s
        WHERE v.view_id = s.view_id
          AND s.source_relid = cmd.objid
          AND v.status NOT IN ('dropping', 'invalid');
    END LOOP;
END;
$$;

CREATE OR REPLACE FUNCTION dogpaddle._on_sql_drop()
RETURNS event_trigger
LANGUAGE plpgsql
AS $$
DECLARE
    obj RECORD;
BEGIN
    IF to_regclass('dogpaddle.views') IS NULL THEN
        RETURN;
    END IF;
    FOR obj IN SELECT objid, object_identity
               FROM pg_event_trigger_dropped_objects()
               WHERE objid IS NOT NULL
    LOOP
        UPDATE dogpaddle.views v
        SET status = 'invalid',
            last_error = 'source table dropped by DDL (' || COALESCE(obj.object_identity, obj.objid::text) || ')',
            updated_at = now()
        FROM dogpaddle.view_sources s
        WHERE v.view_id = s.view_id
          AND s.source_relid = obj.objid
          AND v.status NOT IN ('dropping', 'invalid');
    END LOOP;
END;
$$;

DROP EVENT TRIGGER IF EXISTS dogpaddle_ddl_end_trigger;
CREATE EVENT TRIGGER dogpaddle_ddl_end_trigger
    ON ddl_command_end
    WHEN TAG IN ('ALTER TABLE')
    EXECUTE FUNCTION dogpaddle._on_ddl_command_end();

DROP EVENT TRIGGER IF EXISTS dogpaddle_sql_drop_trigger;
CREATE EVENT TRIGGER dogpaddle_sql_drop_trigger
    ON sql_drop
    EXECUTE FUNCTION dogpaddle._on_sql_drop();
"#,
    name = "dogpaddle_catalog_schema",
    bootstrap
);

/// Full streaming table catalog record loaded by View BGW.
#[derive(Debug, Clone)]
pub struct ViewRecord {
    pub view_id: i64,
    pub view_name: String,
    pub target_schema: String,
    pub target_table: String,
    pub slot_name: String,
    pub publication_name: String,
    pub plan: LogicalPlan,
    pub status: String,
    pub applied_lsn: Option<String>,
    pub checkpoint_lsn: Option<String>,
    pub checkpoint_uuid: Option<String>,
}

/// Lightweight view scheduling entry read by Supervisor BGW.
#[derive(Debug, Clone)]
pub struct ViewScheduleEntry {
    pub view_id: i64,
    pub view_name: String,
    pub status: String,
    pub slot_name: String,
    pub publication_name: String,
    pub target_schema: String,
    pub target_table: String,
}

/// Safely double-quote a PostgreSQL identifier.
pub fn quote_ident(ident: &str) -> String {
    let mut out = String::with_capacity(ident.len() + 2);
    out.push('"');
    for ch in ident.chars() {
        if ch == '"' {
            out.push('"');
        }
        out.push(ch);
    }
    out.push('"');
    out
}

/// Format `"schema"."table"`.
pub fn quote_qualified(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_ident(schema), quote_ident(table))
}

/// Split `"schema.table"` or `"table"` (defaulting schema to `"public"`).
pub fn parse_qualified_name(raw: &str) -> Result<(String, String), String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("table name must not be empty".to_string());
    }
    if let Some((schema, table)) = trimmed.split_once('.') {
        validate_simple_ident(schema, "schema")?;
        validate_simple_ident(table, "table")?;
        Ok((schema.to_string(), table.to_string()))
    } else {
        validate_simple_ident(trimmed, "table")?;
        Ok(("public".to_string(), trimmed.to_string()))
    }
}

fn validate_simple_ident(s: &str, label: &str) -> Result<(), String> {
    if s.is_empty()
        || s.len() > 40
        || !s
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        || !s.as_bytes()[0].is_ascii_lowercase()
    {
        return Err(format!(
            "{label} '{s}' must start with a lowercase ASCII letter and contain only [a-z0-9_] (max 40 chars)"
        ));
    }
    Ok(())
}

/// Create a dynamic DBSP-backed streaming table from an arbitrary supported
/// PostgreSQL `SELECT` query.
///
/// NOTE: Does NOT synchronously create the logical replication slot inside the
/// caller's XID-bearing transaction (avoiding PostgreSQL SnapBuild self-deadlock).
/// Instead, validates & compiles the PG `Query` tree into a [`LogicalPlan`],
/// creates the write-protected target table, publication, and catalog rows, and
/// lets the Supervisor BGW launch the View BGW asynchronously.
pub fn create_streaming_table(target_name_raw: &str, query_sql: &str) -> Result<i64, String> {
    let (tgt_schema, tgt_table) = parse_qualified_name(target_name_raw)?;
    let view_name = if tgt_schema == "public" {
        tgt_table.clone()
    } else {
        format!("{tgt_schema}__{tgt_table}")
    };

    // 1. Parse, analyze, rewrite, validate, and lower SQL using PG 18's own engine.
    let plan = compile_sql_to_plan(query_sql)?;
    let def_json = serde_json::to_string(&plan)
        .map_err(|e| format!("failed to serialize LogicalPlan: {e}"))?;

    // Build safe slot/publication identifiers (<= 63 bytes PG NAMEDATALEN).
    let suffix = if view_name.len() > 42 {
        &view_name[..42]
    } else {
        &view_name
    };
    let slot_name = format!("dogpaddle_slot_{suffix}");
    let pub_name = format!("dogpaddle_pub_{suffix}");

    // 2. Build CREATE TABLE DDL dynamically from `plan.output_columns`.
    let target_q = quote_qualified(&tgt_schema, &tgt_table);
    let col_defs: Vec<String> = plan
        .output_columns
        .iter()
        .map(|c| format!("{} {}", quote_ident(&c.name), pg_type_to_sql(c.pg_type)))
        .collect();
    let create_table_sql = format!("CREATE TABLE {target_q} ({})", col_defs.join(", "));
    let first_col_q = quote_ident(&plan.output_columns[0].name);
    let create_idx_sql = format!("CREATE INDEX ON {target_q} ({first_col_q})");

    let source_tables_q: Vec<String> = plan
        .sources
        .iter()
        .map(|s| quote_qualified(&s.schema, &s.table))
        .collect();
    let pub_q = quote_ident(&pub_name);
    let create_pub_sql = format!(
        "CREATE PUBLICATION {pub_q} FOR TABLE {}",
        source_tables_q.join(", ")
    );

    // 3. Create target table, write-protection triggers, publication, and catalog rows atomically.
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
        client.update(&create_pub_sql, None, &[])?;

        let mut rows = client.update(
            "INSERT INTO dogpaddle.views (
                view_name, target_schema, target_table, slot_name, publication_name,
                query_sql, definition_json, status
             )
             VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, 'initializing')
             RETURNING view_id",
            Some(1),
            &[
                DatumWithOid::from(view_name.as_str()),
                DatumWithOid::from(tgt_schema.as_str()),
                DatumWithOid::from(tgt_table.as_str()),
                DatumWithOid::from(slot_name.as_str()),
                DatumWithOid::from(pub_name.as_str()),
                DatumWithOid::from(query_sql),
                DatumWithOid::from(def_json.as_str()),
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

/// Request asynchronous removal of a streaming table (stops its View BGW,
/// drops its replication slot, publication, target table, and catalog rows).
pub fn request_drop_view(view_name_raw: &str) -> Result<bool, String> {
    let view_name = normalize_view_lookup(view_name_raw)?;
    let updated: bool = Spi::connect_mut(|client| {
        let rows = client.update(
            "UPDATE dogpaddle.views
             SET status = 'dropping', updated_at = now()
             WHERE view_name = $1",
            None,
            &[DatumWithOid::from(view_name.as_str())],
        )?;
        Ok::<_, spi::Error>(!rows.is_empty())
    })
    .map_err(|e| format!("failed to request drop for streaming table '{view_name}': {e}"))?;
    Ok(updated)
}

/// Request a clean full snapshot resync for an active/errored streaming table.
pub fn request_refresh_view(view_name_raw: &str) -> Result<bool, String> {
    let view_name = normalize_view_lookup(view_name_raw)?;
    let updated: bool = Spi::connect_mut(|client| {
        let rows = client.update(
            "UPDATE dogpaddle.views
             SET status = 'refresh_requested',
                 checkpoint_lsn = NULL,
                 checkpoint_uuid = NULL,
                 last_error = NULL,
                 updated_at = now()
             WHERE view_name = $1 AND status NOT IN ('dropping', 'invalid')",
            None,
            &[DatumWithOid::from(view_name.as_str())],
        )?;
        Ok::<_, spi::Error>(!rows.is_empty())
    })
    .map_err(|e| format!("failed to request refresh for streaming table '{view_name}': {e}"))?;
    Ok(updated)
}

fn normalize_view_lookup(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.contains('.') {
        let (schema, table) = parse_qualified_name(trimmed)?;
        Ok(if schema == "public" {
            table
        } else {
            format!("{schema}__{table}")
        })
    } else {
        Ok(trimmed.to_string())
    }
}

/// Check whether `dogpaddle.views` catalog table exists in the current database.
pub fn catalog_exists() -> Result<bool, spi::Error> {
    Ok(Spi::get_one::<bool>("SELECT to_regclass('dogpaddle.views') IS NOT NULL")?.unwrap_or(false))
}

/// List all views for Supervisor BGW reconciliation.
pub fn list_schedule_entries() -> Result<Vec<ViewScheduleEntry>, spi::Error> {
    Spi::connect(|client| {
        let rows = client.select(
            "SELECT view_id, view_name, status, slot_name, publication_name,
                    target_schema, target_table
             FROM dogpaddle.views
             ORDER BY view_id",
            None,
            &[],
        )?;
        let mut out = Vec::new();
        for row in rows {
            out.push(ViewScheduleEntry {
                view_id: row.get(1)?.unwrap(),
                view_name: row.get(2)?.unwrap(),
                status: row.get(3)?.unwrap(),
                slot_name: row.get(4)?.unwrap(),
                publication_name: row.get(5)?.unwrap(),
                target_schema: row.get(6)?.unwrap(),
                target_table: row.get(7)?.unwrap(),
            });
        }
        Ok(out)
    })
}

/// Load a single view record and its deserialized [`LogicalPlan`] by `view_id`.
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
        status,
        applied_lsn,
        checkpoint_lsn,
        checkpoint_uuid,
    )) = raw
    else {
        return Ok(None);
    };

    let plan: LogicalPlan = serde_json::from_str(&def_str)
        .map_err(|e| format!("invalid LogicalPlan JSON for view {view_id}: {e}"))?;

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

/// Update `status` and optional `last_error` in `dogpaddle.views`.
pub fn set_view_status(
    view_id: i64,
    status: &str,
    last_error: Option<&str>,
) -> Result<(), spi::Error> {
    Spi::connect_mut(|client| {
        client.update(
            "UPDATE dogpaddle.views
             SET status = $1, last_error = $2, updated_at = now()
             WHERE view_id = $3",
            None,
            &[
                DatumWithOid::from(status),
                DatumWithOid::from(last_error),
                DatumWithOid::from(view_id),
            ],
        )?;
        Ok(())
    })
}

/// Transition a view into `resyncing` and clear any previous checkpoint pointer
/// so a subsequent restart will perform a clean cold-start snapshot.
pub fn clear_view_checkpoint_for_resync(view_id: i64) -> Result<(), spi::Error> {
    Spi::connect_mut(|client| {
        client.update(
            "UPDATE dogpaddle.views
             SET status = 'resyncing',
                 checkpoint_lsn = NULL,
                 checkpoint_uuid = NULL,
                 last_error = NULL,
                 updated_at = now()
             WHERE view_id = $1",
            None,
            &[DatumWithOid::from(view_id)],
        )?;
        Ok(())
    })
}

/// Persist a newly created DBSP checkpoint pointer in `dogpaddle.views`.
pub fn update_view_checkpoint(
    view_id: i64,
    checkpoint_lsn: &str,
    checkpoint_uuid: &str,
) -> Result<(), spi::Error> {
    Spi::connect_mut(|client| {
        client.update(
            "UPDATE dogpaddle.views
             SET checkpoint_lsn = $1::pg_lsn,
                 checkpoint_uuid = $2,
                 updated_at = now()
             WHERE view_id = $3",
            None,
            &[
                DatumWithOid::from(checkpoint_lsn),
                DatumWithOid::from(checkpoint_uuid),
                DatumWithOid::from(view_id),
            ],
        )?;
        Ok(())
    })
}

/// Query a logical replication slot's `confirmed_flush_lsn` (if the slot exists).
pub fn query_slot_confirmed_flush(slot_name: &str) -> Result<Option<String>, spi::Error> {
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
}

/// Query how many bytes of WAL a logical replication slot is retaining relative
/// to `pg_current_wal_lsn()` (using `COALESCE(restart_lsn, confirmed_flush_lsn)`).
pub fn query_slot_lag_bytes(slot_name: &str) -> Result<Option<i64>, spi::Error> {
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
}

/// Finalize dropping a streaming table's SQL objects (publication, target table,
/// catalog row) after its worker has exited and its replication slot was dropped.
pub fn finalize_drop_view_sql(entry: &ViewScheduleEntry) -> Result<(), spi::Error> {
    let pub_q = quote_ident(&entry.publication_name);
    let target_q = quote_qualified(&entry.target_schema, &entry.target_table);
    Spi::connect_mut(|client| {
        client.update(&format!("DROP PUBLICATION IF EXISTS {pub_q}"), None, &[])?;
        client.update(&format!("DROP TABLE IF EXISTS {target_q}"), None, &[])?;
        client.update(
            "DELETE FROM dogpaddle.views WHERE view_id = $1",
            None,
            &[DatumWithOid::from(entry.view_id)],
        )?;
        Ok(())
    })
}
