//! Extension catalog DDL, target-table direct-write guard triggers,
//! Event Trigger DDL invalidation fuse, and identifier quoting helpers.

pgrx::extension_sql!(
    r#"
CREATE SCHEMA IF NOT EXISTS dogpaddle;

CREATE TABLE IF NOT EXISTS dogpaddle.views (
    view_id              BIGSERIAL PRIMARY KEY,
    view_name            TEXT NOT NULL UNIQUE,
    target_schema        TEXT NOT NULL,
    target_table         TEXT NOT NULL,
    query_sql            TEXT NOT NULL,
    definition_json      JSONB NOT NULL,
    status               TEXT NOT NULL,
    write_mode           TEXT NOT NULL DEFAULT 'bag_unnest',
    applied_lsn          PG_LSN,
    checkpoint_lsn       PG_LSN,
    checkpoint_uuid      TEXT,
    tx_applied_total     BIGINT NOT NULL DEFAULT 0,
    deltas_applied_total BIGINT NOT NULL DEFAULT 0,
    last_apply_ms        INTEGER NOT NULL DEFAULT 0,
    resync_count         INTEGER NOT NULL DEFAULT 0,
    last_applied_at      TIMESTAMPTZ,
    last_checkpoint_at   TIMESTAMPTZ,
    last_error           TEXT,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (target_schema, target_table)
) WITH (fillfactor = 70);

CREATE TABLE IF NOT EXISTS dogpaddle.view_sources (
    view_id       BIGINT NOT NULL REFERENCES dogpaddle.views(view_id) ON DELETE CASCADE,
    source_schema TEXT NOT NULL,
    source_table  TEXT NOT NULL,
    PRIMARY KEY (view_id, source_schema, source_table)
);

CREATE INDEX IF NOT EXISTS idx_dogpaddle_view_sources_name
    ON dogpaddle.view_sources (source_schema, source_table);

CREATE OR REPLACE FUNCTION dogpaddle._block_direct_dml()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, dogpaddle
AS $$
BEGIN
    IF current_setting('dogpaddle.internal_apply', true) IS DISTINCT FROM 'on' THEN
        RAISE EXCEPTION 'cannot modify DogPaddle streaming table "%" directly; it is maintained incrementally from its source query', TG_TABLE_NAME
            USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION dogpaddle._block_direct_truncate()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, dogpaddle
AS $$
BEGIN
    IF current_setting('dogpaddle.internal_apply', true) IS DISTINCT FROM 'on' THEN
        RAISE EXCEPTION 'cannot TRUNCATE DogPaddle streaming table "%" directly; use dogpaddle.refresh_streaming_table()', TG_TABLE_NAME
            USING ERRCODE = 'object_not_in_prerequisite_state';
    END IF;
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION dogpaddle._sanitize_restored_view()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, dogpaddle
AS $$
BEGIN
    NEW.applied_lsn := NULL;
    NEW.checkpoint_lsn := NULL;
    NEW.checkpoint_uuid := NULL;
    IF NEW.status = 'active' THEN
        NEW.status := 'resyncing';
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS dogpaddle_sanitize_restore ON dogpaddle.views;
CREATE TRIGGER dogpaddle_sanitize_restore
    BEFORE INSERT ON dogpaddle.views
    FOR EACH ROW EXECUTE FUNCTION dogpaddle._sanitize_restored_view();

"#,
    name = "dogpaddle_catalog_schema",
    bootstrap
);

pgrx::extension_sql!(
    r#"
CREATE OR REPLACE FUNCTION dogpaddle._cascade_invalid_dependents()
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, dogpaddle
AS $$
BEGIN
    WITH RECURSIVE broken(view_id, depth) AS (
        SELECT view_id, 0
        FROM dogpaddle.views
        WHERE status = 'invalid'
      UNION
        SELECT c.view_id, b.depth + 1
        FROM broken b
        JOIN dogpaddle.views p ON p.view_id = b.view_id
        JOIN dogpaddle.view_sources s
          ON s.source_schema = p.target_schema
         AND s.source_table = p.target_table
        JOIN dogpaddle.views c ON c.view_id = s.view_id
        WHERE c.status NOT IN ('dropping', 'invalid')
          AND b.depth < 64
    )
    UPDATE dogpaddle.views v
    SET status = 'invalid',
        last_error = COALESCE(
            v.last_error,
            'upstream streaming table became invalid'
        ),
        updated_at = now()
    FROM (SELECT DISTINCT view_id FROM broken) b
    WHERE v.view_id = b.view_id
      AND v.status NOT IN ('dropping', 'invalid');
END;
$$;

CREATE OR REPLACE FUNCTION dogpaddle._on_sql_drop()
RETURNS event_trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, dogpaddle
AS $$
DECLARE
    obj RECORD;
BEGIN
    IF to_regclass('dogpaddle.views') IS NULL THEN
        RETURN;
    END IF;
    FOR obj IN SELECT objid, object_type, object_identity, address_names
               FROM pg_event_trigger_dropped_objects()
               WHERE objid IS NOT NULL
                 AND object_type IN ('table', 'table column', 'table constraint')
                 AND array_length(address_names, 1) >= 2
    LOOP
        IF obj.object_type = 'table' THEN
            UPDATE dogpaddle.views v
            SET status = 'invalid',
                last_error = 'source table dropped or altered by DDL (' || COALESCE(obj.object_identity, obj.objid::text) || ')',
                updated_at = now()
            FROM dogpaddle.view_sources s
            WHERE v.view_id = s.view_id
              AND s.source_schema = obj.address_names[1]
              AND s.source_table = obj.address_names[2]
              AND v.status NOT IN ('dropping', 'invalid');
        ELSE
            UPDATE dogpaddle.views v
            SET status = 'invalid',
                last_error = 'source table dropped or altered by DDL (' || COALESCE(obj.object_identity, obj.objid::text) || ')',
                updated_at = now()
            FROM dogpaddle.view_sources s
            JOIN pg_catalog.pg_namespace n ON n.nspname = s.source_schema
            JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = s.source_table
            WHERE v.view_id = s.view_id
              AND s.source_schema = obj.address_names[1]
              AND s.source_table = obj.address_names[2]
              AND v.status NOT IN ('dropping', 'invalid')
              AND NOT dogpaddle._source_ddl_compatible(v.definition_json, c.oid);
        END IF;
    END LOOP;
    PERFORM dogpaddle._cascade_invalid_dependents();
END;
$$;

DROP EVENT TRIGGER IF EXISTS dogpaddle_sql_drop_trigger;
CREATE EVENT TRIGGER dogpaddle_sql_drop_trigger
    ON sql_drop
    EXECUTE FUNCTION dogpaddle._on_sql_drop();

CREATE OR REPLACE FUNCTION dogpaddle._on_ddl_command_end()
RETURNS event_trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, dogpaddle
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
            last_error = 'source table modified by breaking DDL (' || cmd.command_tag || ' on ' || COALESCE(cmd.object_identity, cmd.objid::text) || ')',
            updated_at = now()
        FROM dogpaddle.view_sources s
        JOIN pg_catalog.pg_namespace n ON n.nspname = s.source_schema
        JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = s.source_table
        WHERE v.view_id = s.view_id
          AND c.oid = cmd.objid
          AND v.status NOT IN ('dropping', 'invalid')
          AND NOT dogpaddle._source_ddl_compatible(v.definition_json, cmd.objid);
    END LOOP;
    UPDATE dogpaddle.views v
    SET status = 'invalid',
        last_error = 'source table acquired inheritance child (' || quote_ident(s.source_schema) || '.' || quote_ident(s.source_table) || ')',
        updated_at = now()
    FROM dogpaddle.view_sources s
    JOIN pg_catalog.pg_namespace n ON n.nspname = s.source_schema
    JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = s.source_table
    WHERE v.view_id = s.view_id
      AND v.status NOT IN ('dropping', 'invalid')
      AND EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhparent = c.oid);
    UPDATE dogpaddle.views v
    SET status = 'invalid',
        last_error = 'source table missing or renamed (' || quote_ident(s.source_schema) || '.' || quote_ident(s.source_table) || ')',
        updated_at = now()
    FROM dogpaddle.view_sources s
    WHERE v.view_id = s.view_id
      AND v.status NOT IN ('dropping', 'invalid')
      AND NOT EXISTS (
          SELECT 1
          FROM pg_catalog.pg_namespace n
          JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid
          WHERE n.nspname = s.source_schema AND c.relname = s.source_table
      );
    PERFORM dogpaddle._cascade_invalid_dependents();
END;
$$;

DROP EVENT TRIGGER IF EXISTS dogpaddle_ddl_end_trigger;
CREATE EVENT TRIGGER dogpaddle_ddl_end_trigger
    ON ddl_command_end
    WHEN TAG IN ('ALTER TABLE', 'ALTER SCHEMA', 'CREATE TABLE')
    EXECUTE FUNCTION dogpaddle._on_ddl_command_end();

CREATE OR REPLACE FUNCTION dogpaddle._on_table_rewrite()
RETURNS event_trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, dogpaddle
AS $$
DECLARE
    rw_oid oid;
BEGIN
    IF to_regclass('dogpaddle.views') IS NULL THEN
        RETURN;
    END IF;
    rw_oid := pg_catalog.pg_event_trigger_table_rewrite_oid();
    IF rw_oid IS NULL THEN
        RETURN;
    END IF;
    UPDATE dogpaddle.views v
    SET status = 'invalid',
        last_error = 'source table rewritten by DDL (' || quote_ident(s.source_schema) || '.' || quote_ident(s.source_table) || ')',
        updated_at = now()
    FROM dogpaddle.view_sources s
    JOIN pg_catalog.pg_namespace n ON n.nspname = s.source_schema
    JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = s.source_table
    WHERE v.view_id = s.view_id
      AND c.oid = rw_oid
      AND v.status NOT IN ('dropping', 'invalid');
    PERFORM dogpaddle._cascade_invalid_dependents();
END;
$$;

DROP EVENT TRIGGER IF EXISTS dogpaddle_table_rewrite_trigger;
CREATE EVENT TRIGGER dogpaddle_table_rewrite_trigger
    ON table_rewrite
    EXECUTE FUNCTION dogpaddle._on_table_rewrite();

CREATE OR REPLACE VIEW dogpaddle.view_status AS
SELECT
    v.view_id,
    v.view_name,
    v.target_schema,
    v.target_table,
    v.status,
    COALESCE(
        bp.phase,
        CASE
            WHEN v.status = 'active' THEN 'streaming'
            WHEN v.status IN ('initializing', 'resyncing', 'refresh_requested') THEN 'queued'
            ELSE v.status
        END
    ) AS phase,
    CASE
        WHEN v.status = 'active' THEN 100
        WHEN bp.phase = 'checkpointing' THEN 99
        WHEN bp.rows_est IS NOT NULL AND bp.rows_est > 0
            THEN LEAST(98, ((bp.rows_done * 98) / bp.rows_est)::int)
        ELSE 0
    END AS progress_pct,
    COALESCE(bp.rows_done, 0::bigint) AS bootstrap_rows_done,
    COALESCE(bp.rows_est, 0::bigint) AS bootstrap_rows_est,
    v.applied_lsn,
    v.checkpoint_lsn,
    CASE
        WHEN v.applied_lsn IS NOT NULL
        THEN pg_wal_lsn_diff(pg_current_wal_lsn(), v.applied_lsn)::bigint
    END AS wal_lag_bytes,
    CASE
        WHEN v.status = 'active' AND v.applied_lsn IS NOT NULL THEN
            CASE
                WHEN pg_wal_lsn_diff(pg_current_wal_lsn(), v.applied_lsn) <= 0
                    THEN 0.0::double precision
                WHEN v.last_applied_at IS NOT NULL
                    THEN ROUND(EXTRACT(EPOCH FROM (now() - v.last_applied_at))::numeric, 3)::double precision
            END
    END AS lag_seconds,
    CASE
        WHEN v.applied_lsn IS NOT NULL AND v.checkpoint_lsn IS NOT NULL
        THEN pg_wal_lsn_diff(v.applied_lsn, v.checkpoint_lsn)::bigint
    END AS uncheckpointed_bytes,
    CASE
        WHEN v.last_checkpoint_at IS NOT NULL
        THEN ROUND(EXTRACT(EPOCH FROM (now() - v.last_checkpoint_at))::numeric, 1)::double precision
    END AS checkpoint_age_sec,
    v.tx_applied_total,
    v.deltas_applied_total,
    v.last_apply_ms,
    v.resync_count,
    mod(v.view_id, GREATEST(current_setting('dogpaddle.worker_pool_size')::int, 1))::int AS worker_shard,
    v.write_mode,
    CASE
        WHEN pg_catalog.pg_has_role(current_user, 'pg_read_all_stats', 'MEMBER')
        THEN v.query_sql
    END AS query_sql,
    CASE
        WHEN pg_catalog.pg_has_role(current_user, 'pg_read_all_stats', 'MEMBER')
        THEN ARRAY(
            SELECT quote_ident(s.source_schema) || '.' || quote_ident(s.source_table)
            FROM dogpaddle.view_sources s
            WHERE s.view_id = v.view_id
            ORDER BY s.source_schema, s.source_table
        )
    END AS source_tables,
    v.last_applied_at,
    v.last_checkpoint_at,
    CASE
        WHEN pg_catalog.pg_has_role(current_user, 'pg_read_all_stats', 'MEMBER')
        THEN v.last_error
    END AS last_error,
    v.created_at,
    v.updated_at
FROM dogpaddle.views v
LEFT JOIN dogpaddle._bootstrap_progress() bp ON bp.view_id = v.view_id;

CREATE OR REPLACE VIEW dogpaddle.cluster_slots AS
WITH classified AS (
    SELECT
        s.slot_name::text AS slot_name,
        d.datname::text AS database,
        (d.datname = current_database()) AS is_current_database,
        s.active,
        s.active_pid,
        pg_catalog.pg_wal_lsn_diff(pg_catalog.pg_current_wal_lsn(), s.restart_lsn)::bigint AS retained_wal_bytes,
        pg_catalog.pg_wal_lsn_diff(pg_catalog.pg_current_wal_lsn(), s.confirmed_flush_lsn)::bigint AS flush_lag_bytes,
        s.wal_status::text AS wal_status,
        s.plugin::text AS plugin,
        CASE
            WHEN s.active OR s.active_pid IS NOT NULL THEN 'active'
            WHEN s.datoid IS NULL OR d.oid IS NULL THEN 'orphan:dropped_database'
            WHEN s.slot_name ~ '^dogpaddle_snap_v[0-9]+$' THEN 'orphan:abandoned_snapshot'
            WHEN s.slot_name ~ '^dogpaddle_slot_[0-9]+$'
             AND substring(s.slot_name FROM '^dogpaddle_slot_([0-9]+)$') IS DISTINCT FROM s.datoid::text
                THEN 'orphan:oid_mismatch'
            WHEN NULLIF(pg_catalog.current_setting('dogpaddle.database', true), '') IS NOT NULL
             AND d.datname = pg_catalog.current_setting('dogpaddle.database', true) THEN
                CASE
                    WHEN s.slot_name = 'dogpaddle_slot_shared'
                     AND EXISTS (
                         SELECT 1 FROM pg_catalog.pg_replication_slots s2
                         WHERE s2.datoid = s.datoid
                           AND s2.slot_type = 'logical'
                           AND s2.plugin = 'pgoutput'
                           AND NOT s2.temporary
                           AND s2.slot_name = 'dogpaddle_slot_' || s.datoid::text
                     ) THEN 'orphan:superseded_legacy'
                    WHEN COALESCE(pg_catalog.current_setting('dogpaddle.enabled', true), 'on') <> 'on'
                        THEN 'standby:maintenance_mode'
                    ELSE 'standby:managed_database'
                END
            WHEN COALESCE(pg_catalog.current_setting('dogpaddle.enabled', true), 'on') <> 'on'
                THEN 'retained:maintenance_mode'
            WHEN NULLIF(pg_catalog.current_setting('dogpaddle.database', true), '') IS NOT NULL
             AND d.datname IS DISTINCT FROM pg_catalog.current_setting('dogpaddle.database', true)
                THEN 'orphan:unmanaged_database'
            ELSE 'standby'
        END AS lifecycle_state
    FROM pg_catalog.pg_replication_slots s
    LEFT JOIN pg_catalog.pg_database d ON d.oid = s.datoid
    WHERE s.slot_type = 'logical'
      AND s.plugin = 'pgoutput'
      AND NOT s.temporary
      AND s.slot_name ~ '^(dogpaddle_slot_([0-9]+|shared)|dogpaddle_snap_v[0-9]+)$'
)
SELECT
    slot_name,
    database,
    is_current_database,
    active,
    active_pid,
    retained_wal_bytes,
    flush_lag_bytes,
    wal_status,
    plugin,
    (lifecycle_state LIKE 'orphan:%') AS is_orphan,
    lifecycle_state
FROM classified
ORDER BY is_current_database DESC, slot_name;

SELECT pg_catalog.pg_extension_config_dump('dogpaddle.views', '');
SELECT pg_catalog.pg_extension_config_dump('dogpaddle.views_view_id_seq', '');
SELECT pg_catalog.pg_extension_config_dump('dogpaddle.view_sources', '');

GRANT USAGE ON SCHEMA dogpaddle TO PUBLIC;
REVOKE ALL ON TABLE dogpaddle.views, dogpaddle.view_sources, dogpaddle.cluster_slots FROM PUBLIC;
REVOKE ALL ON SEQUENCE dogpaddle.views_view_id_seq FROM PUBLIC;
GRANT SELECT ON dogpaddle.view_status TO PUBLIC;
ALTER FUNCTION dogpaddle.wait_for_sync(text, integer)
    SECURITY DEFINER SET search_path = pg_catalog, dogpaddle;
GRANT EXECUTE ON FUNCTION dogpaddle.wait_for_sync(text, integer) TO PUBLIC;
REVOKE EXECUTE ON FUNCTION
    dogpaddle.create_streaming_table(text, text),
    dogpaddle.drop_streaming_table(text),
    dogpaddle.refresh_streaming_table(text),
    dogpaddle.pause_streaming_table(text),
    dogpaddle.resume_streaming_table(text),
    dogpaddle.status(),
    dogpaddle.drop_orphan_slots(),
    dogpaddle._recompile_legacy_numeric_plans(),
    dogpaddle._source_ddl_compatible(jsonb, oid),
    dogpaddle._on_sql_drop(),
    dogpaddle._on_ddl_command_end(),
    dogpaddle._on_table_rewrite(),
    dogpaddle._cascade_invalid_dependents(),
    dogpaddle._sanitize_restored_view()
FROM PUBLIC;
"#,
    name = "dogpaddle_view_status",
    finalize
);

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

pub fn normalize_view_lookup(raw: &str) -> Result<String, String> {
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
