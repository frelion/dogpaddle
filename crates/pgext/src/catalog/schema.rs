//! Extension catalog DDL, target-table direct-write guard triggers,
//! Event Trigger DDL invalidation fuse, and identifier quoting helpers.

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
