-- DogPaddle extension upgrade: 0.1.1 -> 0.1.2
-- Migrates OID-based `dogpaddle.view_sources` to `(source_schema, source_table)`,
-- adds restore-sanitization & cascading DDL invalidation triggers, adds
-- pause/resume SQL APIs, upgrades `dogpaddle.status()` from 16 to 17 columns,
-- registers `pg_extension_config_dump`, and applies v0.1.2 RBAC hardening.

-- 1. Add name-based source columns and backfill from pg_class/pg_namespace.
ALTER TABLE dogpaddle.view_sources
    ADD COLUMN IF NOT EXISTS source_schema TEXT,
    ADD COLUMN IF NOT EXISTS source_table TEXT;

UPDATE dogpaddle.view_sources s
SET source_schema = n.nspname,
    source_table  = c.relname
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE c.oid = s.source_relid
  AND (s.source_schema IS NULL OR s.source_table IS NULL);

-- Fail closed on any orphaned source OIDs before enforcing NOT NULL.
UPDATE dogpaddle.views v
SET status = 'invalid',
    last_error = COALESCE(v.last_error, 'source table missing during extension upgrade'),
    updated_at = now()
FROM dogpaddle.view_sources s
WHERE v.view_id = s.view_id
  AND (s.source_schema IS NULL OR s.source_table IS NULL)
  AND v.status NOT IN ('dropping', 'invalid');

DELETE FROM dogpaddle.view_sources
WHERE source_schema IS NULL OR source_table IS NULL;

-- 2. Switch `dogpaddle.view_status` off `source_relid` before dropping the column.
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
    v.query_sql,
    ARRAY(
        SELECT quote_ident(s.source_schema) || '.' || quote_ident(s.source_table)
        FROM dogpaddle.view_sources s
        WHERE s.view_id = v.view_id
        ORDER BY s.source_schema, s.source_table
    ) AS source_tables,
    v.last_applied_at,
    v.last_checkpoint_at,
    v.last_error,
    v.created_at,
    v.updated_at
FROM dogpaddle.views v
LEFT JOIN dogpaddle._bootstrap_progress() bp ON bp.view_id = v.view_id;

-- 3. Replace DDL event trigger functions BEFORE dropping `source_relid` so the
--    `sql_drop` trigger firing on `DROP COLUMN source_relid` uses the new columns.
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
                 AND object_type IN ('table', 'table column')
                 AND array_length(address_names, 1) >= 2
    LOOP
        UPDATE dogpaddle.views v
        SET status = 'invalid',
            last_error = 'source table dropped or altered by DDL (' || COALESCE(obj.object_identity, obj.objid::text) || ')',
            updated_at = now()
        FROM dogpaddle.view_sources s
        WHERE v.view_id = s.view_id
          AND s.source_schema = obj.address_names[1]
          AND s.source_table = obj.address_names[2]
          AND v.status NOT IN ('dropping', 'invalid')
          AND (
              obj.object_type = 'table'
              OR NOT dogpaddle._source_ddl_compatible(v.definition_json, obj.objid)
          );
    END LOOP;
    PERFORM dogpaddle._cascade_invalid_dependents();
END;
$$;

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
    WHEN TAG IN ('ALTER TABLE', 'ALTER SCHEMA')
    EXECUTE FUNCTION dogpaddle._on_ddl_command_end();

-- 4. Drop legacy OID key/index/column and enforce name-based PK/index.
ALTER TABLE dogpaddle.view_sources
    DROP CONSTRAINT IF EXISTS view_sources_pkey;
DROP INDEX IF EXISTS dogpaddle.idx_dogpaddle_view_sources_relid;
ALTER TABLE dogpaddle.view_sources
    DROP COLUMN IF EXISTS source_relid;
ALTER TABLE dogpaddle.view_sources
    ALTER COLUMN source_schema SET NOT NULL,
    ALTER COLUMN source_table SET NOT NULL;
ALTER TABLE dogpaddle.view_sources
    ADD PRIMARY KEY (view_id, source_schema, source_table);
CREATE INDEX IF NOT EXISTS idx_dogpaddle_view_sources_name
    ON dogpaddle.view_sources (source_schema, source_table);

-- 5. Restore-sanitization trigger on `dogpaddle.views`.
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

-- 6. New pause/resume SQL APIs and 17-column `dogpaddle.status()`.
CREATE FUNCTION dogpaddle."pause_streaming_table"(
    "table_name" TEXT
) RETURNS bool
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'pause_streaming_table_wrapper';

CREATE FUNCTION dogpaddle."resume_streaming_table"(
    "table_name" TEXT
) RETURNS bool
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'resume_streaming_table_wrapper';

DROP FUNCTION dogpaddle."status"();
CREATE FUNCTION dogpaddle."status"() RETURNS TABLE (
    "supervisor_pid" INT,
    "decoder_pid" INT,
    "pool_workers_alive" INT,
    "worker_pool_size" INT,
    "catalog_epoch" bigint,
    "journal_flushed_lsn" TEXT,
    "journal_bytes" bigint,
    "disk_budget_bytes" bigint,
    "workers_rss_mb" double precision,
    "memory_budget_mb" INT,
    "active_views" bigint,
    "initializing_views" bigint,
    "paused_views" bigint,
    "error_views" bigint,
    "invalid_views" bigint,
    "slot_lag_bytes" bigint,
    "current_wal_lsn" TEXT
)
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'status_wrapper';

-- 7. pg_dump config tables and v0.1.2 RBAC hardening.
SELECT pg_catalog.pg_extension_config_dump('dogpaddle.views', '');
SELECT pg_catalog.pg_extension_config_dump('dogpaddle.views_view_id_seq', '');
SELECT pg_catalog.pg_extension_config_dump('dogpaddle.view_sources', '');

GRANT USAGE ON SCHEMA dogpaddle TO PUBLIC;
REVOKE ALL ON TABLE dogpaddle.views, dogpaddle.view_sources FROM PUBLIC;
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
    dogpaddle._source_ddl_compatible(jsonb, oid),
    dogpaddle._on_sql_drop(),
    dogpaddle._on_ddl_command_end(),
    dogpaddle._cascade_invalid_dependents(),
    dogpaddle._sanitize_restored_view()
FROM PUBLIC;
