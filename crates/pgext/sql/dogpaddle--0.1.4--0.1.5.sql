-- Upgrade DogPaddle from 0.1.4 to 0.1.5:
--   * Adds dogpaddle.cluster_slots monitoring view & dogpaddle.drop_orphan_slots()
--   * Adds dogpaddle._recompile_legacy_numeric_plans() and recompiles legacy NUMERIC plans
--   * Upgrades DDL event triggers (table_rewrite, inheritance children, PK constraint drop)

CREATE OR REPLACE FUNCTION dogpaddle._recompile_legacy_numeric_plans()
RETURNS bigint
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', '_recompile_legacy_numeric_plans_wrapper';

CREATE OR REPLACE FUNCTION dogpaddle.drop_orphan_slots()
RETURNS TABLE (slot_name text)
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'drop_orphan_slots_wrapper';

CREATE OR REPLACE VIEW dogpaddle.cluster_slots AS
SELECT
    s.slot_name::text AS slot_name,
    s.database::text AS database,
    (s.database = current_database()) AS is_current_database,
    s.active,
    s.active_pid,
    pg_catalog.pg_wal_lsn_diff(pg_catalog.pg_current_wal_lsn(), s.restart_lsn)::bigint AS retained_wal_bytes,
    pg_catalog.pg_wal_lsn_diff(pg_catalog.pg_current_wal_lsn(), s.confirmed_flush_lsn)::bigint AS flush_lag_bytes,
    s.wal_status::text AS wal_status
FROM pg_catalog.pg_replication_slots s
WHERE s.slot_type = 'logical'
  AND s.slot_name LIKE 'dogpaddle_slot_%'
ORDER BY is_current_database DESC, s.slot_name;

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

REVOKE ALL ON TABLE dogpaddle.cluster_slots FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION
    dogpaddle.drop_orphan_slots(),
    dogpaddle._recompile_legacy_numeric_plans(),
    dogpaddle._on_sql_drop(),
    dogpaddle._on_ddl_command_end(),
    dogpaddle._on_table_rewrite()
FROM PUBLIC;

SELECT dogpaddle._recompile_legacy_numeric_plans();
