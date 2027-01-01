-- Upgrade DogPaddle from 0.1.5 to 0.1.6:
--   * Upgrades dogpaddle.cluster_slots with strict pgoutput/persistence ownership and lifecycle/orphan classification
--   * Fail-closed invalidates any pre-existing PK-map view referencing a DEFERRABLE PRIMARY KEY source table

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

REVOKE ALL ON TABLE dogpaddle.cluster_slots FROM PUBLIC;

UPDATE dogpaddle.views v
SET status = 'invalid',
    last_error = 'source table primary key or DDL contract incompatible after upgrade (' || quote_ident(s.source_schema) || '.' || quote_ident(s.source_table) || ')',
    updated_at = now()
FROM dogpaddle.view_sources s
JOIN pg_catalog.pg_namespace n ON n.nspname = s.source_schema
JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = s.source_table
WHERE v.view_id = s.view_id
  AND v.status NOT IN ('dropping', 'invalid')
  AND NOT dogpaddle._source_ddl_compatible(v.definition_json, c.oid);

SELECT dogpaddle._cascade_invalid_dependents();
