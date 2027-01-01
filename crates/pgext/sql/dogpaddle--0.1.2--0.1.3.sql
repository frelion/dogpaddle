-- DogPaddle extension upgrade: 0.1.2 -> 0.1.3
-- Includes pause/resume keep-listening semantics, honest journal GC trim watermark,
-- LogicalPlan plan_version check, SIGHUP dogpaddle.enabled/dogpaddle.database launcher,
-- and pg_read_all_stats masking on sensitive dogpaddle.view_status columns.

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
