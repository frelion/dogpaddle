#!/usr/bin/env python3
"""Daily Gate 1: SQL semantics, operator matrix, guards, DDL fuse, and lifecycle.

Single PG18 cluster (1x initdb) replacing the steady-state coverage of legacy
phase1/phase2/phase4 E2E scripts with zero redundant crashes or restarts.
"""

from __future__ import annotations

import os
import random

from harness import PgCluster

PORT = int(os.environ.get("DOGPADDLE_TEST_PORT", "55433"))

SALES_SQL = """
SELECT c.id AS customer_id,
       c.name AS customer_name,
       c.tier AS customer_tier,
       COUNT(*) AS order_count,
       SUM(o.amount) AS total_amount
FROM public.customers c
INNER JOIN public.orders o ON c.id = o.customer_id
WHERE o.status = 'paid'
GROUP BY c.id, c.name, c.tier
"""

JOIN3_SQL = """
SELECT c.id AS customer_id,
       COALESCE(c.name, 'anon') AS display_name,
       o.id AS order_id,
       o.amount AS amount,
       r.reason AS refund_reason,
       CASE WHEN r.refund_id IS NOT NULL THEN 'refunded' ELSE 'active' END AS state
FROM public.customers c
INNER JOIN public.orders o ON c.id = o.customer_id
LEFT JOIN public.refunds r ON o.id = r.order_id
WHERE o.status = 'paid' AND (o.amount IS NULL OR o.amount >= 0)
"""

GRP_SQL = """
SELECT o.customer_id AS customer_id,
       COUNT(*) AS cnt,
       COUNT(o.amount) AS nn_cnt,
       COUNT(DISTINCT o.amount) AS distinct_cnt,
       SUM(o.amount) AS total_amt,
       MIN(o.amount) AS min_amt,
       MAX(o.amount) AS max_amt,
       AVG(o.amount) AS avg_amt
FROM public.orders o
WHERE o.status = 'paid'
GROUP BY o.customer_id
"""

GLOBAL_SQL = """
SELECT COUNT(*) AS cnt,
       COALESCE(SUM(amount), 0) AS total_amt,
       MIN(amount) AS min_amt,
       MAX(amount) AS max_amt,
       AVG(amount) AS avg_amt
FROM public.orders
WHERE status = 'paid'
"""

UNION_SQL = """
SELECT code, label FROM public.extra_a WHERE code >= 10
UNION ALL
SELECT code, label FROM public.extra_b
"""

DISTINCT_SQL = "SELECT DISTINCT code, label FROM public.extra_a"
BAG_SQL = "SELECT tag, val FROM public.events_bag WHERE val > 0"
AUDIT_SQL = "SELECT kind, SUM(score) AS total_score FROM public.audit GROUP BY kind"


def test_fail_closed(c: PgCluster) -> None:
    print("[1/6] Fail-closed SQL, type, and source table validation...")
    c.sql(
        """
        CREATE TABLE public.customers (id BIGINT PRIMARY KEY, name TEXT, tier TEXT);
        CREATE TABLE public.orders (id BIGINT PRIMARY KEY, customer_id BIGINT, status TEXT, amount NUMERIC);
        CREATE TABLE public.refunds (refund_id BIGINT PRIMARY KEY, order_id BIGINT, reason TEXT);
        CREATE TABLE public.float_metrics (id BIGINT PRIMARY KEY, score DOUBLE PRECISION);
        CREATE UNLOGGED TABLE public.unlogged_t (id BIGINT PRIMARY KEY, v INT);
        CREATE TABLE public.part_t (id BIGINT PRIMARY KEY, v INT) PARTITION BY RANGE (id);
        CREATE TABLE public.events_no_full (tag TEXT, val INT);
        CREATE TABLE public.events_bag (tag TEXT, val INT);
        ALTER TABLE public.events_bag REPLICA IDENTITY FULL;
        CREATE TABLE public.extra_a (id BIGINT PRIMARY KEY, code INT, label TEXT);
        CREATE TABLE public.extra_b (id BIGINT PRIMARY KEY, code BIGINT, label TEXT);
        """
    )
    bad_cases = [
        ("volatile now()", "SELECT id, now() AS ts FROM customers"),
        ("float SUM", "SELECT SUM(score) AS s FROM float_metrics"),
        ("float AVG", "SELECT AVG(score) AS a FROM float_metrics"),
        ("text MIN (non-C)", 'SELECT tier, MIN(name COLLATE "unicode") AS m FROM customers GROUP BY tier'),
        ("text MAX (non-C)", 'SELECT tier, MAX(name COLLATE "unicode") AS m FROM customers GROUP BY tier'),
        ("GREATEST (non-C)", 'SELECT id, GREATEST(name COLLATE "unicode", tier COLLATE "unicode") AS g FROM customers'),
        ("ORDER BY (no LIMIT)", "SELECT id, name FROM customers ORDER BY id"),
        ("ORDER BY (non-C)", 'SELECT id, name FROM customers ORDER BY name COLLATE "unicode" LIMIT 5'),
        ("FETCH WITH TIES", "SELECT id, name FROM customers ORDER BY id FETCH FIRST 5 ROWS WITH TIES"),
        ("LIMIT (no ORDER BY)", "SELECT id, name FROM customers LIMIT 5"),
        ("CONCAT_WS(date)", "SELECT id, CONCAT_WS(',', '2026-01-01'::date, name) AS s FROM customers"),
        ("CROSS JOIN", "SELECT c.id, o.id AS oid FROM customers c CROSS JOIN orders o"),
        ("subquery", "SELECT id FROM customers WHERE id IN (SELECT customer_id FROM orders)"),
        ("WITH RECURSIVE", "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r) SELECT n FROM r"),
        ("LATERAL", "SELECT c.id, s.id AS sid FROM customers c JOIN LATERAL (SELECT o.id FROM orders o WHERE o.customer_id = c.id) s ON true"),
        ("DATE_TRUNC(timestamptz)", "SELECT id, DATE_TRUNC('day', '2026-01-01 00:00:00+00'::timestamptz) AS d FROM customers"),
        ("EXTRACT(timestamptz)", "SELECT id, EXTRACT(year FROM '2026-01-01 00:00:00+00'::timestamptz) AS y FROM customers"),
        ("CONCAT()", "SELECT id, CONCAT(name, tier) AS c FROM customers"),
        ("ILIKE", "SELECT id FROM customers WHERE name ILIKE 'a%'"),
        ("UNLOGGED table", "SELECT id, v FROM unlogged_t"),
        ("partitioned table", "SELECT id, v FROM part_t"),
        ("non-PK without REPLICA IDENTITY FULL", "SELECT tag, val FROM events_no_full"),
    ]
    for label, sql in bad_cases:
        err = c.sql(
            f"SELECT dogpaddle.create_streaming_table('bad_st', $q${sql}$q$)",
            expect_error=True,
        )
        assert "ERROR" in err, f"case {label} did not error cleanly: {err}"
    print(f"  -> PASS ({len(bad_cases)} invalid cases rejected)")


def test_join_toast_numeric_and_edge_cases(c: PgCluster) -> None:
    print("[2/6] Cold-start TOAST/NUMERIC, UNIQUE NULLS NOT DISTINCT, and steady-state edge cases...")
    big_toast = "TOAST_PREFIX_" + ("X" * 12000) + "_END"
    c.sql(
        f"""
        INSERT INTO public.customers VALUES
            (1, 'Alice', 'gold'),
            (2, NULL, 'silver'),
            (3, '{big_toast}', NULL),
            (4, 'NoOrders', 'free');
        INSERT INTO public.orders VALUES
            (101, 1, 'paid', 1234567890123456789012345.000125),
            (102, 1, 'paid', -1234567890123456789012345.000120),
            (103, 1, 'pending', 999.99),
            (104, 2, 'paid', NULL),
            (105, 3, 'paid', 42.50),
            (106, NULL, 'paid', 77.77),
            (107, 999, 'paid', 88.88),
            (108, 1, NULL, 10.00);
        """
    )
    vid = int(c.sql(f"SELECT dogpaddle.create_streaming_table('sales_summary', $q${SALES_SQL}$q$)"))
    assert vid >= 1
    idx_def = c.sql(
        "SELECT indexdef FROM pg_indexes WHERE schemaname = 'public' AND tablename = 'sales_summary'"
    )
    assert "UNIQUE INDEX" in idx_def and "NULLS NOT DISTINCT" in idx_def, idx_def

    c.catchup("sales_summary")
    c.assert_equal("sales_summary", SALES_SQL, "cold-start sales_summary", dump_on_fail=True)
    assert int(c.sql("SELECT length(customer_name) FROM sales_summary WHERE customer_id = 3")) == len(big_toast)

    # Unchanged TOAST patch ('u'), PK change, empty-group retraction, rollback & savepoint.
    c.sql("UPDATE public.customers SET tier = 'platinum' WHERE id = 3;")
    c.sql("UPDATE public.orders SET id = 205, amount = 57.50 WHERE id = 105;")
    c.sql("DELETE FROM public.orders WHERE id = 104;")
    c.sql(
        """
        BEGIN;
        INSERT INTO public.orders VALUES (9991, 1, 'paid', 5000.00);
        DELETE FROM public.customers WHERE id = 1;
        ROLLBACK;
        """
    )
    c.sql(
        """
        BEGIN;
        INSERT INTO public.orders VALUES (109, 4, 'paid', 19.95);
        SAVEPOINT sp1;
        INSERT INTO public.orders VALUES (110, 4, 'paid', 9999.99);
        ROLLBACK TO SAVEPOINT sp1;
        COMMIT;
        """
    )
    c.catchup("sales_summary")
    c.assert_equal("sales_summary", SALES_SQL, "edge-cases sales_summary", dump_on_fail=True)
    assert c.sql("SELECT length(customer_name), customer_tier FROM sales_summary WHERE customer_id = 3") == f"{len(big_toast)}|platinum"

    # TRUNCATE auto-resync + resume incremental updates.
    c.sql("TRUNCATE public.orders;")
    c.sql("INSERT INTO public.orders VALUES (301, 1, 'paid', 10.25);")
    c.catchup("sales_summary")
    c.assert_equal("sales_summary", SALES_SQL, "post-TRUNCATE sales_summary", dump_on_fail=True)
    print("  -> PASS (TOAST patch, PK update, empty-group, rollback/savepoint, TRUNCATE)")


def _create_views(c: PgCluster, views: dict[str, str]) -> list[str]:
    for name, sql in views.items():
        c.sql(f"SELECT dogpaddle.create_streaming_table('{name}', $q${sql}$q$)")
    return list(views)


def _verify_views(c: PgCluster, views: dict[str, str], tag: str) -> None:
    c.catchup(list(views))
    for name, sql in views.items():
        c.assert_equal(name, sql, f"{tag}-{name}")


def _drop_views(c: PgCluster, names: list[str], label: str) -> None:
    for name in names:
        assert c.sql(f"SELECT dogpaddle.drop_streaming_table('{name}')") == "t"
    in_list = ", ".join(f"'{n}'" for n in names)
    c.wait_until(
        lambda: int(c.sql(f"SELECT count(*) FROM dogpaddle.views WHERE view_name IN ({in_list})")) == 0,
        err_msg=f"{label} test views were not dropped",
    )


def test_full_operator_matrix_on_shared_pool(c: PgCluster) -> None:
    print("[3/6] Full operator matrix (7 active views on 1 shared slot, 1 pub, 2 pool workers)...")
    big_toast = "TOAST_P2_" + ("Z" * 12000) + "_TAIL"
    c.sql(
        f"""
        UPDATE public.customers SET name = '{big_toast}', tier = 'vip' WHERE id = 3;
        INSERT INTO public.customers VALUES (2, NULL, 'silver')
            ON CONFLICT (id) DO UPDATE SET name = NULL, tier = 'silver';
        TRUNCATE public.orders;
        INSERT INTO public.orders VALUES
            (10, 1, 'paid', 100.50),
            (11, 1, 'pending', 50.00),
            (12, 2, 'paid', NULL),
            (13, 3, 'paid', 25.00),
            (14, NULL, 'paid', 99.00),
            (15, 1, 'paid', -5.00);
        INSERT INTO public.refunds VALUES (100, 10, 'damaged'), (101, NULL, 'orphan');
        INSERT INTO public.extra_a VALUES (1, 10, 'x'), (2, 10, 'x'), (3, 20, NULL);
        INSERT INTO public.extra_b VALUES (1, 10, 'x'), (2, 30, 'y');
        INSERT INTO public.events_bag VALUES ('hit', 10), ('hit', 10), ('hit', 10), (NULL, 5), ('drop', -1);
        """
    )

    views = {
        "st_join3": JOIN3_SQL,
        "st_grp": GRP_SQL,
        "st_global": GLOBAL_SQL,
        "st_union": UNION_SQL,
        "st_distinct": DISTINCT_SQL,
        "st_bag": BAG_SQL,
    }
    all_views = ["sales_summary", *_create_views(c, views)]
    c.catchup(all_views)

    assert c.sql("SELECT slot_name FROM pg_replication_slots ORDER BY slot_name") == c.slot_name
    assert c.sql("SELECT pubname FROM pg_publication WHERE pubname LIKE 'dogpaddle_%'") == "dogpaddle_pub_shared"
    assert int(c.sql("SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'dogpaddle pool worker'")) == 2
    for name, sql in views.items():
        c.assert_equal(name, sql, f"cold-{name}")
    c.assert_equal("sales_summary", SALES_SQL, "cold-sales_summary-recheck")

    # 3-table join updates + unchanged TOAST
    c.sql(
        """
        UPDATE public.customers SET tier = 'diamond' WHERE id = 3;
        INSERT INTO public.refunds VALUES (102, 13, 'late_delivery');
        DELETE FROM public.refunds WHERE refund_id = 100;
        UPDATE public.orders SET status = 'paid' WHERE id = 11;
        UPDATE public.orders SET amount = 15.00 WHERE id = 15;
        """
    )
    c.catchup(["st_join3", "sales_summary"])
    c.assert_equal("st_join3", JOIN3_SQL, "inc-st_join3")
    assert int(c.sql("SELECT length(display_name) FROM st_join3 WHERE customer_id = 3")) == len(big_toast)

    # Repeating AVG + MIN/MAX retraction + empty paid set default row
    c.sql(
        """
        INSERT INTO public.orders VALUES
            (20, 1, 'paid', 1), (21, 1, 'paid', 1), (22, 1, 'paid', 2),
            (23, 2, 'paid', 0), (24, 2, 'paid', 0), (25, 2, 'paid', 2);
        """
    )
    c.catchup(["st_grp", "st_global"])
    c.assert_equal("st_grp", GRP_SQL, "grp-repeating-avg")
    c.assert_equal("st_global", GLOBAL_SQL, "global-repeating-avg")

    c.sql("DELETE FROM public.orders WHERE id IN (10, 20, 21);")
    c.catchup(["st_grp", "st_global"])
    c.assert_equal("st_grp", GRP_SQL, "grp-minmax-retract")
    c.assert_equal("st_global", GLOBAL_SQL, "global-minmax-retract")

    c.sql("UPDATE public.orders SET status = 'archived';")
    c.catchup(["st_grp", "st_global"])
    c.assert_equal("st_grp", GRP_SQL, "grp-empty")
    c.assert_equal("st_global", GLOBAL_SQL, "global-empty-default")
    assert int(c.sql("SELECT count(*) FROM st_global")) == 1

    # UNION ALL + DISTINCT sequential duplicate deletions
    for del_id in (1, 2):
        c.sql(f"DELETE FROM public.extra_a WHERE id = {del_id};")
        c.catchup(["st_union", "st_distinct"])
        c.assert_equal("st_union", UNION_SQL, f"union-del-{del_id}")
        c.assert_equal("st_distinct", DISTINCT_SQL, f"distinct-del-{del_id}")

    # Non-PK bag source table single-copy UPDATE/DELETE
    c.sql(
        """
        UPDATE public.events_bag SET val = 20
        WHERE ctid = (SELECT ctid FROM public.events_bag WHERE tag = 'hit' AND val = 10 LIMIT 1);
        DELETE FROM public.events_bag
        WHERE ctid = (SELECT ctid FROM public.events_bag WHERE tag = 'hit' AND val = 10 LIMIT 1);
        INSERT INTO public.events_bag VALUES (NULL, 5);
        """
    )
    c.catchup("st_bag")
    c.assert_equal("st_bag", BAG_SQL, "bag-dup-mut")
    print("  -> PASS (3-table JOIN, GROUP BY/global, UNION ALL, DISTINCT, non-PK Bag on 2 pool workers)")


def test_live_dynamic_add_and_random_dml(c: PgCluster) -> None:
    print("[4/6] Dynamic view add (Decoder uninterrupted) + 50 randomized multi-statement txns...")
    c.sql(
        """
        CREATE TABLE public.audit (id BIGINT PRIMARY KEY, kind TEXT, score INT);
        INSERT INTO public.audit VALUES (1, 'login', 5), (2, 'pay', 9);
        """
    )
    dec_before = c.backend_pid("dogpaddle decoder")
    c.sql(f"SELECT dogpaddle.create_streaming_table('st_audit', $q${AUDIT_SQL}$q$)")
    c.catchup("st_audit")
    c.sql("INSERT INTO public.audit VALUES (3, 'pay', 11);")
    c.catchup("st_audit")
    assert c.backend_pid("dogpaddle decoder") == dec_before, "Decoder restarted on dynamic add"
    assert int(c.sql("SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'dogpaddle pool worker'")) == 2
    c.assert_equal("st_audit", AUDIT_SQL, "st_audit-live")

    c.sql("UPDATE public.orders SET status = 'paid' WHERE id IN (11, 12, 13, 15, 22, 23, 25);")
    rng = random.Random(20261228)
    statuses = ["NULL", "'paid'", "'pending'", "'refunded'"]
    tiers = ["NULL", "'free'", "'gold'", "'vip'"]
    amounts = [
        "NULL", "0", "1.5", "-1.50",
        "99999999999999999999999999.123456", "-99999999999999999999999999.123450", "42.99",
    ]
    active_oids = [11, 12, 13, 14, 15, 22, 23, 24, 25]
    next_oid = 1000
    for _ in range(50):
        stmts = ["BEGIN;"]
        for _ in range(rng.randint(1, 5)):
            op = rng.randint(0, 9)
            if op <= 1:
                cid = rng.randint(1, 10)
                name = "NULL" if rng.random() < 0.2 else f"'cust_{cid}_{rng.randint(1, 4)}'"
                stmts.append(
                    f"INSERT INTO public.customers VALUES ({cid}, {name}, {rng.choice(tiers)}) "
                    "ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, tier = EXCLUDED.tier;"
                )
            elif op == 2:
                stmts.append(f"UPDATE public.customers SET tier = {rng.choice(tiers)} WHERE id = {rng.randint(1, 10)};")
            elif op == 3:
                stmts.append(f"DELETE FROM public.customers WHERE id = {rng.randint(1, 10)};")
            elif op <= 6:
                oid = next_oid
                next_oid += 1
                active_oids.append(oid)
                cid_sql = "NULL" if rng.random() < 0.15 else str(rng.randint(1, 12))
                stmts.append(f"INSERT INTO public.orders VALUES ({oid}, {cid_sql}, {rng.choice(statuses)}, {rng.choice(amounts)});")
            elif op <= 8 and active_oids:
                oid = rng.choice(active_oids)
                cid_sql = "NULL" if rng.random() < 0.15 else str(rng.randint(1, 12))
                stmts.append(
                    f"UPDATE public.orders SET customer_id = {cid_sql}, status = {rng.choice(statuses)}, "
                    f"amount = {rng.choice(amounts)} WHERE id = {oid};"
                )
            elif active_oids:
                oid = active_oids.pop(rng.randrange(len(active_oids)))
                stmts.append(f"DELETE FROM public.orders WHERE id = {oid};")
        stmts.append("ROLLBACK;" if rng.random() < 0.12 else "COMMIT;")
        c.sql("\n".join(stmts))

    active = {
        "sales_summary": SALES_SQL,
        "st_join3": JOIN3_SQL,
        "st_grp": GRP_SQL,
        "st_global": GLOBAL_SQL,
        "st_union": UNION_SQL,
        "st_distinct": DISTINCT_SQL,
        "st_bag": BAG_SQL,
        "st_audit": AUDIT_SQL,
    }
    c.catchup(list(active))
    for name, sql in active.items():
        c.assert_equal(name, sql, f"rand-{name}")
    print("  -> PASS (Decoder PID stable; 50 randomized multi-stmt txns matched 100%)")


def test_guards_ddl_fuse_refresh_and_observability(c: PgCluster) -> None:
    print("[5/6] Guard triggers, DDL invalidation fuse, refresh, and observability views...")
    for bad_dml in (
        "INSERT INTO public.st_bag VALUES ('hack', 1);",
        "UPDATE public.st_bag SET val = 999;",
        "DELETE FROM public.st_bag;",
        "TRUNCATE public.st_bag;",
    ):
        err = c.sql(bad_dml, expect_error=True)
        assert "cannot" in err, f"expected guard error for {bad_dml}: {err}"

    log_off = c.log_offset()
    c.sql("ALTER TABLE public.refunds DROP COLUMN reason;")
    status, last_err = c.sql(
        "SELECT status, COALESCE(last_error, '') FROM dogpaddle.views WHERE view_name = 'st_join3'"
    ).split("|", 1)
    assert status == "invalid" and "DDL" in last_err and "refunds" in last_err, (status, last_err)
    c.wait_until(
        lambda: "unmounted from pool worker" in c.log_since(log_off),
        timeout=10.0,
        err_msg="invalidated view was not unmounted from pool worker",
    )
    assert c.slot_count() == 1
    assert c.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'st_bag'") == "active"

    c.sql("SELECT dogpaddle.refresh_streaming_table('st_bag');")
    c.catchup("st_bag")
    c.assert_equal("st_bag", BAG_SQL, "st_bag-post-refresh")

    (
        sup_pid,
        dec_pid,
        pool_alive,
        pool_size,
        journal_bytes,
        disk_budget,
        workers_rss,
        mem_budget,
        active_cnt,
        invalid_cnt,
        wal_lsn,
    ) = c.sql(
        "SELECT supervisor_pid, decoder_pid, pool_workers_alive, worker_pool_size, "
        "journal_bytes, disk_budget_bytes, workers_rss_mb, memory_budget_mb, "
        "active_views, invalid_views, current_wal_lsn FROM dogpaddle.status()"
    ).split("|")
    assert int(sup_pid) > 0 and int(dec_pid) > 0, (sup_pid, dec_pid)
    assert int(pool_alive) == int(pool_size) and int(pool_size) == 2, (pool_alive, pool_size)
    assert int(journal_bytes) >= 0 and int(disk_budget) > 0, (journal_bytes, disk_budget)
    assert float(workers_rss) > 0 and int(mem_budget) > 0, (workers_rss, mem_budget)
    assert int(active_cnt) == 7 and int(invalid_cnt) == 1 and wal_lsn

    vs_cnt = int(
        c.sql(
            "SELECT count(*) FROM dogpaddle.view_status "
            "WHERE status = 'active' AND phase = 'streaming' AND progress_pct = 100 "
            "AND wal_lag_bytes IS NOT NULL AND lag_seconds IS NOT NULL "
            "AND worker_shard >= 0 AND write_mode IN ('keyed_upsert', 'bag_unnest') "
            "AND length(query_sql) > 0 AND array_length(source_tables, 1) >= 1"
        )
    )
    assert vs_cnt == 7, f"expected 7 active view_status rows with dashboard fields, got {vs_cnt}"

    tx_tot, dlt_tot, srcs, wmode, resync_sales = c.sql(
        "SELECT tx_applied_total, deltas_applied_total, array_to_string(source_tables, ','), write_mode, resync_count "
        "FROM dogpaddle.view_status WHERE view_name = 'sales_summary'"
    ).split("|")
    assert int(tx_tot) > 0 and int(dlt_tot) > 0, (tx_tot, dlt_tot)
    assert "customers" in srcs and "orders" in srcs, srcs
    assert wmode == "keyed_upsert", wmode
    # sales_summary saw 2 TRUNCATE public.orders; st_bag saw 1 refresh; st_distinct saw 0.
    assert int(resync_sales) == 2, resync_sales
    assert int(c.sql("SELECT resync_count FROM dogpaddle.view_status WHERE view_name = 'st_bag'")) == 1
    assert int(c.sql("SELECT resync_count FROM dogpaddle.view_status WHERE view_name = 'st_distinct'")) == 0

    # Read-your-own-writes sync barrier: insert a row and immediately verify via wait_for_sync.
    c.sql("INSERT INTO public.customers VALUES (9001, 'SyncCust', 'gold');")
    c.sql("INSERT INTO public.orders VALUES (9001, 9001, 'paid', 42.500000);")
    synced = c.sql("SELECT dogpaddle.wait_for_sync('sales_summary', 10000)")
    assert synced in ("t", "true"), f"expected wait_for_sync=true, got {synced}"
    c.assert_equal("sales_summary", SALES_SQL, "sales_summary-after-wait-for-sync")

    err_missing = c.sql("SELECT dogpaddle.wait_for_sync('no_such_view', 1000)", expect_error=True)
    assert "not found" in err_missing, err_missing
    err_invalid = c.sql("SELECT dogpaddle.wait_for_sync('st_join3', 1000)", expect_error=True)
    assert "invalid" in err_invalid, err_invalid

    # Least-privilege non-superuser role checks (M4.3 security hardening).
    c.sql("CREATE ROLE dp_app_user NOSUPERUSER LOGIN;")
    try:
        c.sql("GRANT SELECT ON public.sales_summary TO dp_app_user;")
        cnt_out = c.sql("SET ROLE dp_app_user; SELECT count(*) FROM public.sales_summary;").splitlines()[-1]
        assert int(cnt_out) > 0, cnt_out
        vs_phase = c.sql(
            "SET ROLE dp_app_user; "
            "SELECT phase || ':' || progress_pct FROM dogpaddle.view_status "
            "WHERE view_name = 'sales_summary';"
        ).splitlines()[-1]
        assert vs_phase == "streaming:100", vs_phase
        # Superuser sees non-null metadata (including last_error on invalid st_join3).
        vs_chk = lambda expr, where: c.sql(
            f"SELECT {expr} FROM dogpaddle.view_status WHERE {where}"
        )
        as_app = lambda expr, where: c.sql(
            f"SET ROLE dp_app_user; SELECT {expr} FROM dogpaddle.view_status WHERE {where};"
        ).splitlines()[-1]
        in_two = "view_name IN ('sales_summary', 'st_join3')"
        assert vs_chk("bool_and(query_sql IS NOT NULL AND source_tables IS NOT NULL)", in_two) in ("t", "true")
        assert vs_chk("last_error IS NOT NULL", "view_name = 'st_join3'") in ("t", "true")
        assert as_app("bool_and(query_sql IS NULL AND source_tables IS NULL AND last_error IS NULL)", in_two) in ("t", "true")
        c.sql("GRANT pg_read_all_stats TO dp_app_user;")
        assert as_app("bool_and(query_sql IS NOT NULL AND source_tables IS NOT NULL)", in_two) in ("t", "true")
        assert as_app("last_error IS NOT NULL", "view_name = 'st_join3'") in ("t", "true")
        c.sql("REVOKE pg_read_all_stats FROM dp_app_user;")
        synced_ns = c.sql(
            "SET ROLE dp_app_user; SELECT dogpaddle.wait_for_sync('sales_summary', 5000);"
        ).splitlines()[-1]
        assert synced_ns in ("t", "true"), synced_ns
        for denied_sql in (
            "SET ROLE dp_app_user; SELECT * FROM dogpaddle.views;",
            "SET ROLE dp_app_user; SELECT * FROM dogpaddle.status();",
            "SET ROLE dp_app_user; SELECT nextval('dogpaddle.views_view_id_seq');",
            "SET ROLE dp_app_user; SELECT dogpaddle.create_streaming_table('x', 'SELECT 1');",
            "SET ROLE dp_app_user; SELECT dogpaddle.drop_streaming_table('sales_summary');",
            "SET ROLE dp_app_user; SELECT dogpaddle.refresh_streaming_table('sales_summary');",
            "SET ROLE dp_app_user; SELECT dogpaddle.pause_streaming_table('sales_summary');",
            "SET ROLE dp_app_user; SELECT dogpaddle.resume_streaming_table('sales_summary');",
        ):
            err = c.sql(denied_sql, expect_error=True)
            assert "permission denied" in err, f"expected permission denied for {denied_sql}: {err}"

        # Even with direct DML/TRUNCATE grants on the target table, non-superuser cannot
        # bypass the guard triggers via dogpaddle.internal_apply.
        c.sql("GRANT INSERT, UPDATE, DELETE, TRUNCATE ON public.sales_summary TO dp_app_user;")
        err_guc = c.sql(
            "SET ROLE dp_app_user; SET dogpaddle.internal_apply = 'on';", expect_error=True
        )
        assert "permission denied" in err_guc, err_guc
        for blocked_sql in (
            "SET ROLE dp_app_user; DELETE FROM public.sales_summary;",
            "SET ROLE dp_app_user; TRUNCATE public.sales_summary;",
        ):
            err_blk = c.sql(blocked_sql, expect_error=True)
            assert "cannot " in err_blk, f"expected guard trigger error for {blocked_sql}: {err_blk}"
        c.sql("REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON public.sales_summary FROM dp_app_user;")

        # Smart DDL fuse: harmless ADD/DROP of unreferenced columns keeps view active;
        # breaking ALTER TYPE, RENAME TO, or SET SCHEMA trips invalid cleanly.
        c.sql("CREATE TABLE public.dp_ns_src (id INT PRIMARY KEY, v INT);")
        c.sql("ALTER TABLE public.dp_ns_src OWNER TO dp_app_user;")
        c.sql(
            "SELECT dogpaddle.create_streaming_table('dp_ns_mv', "
            "'SELECT id, v FROM public.dp_ns_src');"
        )
        c.catchup("dp_ns_mv")
        def _check_ns(expected_status: str, insert_sql: str | None = None, label: str = "") -> None:
            st = c.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'dp_ns_mv'")
            assert st == expected_status, f"{label}: expected {expected_status}, got {st}"
            if insert_sql:
                c.sql(insert_sql)
                assert c.sql("SELECT dogpaddle.wait_for_sync('dp_ns_mv', 10000)") in ("t", "true")
                c.assert_equal("dp_ns_mv", "SELECT id, v FROM public.dp_ns_src", label)

        c.sql("SET ROLE dp_app_user; ALTER TABLE public.dp_ns_src ADD COLUMN extra_json JSONB DEFAULT '{}'::jsonb;")
        _check_ns("active", "INSERT INTO public.dp_ns_src VALUES (1, 10, '{\"k\":1}'), (2, 20, '{\"k\":2}');", "post-add-col")
        c.sql("SET ROLE dp_app_user; ALTER TABLE public.dp_ns_src DROP COLUMN extra_json;")
        _check_ns("active", "INSERT INTO public.dp_ns_src VALUES (3, 30);", "post-drop-unused-col")
        c.sql("SET ROLE dp_app_user; ALTER TABLE public.dp_ns_src ALTER COLUMN v TYPE TEXT;")
        _check_ns("invalid", label="post-alter-type")
        full_err = c.sql("SELECT last_error FROM dogpaddle.views WHERE view_name = 'dp_ns_mv'")
        assert full_err and "dp_ns_src" in full_err, full_err
        err_wfs_ns = c.sql("SELECT dogpaddle.wait_for_sync('dp_ns_mv', 1000);", user="dp_app_user", expect_error=True)
        assert "invalid" in err_wfs_ns and full_err not in err_wfs_ns and "dp_ns_src" not in err_wfs_ns, err_wfs_ns
        c.sql("GRANT pg_read_all_stats TO dp_app_user;")
        err_wfs_mon = c.sql("SELECT dogpaddle.wait_for_sync('dp_ns_mv', 1000);", user="dp_app_user", expect_error=True)
        assert "invalid" in err_wfs_mon and "dp_ns_src" in err_wfs_mon, err_wfs_mon
        c.sql("REVOKE pg_read_all_stats FROM dp_app_user;")
        err_wfs_su = c.sql("SELECT dogpaddle.wait_for_sync('dp_ns_mv', 1000);", expect_error=True)
        assert "invalid" in err_wfs_su and "dp_ns_src" in err_wfs_su, err_wfs_su
        c.sql("SELECT dogpaddle.drop_streaming_table('dp_ns_mv');")
        c.wait_until(
            lambda: int(c.sql("SELECT count(*) FROM dogpaddle.views WHERE view_name = 'dp_ns_mv'")) == 0,
            err_msg="dp_ns_mv was not dropped",
        )
        c.sql("DROP TABLE public.dp_ns_src;")

        # OID-free RENAME TO and SET SCHEMA must also trip invalid cleanly.
        c.sql("CREATE SCHEMA dp_alt_ns;")
        for mv_name, ddl_sql in (
            ("dp_ren_mv", "ALTER TABLE public.dp_ren_src RENAME TO dp_ren_src_moved;"),
            ("dp_sch_mv", "ALTER TABLE public.dp_ren_src SET SCHEMA dp_alt_ns;"),
        ):
            c.sql("CREATE TABLE public.dp_ren_src (id INT PRIMARY KEY, v INT);")
            c.sql(
                f"SELECT dogpaddle.create_streaming_table('{mv_name}', "
                "'SELECT id, v FROM public.dp_ren_src');"
            )
            c.catchup(mv_name)
            c.sql(ddl_sql)
            assert c.sql(f"SELECT status FROM dogpaddle.views WHERE view_name = '{mv_name}'") == "invalid"
            c.sql(f"SELECT dogpaddle.drop_streaming_table('{mv_name}');")
            c.wait_until(
                lambda n=mv_name: int(c.sql(f"SELECT count(*) FROM dogpaddle.views WHERE view_name = '{n}'")) == 0,
                err_msg=f"{mv_name} was not dropped",
            )
            c.sql("DROP TABLE IF EXISTS public.dp_ren_src, public.dp_ren_src_moved, dp_alt_ns.dp_ren_src;")
        c.sql("DROP SCHEMA dp_alt_ns;")
    finally:
        c.sql("REVOKE ALL ON public.sales_summary FROM dp_app_user;")
        c.sql("DROP ROLE IF EXISTS dp_app_user;")
    print("  -> PASS (guards, smart DDL fuse, RENAME/SET SCHEMA, refresh, status()/view_status, wait_for_sync, non-superuser RBAC)")


def test_drop_lifecycle_and_fast_stop(c: PgCluster) -> None:
    print("[6/6] Partial drop keeps shared pipeline; drop last cleans everything + fast stop...")
    assert c.sql("SELECT dogpaddle.drop_streaming_table('st_audit')") == "t"
    c.wait_until(
        lambda: int(c.sql("SELECT count(*) FROM dogpaddle.views WHERE view_name = 'st_audit'")) == 0,
        err_msg="st_audit was not dropped",
    )
    assert c.sql("SELECT slot_name FROM pg_replication_slots") == c.slot_name
    assert c.sql("SELECT pubname FROM pg_publication WHERE pubname = 'dogpaddle_pub_shared'") == "dogpaddle_pub_shared"
    assert int(c.sql("SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'dogpaddle pool worker'")) == 2

    remaining = [
        "sales_summary", "st_join3", "st_grp", "st_global", "st_union", "st_distinct", "st_bag",
    ]
    for v in remaining:
        assert c.sql(f"SELECT dogpaddle.drop_streaming_table('{v}')") == "t"

    c.wait_all_cleaned()
    assert c.sql("SELECT to_regclass('public.sales_summary') IS NULL") in ("t", "true")
    assert not c.journal_dir.exists(), "journal dir not removed after last drop"
    c.fast_stop()
    print("  -> PASS (full cleanup + clean fast stop)")


def test_having_and_temporal_uuid(c: PgCluster) -> None:
    print("[5b/6] HAVING (grouped + global) and DATE/TIMESTAMP/TIMESTAMPTZ/UUID...")
    c.sql(
        """
        CREATE TABLE public.ev_typed (
            id UUID PRIMARY KEY,
            d DATE,
            ts TIMESTAMP,
            tstz TIMESTAMPTZ,
            grp TEXT,
            amt NUMERIC(12, 2)
        );
        """
    )
    views = {
        "st_hv_grp": (
            "SELECT grp, COUNT(*) AS cnt, SUM(amt) AS total FROM public.ev_typed "
            "GROUP BY grp HAVING COUNT(*) >= 2 AND SUM(amt) > 0"
        ),
        "st_hv_glob": "SELECT COUNT(*) AS cnt FROM public.ev_typed HAVING COUNT(*) > 0",
        "st_typed": "SELECT id, d, ts, tstz, grp FROM public.ev_typed WHERE d >= DATE '2026-01-01' OR d IS NULL",
        "st_typed_agg": (
            "SELECT d, COUNT(*) AS cnt, MIN(ts) AS min_ts, MAX(tstz) AS max_tstz "
            "FROM public.ev_typed GROUP BY d HAVING COUNT(*) >= 1"
        ),
    }
    names = _create_views(c, views)
    c.catchup(names)
    c.assert_equal("st_hv_glob", views["st_hv_glob"], "having-glob-empty")

    c.sql(
        """
        BEGIN;
        SET LOCAL TIME ZONE '+08:00';
        INSERT INTO public.ev_typed VALUES
            ('11111111-1111-1111-1111-111111111111', '2026-03-01', '2026-03-01 10:00:00.1234', '2026-03-01 18:00:00+08', 'a', 10.50),
            ('22222222-2222-2222-2222-222222222222', '1969-12-31', '1969-12-31 23:59:59.5', '2026-03-01 05:30:00-05:30', 'a', -2.00),
            ('33333333-3333-3333-3333-333333333333', NULL, NULL, NULL, 'b', 5.00);
        COMMIT;
        """
    )
    _verify_views(c, views, "m3-init")

    c.sql(
        """
        BEGIN;
        SET LOCAL TIME ZONE '-05:00';
        UPDATE public.ev_typed SET amt = -20.00 WHERE id = '11111111-1111-1111-1111-111111111111';
        INSERT INTO public.ev_typed VALUES
            ('44444444-4444-4444-4444-444444444444', '2026-03-01', '2026-03-02 00:00:01', '2026-03-02 01:00:00-05', 'b', 7.25);
        COMMIT;
        """
    )
    _verify_views(c, views, "m3-upd")

    c.sql("TRUNCATE public.ev_typed;")
    _verify_views(c, views, "m3-trunc")
    _drop_views(c, names, "M3")
    print("  -> PASS (HAVING grouped/global, DATE/TIMESTAMP/TIMESTAMPTZ multi-TZ, UUID)")


def test_m4_1_sql_extensions(c: PgCluster) -> None:
    print("[5c/6] M4.1 SQL (CTEs, FROM subquery, RIGHT/FULL JOIN, IN/LIKE, scalar funcs)...")
    c.sql(
        """
        CREATE TABLE public.m4_left (id INT PRIMARY KEY, k INT, label TEXT, ts TIMESTAMP);
        CREATE TABLE public.m4_right (id INT PRIMARY KEY, k INT, score NUMERIC(10, 2));
        INSERT INTO public.m4_left VALUES
            (1, 10, 'Alpha_1', '2026-05-17 14:35:42.5'),
            (2, 20, 'beta%2', '2026-01-15 08:00:00'),
            (3, NULL, NULL, NULL);
        INSERT INTO public.m4_right VALUES
            (100, 10, 5.50), (101, 10, 5.50), (102, 30, 12.00), (103, NULL, 1.00);
        """
    )
    views = {
        "st_m4_cte": (
            "WITH base AS (SELECT id, k, LOWER(label) AS llabel FROM public.m4_left WHERE k IN (10, 20, 30)), "
            "enriched AS (SELECT b1.id, b1.llabel, b2.k FROM base b1 INNER JOIN base b2 ON b1.id = b2.id) "
            "SELECT e.id, e.llabel, s.score FROM enriched e "
            "INNER JOIN (SELECT k, SUM(score) AS score FROM public.m4_right GROUP BY k) s ON e.k = s.k"
        ),
        "st_m4_rjoin": (
            "SELECT l.id AS lid, r.id AS rid, r.k FROM public.m4_left l "
            "RIGHT JOIN public.m4_right r ON l.k = r.k"
        ),
        "st_m4_fjoin": (
            "SELECT l.id AS lid, r.id AS rid, l.k AS lk, r.k AS rk FROM public.m4_left l "
            "FULL OUTER JOIN public.m4_right r ON l.k = r.k"
        ),
        "st_m4_dist_u": (
            "SELECT k, COUNT(DISTINCT score) AS cd, SUM(DISTINCT score) AS sd, AVG(DISTINCT score) AS ad "
            "FROM public.m4_right GROUP BY k "
            "UNION "
            "SELECT k, 0::bigint AS cd, NULL::numeric AS sd, NULL::numeric AS ad FROM public.m4_left WHERE k NOT IN (10, 99)"
        ),
        "st_m4_exprs": (
            "SELECT id, UPPER(label) AS up, CHAR_LENGTH(label) AS clen, SUBSTRING(label FROM 2 FOR 4) AS sub, "
            "DATE_TRUNC('month', ts) AS dm, EXTRACT(dow FROM ts) AS dow "
            "FROM public.m4_left "
            "WHERE (id BETWEEN 1 AND 10) AND (label LIKE 'A%' OR label LIKE '%\\%%' OR label IS NULL)"
        ),
    }
    names = _create_views(c, views)
    _verify_views(c, views, "m4-init")
    c.sql(
        """
        INSERT INTO public.m4_left VALUES (4, 30, 'Gamma', '1969-12-31 23:59:59.5');
        UPDATE public.m4_right SET score = 8.25 WHERE id = 101;
        DELETE FROM public.m4_left WHERE id = 1;
        """
    )
    _verify_views(c, views, "m4-mut")
    _drop_views(c, names, "M4.1")
    print("  -> PASS (CTEs, FROM subquery, RIGHT/FULL JOIN, DISTINCT aggs, UNION, IN/BETWEEN/LIKE, scalar funcs)")


def _verify_exact_text(
    c: PgCluster,
    view_name: str,
    query_sql: str,
    label: str,
    skip_text_cols: set[str] | None = None,
) -> None:
    skip = skip_text_cols or set()
    cols = [
        line.strip()
        for line in c.sql(
            f"SELECT attname FROM pg_attribute "
            f"WHERE attrelid = 'public.{view_name}'::regclass AND attnum > 0 AND NOT attisdropped "
            f"ORDER BY attnum"
        ).splitlines()
        if line.strip()
    ]
    cast_expr = ", ".join(f'"{col}"' if col in skip else f'"{col}"::text' for col in cols)
    diff = c.sql(
        f"""
        SELECT count(*) FROM (
            (SELECT {cast_expr} FROM public.{view_name} EXCEPT ALL
             SELECT {cast_expr} FROM ({query_sql}) _ref)
            UNION ALL
            (SELECT {cast_expr} FROM ({query_sql}) _ref EXCEPT ALL
             SELECT {cast_expr} FROM public.{view_name})
        ) d
        """
    )
    if diff != "0":
        got = c.sql(f"SELECT {cast_expr} FROM public.{view_name} ORDER BY 1, 2")
        exp = c.sql(f"SELECT {cast_expr} FROM ({query_sql}) _ref ORDER BY 1, 2")
        raise AssertionError(
            f"[{label}] {view_name} exact ::text mismatch (diff={diff}):\nGOT:\n{got}\nEXP:\n{exp}"
        )


def test_numeric_full_pg18_semantics(c: PgCluster) -> None:
    print("[Correctness] Testing full PG 18 NUMERIC semantics (dscale, div, typmod, int cast, keys, conflict fuse)...")
    c.sql(
        """
        CREATE TABLE public.t_num_fin (
            id INT PRIMARY KEY,
            grp NUMERIC,
            amt NUMERIC(20, 6),
            raw_num NUMERIC
        );
        CREATE TABLE public.t_num_dim (
            k NUMERIC PRIMARY KEY,
            label TEXT
        );
        INSERT INTO public.t_num_dim VALUES (1.0, 'one'), (2.00, 'two');
        INSERT INTO public.t_num_fin VALUES
            (1, 1.0000, 4000000000000.000000, 1.0000),
            (2, 1.0000, 0.000000,             1.0000),
            (3, 2.00,   -1.235000,            -1.235),
            (4, 2.00,   0.500000,             -125),
            (5, 3.00,   2.500000,             -0.5),
            (6, 3.00,   0.000000,             2.5);
        """
    )
    all_views = {
        "st_num_expr": (
            "SELECT id, amt / 3 AS q_div, (amt + 0.00::numeric) * 1.00::numeric AS chain_mul, "
            "(amt / 3)::numeric(20, 2) AS rounded, (amt / 3)::int8 AS rounded_i8, "
            "raw_num::numeric(5, -1) AS neg_scale, raw_num::int4 AS ri4 "
            "FROM public.t_num_fin"
        ),
        "st_num_grp_exact": (
            "SELECT grp, SUM(amt) AS s_amt, AVG(amt) AS a_amt, COUNT(*) AS cnt "
            "FROM public.t_num_fin GROUP BY grp"
        ),
        "st_num_grp_dist": (
            "SELECT grp, grp / 3 AS grp_div, COUNT(*) AS cnt, COUNT(DISTINCT raw_num) AS cd, "
            "SUM(DISTINCT raw_num) AS sd, AVG(DISTINCT raw_num) AS ad, "
            "MIN(raw_num) AS mn, MAX(raw_num) AS mx "
            "FROM public.t_num_fin GROUP BY grp"
        ),
        "st_num_distinct": "SELECT DISTINCT raw_num FROM public.t_num_fin",
        "st_num_join": (
            "SELECT f.id, f.raw_num, d.k, d.label "
            "FROM public.t_num_fin f JOIN public.t_num_dim d ON f.raw_num = d.k"
        ),
        "st_num_bag": "SELECT raw_num FROM public.t_num_fin",
    }
    names = _create_views(c, all_views)
    _verify_views(c, all_views, "num-init")
    for name, qsql in all_views.items():
        _verify_exact_text(c, name, qsql, "num-init-text", None)
    assert c.sql("SELECT q_div::text FROM public.st_num_expr WHERE id = 1") == "1333333333333.333333"
    assert c.sql("SELECT q_div::text FROM public.st_num_expr WHERE id = 2") == "0." + "0" * 20
    assert c.sql("SELECT count(*)::text FROM public.st_num_distinct WHERE raw_num = 1") == "1"
    assert c.sql("SELECT raw_num::text FROM public.st_num_distinct WHERE raw_num = 1") == "1.0000"
    assert c.sql("SELECT grp::text FROM public.st_num_grp_exact WHERE grp = 1") == "1.0000"
    assert c.sql("SELECT k::text FROM public.st_num_join WHERE id = 1") == "1.0"
    assert c.sql("SELECT raw_num::text FROM public.st_num_join WHERE id = 1") == "1.0000"

    # Atomic scale change across all rows of group 1 keeps uniform representation without conflict.
    c.sql("UPDATE public.t_num_fin SET grp = 1.00, raw_num = 1.00 WHERE id IN (1, 2);")
    _verify_views(c, all_views, "num-mut1")
    for name, qsql in all_views.items():
        _verify_exact_text(c, name, qsql, "num-mut1-text", None)
    assert c.sql("SELECT raw_num::text FROM public.st_num_distinct WHERE raw_num = 1") == "1.00"
    assert c.sql("SELECT raw_num::text FROM public.st_num_join WHERE id = 1") == "1.00"
    assert c.sql("SELECT k::text FROM public.st_num_join WHERE id = 1") == "1.0"
    assert c.sql("SELECT grp::text FROM public.st_num_grp_exact WHERE grp = 1") == "1.00"

    # Introducing a conflicting scale in the same live group fails closed to status='invalid'.
    c.sql("INSERT INTO public.t_num_fin VALUES (7, 1.0, 0.00, 1.0);")
    for vname in ("st_num_grp_exact", "st_num_grp_dist", "st_num_distinct"):
        c.wait_until(
            lambda vn=vname: c.sql(f"SELECT status FROM dogpaddle.views WHERE view_name = '{vn}'") == "invalid",
            timeout=15.0,
            err_msg=f"{vname} did not transition to invalid on representation conflict",
        )
        err = c.sql(f"SELECT last_error FROM dogpaddle.views WHERE view_name = '{vname}'")
        assert "representation conflict" in err, f"{vname}: {err}"
    c.catchup(["st_num_expr", "st_num_join", "st_num_bag"])
    for vname in ("st_num_expr", "st_num_join", "st_num_bag"):
        c.assert_equal(vname, all_views[vname], f"num-conflict-survive-{vname}")

    _drop_views(c, names, "NUMERIC")
    print("  -> PASS (exact dscale, select_div_scale, numeric(p,s), ::int4/8, 1.0=1.00 join, repr conflict invalid)")


def test_phase_c_financial_sql_and_topk(c: PgCluster) -> None:
    print("[Correctness] Testing Phase C (FILTER, BOOL_OR/AND, 7 scalar funcs, C text MIN/MAX, Top-K)...")
    c.sql(
        """
        CREATE TABLE public.fin_tx (
            id INT PRIMARY KEY,
            acct TEXT,
            status TEXT,
            amt NUMERIC(14, 2),
            flag BOOL,
            note TEXT
        );
        CREATE TABLE public.fin_bag (
            tag TEXT,
            score INT
        );
        ALTER TABLE public.fin_bag REPLICA IDENTITY FULL;
        INSERT INTO public.fin_tx VALUES
            (1, 'a', 'paid',    125.50, true,  '  ok  '),
            (2, 'a', 'void',    0.00,   NULL,  'xxbadxx'),
            (3, 'b', 'paid',    200.00, false, E' \t tab \t '),
            (4, 'b', 'paid',    -50.25, true,  'note_b'),
            (5, 'c', 'void',    10.00,  NULL,  NULL),
            (6, 'd', 'paid',    75.00,  true,  'zeta');
        INSERT INTO public.fin_bag VALUES
            ('a', 100), ('a', 100), ('a', 100),
            ('b', 90),  ('b', 90),
            ('c', 80);
        """
    )
    views = {
        "st_c_filter_bool": (
            "SELECT acct, "
            "COUNT(*) FILTER (WHERE status = 'paid') AS paid_cnt, "
            "SUM(amt) FILTER (WHERE status = 'paid') AS paid_sum, "
            "SUM((100 / NULLIF(amt, 0))::numeric(14, 2)) FILTER (WHERE amt <> 0) AS inv_sum, "
            "BOOL_OR(flag) AS any_flag, "
            "BOOL_AND(flag) AS all_flag, "
            "EVERY(flag) AS every_flag, "
            "MIN(note) AS min_note, "
            "MAX(note) AS max_note "
            "FROM public.fin_tx GROUP BY acct"
        ),
        "st_c_scalars": (
            "SELECT id, "
            "ROUND(amt) AS r0, ROUND(amt, 1) AS r1, ROUND(amt, -1) AS rn1, "
            "ABS(amt) AS aamt, NULLIF(amt, 0) AS namt, "
            "BTRIM(note) AS bt1, BTRIM(note, 'x') AS bt2, LTRIM(note) AS lt1, RTRIM(note) AS rt1, "
            "GREATEST(amt, 0, -10) AS gr, LEAST(amt, 100) AS ls, "
            "CONCAT_WS('|', acct, status, amt, flag, NULL) AS cws "
            "FROM public.fin_tx"
        ),
        "st_c_topk_grp": (
            "SELECT acct, "
            "SUM(amt) FILTER (WHERE status = 'paid') AS paid_total, "
            "BOOL_OR(flag) AS any_flag "
            "FROM public.fin_tx GROUP BY acct "
            "ORDER BY paid_total DESC NULLS LAST, acct ASC LIMIT 2"
        ),
        "st_c_topk_junk": (
            "SELECT id, acct FROM public.fin_tx "
            "ORDER BY ABS(amt) DESC, id ASC LIMIT 3 OFFSET 1"
        ),
        "st_c_topk_bag0": (
            "SELECT tag, score FROM public.fin_bag ORDER BY score DESC, tag ASC LIMIT 2 OFFSET 0"
        ),
        "st_c_topk_bag2": (
            "SELECT tag, score FROM public.fin_bag ORDER BY score DESC, tag ASC LIMIT 2 OFFSET 2"
        ),
    }
    names = _create_views(c, views)
    _verify_views(c, views, "phase-c-init")

    # Mutate: evict rank #1, flip booleans/status, add high row, and retract bag duplicates.
    c.sql(
        """
        BEGIN;
        DELETE FROM public.fin_tx WHERE id = 3;
        UPDATE public.fin_tx SET status = 'paid', amt = 300.00, flag = true WHERE id = 5;
        UPDATE public.fin_tx SET flag = false WHERE id = 6;
        INSERT INTO public.fin_tx VALUES (7, 'e', 'paid', -125.00, false, '  new  ');
        DELETE FROM public.fin_bag WHERE ctid IN (
            SELECT ctid FROM public.fin_bag WHERE tag = 'a' LIMIT 2
        );
        COMMIT;
        """
    )
    _verify_views(c, views, "phase-c-mut")
    _drop_views(c, names, "Phase C")
    print("  -> PASS (FILTER short-circuit, BOOL_OR/AND/EVERY, 7 scalar funcs, C text MIN/MAX, unique/bag Top-K)")


def test_cascading_streaming_tables(c: PgCluster) -> None:
    print("[Correctness] Testing Phase D multi-layer WAL-cascading DAG...")
    c.sql(
        """
        CREATE TABLE public.dag_orders (
            id BIGINT PRIMARY KEY,
            region TEXT,
            cat TEXT NOT NULL,
            status TEXT NOT NULL,
            amt NUMERIC(12, 2) NOT NULL
        );
        INSERT INTO public.dag_orders VALUES
            (1, 'east', 'books', 'paid', 100.00),
            (2, 'east', 'music', 'paid', 50.00),
            (3, 'west', 'books', 'paid', 120.00),
            (4, 'north', 'games', 'pending', 999.00),
            (5, NULL, 'books', 'paid', 40.00);
        """
    )
    v1_sql = "SELECT id, region, cat, amt FROM public.dag_orders WHERE status = 'paid'"
    v2_reg_sql = "SELECT region, COUNT(*) AS cnt, SUM(amt) AS total FROM public.dag_v1_paid GROUP BY region"
    v2_cat_sql = "SELECT cat, SUM(amt) AS total FROM public.dag_v1_paid GROUP BY cat"
    v3_top_sql = "SELECT region, total FROM public.dag_v2_reg ORDER BY total DESC, region ASC NULLS LAST LIMIT 2"
    v4_dia_sql = (
        "SELECT o.id, o.region, r.total AS region_total "
        "FROM public.dag_orders o "
        "JOIN public.dag_v2_reg r ON o.region = r.region"
    )
    ref_v1 = "SELECT id, region, cat, amt FROM public.dag_orders WHERE status = 'paid'"
    ref_v2_reg = f"SELECT region, COUNT(*) AS cnt, SUM(amt) AS total FROM ({ref_v1}) v1 GROUP BY region"
    ref_v2_cat = f"SELECT cat, SUM(amt) AS total FROM ({ref_v1}) v1 GROUP BY cat"
    ref_v3_top = f"SELECT region, total FROM ({ref_v2_reg}) v2 ORDER BY total DESC, region ASC NULLS LAST LIMIT 2"
    ref_v4_dia = f"SELECT o.id, o.region, r.total AS region_total FROM public.dag_orders o JOIN ({ref_v2_reg}) r ON o.region = r.region"

    c.sql(f"SELECT dogpaddle.create_streaming_table('dag_v1_paid', $q${v1_sql}$q$)")
    c.wait_active("dag_v1_paid")
    assert c.sql("SELECT relreplident FROM pg_class WHERE oid = 'public.dag_v1_paid'::regclass") == "d"
    assert c.sql("SELECT count(*) FROM pg_constraint WHERE conrelid = 'public.dag_v1_paid'::regclass AND contype = 'p'") == "1"

    c.sql(f"SELECT dogpaddle.create_streaming_table('dag_v2_reg', $q${v2_reg_sql}$q$)")
    c.sql(f"SELECT dogpaddle.create_streaming_table('dag_v2_cat', $q${v2_cat_sql}$q$)")
    c.wait_active("dag_v2_reg")
    c.wait_active("dag_v2_cat")
    # PK-backed dag_v1_paid and NOT NULL GROUP BY dag_v2_cat stay on 'd'; nullable GROUP BY dag_v2_reg has no PK.
    assert c.sql("SELECT count(*) FROM pg_constraint WHERE conrelid = 'public.dag_v2_cat'::regclass AND contype = 'p'") == "1"
    assert c.sql("SELECT relreplident FROM pg_class WHERE oid = 'public.dag_v1_paid'::regclass") == "d"
    assert c.sql("SELECT relreplident FROM pg_class WHERE oid = 'public.dag_v2_cat'::regclass") == "d"
    assert c.sql("SELECT relreplident FROM pg_class WHERE oid = 'public.dag_v2_reg'::regclass") == "d"

    c.sql(f"SELECT dogpaddle.create_streaming_table('dag_v3_top', $q${v3_top_sql}$q$)")
    c.sql(f"SELECT dogpaddle.create_streaming_table('dag_v4_dia', $q${v4_dia_sql}$q$)")
    c.wait_active("dag_v3_top")
    c.wait_active("dag_v4_dia")
    assert c.sql("SELECT relreplident FROM pg_class WHERE oid = 'public.dag_v2_reg'::regclass") == "f"
    assert c.sql("SELECT relreplident FROM pg_class WHERE oid = 'public.dag_v3_top'::regclass") == "d"

    def assert_all(label: str) -> None:
        assert c.sql("SELECT dogpaddle.wait_for_sync('dag_v3_top', 15000)") in ("t", "true")
        assert c.sql("SELECT dogpaddle.wait_for_sync('dag_v4_dia', 15000)") in ("t", "true")
        assert c.sql("SELECT dogpaddle.wait_for_sync('dag_v2_cat', 15000)") in ("t", "true")
        c.assert_equal("dag_v1_paid", ref_v1, f"{label}-v1")
        c.assert_equal("dag_v2_reg", ref_v2_reg, f"{label}-v2-reg")
        c.assert_equal("dag_v2_cat", ref_v2_cat, f"{label}-v2-cat")
        c.assert_equal("dag_v3_top", ref_v3_top, f"{label}-v3-top")
        c.assert_equal("dag_v4_dia", ref_v4_dia, f"{label}-v4-dia")

    assert_all("dag-init")

    c.sql(
        """
        BEGIN;
        UPDATE public.dag_orders SET status = 'paid', amt = 200.00 WHERE id = 4;
        UPDATE public.dag_orders SET region = 'west', amt = 80.50 WHERE id = 2;
        INSERT INTO public.dag_orders VALUES (6, 'east', 'games', 'paid', 30.00);
        DELETE FROM public.dag_orders WHERE id = 5;
        COMMIT;
        """
    )
    assert_all("dag-dml")

    # Upstream refresh uses DELETE+INSERT (no TRUNCATE), so downstreams stay active.
    assert c.sql("SELECT dogpaddle.refresh_streaming_table('dag_v1_paid')") == "t"
    c.wait_active("dag_v1_paid")
    assert_all("dag-after-refresh")
    for name in ("dag_v2_reg", "dag_v2_cat", "dag_v3_top", "dag_v4_dia"):
        resyncs = int(c.sql(f"SELECT resync_count FROM dogpaddle.views WHERE view_name = '{name}'"))
        assert resyncs == 0, f"{name} should not resync on upstream refresh, got {resyncs}"

    # Pausing upstream causes downstream wait_for_sync to fail fast.
    assert c.sql("SELECT dogpaddle.pause_streaming_table('dag_v1_paid')") == "t"
    err_pause = c.sql("SELECT dogpaddle.wait_for_sync('dag_v3_top', 2000)", expect_error=True)
    assert "dag_v1_paid" in err_pause and "paused" in err_pause, err_pause
    assert c.sql("SELECT dogpaddle.resume_streaming_table('dag_v1_paid')") == "t"
    c.wait_active("dag_v1_paid")
    assert_all("dag-after-resume")

    # DROP RESTRICT guard prevents dropping upstream while dependents remain.
    err_drop = c.sql("SELECT dogpaddle.drop_streaming_table('dag_v1_paid')", expect_error=True)
    assert "dag_v2_reg" in err_drop and "drop dependents first" in err_drop, err_drop

    _drop_views(c, ["dag_v3_top", "dag_v4_dia", "dag_v2_cat"], "DAG leaves")
    c.wait_until(
        lambda: c.sql("SELECT relreplident FROM pg_class WHERE oid = 'public.dag_v2_reg'::regclass") == "d",
        timeout=10.0,
        err_msg="expected dag_v2_reg relreplident reset to 'd' once dependents dropped",
    )
    _drop_views(c, ["dag_v2_reg"], "DAG mid")
    assert c.sql("SELECT relreplident FROM pg_class WHERE oid = 'public.dag_v1_paid'::regclass") == "d"
    _drop_views(c, ["dag_v1_paid"], "DAG root")
    c.sql("DROP TABLE public.dag_orders;")

    # DDL invalidation cascades transitively down the DAG.
    c.sql("CREATE TABLE public.dag_ddl_src (id INT PRIMARY KEY, v INT NOT NULL);")
    c.sql("SELECT dogpaddle.create_streaming_table('dag_ddl_v1', 'SELECT id, v FROM public.dag_ddl_src');")
    c.wait_active("dag_ddl_v1")
    c.sql("SELECT dogpaddle.create_streaming_table('dag_ddl_v2', 'SELECT id, v FROM public.dag_ddl_v1');")
    c.wait_active("dag_ddl_v2")
    c.sql("ALTER TABLE public.dag_ddl_src ALTER COLUMN v TYPE TEXT;")
    assert c.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'dag_ddl_v1'") == "invalid"
    assert c.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'dag_ddl_v2'") == "invalid"
    err_inv = c.sql(
        "SELECT dogpaddle.create_streaming_table('dag_ddl_v3', 'SELECT id, v FROM public.dag_ddl_v1')",
        expect_error=True,
    )
    assert "invalid" in err_inv, err_inv
    _drop_views(c, ["dag_ddl_v2", "dag_ddl_v1"], "DAG ddl cleanup")
    c.sql("DROP TABLE public.dag_ddl_src;")
    # Dropping NOT NULL on a column supporting a derived GROUP BY PRIMARY KEY must invalidate cleanly.
    c.sql("CREATE TABLE public.dag_nn_src (id INT PRIMARY KEY, grp TEXT NOT NULL, v INT NOT NULL);")
    c.sql("SELECT dogpaddle.create_streaming_table('dag_nn_v1', 'SELECT grp, SUM(v) AS s FROM public.dag_nn_src GROUP BY grp');")
    c.wait_active("dag_nn_v1")
    assert c.sql("SELECT count(*) FROM pg_constraint WHERE conrelid = 'public.dag_nn_v1'::regclass AND contype = 'p'") == "1"
    c.sql("ALTER TABLE public.dag_nn_src ALTER COLUMN grp DROP NOT NULL;")
    assert c.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'dag_nn_v1'") == "invalid"
    _drop_views(c, ["dag_nn_v1"], "DAG nn cleanup")
    c.sql("DROP TABLE public.dag_nn_src;")
    print("  -> PASS (3-layer chain, fan-out, diamond, refresh/pause/DROP guard, RI auto-toggle, NOT NULL GROUP BY PK + DROP NOT NULL fuse, DDL cascade)")


def _run_query_matrix(
    c: PgCluster,
    queries: dict[str, str],
    dml_sql: str,
    label: str,
    bad_sqls: list[str] = (),
) -> None:
    for q in bad_sqls:
        c.sql(f"SELECT dogpaddle.create_streaming_table('st_{label}_bad', $q${q}$q$)", expect_error=True)
    for name, q in queries.items():
        c.sql(f"SELECT dogpaddle.create_streaming_table('{name}', $q${q}$q$)")
    for name in queries:
        c.wait_active(name)
    for name, q in queries.items():
        c.assert_equal(f"public.{name}", q, f"{label}-init-{name}")
    c.sql(dml_sql)
    c.catchup(list(queries))
    for name, q in queries.items():
        c.assert_equal(f"public.{name}", q, f"{label}-dml-{name}")
    _drop_views(c, list(queries), f"{label} cleanup")


def test_partitioned_topk(c: PgCluster) -> None:
    print("[P1-1] Partitioned Top-K (ROW_NUMBER() OVER ...) semantics & fail-closed guards...")
    c.sql(
        """
        CREATE TABLE public.ptopk_events (
            id BIGINT PRIMARY KEY,
            grp TEXT,
            num_grp NUMERIC(10, 2),
            score INT NOT NULL,
            label TEXT COLLATE "C" NOT NULL
        );
        INSERT INTO public.ptopk_events VALUES
            (1, 'a', 1.0,  10, 'z'),
            (2, 'a', 1.00, 30, 'm'),
            (3, 'a', 1.0,  20, 'b'),
            (4, 'b', 2.0,  50, 'c'),
            (5, 'b', 2.00, 50, 'a'),
            (6, 'b', 2.0,  40, 'd'),
            (7, NULL, NULL, 100, 'x'),
            (8, NULL, NULL, 90, 'y'),
            (9, NULL, NULL, 80, 'w');
        CREATE TABLE public.ptopk_bag (grp TEXT, score INT NOT NULL);
        ALTER TABLE public.ptopk_bag REPLICA IDENTITY FULL;
        INSERT INTO public.ptopk_bag VALUES ('p', 100), ('p', 100), ('p', 80), ('q', 50);
        """
    )
    wrap = lambda expr, tail="WHERE rn <= 2": (
        f"SELECT * FROM (SELECT id, {expr} AS rn FROM public.ptopk_events) s {tail}"
    )
    bad_queries = [
        wrap("ROW_NUMBER() OVER (PARTITION BY grp)"),
        wrap("ROW_NUMBER() OVER (PARTITION BY grp ORDER BY grp COLLATE \"en_US.utf8\")"),
        wrap("SUM(score) OVER (ORDER BY id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW)"),
        wrap("SUM(score) OVER (ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)"),
        wrap("SUM(score) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW)"),
        wrap("NTILE(4) OVER (ORDER BY id)"),
        wrap("FIRST_VALUE(score) OVER (PARTITION BY grp)"),
        wrap("SUM(score::float8) OVER (ORDER BY id)"),
    ]
    rn_q = lambda outer, inner, cond, src="public.ptopk_events", tail="": (
        f"SELECT {outer} FROM (SELECT {inner} FROM {src}{tail}) s WHERE {cond}"
    )
    rn_ev = "ROW_NUMBER() OVER (PARTITION BY grp ORDER BY score DESC, id ASC) AS rn"
    queries = {
        "pt_subq": rn_q("id, grp, score, rn", f"id, grp, score, {rn_ev}", "rn <= 2"),
        "pt_cte": (
            f"WITH ranked AS (SELECT id, grp, score, {rn_ev} FROM public.ptopk_events) "
            "SELECT id, grp, score FROM ranked WHERE rn = 1"
        ),
        "pt_mid": rn_q(
            "rn, id, grp, score",
            "ROW_NUMBER() OVER (PARTITION BY grp ORDER BY score DESC, label ASC, id ASC) AS rn, id, grp, score",
            "rn BETWEEN 2 AND 3 AND score > 0",
        ),
        "pt_agg": rn_q(
            "num_grp, grp, total, rn",
            "num_grp, grp, SUM(score) AS total, ROW_NUMBER() OVER (PARTITION BY num_grp ORDER BY SUM(score) DESC, grp ASC) AS rn",
            "rn <= 2",
            tail=" GROUP BY num_grp, grp",
        ),
        "pt_glob": rn_q("id, score, rn", "id, score, ROW_NUMBER() OVER (ORDER BY score DESC, id ASC) AS rn", "rn <= 3"),
        "pt_bag": rn_q("grp, score, rn", "grp, score, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY score DESC) AS rn", "rn <= 2", "public.ptopk_bag"),
    }
    _run_query_matrix(
        c,
        queries,
        """
        INSERT INTO public.ptopk_events VALUES (10, 'a', 1.00, 99, 'aa'), (11, 'c', 1.0, 25, 'cc');
        UPDATE public.ptopk_events SET grp = 'b', num_grp = 2.00, score = 77 WHERE id = 1;
        DELETE FROM public.ptopk_events WHERE id IN (7, 8, 9, 4);
        INSERT INTO public.ptopk_bag VALUES ('p', 120), ('q', 60);
        DELETE FROM public.ptopk_bag WHERE grp = 'p' AND score = 100;
        """,
        "ptopk",
        bad_queries,
    )
    c.sql("DROP TABLE public.ptopk_events, public.ptopk_bag;")
    print("  -> PASS (subquery/CTE, BETWEEN/offset, residual filter, GROUP BY, NUMERIC/NULL/C-text, global, bag, fail-closed)")


def test_jsonb_semantics(c: PgCluster) -> None:
    print("[P2-2] JSONB type, exact NUMERIC keys, operators, functions, casts, TOAST & fail-closed...")
    big_pad = "j" * 4500
    c.sql(
        f"""
        CREATE TABLE public.jb_events (
            id BIGINT PRIMARY KEY,
            k JSONB,
            payload JSONB NOT NULL,
            note TEXT NOT NULL
        );
        INSERT INTO public.jb_events VALUES
            (1, '{{"amount": 100000000000000000.00}}', '{{"amt": "12.50", "cnt": 3, "ok": true, "tags": ["a", "b"], "nested": {{"x": null, "y": "hi"}}, "pad": "{big_pad}"}}', 'init1'),
            (2, '{{"amount": 100000000000000000.00}}', '{{"amt": "7.25", "cnt": 0, "ok": false, "tags": ["b", "c"], "nested": {{"x": 9, "y": "yo"}}}}', 'init2'),
            (3, NULL, '{{"amt": null, "tags": [], "z": null}}', 'init3');
        CREATE TABLE public.jb_bag (val JSONB NOT NULL);
        ALTER TABLE public.jb_bag REPLICA IDENTITY FULL;
        INSERT INTO public.jb_bag VALUES ('{{"n": 1.0}}'), ('{{"n": 1.00}}'), ('{{"n": 2}}');
        CREATE TABLE public.jb_dim (dk JSONB PRIMARY KEY, label TEXT NOT NULL);
        INSERT INTO public.jb_dim VALUES ('{{"amount": 100000000000000000}}', 'big'), ('{{"n": 2}}', 'two');
        CREATE TABLE public.jb_old (id INT PRIMARY KEY, j JSON NOT NULL);
        """
    )
    bad_sqls = [
        "SELECT id, j FROM public.jb_old",
        "SELECT id, jsonb_each(payload) FROM public.jb_events",
        "SELECT id, jsonb_array_elements(payload->'tags') FROM public.jb_events",
        "SELECT id FROM public.jb_events WHERE payload @? '$.amt'",
        "SELECT id, to_jsonb(now()) AS tj FROM public.jb_events",
        "SELECT id, payload FROM public.jb_events ORDER BY payload LIMIT 2",
    ]
    queries = {
        "jb_ext": (
            "SELECT id, payload->'nested'->'x' AS x_jb, payload->>'nested' AS n_txt, "
            "payload#>'{tags, -1}' AS last_tag, payload#>>'{nested, y}' AS y_txt, "
            "jsonb_extract_path(payload, 'nested', 'x') AS ep_jb, "
            "jsonb_extract_path_text(payload, 'nested', 'y') AS ep_txt, "
            "(payload->>'amt')::numeric AS amt, (payload->'cnt')::int4 AS cnt, "
            "(payload->'ok')::bool AS ok, to_jsonb(note) AS note_jb, "
            "jsonb_typeof(payload->'ok') AS ok_ty, "
            "jsonb_array_length(payload->'tags') AS tlen, "
            "jsonb_strip_nulls(payload->'nested') AS stripped "
            "FROM public.jb_events"
        ),
        "jb_ops": (
            "SELECT id, payload @> '{\"tags\": [\"b\"]}'::jsonb AS has_b, "
            "'{\"ok\": true}'::jsonb <@ payload AS ok_in, "
            "payload @> '{\"nested\": {\"x\": 9}}'::jsonb AS nested_eq, "
            "payload @> '{\"tags\": \"b\"}'::jsonb AS bad_obj_arr_scalar, "
            "'[{\"a\": 1}]'::jsonb @> '{\"a\": 1}'::jsonb AS bad_arr_obj, "
            "'{\"a\": 1}'::jsonb <@ '[{\"a\": 1}]'::jsonb AS bad_arr_obj_rev, "
            "'[[1, 2]]'::jsonb @> '1'::jsonb AS bad_nested_scalar, "
            "'[[1, 2]]'::jsonb @> '[1]'::jsonb AS bad_nested_arr, "
            "'[[1, 2]]'::jsonb @> '[[1]]'::jsonb AS ok_nested_arr, "
            "'[1, 2]'::jsonb @> '1'::jsonb AS ok_top_scalar, "
            "payload ? 'cnt' AS has_cnt, "
            "payload ?| ARRAY['cnt', 'missing'] AS any_k, "
            "payload ?& ARRAY['amt', 'tags'] AS all_k, "
            "(payload || '{\"extra\": 1}'::jsonb) - 'pad' - ARRAY['z', 'missing'] #- '{nested, x}' AS mutated "
            "FROM public.jb_events WHERE payload < '{\"z\": 9}'::jsonb"
        ),
        "jb_grp": "SELECT k, (k->>'amount')::numeric / 3 AS q_div, COUNT(*) AS cnt FROM public.jb_events GROUP BY k",
        "jb_distinct": "SELECT DISTINCT k FROM public.jb_events WHERE k IS NOT NULL",
        "jb_join": "SELECT e.id, d.label FROM public.jb_events e JOIN public.jb_dim d ON e.k = d.dk",
        "jb_bag_v": "SELECT val FROM public.jb_bag",
    }
    _run_query_matrix(
        c,
        queries,
        """
        UPDATE public.jb_events SET note = 'updated_toast' WHERE id = 1;
        INSERT INTO public.jb_events VALUES (4, '{"n": 2.00}', '{"amt": "3.00", "tags": ["d"], "cnt": 5}', 'ins4');
        DELETE FROM public.jb_events WHERE id = 3;
        DELETE FROM public.jb_bag WHERE ctid IN (SELECT ctid FROM public.jb_bag WHERE val::text = '{"n": 1.0}' LIMIT 1);
        INSERT INTO public.jb_bag VALUES ('{"n": 1.00}');
        """,
        "jb",
        bad_sqls,
    )
    # Verify conflicting embedded JSONB numeric scale fails closed to invalid.
    for vn, q in (
        ("jb_grp_c", queries["jb_grp"]),
        ("jb_dist_c", queries["jb_distinct"]),
    ):
        c.sql(f"SELECT dogpaddle.create_streaming_table('{vn}', $q${q}$q$)")
        c.wait_active(vn)
    c.sql("""INSERT INTO public.jb_events VALUES (5, '{"amount": 100000000000000000}', '{"amt": "1.00", "tags": []}', 'conflict');""")
    for vn in ("jb_grp_c", "jb_dist_c"):
        c.wait_until(
            lambda v=vn: c.sql(f"SELECT status FROM dogpaddle.views WHERE view_name = '{v}'") == "invalid",
            timeout=15.0,
            err_msg=f"{vn} did not trip invalid on JSONB numeric representation conflict",
        )
        assert "representation conflict" in c.sql(f"SELECT last_error FROM dogpaddle.views WHERE view_name = '{vn}'")
    _drop_views(c, ["jb_grp_c", "jb_dist_c"], "jb conflict cleanup")
    c.sql("DROP TABLE public.jb_events, public.jb_bag, public.jb_dim, public.jb_old;")
    print("  -> PASS (extraction, ops, casts, strip_nulls, TOAST patch, exact nested scale + conflict fuse, fail-closed)")


def test_window_lag_lead_and_running(c: PgCluster) -> None:
    print("[P2-3] General window functions (LAG/LEAD, RANK/DENSE_RANK, ROWS/RANGE frames, GROUP BY + window)...")
    c.sql(
        """
        CREATE TABLE public.win_events (
            id BIGINT PRIMARY KEY,
            grp TEXT,
            ts INT NOT NULL,
            val NUMERIC(10, 2),
            flag BOOL NOT NULL
        );
        INSERT INTO public.win_events VALUES
            (1, 'a', 10, 5.00,  true),
            (2, 'a', 20, 10.00, false),
            (3, 'a', 20, NULL,  true),
            (4, 'a', 30, 15.00, true),
            (5, 'b', 10, 2.50,  false),
            (6, 'b', 10, 7.50,  true),
            (7, NULL, 1, 100.00, true),
            (8, NULL, 2, 50.00,  false);
        """
    )
    w_ord = "(PARTITION BY grp ORDER BY ts ASC, id ASC)"
    w_rng = "(PARTITION BY grp ORDER BY ts ASC)"
    bad_sqls = [
        "SELECT id, SUM(val) OVER (ORDER BY id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM public.win_events",
        "SELECT id, SUM(val) OVER (ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM public.win_events",
        "SELECT id, SUM(val) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) FROM public.win_events",
        "SELECT id, NTILE(2) OVER (ORDER BY id) FROM public.win_events",
        "SELECT id, FIRST_VALUE(val) OVER (PARTITION BY grp) FROM public.win_events",
        "SELECT id, LAST_VALUE(val) OVER (PARTITION BY grp) FROM public.win_events",
        "SELECT id, SUM(val::float8) OVER (ORDER BY id) FROM public.win_events",
        "SELECT id, LAG(val) OVER (PARTITION BY grp) FROM public.win_events",
        "SELECT id, SUM(val) OVER (PARTITION BY grp ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM public.win_events",
        "SELECT id FROM public.win_events WHERE ROW_NUMBER() OVER (ORDER BY id) = 1",
    ]
    queries = {
        "win_lag_lead": (
            f"SELECT id, grp, ts, val, "
            f"LAG(val) OVER {w_ord} AS prev_v, "
            f"LAG(val, 2, -1::numeric) OVER {w_ord} AS prev2_v, "
            f"LAG(val, -1, 0::numeric) OVER {w_ord} AS neg_lag, "
            f"LAG(val, NULL::int) OVER {w_ord} AS null_off, "
            f"LEAD(val, 1, 0::numeric) OVER {w_ord} AS next_v, "
            f"val - COALESCE(LAG(val) OVER {w_ord}, 0) AS diff_v "
            f"FROM public.win_events"
        ),
        "win_range_vs_rows": (
            f"SELECT id, grp, ts, "
            f"SUM(val) OVER {w_rng} AS rng_sum, "
            f"COUNT(*) OVER {w_rng} AS rng_cnt, "
            f"AVG(val) OVER {w_rng} AS rng_avg, "
            f"MIN(val) OVER {w_rng} AS rng_min, "
            f"MAX(val) OVER {w_rng} AS rng_max, "
            f"FIRST_VALUE(val) OVER {w_rng} AS rng_fv, "
            f"LAST_VALUE(val) OVER {w_rng} AS rng_lv, "
            f"SUM(val) FILTER (WHERE flag) OVER {w_rng} AS rng_fsum, "
            f"BOOL_OR(flag) OVER {w_rng} AS rng_bor, "
            f"BOOL_AND(flag) OVER {w_rng} AS rng_band, "
            f"SUM(val) OVER (PARTITION BY grp ORDER BY ts ASC, id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS row_sum, "
            f"COUNT(*) OVER (PARTITION BY grp ORDER BY ts ASC, id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS row_cnt, "
            f"RANK() OVER {w_rng} AS rnk, "
            f"DENSE_RANK() OVER {w_rng} AS drnk, "
            f"ROW_NUMBER() OVER {w_ord} AS rn "
            f"FROM public.win_events"
        ),
        "win_sliding_empty": (
            f"SELECT id, grp, ts, "
            f"SUM(val) OVER (PARTITION BY grp ORDER BY ts ASC, id ASC ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS sld_sum, "
            f"COUNT(*) OVER (PARTITION BY grp ORDER BY ts ASC, id ASC ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS sld_cnt, "
            f"AVG(val) OVER (PARTITION BY grp ORDER BY ts ASC, id ASC ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS sld_avg, "
            f"MIN(val) OVER (PARTITION BY grp ORDER BY ts ASC, id ASC ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS sld_min, "
            f"MAX(val) OVER (PARTITION BY grp ORDER BY ts ASC, id ASC ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS sld_max, "
            f"FIRST_VALUE(val) OVER (PARTITION BY grp ORDER BY ts ASC, id ASC ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS sld_fv, "
            f"LAST_VALUE(val) OVER (PARTITION BY grp ORDER BY ts ASC, id ASC ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS sld_lv, "
            f"LAST_VALUE(val) OVER (PARTITION BY grp ORDER BY ts ASC, id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS full_lv, "
            f"COUNT(*) OVER (PARTITION BY grp ORDER BY ts ASC, id ASC ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS emp_cnt, "
            f"SUM(val) OVER (PARTITION BY grp ORDER BY ts ASC, id ASC ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS emp_sum, "
            f"FIRST_VALUE(val) OVER (PARTITION BY grp ORDER BY ts ASC, id ASC ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS emp_fv, "
            f"SUM(val) OVER (PARTITION BY grp) AS part_sum "
            f"FROM public.win_events"
        ),
        "win_grp_agg": (
            "SELECT grp, ts, SUM(val) AS day_sum, "
            "SUM(SUM(val)) OVER (PARTITION BY grp ORDER BY ts ASC) AS run_sum, "
            "LAG(SUM(val)) OVER (PARTITION BY grp ORDER BY ts ASC) AS prev_day, "
            "RANK() OVER (PARTITION BY grp ORDER BY SUM(val) DESC) AS val_rnk "
            "FROM public.win_events GROUP BY grp, ts"
        ),
    }
    _run_query_matrix(
        c,
        queries,
        """
        INSERT INTO public.win_events VALUES (9, 'a', 20, 4.00, true), (10, 'c', 5, 9.00, false);
        UPDATE public.win_events SET grp = 'b', val = 20.00, flag = false WHERE id = 1;
        DELETE FROM public.win_events WHERE id IN (2, 7, 8);
        """,
        "win",
        bad_sqls,
    )
    c.sql("DROP TABLE public.win_events;")
    print("  -> PASS (LAG/LEAD, FIRST/LAST_VALUE, RANGE vs ROWS peers, sliding/empty frames, FILTER, stacked OVER, GROUP BY + window, fail-closed)")


def test_mixed_small_and_chunked_large_tx(c: PgCluster) -> None:
    print("[Correctness] Mixed rapid small txns + 20k-row chunked large tx (burst coalescing + TxChunk)...")
    c.sql("CREATE TABLE public.mix_tx (id BIGINT PRIMARY KEY, grp INT NOT NULL, v INT NOT NULL);")
    q = "SELECT grp, COUNT(*) AS cnt, SUM(v) AS total FROM public.mix_tx GROUP BY grp"
    c.sql(f"SELECT dogpaddle.create_streaming_table('st_mix_agg', $q${q}$q$);")
    c.wait_active("st_mix_agg")

    # Rapid 1-row txns warm the <=250ms burst-coalescing window right before a >16,384-row chunked tx.
    for i in range(1, 6):
        c.sql(f"INSERT INTO public.mix_tx VALUES ({i}, {i % 10}, {i});")
    c.sql("INSERT INTO public.mix_tx SELECT g, g % 10, (g % 50) + 1 FROM generate_series(100, 20100) g;")
    for i in range(1, 4):
        c.sql(f"UPDATE public.mix_tx SET v = v + 7 WHERE id = {i};")
    c.sql("DELETE FROM public.mix_tx WHERE id IN (4, 5);")
    assert c.sql("SELECT dogpaddle.wait_for_sync('st_mix_agg', 60000)") in ("t", "true")
    c.assert_equal("st_mix_agg", q, "mix-tx-insert-phase")

    # Second wave: rapid 1-row UPDATEs immediately followed by a 20k-row chunked UPDATE.
    for i in range(1, 4):
        c.sql(f"UPDATE public.mix_tx SET v = v + 3 WHERE id = {i};")
    c.sql("UPDATE public.mix_tx SET v = v + 2 WHERE id >= 100;")
    c.sql("INSERT INTO public.mix_tx VALUES (99999, 0, 123);")
    assert c.sql("SELECT dogpaddle.wait_for_sync('st_mix_agg', 60000)") in ("t", "true")
    c.assert_equal("st_mix_agg", q, "mix-tx-update-phase")

    _drop_views(c, ["st_mix_agg"], "mix_tx")
    c.sql("DROP TABLE public.mix_tx;")
    print("  -> PASS (no dropped TxChunk across small+large burst transitions, 0 diffs)")


def test_self_join_jsonb_btree_and_ddl_fuses(c: PgCluster) -> None:
    print("[Correctness] Fail-closed types/collations/inheritance, self-join, NULLIF join, JSONB B-tree & DDL fuses...")
    c.sql(
        """
        CREATE COLLATION public.dp_nd (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
        CREATE TABLE public.bp_src (id INT PRIMARY KEY, pad CHAR(4) NOT NULL);
        CREATE TABLE public.nd_src (id INT PRIMARY KEY, c_nd TEXT COLLATE public.dp_nd, c_ok TEXT NOT NULL);
        CREATE TABLE public.inh_p (id INT PRIMARY KEY, v INT NOT NULL);
        CREATE TABLE public.inh_c () INHERITS (public.inh_p);
        CREATE TABLE public.sj_nodes (
            id INT PRIMARY KEY,
            parent_id INT,
            c1 TEXT NOT NULL,
            c2 INT NOT NULL,
            c3 TEXT NOT NULL,
            flag BOOLEAN
        );
        INSERT INTO public.sj_nodes VALUES
            (1, NULL, 'root', 10, 'R0', true),
            (2, 1,    'n2',   20, 'R2', true),
            (3, 1,    'n3',   30, 'R3', false),
            (4, 2,    'n4',   40, 'R4', NULL);
        CREATE TABLE public.jb_btree (id INT PRIMARY KEY, a JSONB NOT NULL, b JSONB NOT NULL);
        INSERT INTO public.jb_btree VALUES
            (1, '[]', 'null'),
            (2, '"aa"', '"b"'),
            (3, '[null]', '[[]]'),
            (4, '{"aa": 1}', '{"b": 1}'),
            (5, '{"a": 1, "z": 2}', '{"b": 2, "aa": 1}'),
            (6, '{"n": 1.0}', '{"n": 1.00}');
        """
    )
    bad_sqls = [
        "SELECT id, pad FROM public.bp_src",
        "SELECT id, 'x'::char(4) AS p FROM public.sj_nodes",
        "SELECT id, c_nd FROM public.nd_src",
        "SELECT id FROM public.nd_src WHERE c_ok = 'abc' COLLATE public.dp_nd",
        "SELECT id FROM public.nd_src WHERE c_ok IN ('a' COLLATE public.dp_nd, 'b')",
        "SELECT c_ok COLLATE public.dp_nd AS g, COUNT(*) FROM public.nd_src GROUP BY 1",
        "SELECT DISTINCT c_ok COLLATE public.dp_nd AS d FROM public.nd_src",
        "SELECT a.id FROM public.nd_src a JOIN public.nd_src b ON a.c_ok = b.c_ok COLLATE public.dp_nd",
        "SELECT c_ok COLLATE public.dp_nd AS u FROM public.nd_src UNION SELECT c_ok COLLATE public.dp_nd FROM public.nd_src",
        "SELECT id, v FROM public.inh_p",
    ]
    queries = {
        "st_sj_asym": (
            "SELECT a.id, a.c1, b.c3, a.c2 + b.c2 AS sum_c2 "
            "FROM public.sj_nodes a JOIN public.sj_nodes b ON a.parent_id = b.id"
        ),
        "st_nullif_t": (
            "SELECT a.id, b.id AS pid, a.flag AS af, b.flag AS bf "
            "FROM public.sj_nodes a JOIN public.sj_nodes b "
            "ON a.parent_id = b.id AND COALESCE(NULLIF(a.flag, b.flag), false)"
        ),
        "st_nullif_n": (
            "SELECT a.id, b.id AS pid "
            "FROM public.sj_nodes a JOIN public.sj_nodes b "
            "ON a.parent_id = b.id AND NULLIF(a.flag, b.flag) IS NULL"
        ),
        "st_jb_ord": (
            "SELECT id, (a < b) AS lt, (a <= b) AS le, (a > b) AS gt, (a >= b) AS ge, "
            "(a = b) AS eq, GREATEST(a, b) AS hi, LEAST(a, b) AS lo FROM public.jb_btree"
        ),
    }
    _run_query_matrix(
        c,
        queries,
        """
        UPDATE public.sj_nodes SET c3 = 'R0_new', flag = false WHERE id = 1;
        INSERT INTO public.sj_nodes VALUES (5, 3, 'n5', 50, 'R5', false);
        DELETE FROM public.sj_nodes WHERE id = 4;
        UPDATE public.jb_btree SET a = '[{}]', b = '[[]]' WHERE id = 3;
        INSERT INTO public.jb_btree VALUES (7, '"a"', '"aa"');
        """,
        "sem",
        bad_sqls,
    )
    c.sql("DROP TABLE public.bp_src, public.nd_src, public.inh_c, public.inh_p, public.sj_nodes, public.jb_btree;")
    c.sql("DROP COLLATION public.dp_nd;")

    # DDL fuses: same-type USING rewrite, RI FULL PK drop, and runtime INHERITS / ALTER INHERIT.
    c.sql(
        """
        CREATE TABLE public.rw_src (id INT PRIMARY KEY, txt TEXT NOT NULL);
        INSERT INTO public.rw_src VALUES (1, 'hello');
        CREATE TABLE public.rif_pk (id INT PRIMARY KEY, v INT NOT NULL);
        ALTER TABLE public.rif_pk REPLICA IDENTITY FULL;
        CREATE TABLE public.inh_live1 (id INT PRIMARY KEY, v INT NOT NULL);
        CREATE TABLE public.inh_live2 (id INT PRIMARY KEY, v INT NOT NULL);
        CREATE TABLE public.inh_stand (id INT NOT NULL, v INT NOT NULL);
        """
    )
    for vn, tbl, cols in [
        ("st_rw_fuse", "rw_src", "id, txt"),
        ("st_rif_fuse", "rif_pk", "id, v"),
        ("st_inh_fuse1", "inh_live1", "id, v"),
        ("st_inh_fuse2", "inh_live2", "id, v"),
    ]:
        c.sql(f"SELECT dogpaddle.create_streaming_table('{vn}', 'SELECT {cols} FROM public.{tbl}');")
        c.wait_active(vn)

    c.sql("ALTER TABLE public.rw_src ALTER COLUMN txt TYPE TEXT USING upper(txt);")
    assert c.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'st_rw_fuse'") == "invalid"

    c.sql("ALTER TABLE public.rif_pk DROP CONSTRAINT rif_pk_pkey;")
    assert c.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'st_rif_fuse'") == "invalid"

    c.sql("CREATE TABLE public.inh_live1_c () INHERITS (public.inh_live1);")
    assert c.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'st_inh_fuse1'") == "invalid"

    c.sql("ALTER TABLE public.inh_stand INHERIT public.inh_live2;")
    assert c.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'st_inh_fuse2'") == "invalid"

    _drop_views(c, ["st_rw_fuse", "st_rif_fuse", "st_inh_fuse1", "st_inh_fuse2"], "ddl fuse cleanup")
    c.sql("DROP TABLE public.rw_src, public.rif_pk, public.inh_live1_c, public.inh_live1, public.inh_stand, public.inh_live2;")
    print("  -> PASS (BPCHAR/ICU/inheritance fail-closed, self-join, NULLIF join, PG18 JSONB B-tree, 4 DDL fuses)")


def test_deferrable_primary_key_contracts(c: PgCluster) -> None:
    print("[16/17] DEFERRABLE primary key fail-closed guard, RI FULL multi-row PK swaps, and DDL fuse...")
    c.sql(
        """
        CREATE TABLE public.def_pk_src (
            id INT,
            val TEXT NOT NULL,
            amt INT NOT NULL,
            CONSTRAINT def_pk_src_pkey PRIMARY KEY (id) DEFERRABLE INITIALLY DEFERRED
        );
        INSERT INTO public.def_pk_src VALUES (1, 'alpha', 10), (2, 'beta', 20), (3, 'gamma', 30);
        """
    )
    err = c.sql(
        "SELECT dogpaddle.create_streaming_table('st_def_bad', 'SELECT id, val, amt FROM public.def_pk_src');",
        expect_error=True,
    )
    assert "DEFERRABLE PRIMARY KEY" in err and "REPLICA IDENTITY FULL" in err, err

    c.sql("ALTER TABLE public.def_pk_src REPLICA IDENTITY FULL;")
    def_queries = {
        "st_def_rows": "SELECT id, val, amt FROM public.def_pk_src",
        "st_def_agg": "SELECT COUNT(*) AS cnt, COALESCE(SUM(id), 0) AS sid, COALESCE(SUM(amt), 0) AS samt FROM public.def_pk_src",
    }
    for vn, q in def_queries.items():
        c.sql(f"SELECT dogpaddle.create_streaming_table('{vn}', $q${q}$q$);")
        c.wait_active(vn)
    c.catchup(list(def_queries))

    def verify_def(tag: str) -> None:
        c.catchup(list(def_queries))
        for vn, q in def_queries.items():
            c.assert_equal(vn, q, f"def-{tag}-{vn}")

    # 1. Single-statement 2-row PK swap (1 <-> 2).
    c.sql("UPDATE public.def_pk_src SET id = 3 - id WHERE id IN (1, 2);")
    verify_def("swap2")

    # 2. Single-statement 3-way cyclic PK permutation (1 -> 2 -> 3 -> 1).
    c.sql("UPDATE public.def_pk_src SET id = CASE id WHEN 1 THEN 2 WHEN 2 THEN 3 WHEN 3 THEN 1 ELSE id END;")
    verify_def("cycle3")

    # 3. Intra-tx temporary duplicate PK INSERT + selective DELETE before COMMIT.
    c.sql(
        """
        BEGIN;
        INSERT INTO public.def_pk_src VALUES (1, 'replaced', 99);
        DELETE FROM public.def_pk_src WHERE id = 1 AND val <> 'replaced';
        COMMIT;
        """
    )
    verify_def("dup-del")

    # 4. Compound PK replacement to DEFERRABLE and RI FULL downgrade both trip DDL invalidation fuses.
    c.sql("CREATE TABLE public.nondef_pk (id INT PRIMARY KEY, v INT NOT NULL); INSERT INTO public.nondef_pk VALUES (1, 5);")
    c.sql("SELECT dogpaddle.create_streaming_table('st_nondef_fuse', 'SELECT id, v FROM public.nondef_pk');")
    c.wait_active("st_nondef_fuse")
    c.sql("ALTER TABLE public.nondef_pk DROP CONSTRAINT nondef_pk_pkey, ADD CONSTRAINT nondef_pk_pkey PRIMARY KEY (id) DEFERRABLE;")
    assert c.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'st_nondef_fuse'") == "invalid"
    c.sql("ALTER TABLE public.def_pk_src REPLICA IDENTITY DEFAULT;")
    assert c.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'st_def_rows'") == "invalid"
    assert c.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'st_def_agg'") == "invalid"

    _drop_views(c, ["st_def_rows", "st_def_agg", "st_nondef_fuse"], "deferrable pk cleanup")
    c.sql("DROP TABLE public.def_pk_src, public.nondef_pk;")
    print("  -> PASS (DEFERRABLE PK fail-closed without RI FULL, 2-way/3-way PK swaps + dup-insert lossless with RI FULL, PK/RI DDL fuses)")


def test_session_gucs_and_repr_contracts(c: PgCluster) -> None:
    print("[Contract] BYTEA under bytea_output=escape, async commit barrier, and MIN/MAX tie fuses...")
    c.sql("ALTER SYSTEM SET bytea_output = 'escape';")
    c.sql("SELECT pg_reload_conf();")
    try:
        c.sql(
            """
            CREATE TABLE public.sc_bytes (id INT PRIMARY KEY, payload BYTEA NOT NULL);
            INSERT INTO public.sc_bytes VALUES
                (1, '\\x00ff'::bytea),
                (2, '\\x5c303030'::bytea),
                (3, '\\x'::bytea),
                (4, (SELECT decode(string_agg(lpad(to_hex(i), 2, '0'), ''), 'hex') FROM generate_series(0, 255) i));
            CREATE TABLE public.sc_bytes_dim (k BYTEA PRIMARY KEY, label TEXT NOT NULL);
            INSERT INTO public.sc_bytes_dim VALUES ('\\x00ff'::bytea, 'nul-ff'), ('\\x'::bytea, 'empty');
            CREATE TABLE public.sc_async (id INT PRIMARY KEY, v INT NOT NULL);
            CREATE TABLE public.sc_ext (id INT PRIMARY KEY, grp TEXT NOT NULL, amt NUMERIC NOT NULL);
            INSERT INTO public.sc_ext VALUES
                (1, 'g1', 100000000000000000.00),
                (2, 'g1', 100000000000000000.00),
                (3, 'g2', 0.50),
                (4, 'g2', 1.0),
                (5, 'g2', 1.00);
            """
        )
        byte_q = {
            "st_sc_bgrp": "SELECT payload, COUNT(*) AS cnt FROM public.sc_bytes GROUP BY payload",
            "st_sc_bjoin": "SELECT b.id, b.payload, d.label FROM public.sc_bytes b JOIN public.sc_bytes_dim d ON b.payload = d.k",
        }
        async_q = "SELECT id, v FROM public.sc_async"
        ext_q = {
            "st_sc_agg": "SELECT grp, MAX(amt) / 3 - MIN(amt) / 3 AS spread FROM public.sc_ext WHERE grp = 'g1' GROUP BY grp",
            "st_sc_win": (
                "SELECT id, MAX(amt) OVER (PARTITION BY grp) AS mx, "
                "MIN(amt) OVER (PARTITION BY grp) AS mn "
                "FROM public.sc_ext WHERE grp = 'g1'"
            ),
            "st_sc_nonext": "SELECT grp, MIN(amt) AS mn FROM public.sc_ext WHERE grp = 'g2' GROUP BY grp",
        }
        all_q = {**byte_q, "st_sc_async": async_q, **ext_q}
        names = _create_views(c, all_q)
        _verify_views(c, all_q, "sc-init")

        # Live BYTEA DML under escape output.
        c.sql(
            """
            INSERT INTO public.sc_bytes VALUES (5, '\\x00ff'::bytea), (6, '\\xdeadbeef'::bytea);
            UPDATE public.sc_bytes SET payload = '\\x01020300'::bytea WHERE id = 2;
            DELETE FROM public.sc_bytes WHERE id = 3;
            """
        )
        c.catchup(list(byte_q))
        for vn, q in byte_q.items():
            c.assert_equal(f"public.{vn}", q, f"sc-dml-{vn}")

        # Tight synchronous_commit=off commits + wait_for_sync barrier must never return stale data.
        for i in range(1, 31):
            c.sql(f"SET synchronous_commit = off; INSERT INTO public.sc_async VALUES ({i}, {i * 10});")
            assert c.sql("SELECT dogpaddle.wait_for_sync('st_sc_async', 15000)") in ("t", "true")
            got = c.sql(f"SELECT COALESCE(v::text, '') FROM public.st_sc_async WHERE id = {i}")
            assert got == str(i * 10), f"stale read after wait_for_sync on async commit {i}: got={got!r}"

        # Non-extremum tie (0.50 < 1.0 == 1.00) stays active and exact.
        assert c.sql("SELECT mn::text FROM public.st_sc_nonext WHERE grp = 'g2'") == "0.50"

        # Extremum tie on both aggregate and window MIN/MAX fails closed to status='invalid'.
        c.sql("INSERT INTO public.sc_ext VALUES (6, 'g1', 100000000000000000);")
        for vn in ("st_sc_agg", "st_sc_win"):
            c.wait_until(
                lambda v=vn: c.sql(f"SELECT status FROM dogpaddle.views WHERE view_name = '{v}'") == "invalid",
                timeout=15.0,
                err_msg=f"{vn} did not mark invalid on MIN/MAX tie conflict",
            )
            assert "representation conflict" in c.sql(f"SELECT last_error FROM dogpaddle.views WHERE view_name = '{vn}'")

        # AST constant extraction must preserve caller literal parsing & session GUCs
        # while emitting canonical values for DATE, TIMESTAMPTZ, BYTEA, and IN (...).
        ast_q = (
            "SELECT id, payload, '02/03/2026'::date AS d, "
            "'2026-03-01 08:00:00'::timestamptz AS ts "
            "FROM public.sc_bytes "
            "WHERE payload IN ('\\x00ff'::bytea, '\\x5c303030'::bytea)"
        )
        ast_ref = (
            "SELECT id, payload, DATE '2026-03-02' AS d, "
            "TIMESTAMPTZ '2026-03-01 00:00:00+00' AS ts "
            "FROM public.sc_bytes "
            "WHERE payload IN ('\\x00ff'::bytea, '\\x5c303030'::bytea)"
        )
        preserved = c.sql(
            f"SET DateStyle = 'SQL, DMY'; SET TimeZone = 'Asia/Shanghai'; SET bytea_output = 'escape'; "
            f"SELECT dogpaddle.create_streaming_table('st_sc_ast', $q${ast_q}$q$)::text "
            f"|| '|' || current_setting('DateStyle') || '|' || current_setting('TimeZone') "
            f"|| '|' || current_setting('bytea_output');"
        )
        parts = preserved.split("|")
        assert parts[1:] == ["SQL, DMY", "Asia/Shanghai", "escape"], f"caller GUCs mutated: {preserved!r}"
        c.catchup(["st_sc_ast"])
        c.assert_equal("public.st_sc_ast", ast_ref, "sc-ast-const-gucs")
        _drop_views(c, ["st_sc_ast"], "sc-ast cleanup")

        _drop_views(c, names, "session/repr contract cleanup")
        c.sql("DROP TABLE public.sc_bytes, public.sc_bytes_dim, public.sc_async, public.sc_ext;")
    finally:
        c.sql("ALTER SYSTEM RESET bytea_output;")
        c.sql("SELECT pg_reload_conf();")
    print("  -> PASS (bytea_output=escape snapshot+WAL, AST const GUCs, 30x async barrier, window/agg MIN/MAX tie fuses)")


def main() -> None:
    conf = "dogpaddle.worker_pool_size = 2\n"
    with PgCluster("dogpaddle-correctness-", PORT, conf) as c:
        test_fail_closed(c)
        test_join_toast_numeric_and_edge_cases(c)
        test_full_operator_matrix_on_shared_pool(c)
        test_live_dynamic_add_and_random_dml(c)
        test_guards_ddl_fuse_refresh_and_observability(c)
        test_having_and_temporal_uuid(c)
        test_m4_1_sql_extensions(c)
        test_numeric_full_pg18_semantics(c)
        test_phase_c_financial_sql_and_topk(c)
        test_cascading_streaming_tables(c)
        test_partitioned_topk(c)
        test_jsonb_semantics(c)
        test_window_lag_lead_and_running(c)
        test_mixed_small_and_chunked_large_tx(c)
        test_self_join_jsonb_btree_and_ddl_fuses(c)
        test_deferrable_primary_key_contracts(c)
        test_session_gucs_and_repr_contracts(c)
        test_drop_lifecycle_and_fast_stop(c)
    print("\nALL E2E CORRECTNESS TESTS PASSED!")


if __name__ == "__main__":
    main()
