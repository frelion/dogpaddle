#!/usr/bin/env python3
"""Phase 2 end-to-end differential correctness, DDL fuse & crash-recovery suite
against a real PostgreSQL 18 instance with `dogpaddle` preloaded.
"""

from __future__ import annotations

import os
import random
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PG_BIN = Path(
    os.environ.get("PG_BIN", "/home/antigravity/.pgrx/18.7/pgrx-install/bin")
)
PORT = int(os.environ.get("DOGPADDLE_TEST_PORT", "55434"))
DBNAME = "postgres"


def run(cmd: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, check=check, text=True, capture_output=True)


def psql(sock_dir: str, sql: str, *, expect_error: bool = False) -> str:
    cmd = [
        str(PG_BIN / "psql"),
        "-h",
        sock_dir,
        "-p",
        str(PORT),
        "-d",
        DBNAME,
        "-X",
        "-v",
        "ON_ERROR_STOP=1",
        "-At",
        "-F",
        "|",
        "-c",
        sql,
    ]
    proc = subprocess.run(cmd, text=True, capture_output=True)
    if expect_error:
        if proc.returncode == 0:
            raise AssertionError(
                f"expected SQL error, but succeeded!\nSQL: {sql}\nOUT: {proc.stdout}"
            )
        return proc.stderr
    if proc.returncode != 0:
        raise RuntimeError(
            f"psql failed (rc={proc.returncode}):\nSQL: {sql}\nSTDOUT: {proc.stdout}\nSTDERR: {proc.stderr}"
        )
    return proc.stdout.strip()


def wait_for_pg(sock_dir: str, timeout: float = 25.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        proc = subprocess.run(
            [str(PG_BIN / "pg_isready"), "-h", sock_dir, "-p", str(PORT), "-d", DBNAME],
            text=True,
            capture_output=True,
        )
        if proc.returncode == 0:
            try:
                if psql(sock_dir, "SELECT 1") == "1":
                    return
            except RuntimeError:
                pass
        time.sleep(0.1)
    raise TimeoutError("PostgreSQL did not become ready in time")


def wait_for_catchup(
    sock_dir: str, view_names: list[str], timeout: float = 25.0
) -> None:
    target_lsn = psql(
        sock_dir,
        "SELECT pg_logical_emit_message(true, 'dogpaddle_barrier', '')::text",
    )
    deadline = time.monotonic() + timeout
    last_states: dict[str, str] = {}
    while time.monotonic() < deadline:
        all_ok = True
        for name in view_names:
            row = psql(
                sock_dir,
                f"SELECT status, COALESCE(applied_lsn::text, ''), COALESCE(last_error, ''), "
                f"(applied_lsn IS NOT NULL AND applied_lsn >= '{target_lsn}'::pg_lsn)::text "
                f"FROM dogpaddle.views WHERE view_name = '{name}'",
            )
            last_states[name] = row
            if not row:
                all_ok = False
                continue
            status, _lsn, last_err, caught_up = row.split("|", 3)
            if status in ("error", "invalid"):
                raise AssertionError(
                    f"streaming table '{name}' entered status={status}: {last_err}"
                )
            if not (status == "active" and caught_up in ("t", "true")):
                all_ok = False
        if all_ok:
            return
        time.sleep(0.05)
    raise TimeoutError(
        f"streaming tables {view_names} did not catch up to {target_lsn} (last={last_states})"
    )


def assert_multiset_equal(
    sock_dir: str, target_table: str, ref_sql: str, label: str
) -> None:
    diff_sql = f"""
    WITH mv AS (SELECT * FROM {target_table}),
         ref AS ({ref_sql}),
         extra AS (SELECT * FROM mv EXCEPT ALL SELECT * FROM ref),
         missing AS (SELECT * FROM ref EXCEPT ALL SELECT * FROM mv)
    SELECT 'EXTRA', row_to_json(extra)::text FROM extra
    UNION ALL
    SELECT 'MISSING', row_to_json(missing)::text FROM missing;
    """
    diffs = psql(sock_dir, diff_sql)
    if diffs:
        mv_dump = psql(sock_dir, f"SELECT row_to_json(t)::text FROM {target_table} t")
        ref_dump = psql(sock_dir, f"SELECT row_to_json(t)::text FROM ({ref_sql}) t")
        raise AssertionError(
            f"[{label}] MULTISET MISMATCH on {target_table}!\n"
            f"DIFFS:\n{diffs}\nMV:\n{mv_dump}\nREF:\n{ref_dump}"
        )


def main() -> None:
    tmp_root = Path(tempfile.mkdtemp(prefix="dogpaddle-p2-e2e."))
    pgdata = tmp_root / "pgdata"
    sock_dir = str(tmp_root)
    server_log = tmp_root / "server.log"

    try:
        print(f"[setup] Initializing PG18 cluster at {pgdata} (port {PORT})")
        run([str(PG_BIN / "initdb"), "--locale=C.UTF-8", "-D", str(pgdata)])
        with open(pgdata / "postgresql.conf", "a", encoding="utf-8") as f:
            f.write(
                f"""
port = {PORT}
unix_socket_directories = '{sock_dir}'
listen_addresses = ''
shared_preload_libraries = 'dogpaddle'
wal_level = logical
max_replication_slots = 16
max_wal_senders = 16
max_worker_processes = 20
log_min_messages = log
"""
            )
        run(
            [
                str(PG_BIN / "pg_ctl"),
                "-D",
                str(pgdata),
                "-l",
                str(server_log),
                "start",
            ]
        )
        wait_for_pg(sock_dir)
        psql(sock_dir, "CREATE EXTENSION dogpaddle;")

        # Create base schema for Phase 2 tests.
        psql(
            sock_dir,
            """
            CREATE TABLE customers (id BIGINT PRIMARY KEY, name TEXT, tier TEXT);
            CREATE TABLE orders (id BIGINT PRIMARY KEY, customer_id BIGINT, status TEXT, amount NUMERIC);
            CREATE TABLE refunds (refund_id BIGINT PRIMARY KEY, order_id BIGINT, reason TEXT);
            CREATE TABLE events_bag (tag TEXT, val INT);
            ALTER TABLE events_bag REPLICA IDENTITY FULL;
            CREATE TABLE events_no_full (tag TEXT, val INT);
            CREATE TABLE float_metrics (id BIGINT PRIMARY KEY, score DOUBLE PRECISION);
            CREATE UNLOGGED TABLE unlogged_t (id BIGINT PRIMARY KEY, v INT);
            CREATE TABLE part_t (id BIGINT PRIMARY KEY, v INT) PARTITION BY RANGE (id);
            CREATE TABLE extra_a (id BIGINT PRIMARY KEY, code INT, label TEXT);
            CREATE TABLE extra_b (id BIGINT PRIMARY KEY, code BIGINT, label TEXT);
            """,
        )

        # ------------------------------------------------------------------
        # Test 1: Fail-closed SQL rejection
        # ------------------------------------------------------------------
        print("[test 1] Fail-closed rejection of unsupported SQL, types, and tables...")
        bad_cases = [
            ("volatile now()", "SELECT id, now() AS ts FROM customers"),
            ("float SUM", "SELECT SUM(score) AS s FROM float_metrics"),
            ("float AVG", "SELECT AVG(score) AS a FROM float_metrics"),
            ("text MIN", "SELECT tier, MIN(name) AS m FROM customers GROUP BY tier"),
            ("text MAX", "SELECT tier, MAX(name) AS m FROM customers GROUP BY tier"),
            ("ORDER BY", "SELECT id, name FROM customers ORDER BY id"),
            ("LIMIT", "SELECT id, name FROM customers LIMIT 5"),
            ("RIGHT JOIN", "SELECT c.id, o.id AS oid FROM customers c RIGHT JOIN orders o ON c.id = o.customer_id"),
            ("FULL JOIN", "SELECT c.id, o.id AS oid FROM customers c FULL JOIN orders o ON c.id = o.customer_id"),
            ("CROSS JOIN", "SELECT c.id, o.id AS oid FROM customers c CROSS JOIN orders o"),
            ("subquery", "SELECT id FROM customers WHERE id IN (SELECT customer_id FROM orders)"),
            ("CTE", "WITH cte AS (SELECT id FROM customers) SELECT id FROM cte"),
            ("UNLOGGED table", "SELECT id, v FROM unlogged_t"),
            ("partitioned table", "SELECT id, v FROM part_t"),
            ("non-PK without REPLICA IDENTITY FULL", "SELECT tag, val FROM events_no_full"),
        ]
        for label, sql in bad_cases:
            err = psql(
                sock_dir,
                f"SELECT dogpaddle.create_streaming_table('bad_st', $${sql}$$)",
                expect_error=True,
            )
            assert "ERROR" in err, f"case {label} did not error cleanly: {err}"
        print(f"  -> PASS ({len(bad_cases)} unsupported SQL/table cases rejected fail-closed)")

        # ------------------------------------------------------------------
        # Test 2: 3-table INNER JOIN + LEFT JOIN + WHERE + CASE/COALESCE + 12KB TOAST
        # ------------------------------------------------------------------
        print("[test 2] 3-table INNER + LEFT JOIN + WHERE + CASE/COALESCE + TOAST...")
        big_toast = "TOAST_P2_" + ("Z" * 12000) + "_TAIL"
        psql(
            sock_dir,
            f"""
            INSERT INTO customers VALUES
                (1, 'Alice', 'gold'),
                (2, NULL, 'silver'),
                (3, '{big_toast}', 'vip');
            INSERT INTO orders VALUES
                (10, 1, 'paid', 100.50),
                (11, 1, 'pending', 50.00),
                (12, 2, 'paid', NULL),
                (13, 3, 'paid', 25.00),
                (14, NULL, 'paid', 99.00),
                (15, 1, 'paid', -5.00);
            INSERT INTO refunds VALUES
                (100, 10, 'damaged'),
                (101, NULL, 'orphan');
            """,
        )

        join3_sql = """
            SELECT
                c.id AS customer_id,
                COALESCE(c.name, 'anon') AS display_name,
                o.id AS order_id,
                o.amount AS amount,
                r.reason AS refund_reason,
                CASE WHEN r.refund_id IS NOT NULL THEN 'refunded' ELSE 'active' END AS state
            FROM customers c
            INNER JOIN orders o ON c.id = o.customer_id
            LEFT JOIN refunds r ON o.id = r.order_id
            WHERE o.status = 'paid' AND (o.amount IS NULL OR o.amount >= 0)
        """
        psql(
            sock_dir,
            f"SELECT dogpaddle.create_streaming_table('st_join3', $${join3_sql}$$);",
        )
        wait_for_catchup(sock_dir, ["st_join3"])
        assert_multiset_equal(sock_dir, "st_join3", join3_sql, "join3 cold start")

        # Mutate all 3 tables: unchanged TOAST update, refund arrival/removal, status toggle
        psql(
            sock_dir,
            """
            UPDATE customers SET tier = 'diamond' WHERE id = 3;
            INSERT INTO refunds VALUES (102, 13, 'late_delivery');
            DELETE FROM refunds WHERE refund_id = 100;
            UPDATE orders SET status = 'paid' WHERE id = 11;
            UPDATE orders SET amount = 15.00 WHERE id = 15;
            """,
        )
        wait_for_catchup(sock_dir, ["st_join3"])
        assert_multiset_equal(sock_dir, "st_join3", join3_sql, "join3 incremental updates")
        toast_len = int(
            psql(
                sock_dir,
                "SELECT length(display_name) FROM st_join3 WHERE customer_id = 3",
            )
        )
        assert toast_len == len(big_toast), f"TOAST length mismatch: {toast_len}"
        print("  -> PASS (3-table INNER+LEFT JOIN, NULL keys, retractions, 12KB TOAST)")

        # ------------------------------------------------------------------
        # Test 3: GROUP BY + global ungrouped Aggregate (COUNT/COUNT DISTINCT/SUM/MIN/MAX/AVG)
        # ------------------------------------------------------------------
        print("[test 3] GROUP BY + global Aggregate (COUNT, DISTINCT, SUM, MIN, MAX, AVG)...")
        grp_sql = """
            SELECT
                o.customer_id AS customer_id,
                COUNT(*) AS cnt,
                COUNT(o.amount) AS nn_cnt,
                COUNT(DISTINCT o.amount) AS distinct_cnt,
                SUM(o.amount) AS total_amt,
                MIN(o.amount) AS min_amt,
                MAX(o.amount) AS max_amt,
                AVG(o.amount) AS avg_amt
            FROM orders o
            WHERE o.status = 'paid'
            GROUP BY o.customer_id
        """
        global_sql = """
            SELECT
                COUNT(*) AS cnt,
                COALESCE(SUM(amount), 0) AS total_amt,
                MIN(amount) AS min_amt,
                MAX(amount) AS max_amt,
                AVG(amount) AS avg_amt
            FROM orders
            WHERE status = 'paid'
        """
        psql(
            sock_dir,
            f"SELECT dogpaddle.create_streaming_table('st_grp', $${grp_sql}$$);",
        )
        psql(
            sock_dir,
            f"SELECT dogpaddle.create_streaming_table('st_global', $${global_sql}$$);",
        )
        wait_for_catchup(sock_dir, ["st_grp", "st_global"])
        assert_multiset_equal(sock_dir, "st_grp", grp_sql, "grp cold start")
        assert_multiset_equal(sock_dir, "st_global", global_sql, "global cold start")

        # Add repeating-decimal AVG cases (4/3 and 2/3), then retract current MIN & MAX, then empty all!
        psql(
            sock_dir,
            """
            INSERT INTO orders VALUES
                (20, 1, 'paid', 1),
                (21, 1, 'paid', 1),
                (22, 1, 'paid', 2),
                (23, 2, 'paid', 0),
                (24, 2, 'paid', 0),
                (25, 2, 'paid', 2);
            """,
        )
        wait_for_catchup(sock_dir, ["st_grp", "st_global"])
        assert_multiset_equal(sock_dir, "st_grp", grp_sql, "grp repeating AVG")
        assert_multiset_equal(sock_dir, "st_global", global_sql, "global repeating AVG")

        # Delete current MAX (100.50) and MIN (1) for customer 1
        psql(sock_dir, "DELETE FROM orders WHERE id IN (10, 20, 21);")
        wait_for_catchup(sock_dir, ["st_grp", "st_global"])
        assert_multiset_equal(sock_dir, "st_grp", grp_sql, "grp after MIN/MAX retraction")
        assert_multiset_equal(sock_dir, "st_global", global_sql, "global after MIN/MAX retraction")

        # Empty ALL paid orders -> st_grp must become empty (0 rows), st_global must emit 1 default row!
        psql(sock_dir, "UPDATE orders SET status = 'archived';")
        wait_for_catchup(sock_dir, ["st_grp", "st_global"])
        assert_multiset_equal(sock_dir, "st_grp", grp_sql, "grp empty")
        assert_multiset_equal(sock_dir, "st_global", global_sql, "global empty default row")
        assert int(psql(sock_dir, "SELECT count(*) FROM st_global")) == 1
        print("  -> PASS (GROUP BY + global empty-table default + exact MIN/MAX/AVG/COUNT DISTINCT)")

        # ------------------------------------------------------------------
        # Test 4: DISTINCT and UNION ALL (with cross-type int4 -> bigint promotion)
        # ------------------------------------------------------------------
        print("[test 4] DISTINCT and UNION ALL across two tables...")
        psql(
            sock_dir,
            """
            INSERT INTO extra_a VALUES (1, 10, 'x'), (2, 10, 'x'), (3, 20, NULL);
            INSERT INTO extra_b VALUES (1, 10, 'x'), (2, 30, 'y');
            """,
        )
        union_sql = """
            SELECT code, label FROM extra_a WHERE code >= 10
            UNION ALL
            SELECT code, label FROM extra_b
        """
        distinct_sql = """
            SELECT DISTINCT code, label FROM extra_a
        """
        psql(
            sock_dir,
            f"SELECT dogpaddle.create_streaming_table('st_union', $${union_sql}$$);",
        )
        psql(
            sock_dir,
            f"SELECT dogpaddle.create_streaming_table('st_distinct', $${distinct_sql}$$);",
        )
        wait_for_catchup(sock_dir, ["st_union", "st_distinct"])
        assert_multiset_equal(sock_dir, "st_union", union_sql, "union cold start")
        assert_multiset_equal(sock_dir, "st_distinct", distinct_sql, "distinct cold start")

        # Delete one duplicate (10, 'x') from extra_a: DISTINCT keeps (10, 'x'), UNION ALL drops count 3 -> 2
        psql(sock_dir, "DELETE FROM extra_a WHERE id = 1;")
        wait_for_catchup(sock_dir, ["st_union", "st_distinct"])
        assert_multiset_equal(sock_dir, "st_union", union_sql, "union after 1 dup delete")
        assert_multiset_equal(sock_dir, "st_distinct", distinct_sql, "distinct after 1 dup delete")

        # Delete second (10, 'x') from extra_a: DISTINCT must now retract (10, 'x')!
        psql(sock_dir, "DELETE FROM extra_a WHERE id = 2;")
        wait_for_catchup(sock_dir, ["st_union", "st_distinct"])
        assert_multiset_equal(sock_dir, "st_union", union_sql, "union after 2nd dup delete")
        assert_multiset_equal(sock_dir, "st_distinct", distinct_sql, "distinct after last dup delete")
        print("  -> PASS (UNION ALL bag multiplicity + DISTINCT exact retraction)")

        # ------------------------------------------------------------------
        # Test 5: Non-PK Bag source table with REPLICA IDENTITY FULL
        # ------------------------------------------------------------------
        print("[test 5] Non-PK bag source table (REPLICA IDENTITY FULL) duplicate row weights...")
        psql(
            sock_dir,
            "INSERT INTO events_bag VALUES ('hit', 10), ('hit', 10), ('hit', 10), (NULL, 5), ('drop', -1);",
        )
        bag_sql = "SELECT tag, val FROM events_bag WHERE val > 0"
        psql(
            sock_dir,
            f"SELECT dogpaddle.create_streaming_table('st_bag', $${bag_sql}$$);",
        )
        wait_for_catchup(sock_dir, ["st_bag"])
        assert_multiset_equal(sock_dir, "st_bag", bag_sql, "bag cold start")

        # Update exactly ONE copy of ('hit', 10) -> ('hit', 20) and delete ONE copy of ('hit', 10)
        psql(
            sock_dir,
            """
            UPDATE events_bag SET val = 20
            WHERE ctid = (SELECT ctid FROM events_bag WHERE tag = 'hit' AND val = 10 LIMIT 1);
            DELETE FROM events_bag
            WHERE ctid = (SELECT ctid FROM events_bag WHERE tag = 'hit' AND val = 10 LIMIT 1);
            INSERT INTO events_bag VALUES (NULL, 5);
            """,
        )
        wait_for_catchup(sock_dir, ["st_bag"])
        assert_multiset_equal(sock_dir, "st_bag", bag_sql, "bag after duplicate update/delete")
        print("  -> PASS (non-PK bag table preserves exact duplicate multiplicity)")

        # ------------------------------------------------------------------
        # Test 6: Target table direct-write protection
        # ------------------------------------------------------------------
        print("[test 6] Target table direct-write guard...")
        for bad_dml in [
            "INSERT INTO st_bag VALUES ('hack', 1);",
            "UPDATE st_bag SET val = 999;",
            "DELETE FROM st_bag;",
            "TRUNCATE st_bag;",
        ]:
            err = psql(sock_dir, bad_dml, expect_error=True)
            assert "cannot" in err, f"expected guard error for {bad_dml}, got: {err}"
        print("  -> PASS (direct INSERT/UPDATE/DELETE/TRUNCATE on streaming table blocked)")

        # ------------------------------------------------------------------
        # Test 7: Event Trigger DDL Fuse (ALTER TABLE marks dependent view invalid & frees slot)
        # ------------------------------------------------------------------
        print("[test 7] Event Trigger DDL fuse (ALTER TABLE invalidation + slot release)...")
        psql(sock_dir, "ALTER TABLE refunds DROP COLUMN reason;")
        status_row = psql(
            sock_dir,
            "SELECT status, COALESCE(last_error, '') FROM dogpaddle.views WHERE view_name = 'st_join3'",
        )
        status, last_err = status_row.split("|", 1)
        assert status == "invalid", f"expected st_join3 invalid after ALTER TABLE DROP COLUMN, got {status_row}"
        assert "DDL" in last_err and "refunds" in last_err, f"unexpected last_error: {last_err}"

        # Wait for Supervisor BGW to stop st_join3's worker while keeping the shared slot alive
        # for the other 5 unrelated streaming tables.
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            worker_cnt = int(
                psql(
                    sock_dir,
                    "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'dogpaddle view worker'",
                )
            )
            if worker_cnt == 5:
                break
            time.sleep(0.1)
        else:
            raise AssertionError("invalidated view worker was not stopped by Supervisor")

        shared_slot_cnt = int(
            psql(
                sock_dir,
                "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'dogpaddle_slot_shared'",
            )
        )
        assert shared_slot_cnt == 1, f"expected shared slot to remain alive for unrelated views, got {shared_slot_cnt}"

        # Unrelated streaming tables must remain completely unaffected!
        unrelated_status = psql(
            sock_dir,
            "SELECT status FROM dogpaddle.views WHERE view_name = 'st_bag'",
        )
        assert unrelated_status == "active", f"unrelated view affected: {unrelated_status}"
        print("  -> PASS (ALTER TABLE invalidated st_join3, stopped BGW, released slot; unrelated views untouched)")

        # ------------------------------------------------------------------
        # Test 8: refresh_streaming_table + kill -9 crash recovery + drop + clean fast stop
        # ------------------------------------------------------------------
        print("[test 8] Refresh + randomized DML + kill -9 crash recovery + drop + shutdown...")
        psql(sock_dir, "SELECT dogpaddle.refresh_streaming_table('st_bag');")
        wait_for_catchup(sock_dir, ["st_bag"])
        assert_multiset_equal(sock_dir, "st_bag", bag_sql, "st_bag after manual refresh")

        # Re-activate some orders and run randomized DML across multiple views
        rng = random.Random(20260202)
        psql(sock_dir, "UPDATE orders SET status = 'paid' WHERE id IN (11, 12, 13, 15, 22, 23, 25);")
        for i in range(30):
            oid = 500 + i
            cid = rng.choice(["NULL", "1", "2", "3"])
            st = rng.choice(["'paid'", "'pending'"])
            amt = rng.choice(["NULL", "10.25", "-5.00", "3.33", "100"])
            psql(sock_dir, f"INSERT INTO orders VALUES ({oid}, {cid}, {st}, {amt});")

        # Kill one active View BGW with kill -9 (triggers full PG crash recovery!)
        victim_pid = int(
            psql(
                sock_dir,
                "SELECT pid FROM pg_stat_activity WHERE backend_type = 'dogpaddle view worker' LIMIT 1",
            )
        )
        os.kill(victim_pid, signal.SIGKILL)
        time.sleep(0.5)
        wait_for_pg(sock_dir, timeout=25.0)

        # Post-crash DML across all remaining active tables
        psql(
            sock_dir,
            """
            INSERT INTO orders VALUES (999, 1, 'paid', 42.42);
            INSERT INTO extra_a VALUES (99, 77, 'post_crash');
            INSERT INTO events_bag VALUES ('post_crash', 88), ('post_crash', 88);
            """,
        )
        active_views = ["st_grp", "st_global", "st_union", "st_distinct", "st_bag"]
        wait_for_catchup(sock_dir, active_views, timeout=25.0)
        assert_multiset_equal(sock_dir, "st_grp", grp_sql, "post-kill-9 st_grp")
        assert_multiset_equal(sock_dir, "st_global", global_sql, "post-kill-9 st_global")
        assert_multiset_equal(sock_dir, "st_union", union_sql, "post-kill-9 st_union")
        assert_multiset_equal(sock_dir, "st_distinct", distinct_sql, "post-kill-9 st_distinct")
        assert_multiset_equal(sock_dir, "st_bag", bag_sql, "post-kill-9 st_bag")

        # Drop all streaming tables cleanly
        for v in ["st_join3"] + active_views:
            assert psql(sock_dir, f"SELECT dogpaddle.drop_streaming_table('{v}')") == "t"

        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            cnt = int(psql(sock_dir, "SELECT count(*) FROM dogpaddle.views"))
            slots = int(
                psql(
                    sock_dir,
                    "SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE 'dogpaddle_slot_%'",
                )
            )
            if cnt == 0 and slots == 0:
                break
            time.sleep(0.1)
        else:
            raise AssertionError("not all views/slots cleaned up after drop_streaming_table")

        run([str(PG_BIN / "pg_ctl"), "-D", str(pgdata), "-m", "fast", "stop"])
        log_text = server_log.read_text(encoding="utf-8", errors="replace")
        assert "dogpaddle: supervisor BGW exited cleanly" in log_text
        print("  -> PASS (refresh, kill -9 across 5 concurrent views, full cleanup, clean fast stop)")

        print("\nALL PHASE 2 E2E DIFFERENTIAL, DDL FUSE & CHAOS TESTS PASSED!")
    except Exception:
        print("\n=== FAILURE: dumping last 80 lines of PG server.log ===", file=sys.stderr)
        if server_log.exists():
            lines = server_log.read_text(encoding="utf-8", errors="replace").splitlines()
            print("\n".join(lines[-80:]), file=sys.stderr)
        raise
    finally:
        subprocess.run(
            [str(PG_BIN / "pg_ctl"), "-D", str(pgdata), "-m", "immediate", "stop"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        shutil.rmtree(tmp_root, ignore_errors=True)


if __name__ == "__main__":
    main()
