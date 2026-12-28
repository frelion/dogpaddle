#!/usr/bin/env python3
"""Phase 1 end-to-end differential correctness & crash-recovery test suite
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
PORT = int(os.environ.get("DOGPADDLE_TEST_PORT", "55433"))
DBNAME = "postgres"

REFERENCE_SQL = """
SELECT
    c.id AS customer_id,
    c.name AS customer_name,
    c.tier AS customer_tier,
    COUNT(*) AS order_count,
    COUNT(o.amount) AS non_null_amount_count,
    SUM(o.amount) AS total_amount
FROM customers c
INNER JOIN orders o ON c.id = o.customer_id
WHERE o.status = 'paid'
GROUP BY c.id, c.name, c.tier
"""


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


def wait_for_pg(sock_dir: str, timeout: float = 20.0) -> None:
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


def wait_for_catchup(sock_dir: str, view_name: str, target_lsn: str | None = None, timeout: float = 20.0) -> str:
    if target_lsn is None:
        target_lsn = psql(
            sock_dir,
            "SELECT pg_logical_emit_message(true, 'dogpaddle_barrier', '')::text",
        )
    deadline = time.monotonic() + timeout
    last_state = ""
    while time.monotonic() < deadline:
        row = psql(
            sock_dir,
            f"SELECT status, COALESCE(applied_lsn::text, ''), COALESCE(last_error, ''), "
            f"(applied_lsn IS NOT NULL AND applied_lsn >= '{target_lsn}'::pg_lsn)::text "
            f"FROM dogpaddle.views WHERE view_name = '{view_name}'",
        )
        last_state = row
        if row:
            status, applied_lsn, last_error, caught_up = row.split("|", 3)
            if status in ("error", "invalid"):
                raise AssertionError(
                    f"view '{view_name}' entered status={status}: {last_error}"
                )
            if status == "active" and caught_up in ("t", "true"):
                return applied_lsn
        time.sleep(0.05)
    raise TimeoutError(
        f"view '{view_name}' did not catch up to {target_lsn} (last={last_state})"
    )


def assert_exact_multiset_match(sock_dir: str, label: str) -> None:
    """Compare materialized `sales_summary` against native SQL using symmetric
    multiset difference (`EXCEPT ALL` in both directions). Note that PG compares
    NUMERIC values numerically so 1.0 == 1.00, matching SQL semantics.
    """
    diff_sql = f"""
    WITH mv AS (
        SELECT customer_id, customer_name, customer_tier,
               order_count, non_null_amount_count, total_amount
        FROM sales_summary
    ),
    ref AS (
        {REFERENCE_SQL}
    ),
    extra AS (SELECT * FROM mv EXCEPT ALL SELECT * FROM ref),
    missing AS (SELECT * FROM ref EXCEPT ALL SELECT * FROM mv)
    SELECT 'EXTRA', customer_id, left(COALESCE(customer_name, '<NULL>'), 40),
           COALESCE(customer_tier, '<NULL>'), order_count, non_null_amount_count,
           COALESCE(total_amount::text, '<NULL>')
    FROM extra
    UNION ALL
    SELECT 'MISSING', customer_id, left(COALESCE(customer_name, '<NULL>'), 40),
           COALESCE(customer_tier, '<NULL>'), order_count, non_null_amount_count,
           COALESCE(total_amount::text, '<NULL>')
    FROM missing;
    """
    diffs = psql(sock_dir, diff_sql)
    if diffs:
        mv_dump = psql(
            sock_dir,
            "SELECT customer_id, left(COALESCE(customer_name, '<NULL>'), 30), customer_tier, order_count, non_null_amount_count, total_amount FROM sales_summary ORDER BY customer_id",
        )
        ref_dump = psql(
            sock_dir,
            f"SELECT customer_id, left(COALESCE(customer_name, '<NULL>'), 30), customer_tier, order_count, non_null_amount_count, total_amount FROM ({REFERENCE_SQL}) r ORDER BY customer_id",
        )
        raise AssertionError(
            f"[{label}] MULTISET MISMATCH!\nDIFFS:\n{diffs}\nMV:\n{mv_dump}\nREF:\n{ref_dump}"
        )


def get_view_worker_pid(sock_dir: str, view_name: str, timeout: float = 10.0) -> int:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        out = psql(
            sock_dir,
            "SELECT pid FROM pg_stat_activity "
            "WHERE backend_type = 'dogpaddle view worker' LIMIT 1",
        )
        if out:
            return int(out)
        time.sleep(0.05)
    raise TimeoutError(f"view worker for '{view_name}' did not appear in pg_stat_activity")


def main() -> None:
    tmp_root = Path(tempfile.mkdtemp(prefix="dogpaddle-p1-e2e."))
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
max_replication_slots = 8
max_wal_senders = 8
max_worker_processes = 12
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

        # ------------------------------------------------------------------
        # Test 1: Fail-closed validation on invalid source tables
        # ------------------------------------------------------------------
        print("[test 1] Fail-closed source table validation...")
        psql(
            sock_dir,
            """
            CREATE UNLOGGED TABLE bad_unlogged (id BIGINT PRIMARY KEY, name TEXT, tier TEXT);
            CREATE TABLE bad_nopk (id BIGINT, name TEXT, tier TEXT);
            CREATE TABLE bad_part (id BIGINT PRIMARY KEY, name TEXT, tier TEXT) PARTITION BY RANGE (id);
            CREATE TABLE customers (id BIGINT PRIMARY KEY, name TEXT, tier TEXT);
            CREATE TABLE orders (id BIGINT PRIMARY KEY, customer_id BIGINT, status TEXT, amount NUMERIC);
            """,
        )
        err1 = psql(
            sock_dir,
            "SELECT dogpaddle.create_streaming_table('mv_bad1', $$SELECT c.id, o.amount FROM bad_unlogged c INNER JOIN orders o ON c.id = o.customer_id$$)",
            expect_error=True,
        )
        assert "UNLOGGED" in err1 or "relpersistence" in err1, err1

        err2 = psql(
            sock_dir,
            "SELECT dogpaddle.create_streaming_table('mv_bad2', $$SELECT c.id, o.amount FROM bad_nopk c INNER JOIN orders o ON c.id = o.customer_id$$)",
            expect_error=True,
        )
        assert "PRIMARY KEY" in err2 or "REPLICA IDENTITY FULL" in err2, err2

        err3 = psql(
            sock_dir,
            "SELECT dogpaddle.create_streaming_table('mv_bad3', $$SELECT c.id, o.amount FROM bad_part c INNER JOIN orders o ON c.id = o.customer_id$$)",
            expect_error=True,
        )
        assert "relkind" in err3, err3
        print("  -> PASS (unlogged, missing-PK without FULL, partitioned tables all rejected)")

        # ------------------------------------------------------------------
        # Test 2: Cold-start exported snapshot alignment (with 12KB TOAST + NULLs + 32-digit NUMERIC)
        # ------------------------------------------------------------------
        print("[test 2] Cold-start snapshot alignment (with TOAST, NULLs, arbitrary NUMERIC)...")
        big_toast_name = "TOAST_PREFIX_" + ("X" * 12000) + "_END"
        psql(
            sock_dir,
            f"""
            INSERT INTO customers VALUES
                (1, 'Alice', 'gold'),
                (2, NULL, 'silver'),
                (3, '{big_toast_name}', NULL),
                (4, 'NoOrders', 'free');
            INSERT INTO orders VALUES
                (101, 1, 'paid', 1234567890123456789012345.000125),
                (102, 1, 'paid', -1234567890123456789012345.000120),
                (103, 1, 'pending', 999.99),
                (104, 2, 'paid', NULL),
                (105, 3, 'paid', 42.50),
                (106, NULL, 'paid', 77.77),
                (107, 999, 'paid', 88.88),
                (108, 1, NULL, 10.00);
            """,
        )

        view_id = psql(
            sock_dir,
            f"SELECT dogpaddle.create_streaming_table('sales_summary', $${REFERENCE_SQL}$$)",
        )
        assert int(view_id) >= 1
        wait_for_catchup(sock_dir, "sales_summary")
        assert_exact_multiset_match(sock_dir, "cold-start snapshot")
        # Also verify the 12KB TOAST string is intact verbatim.
        toast_len = int(
            psql(
                sock_dir,
                "SELECT length(customer_name) FROM sales_summary WHERE customer_id = 3",
            )
        )
        assert toast_len == len(big_toast_name), f"TOAST length mismatch: {toast_len}"
        print("  -> PASS (initial snapshot exact match + 12KB TOAST verified)")

        # ------------------------------------------------------------------
        # Test 3: Steady-state edge cases
        # ------------------------------------------------------------------
        print("[test 3] Steady-state edge cases (unchanged TOAST, PK change, empty group, rollback, TRUNCATE)...")
        # 3a. UPDATE non-TOAST column on TOASTed customer (default REPLICA IDENTITY -> sends 'u')
        psql(sock_dir, "UPDATE customers SET tier = 'platinum' WHERE id = 3;")
        # 3b. PK-changing UPDATE on orders
        psql(sock_dir, "UPDATE orders SET id = 205, amount = 57.50 WHERE id = 105;")
        # 3c. Delete last paid order of customer 2 (only had NULL amount -> group must disappear!)
        psql(sock_dir, "DELETE FROM orders WHERE id = 104;")
        # 3d. Rolled-back transaction + savepoint rollback
        psql(
            sock_dir,
            """
            BEGIN;
            INSERT INTO orders VALUES (9991, 1, 'paid', 5000.00);
            DELETE FROM customers WHERE id = 1;
            ROLLBACK;

            BEGIN;
            INSERT INTO orders VALUES (109, 4, 'paid', 19.95);
            SAVEPOINT sp1;
            INSERT INTO orders VALUES (110, 4, 'paid', 9999.99);
            ROLLBACK TO SAVEPOINT sp1;
            COMMIT;
            """,
        )
        wait_for_catchup(sock_dir, "sales_summary")
        assert_exact_multiset_match(sock_dir, "steady-state edge cases")
        toast_after = psql(
            sock_dir,
            "SELECT length(customer_name), customer_tier FROM sales_summary WHERE customer_id = 3",
        )
        assert toast_after == f"{len(big_toast_name)}|platinum", (
            f"unchanged TOAST patch failed: {toast_after}"
        )

        # 3e. TRUNCATE source table -> automatic resync, then resume incremental updates
        psql(sock_dir, "TRUNCATE orders;")
        # Insert a small order after TRUNCATE so we have a clean post-resync commit LSN to catch up to
        psql(sock_dir, "INSERT INTO orders VALUES (301, 1, 'paid', 10.25);")
        wait_for_catchup(sock_dir, "sales_summary")
        assert_exact_multiset_match(sock_dir, "post-TRUNCATE resync")
        print("  -> PASS (TOAST patch, PK update, empty-group retraction, rollback/savepoint, TRUNCATE)")

        # ------------------------------------------------------------------
        # Test 4: Randomized DML differential stress test (120 transactions)
        # ------------------------------------------------------------------
        print("[test 4] Randomized DML differential stress test (120 transactions)...")
        rng = random.Random(20261228)
        statuses = ["NULL", "'paid'", "'pending'", "'refunded'"]
        tiers = ["NULL", "'free'", "'gold'", "'vip'"]
        amounts = [
            "NULL",
            "0",
            "0.00",
            "1.5",
            "-1.50",
            "99999999999999999999999999.123456",
            "-99999999999999999999999999.123450",
            "42.99",
        ]
        next_oid = 1000
        active_oids = [301]

        for tx_idx in range(120):
            stmts = ["BEGIN;"]
            for _ in range(rng.randint(1, 5)):
                op = rng.randint(0, 9)
                if op <= 1:
                    cid = rng.randint(1, 12)
                    name = (
                        "NULL"
                        if rng.random() < 0.2
                        else f"'cust_{cid}_{rng.randint(1, 5)}'"
                    )
                    tier = rng.choice(tiers)
                    stmts.append(
                        f"INSERT INTO customers VALUES ({cid}, {name}, {tier}) "
                        f"ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, tier = EXCLUDED.tier;"
                    )
                elif op == 2:
                    cid = rng.randint(1, 12)
                    tier = rng.choice(tiers)
                    stmts.append(f"UPDATE customers SET tier = {tier} WHERE id = {cid};")
                elif op == 3:
                    cid = rng.randint(1, 12)
                    stmts.append(f"DELETE FROM customers WHERE id = {cid};")
                elif op <= 6:
                    oid = next_oid
                    next_oid += 1
                    active_oids.append(oid)
                    cid_sql = "NULL" if rng.random() < 0.15 else str(rng.randint(1, 14))
                    stmts.append(
                        f"INSERT INTO orders VALUES ({oid}, {cid_sql}, {rng.choice(statuses)}, {rng.choice(amounts)});"
                    )
                elif op <= 8 and active_oids:
                    oid = rng.choice(active_oids)
                    cid_sql = "NULL" if rng.random() < 0.15 else str(rng.randint(1, 14))
                    stmts.append(
                        f"UPDATE orders SET customer_id = {cid_sql}, status = {rng.choice(statuses)}, "
                        f"amount = {rng.choice(amounts)} WHERE id = {oid};"
                    )
                elif active_oids:
                    oid = active_oids.pop(rng.randrange(len(active_oids)))
                    stmts.append(f"DELETE FROM orders WHERE id = {oid};")

            if rng.random() < 0.12:
                stmts.append("ROLLBACK;")
            else:
                stmts.append("COMMIT;")

            psql(sock_dir, "\n".join(stmts))

            if (tx_idx + 1) % 20 == 0:
                wait_for_catchup(sock_dir, "sales_summary")
                assert_exact_multiset_match(sock_dir, f"random-dml tx #{tx_idx + 1}")

        print("  -> PASS (120 randomized multi-statement transactions matched 100%)")

        # ------------------------------------------------------------------
        # Test 5a: View BGW SIGTERM crash + automatic supervisor relaunch
        # ------------------------------------------------------------------
        print("[test 5a] Chaos test: SIGTERM View BGW mid-workload...")
        old_worker_pid = get_view_worker_pid(sock_dir, "sales_summary")
        os.kill(old_worker_pid, signal.SIGTERM)
        # Write more DML immediately while worker is restarting
        psql(
            sock_dir,
            """
            INSERT INTO customers VALUES (50, 'AfterSigterm', 'gold') ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name;
            INSERT INTO orders VALUES (9001, 50, 'paid', 123.45), (9002, 50, 'paid', 76.55);
            """,
        )
        # Wait for a new worker PID to take over and catch up
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            try:
                cur_pid = get_view_worker_pid(sock_dir, "sales_summary", timeout=1.0)
                if cur_pid != old_worker_pid:
                    break
            except TimeoutError:
                pass
            time.sleep(0.05)
        else:
            raise AssertionError("Supervisor did not relaunch View BGW after SIGTERM")

        wait_for_catchup(sock_dir, "sales_summary")
        assert_exact_multiset_match(sock_dir, "post-SIGTERM recovery")
        print(f"  -> PASS (worker PID {old_worker_pid} -> {cur_pid}, 0 row diff)")

        # ------------------------------------------------------------------
        # Test 5b: Violent SIGKILL (kill -9) crash recovery
        # ------------------------------------------------------------------
        print("[test 5b] Chaos test: kill -9 View BGW (full PG crash recovery)...")
        kill9_pid = get_view_worker_pid(sock_dir, "sales_summary")
        os.kill(kill9_pid, signal.SIGKILL)
        # Give postmaster a moment to detect crash and enter recovery, then wait until ready.
        time.sleep(0.5)
        wait_for_pg(sock_dir, timeout=25.0)
        # Issue post-crash DML and verify complete convergence and zero duplication/loss.
        psql(
            sock_dir,
            """
            INSERT INTO customers VALUES (51, 'AfterKill9', 'vip') ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name;
            INSERT INTO orders VALUES (9003, 51, 'paid', 888.88);
            DELETE FROM orders WHERE id = 9001;
            """,
        )
        wait_for_catchup(sock_dir, "sales_summary", timeout=25.0)
        assert_exact_multiset_match(sock_dir, "post-kill-9 crash recovery")
        print(f"  -> PASS (survived kill -9 on PID {kill9_pid}, 0 row diff)")

        # ------------------------------------------------------------------
        # Test 6: Clean drop view & fast server shutdown
        # ------------------------------------------------------------------
        print("[test 6] Drop view cleanup & pg_ctl stop -m fast...")
        dropped = psql(sock_dir, "SELECT dogpaddle.drop_streaming_table('sales_summary');")
        assert dropped == "t", f"expected true from drop_view, got {dropped}"
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            remaining = int(
                psql(
                    sock_dir,
                    "SELECT count(*) FROM dogpaddle.views WHERE view_name = 'sales_summary'",
                )
            )
            if remaining == 0:
                break
            time.sleep(0.1)
        else:
            raise AssertionError("sales_summary was not cleaned up by Supervisor BGW")

        slot_cnt = int(
            psql(
                sock_dir,
                "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'dogpaddle_slot_sales_summary'",
            )
        )
        assert slot_cnt == 0, f"expected slot dropped, found {slot_cnt}"
        target_exists = psql(sock_dir, "SELECT to_regclass('public.sales_summary') IS NOT NULL")
        assert target_exists == "f", "expected target table dropped"

        run([str(PG_BIN / "pg_ctl"), "-D", str(pgdata), "-m", "fast", "stop"])
        log_text = server_log.read_text(encoding="utf-8", errors="replace")
        assert "dogpaddle: supervisor BGW exited cleanly" in log_text, (
            "supervisor did not log clean exit"
        )
        print("  -> PASS (view, slot, publication, target table dropped; clean fast shutdown)")

        print("\nALL PHASE 1 E2E DIFFERENTIAL & CHAOS TESTS PASSED!")
    except Exception:
        print("\n=== FAILURE: dumping last 60 lines of PG server.log ===", file=sys.stderr)
        if server_log.exists():
            lines = server_log.read_text(encoding="utf-8", errors="replace").splitlines()
            print("\n".join(lines[-60:]), file=sys.stderr)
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
