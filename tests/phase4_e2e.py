#!/usr/bin/env python3
"""Phase 4 end-to-end suite for Shared Replication Slot + Local Change Journal +
Fixed Resident View Worker Pool + One-Shot Bootstrap Workers:
1. 6 streaming tables share 1 PG replication slot, 1 publication, and EXACTLY 2
   resident `dogpaddle pool worker` processes (`worker_pool_size = 2`).
2. Dynamic view addition on a new table without restarting the Decoder BGW.
3. Hard crash (`kill -9`) on the shared Decoder BGW -> recovery with 0 diffs.
4. Kafka-style rolling local journal trim (`max_journal_mb=1`, `journal_segment_mb=1`):
   pause ONE pool worker (shard 0) while generating >2.5 MiB of WAL; views on the
   other pool worker (shard 1) stay caught up & unaffected, and when resumed the
   paused shard's views auto-detect `Trimmed`, hand off to Bootstrap Workers, and
   self-heal to 0 diffs.
5. Dropping 1 view keeps shared slot & pool; dropping all views cleans up slot,
   publication, pool workers, Decoder, and local journal directory.
"""

from __future__ import annotations

import os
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
PORT = int(os.environ.get("DOGPADDLE_TEST_PORT", "55436"))
DBNAME = "postgres"


def run(cmd: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, check=check, text=True, capture_output=True)


def psql(sock_dir: str, sql: str) -> str:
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
        raise AssertionError(f"[{label}] MULTISET MISMATCH on {target_table}!\n{diffs}")


def get_backend_pid(sock_dir: str, backend_type: str, timeout: float = 15.0) -> int:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        out = psql(
            sock_dir,
            f"SELECT pid FROM pg_stat_activity WHERE backend_type = '{backend_type}' LIMIT 1",
        )
        if out:
            return int(out)
        time.sleep(0.05)
    raise TimeoutError(f"backend '{backend_type}' not running")


def find_latest_pool_pid(server_log: Path, shard_id: int) -> int:
    needle = f"pool worker started (shard={shard_id}/"
    for line in reversed(server_log.read_text(encoding="utf-8", errors="replace").splitlines()):
        if needle in line:
            return int(line.split("pid=")[1].split(",")[0])
    raise RuntimeError(f"could not find PID for pool worker shard={shard_id}")


def main() -> None:
    tmp_root = Path(tempfile.mkdtemp(prefix="dogpaddle-p4-e2e."))
    pgdata = tmp_root / "pgdata"
    storage_dir = tmp_root / "dp_state"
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
dogpaddle.storage_dir = '{storage_dir}'
dogpaddle.checkpoint_interval_tx = 5
dogpaddle.checkpoint_interval_sec = 60
dogpaddle.max_journal_mb = 1
dogpaddle.journal_segment_mb = 1
dogpaddle.worker_pool_size = 2
dogpaddle.max_bootstrap_workers = 2
"""
            )
        run([str(PG_BIN / "pg_ctl"), "-D", str(pgdata), "-l", str(server_log), "start", "-w"])
        wait_for_pg(sock_dir)
        psql(sock_dir, "CREATE EXTENSION dogpaddle;")

        psql(
            sock_dir,
            """
            CREATE TABLE customers (id BIGINT PRIMARY KEY, name TEXT, tier TEXT);
            CREATE TABLE orders (id BIGINT PRIMARY KEY, customer_id BIGINT, amount NUMERIC, payload TEXT);
            CREATE TABLE events (id BIGINT PRIMARY KEY, tag TEXT, val INT);
            INSERT INTO customers VALUES (1, 'Alice', 'gold'), (2, 'Bob', 'silver');
            INSERT INTO orders VALUES (1, 1, 100.50, 'a'), (2, 2, 50.25, 'b');
            INSERT INTO events VALUES (1, 'click', 10), (2, 'buy', 20);
            """,
        )

        # ------------------------------------------------------------------
        # Test 1: 5 views share 1 slot, 1 pub, and EXACTLY 2 pool workers
        # ------------------------------------------------------------------
        print("[test 1] Five streaming tables share 1 slot, 1 pub, and exactly 2 pool workers...")
        views = [
            ("st_tier_sum", "SELECT c.tier, COUNT(*) AS cnt, SUM(o.amount) AS total FROM customers c JOIN orders o ON c.id = o.customer_id GROUP BY c.tier"),
            ("st_gold_cust", "SELECT id, name, tier FROM customers WHERE tier = 'gold'"),
            ("st_evt_sum", "SELECT tag, SUM(val) AS s FROM events GROUP BY tag"),
            ("st_cust_cnt", "SELECT tier, COUNT(*) AS cnt FROM customers GROUP BY tier"),
            ("st_evt_cnt", "SELECT COUNT(*) AS cnt FROM events"),
        ]
        for name, sql in views:
            psql(sock_dir, f"SELECT dogpaddle.create_streaming_table('{name}', $${sql}$$);")
        wait_for_catchup(sock_dir, [n for n, _ in views])

        slots = psql(sock_dir, "SELECT slot_name FROM pg_replication_slots ORDER BY slot_name")
        assert slots == "dogpaddle_slot_shared", f"expected 1 shared slot, got: {slots!r}"
        pubs = psql(sock_dir, "SELECT pubname FROM pg_publication WHERE pubname LIKE 'dogpaddle_%'")
        assert pubs == "dogpaddle_pub_shared", f"expected 1 shared pub, got: {pubs!r}"
        pool_cnt = int(
            psql(sock_dir, "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'dogpaddle pool worker'")
        )
        assert pool_cnt == 2, f"expected EXACTLY 2 resident pool workers for 5 views, got {pool_cnt}"

        for name, sql in views:
            assert_multiset_equal(sock_dir, name, sql, f"t1-{name}")
        print("  -> PASS (5 views on 1 PG slot + 1 pub + exactly 2 pool workers, 0 diffs)")

        # ------------------------------------------------------------------
        # Test 2: Dynamic 6th view added on new table without restarting Decoder
        # ------------------------------------------------------------------
        print("[test 2] Dynamic 6th view added on new table without interrupting Decoder...")
        psql(sock_dir, "CREATE TABLE audit (id BIGINT PRIMARY KEY, kind TEXT, score INT);")
        psql(sock_dir, "INSERT INTO audit VALUES (1, 'login', 5), (2, 'pay', 9);")
        decoder_pid_before = get_backend_pid(sock_dir, "dogpaddle decoder")

        sql_v6 = "SELECT kind, SUM(score) AS total_score FROM audit GROUP BY kind"
        views.append(("st_audit", sql_v6))
        psql(sock_dir, f"SELECT dogpaddle.create_streaming_table('st_audit', $${sql_v6}$$);")
        wait_for_catchup(sock_dir, [n for n, _ in views])

        psql(
            sock_dir,
            """
            INSERT INTO audit VALUES (3, 'pay', 11);
            INSERT INTO orders VALUES (3, 1, 25.00, 'c');
            UPDATE customers SET tier = 'gold' WHERE id = 2;
            INSERT INTO events VALUES (3, 'click', 30);
            """,
        )
        wait_for_catchup(sock_dir, [n for n, _ in views])

        decoder_pid_after = get_backend_pid(sock_dir, "dogpaddle decoder")
        assert decoder_pid_before == decoder_pid_after, "Decoder should not restart when adding a view"
        pool_cnt = int(
            psql(sock_dir, "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'dogpaddle pool worker'")
        )
        assert pool_cnt == 2, f"expected STILL 2 pool workers for 6 views, got {pool_cnt}"

        for name, sql in views:
            assert_multiset_equal(sock_dir, name, sql, f"t2-{name}")
        print("  -> PASS (6 views on 2 pool workers, live Decoder uninterrupted, 0 diffs)")

        # ------------------------------------------------------------------
        # Test 3: Hard crash (`kill -9`) on shared Decoder BGW -> recovery
        # ------------------------------------------------------------------
        print("[test 3] Hard crash (kill -9) on shared Decoder BGW...")
        dec_pid = get_backend_pid(sock_dir, "dogpaddle decoder")
        os.kill(dec_pid, signal.SIGKILL)
        wait_for_pg(sock_dir)

        psql(
            sock_dir,
            """
            INSERT INTO orders VALUES (4, 2, 77.75, 'd');
            DELETE FROM audit WHERE id = 1;
            INSERT INTO events VALUES (4, 'buy', 40);
            """,
        )
        wait_for_catchup(sock_dir, [n for n, _ in views])
        for name, sql in views:
            assert_multiset_equal(sock_dir, name, sql, f"t3-{name}")
        print("  -> PASS (survived kill -9 on shared Decoder BGW, all 6 views 0 diffs)")

        # ------------------------------------------------------------------
        # Test 4: Pause shard 0 pool worker -> rolling trim -> auto-resync
        # ------------------------------------------------------------------
        print("[test 4] Rolling local journal trim (max_journal_mb=1) + shard auto-resync...")
        # `st_audit` has view_id=6 -> shard 0 (6 % 2 == 0).
        # `st_tier_sum` (id=1), `st_evt_sum` (id=3), `st_evt_cnt` (id=5) -> shard 1.
        shard0_pid = find_latest_pool_pid(server_log, 0)
        shard1_views = ["st_tier_sum", "st_evt_sum", "st_evt_cnt"]
        shard0_views = ["st_gold_cust", "st_cust_cnt", "st_audit"]

        log_offset = server_log.stat().st_size
        os.kill(shard0_pid, signal.SIGSTOP)
        try:
            for i in range(30):
                oid = 100 + i
                psql(
                    sock_dir,
                    f"INSERT INTO orders VALUES ({oid}, 1, 1.00, repeat('X', 90000));",
                )
            psql(sock_dir, "INSERT INTO audit VALUES (10, 'trimmed_test', 99);")
            wait_for_catchup(sock_dir, shard1_views)
            assert_multiset_equal(sock_dir, "st_tier_sum", views[0][1], "t4-shard1-v1")

            trimmed_file = storage_dir / "journal" / "trimmed_lsn"
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline and not trimmed_file.exists():
                time.sleep(0.1)
            assert trimmed_file.exists(), "expected rolling journal GC to trim oldest segment"
        finally:
            os.kill(shard0_pid, signal.SIGCONT)

        wait_for_catchup(sock_dir, shard0_views)
        for name, sql in views:
            assert_multiset_equal(sock_dir, name, sql, f"t4-after-{name}")
        new_log = server_log.read_text(encoding="utf-8", errors="replace")[log_offset:]
        assert "auto-resyncing via cold-start snapshot" in new_log, (
            f"expected automatic Trimmed resync log, got:\n{new_log}"
        )
        print("  -> PASS (rolling trim bounded disk, shard 1 untouched, shard 0 auto-resynced to 0 diffs)")

        # ------------------------------------------------------------------
        # Test 5: Drop 1 view keeps shared slot & pools; drop last cleans all
        # ------------------------------------------------------------------
        print("[test 5] Drop 1 view keeps shared slot & pools; drop last cleans everything...")
        psql(sock_dir, "SELECT dogpaddle.drop_streaming_table('st_audit');")
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if int(psql(sock_dir, "SELECT count(*) FROM dogpaddle.views WHERE view_name = 'st_audit'")) == 0:
                break
            time.sleep(0.05)

        assert psql(sock_dir, "SELECT slot_name FROM pg_replication_slots") == "dogpaddle_slot_shared"
        assert psql(sock_dir, "SELECT pubname FROM pg_publication WHERE pubname = 'dogpaddle_pub_shared'") == "dogpaddle_pub_shared"
        assert int(psql(sock_dir, "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'dogpaddle pool worker'")) == 2

        for name, _ in views[:-1]:
            psql(sock_dir, f"SELECT dogpaddle.drop_streaming_table('{name}');")
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            rem = int(psql(sock_dir, "SELECT count(*) FROM dogpaddle.views"))
            slots_rem = int(psql(sock_dir, "SELECT count(*) FROM pg_replication_slots"))
            pools_rem = int(psql(sock_dir, "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'dogpaddle pool worker'"))
            if rem == 0 and slots_rem == 0 and pools_rem == 0:
                break
            time.sleep(0.05)

        assert int(psql(sock_dir, "SELECT count(*) FROM dogpaddle.views")) == 0
        assert int(psql(sock_dir, "SELECT count(*) FROM pg_replication_slots")) == 0
        assert int(psql(sock_dir, "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'dogpaddle pool worker'")) == 0
        assert int(psql(sock_dir, "SELECT count(*) FROM pg_publication WHERE pubname LIKE 'dogpaddle_%'")) == 0
        assert not (storage_dir / "journal").exists(), "expected journal dir removed after last view dropped"

        run([str(PG_BIN / "pg_ctl"), "-D", str(pgdata), "-m", "fast", "-w", "stop"])
        print("  -> PASS (shared slot/pub/pools/journal cleaned cleanly + fast stop)")
        print("\nALL PHASE 4 SHARED-SLOT, LOCAL-JOURNAL & WORKER-POOL E2E TESTS PASSED!")
    except Exception:
        if server_log.exists():
            print("\n=== PostgreSQL server.log (tail) ===", file=sys.stderr)
            lines = server_log.read_text(encoding="utf-8", errors="replace").splitlines()
            print("\n".join(lines[-80:]), file=sys.stderr)
        raise
    finally:
        subprocess.run(
            [str(PG_BIN / "pg_ctl"), "-D", str(pgdata), "stop", "-m", "immediate"],
            capture_output=True,
        )
        shutil.rmtree(tmp_root, ignore_errors=True)


if __name__ == "__main__":
    main()
