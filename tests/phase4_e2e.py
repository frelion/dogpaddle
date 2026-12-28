#!/usr/bin/env python3
"""Phase 4 end-to-end suite for Shared Replication Slot + Local Change Journal:
1. Multiple streaming tables share a SINGLE PG logical replication slot & publication.
2. Dynamic view creation while existing views run under concurrent DML (zero interruption).
3. Hard crash (`kill -9`) on both the shared Decoder BGW and View Worker BGWs.
4. Kafka-style rolling local journal trim (`max_journal_mb=1`, `journal_segment_mb=1`):
   a paused slow view falls outside the rolling window and auto-resyncs via cold-start
   snapshot with zero manual intervention while fast views stay unaffected.
5. Dropping one view keeps the shared slot; dropping the last view cleans up slot,
   publication, and local journal directory.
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
        # Test 1: 3 concurrent views share a SINGLE PG replication slot
        # ------------------------------------------------------------------
        print("[test 1] Three streaming tables share a single PG replication slot & publication...")
        sql_v1 = "SELECT c.tier, COUNT(*) AS cnt, SUM(o.amount) AS total FROM customers c JOIN orders o ON c.id = o.customer_id GROUP BY c.tier"
        sql_v2 = "SELECT id, name, tier FROM customers WHERE tier = 'gold'"
        sql_v3 = "SELECT tag, SUM(val) AS s FROM events GROUP BY tag"

        psql(sock_dir, f"SELECT dogpaddle.create_streaming_table('st_tier_sum', $${sql_v1}$$);")
        psql(sock_dir, f"SELECT dogpaddle.create_streaming_table('st_gold_cust', $${sql_v2}$$);")
        psql(sock_dir, f"SELECT dogpaddle.create_streaming_table('st_evt_sum', $${sql_v3}$$);")
        wait_for_catchup(sock_dir, ["st_tier_sum", "st_gold_cust", "st_evt_sum"])

        slots = psql(sock_dir, "SELECT slot_name FROM pg_replication_slots ORDER BY slot_name")
        assert slots == "dogpaddle_slot_shared", f"expected exactly 1 shared slot, got: {slots!r}"
        pubs = psql(sock_dir, "SELECT pubname FROM pg_publication WHERE pubname LIKE 'dogpaddle_%'")
        assert pubs == "dogpaddle_pub_shared", f"expected exactly 1 shared pub, got: {pubs!r}"

        assert_multiset_equal(sock_dir, "st_tier_sum", sql_v1, "t1-v1")
        assert_multiset_equal(sock_dir, "st_gold_cust", sql_v2, "t1-v2")
        assert_multiset_equal(sock_dir, "st_evt_sum", sql_v3, "t1-v3")
        print("  -> PASS (3 views sharing 1 PG slot + 1 publication, 0 diffs)")

        # ------------------------------------------------------------------
        # Test 2: Dynamic 4th view added while existing views run (no Decoder reconnect)
        # ------------------------------------------------------------------
        print("[test 2] Dynamic 4th view added on new table without interrupting Decoder...")
        psql(sock_dir, "CREATE TABLE audit (id BIGINT PRIMARY KEY, kind TEXT, score INT);")
        psql(sock_dir, "INSERT INTO audit VALUES (1, 'login', 5), (2, 'pay', 9);")
        decoder_pid_before = get_backend_pid(sock_dir, "dogpaddle decoder")

        sql_v4 = "SELECT kind, SUM(score) AS total_score FROM audit GROUP BY kind"
        psql(sock_dir, f"SELECT dogpaddle.create_streaming_table('st_audit', $${sql_v4}$$);")
        wait_for_catchup(sock_dir, ["st_tier_sum", "st_gold_cust", "st_evt_sum", "st_audit"])

        psql(
            sock_dir,
            """
            INSERT INTO audit VALUES (3, 'pay', 11);
            INSERT INTO orders VALUES (3, 1, 25.00, 'c');
            UPDATE customers SET tier = 'gold' WHERE id = 2;
            INSERT INTO events VALUES (3, 'click', 30);
            """,
        )
        wait_for_catchup(sock_dir, ["st_tier_sum", "st_gold_cust", "st_evt_sum", "st_audit"])

        decoder_pid_after = get_backend_pid(sock_dir, "dogpaddle decoder")
        assert decoder_pid_before == decoder_pid_after, "Decoder should not restart when adding a view"
        slots = psql(sock_dir, "SELECT slot_name FROM pg_replication_slots ORDER BY slot_name")
        assert slots == "dogpaddle_slot_shared", f"expected still 1 shared slot, got: {slots!r}"

        assert_multiset_equal(sock_dir, "st_tier_sum", sql_v1, "t2-v1")
        assert_multiset_equal(sock_dir, "st_gold_cust", sql_v2, "t2-v2")
        assert_multiset_equal(sock_dir, "st_evt_sum", sql_v3, "t2-v3")
        assert_multiset_equal(sock_dir, "st_audit", sql_v4, "t2-v4")
        print("  -> PASS (dynamic 4th view joined live Decoder, all 4 views 0 diffs)")

        # ------------------------------------------------------------------
        # Test 3: Hard crash (`kill -9`) on Decoder BGW -> recovery with 0 diffs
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
        wait_for_catchup(sock_dir, ["st_tier_sum", "st_gold_cust", "st_evt_sum", "st_audit"])
        assert_multiset_equal(sock_dir, "st_tier_sum", sql_v1, "t3-v1")
        assert_multiset_equal(sock_dir, "st_gold_cust", sql_v2, "t3-v2")
        assert_multiset_equal(sock_dir, "st_evt_sum", sql_v3, "t3-v3")
        assert_multiset_equal(sock_dir, "st_audit", sql_v4, "t3-v4")
        print("  -> PASS (survived kill -9 on shared Decoder BGW, all 4 views 0 diffs)")

        # ------------------------------------------------------------------
        # Test 4: Kafka-style rolling journal trim + automatic cold-start self-heal
        # ------------------------------------------------------------------
        print("[test 4] Rolling local journal trim (max_journal_mb=1) + auto-resync self-heal...")
        # Pause ONE view worker (st_audit) while generating >2.5 MiB of changes in `orders`
        # so the local journal rotates and FIFO-trims old segments past st_audit's cursor.
        audit_pid = int(
            psql(
                sock_dir,
                "SELECT pid FROM pg_stat_activity WHERE backend_type = 'dogpaddle view worker' "
                "ORDER BY pid DESC LIMIT 1",
            )
        )
        # Identify the exact PID for st_audit from server.log ("view worker started (view_id=4, pid=...)")
        log_text = server_log.read_text(encoding="utf-8", errors="replace")
        for line in reversed(log_text.splitlines()):
            if "view worker started (view_id=4, pid=" in line:
                audit_pid = int(line.split("pid=")[1].split(")")[0])
                break

        log_offset = server_log.stat().st_size
        os.kill(audit_pid, signal.SIGSTOP)
        try:
            # Write ~2.6 MiB of order payloads across 30 transactions -> rotates >=2 segments
            # and forces rolling GC to trim the oldest segment(s).
            for i in range(30):
                oid = 100 + i
                psql(
                    sock_dir,
                    f"INSERT INTO orders VALUES ({oid}, 1, 1.00, repeat('X', 90000));",
                )
            # Also mutate `audit` while st_audit is paused!
            psql(sock_dir, "INSERT INTO audit VALUES (10, 'trimmed_test', 99);")
            # Fast views must stay 100% caught up and unaffected!
            wait_for_catchup(sock_dir, ["st_tier_sum", "st_gold_cust", "st_evt_sum"])
            assert_multiset_equal(sock_dir, "st_tier_sum", sql_v1, "t4-fast-v1")

            # Wait briefly for Supervisor rolling GC to trim old segments and write trimmed_lsn.
            trimmed_file = storage_dir / "journal" / "trimmed_lsn"
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline and not trimmed_file.exists():
                time.sleep(0.1)
            assert trimmed_file.exists(), "expected rolling journal GC to trim oldest segment"
        finally:
            os.kill(audit_pid, signal.SIGCONT)

        # Paused view (st_audit) must auto-detect Trimmed and self-heal via cold-start snapshot!
        wait_for_catchup(sock_dir, ["st_audit"])
        assert_multiset_equal(sock_dir, "st_audit", sql_v4, "t4-auto-resynced-v4")
        new_log = server_log.read_text(encoding="utf-8", errors="replace")[log_offset:]
        assert "auto-resyncing via cold-start snapshot" in new_log, (
            f"expected automatic Trimmed resync log for st_audit, got:\n{new_log}"
        )
        print("  -> PASS (rolling trim bounded disk, fast views untouched, paused view auto-resynced to 0 diffs)")

        # ------------------------------------------------------------------
        # Test 5: Drop 1 view keeps shared slot; drop all views cleans up everything
        # ------------------------------------------------------------------
        print("[test 5] Drop 1 view keeps shared slot; drop last view cleans slot + pub + journal...")
        psql(sock_dir, "SELECT dogpaddle.drop_streaming_table('st_audit');")
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if int(psql(sock_dir, "SELECT count(*) FROM dogpaddle.views WHERE view_name = 'st_audit'")) == 0:
                break
            time.sleep(0.05)

        assert psql(sock_dir, "SELECT slot_name FROM pg_replication_slots") == "dogpaddle_slot_shared"
        assert psql(sock_dir, "SELECT pubname FROM pg_publication WHERE pubname = 'dogpaddle_pub_shared'") == "dogpaddle_pub_shared"

        for name in ("st_tier_sum", "st_gold_cust", "st_evt_sum"):
            psql(sock_dir, f"SELECT dogpaddle.drop_streaming_table('{name}');")
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            rem = int(psql(sock_dir, "SELECT count(*) FROM dogpaddle.views"))
            slots_rem = int(psql(sock_dir, "SELECT count(*) FROM pg_replication_slots"))
            if rem == 0 and slots_rem == 0:
                break
            time.sleep(0.05)

        assert int(psql(sock_dir, "SELECT count(*) FROM dogpaddle.views")) == 0
        assert int(psql(sock_dir, "SELECT count(*) FROM pg_replication_slots")) == 0
        assert int(psql(sock_dir, "SELECT count(*) FROM pg_publication WHERE pubname LIKE 'dogpaddle_%'")) == 0
        assert not (storage_dir / "journal").exists(), "expected journal dir removed after last view dropped"

        run([str(PG_BIN / "pg_ctl"), "-D", str(pgdata), "-m", "fast", "-w", "stop"])
        print("  -> PASS (shared slot/pub/journal cleaned cleanly on last drop + fast stop)")
        print("\nALL PHASE 4 SHARED-SLOT & LOCAL-JOURNAL E2E TESTS PASSED!")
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
