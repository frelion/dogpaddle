#!/usr/bin/env python3
"""Phase 3 production-hardening end-to-end test suite against real PostgreSQL 18:
  1. DBSP disk spill + max_rss_mb + initial checkpoint persistence
  2. Periodic checkpoint rotation + warm checkpoint resume WITH silent replay (SIGTERM)
  3. Hard PG crash recovery (`kill -9`) via warm checkpoint resume + silent replay
  4. Self-healing cold-start fallback when checkpoint directory is corrupted/deleted
  5. WAL replication slot lag circuit breaker via SIGHUP reload + slot drop + recovery
  6. Cleanup on drop (storage dir + slot + publication + target table) + fast stop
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
PORT = int(os.environ.get("DOGPADDLE_TEST_PORT", "55435"))
DBNAME = "postgres"

REF_SQL = """
SELECT c.id AS customer_id,
       c.tier,
       COUNT(*) AS order_cnt,
       COUNT(DISTINCT o.category) AS distinct_cats,
       SUM(o.amount) AS total_amount,
       MIN(o.amount) AS min_amount,
       MAX(o.amount) AS max_amount,
       AVG(o.amount) AS avg_amount
FROM public.customers c
INNER JOIN public.orders o ON o.customer_id = c.id
WHERE o.status = 'paid'
GROUP BY c.id, c.tier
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
    sock_dir: str, view_name: str, timeout: float = 25.0
) -> None:
    target_lsn = psql(
        sock_dir,
        "SELECT pg_logical_emit_message(true, 'dogpaddle_barrier', '')::text",
    )
    deadline = time.monotonic() + timeout
    last_row = ""
    while time.monotonic() < deadline:
        row = psql(
            sock_dir,
            f"SELECT status, COALESCE(applied_lsn::text, ''), COALESCE(last_error, ''), "
            f"(applied_lsn IS NOT NULL AND applied_lsn >= '{target_lsn}'::pg_lsn)::text "
            f"FROM dogpaddle.views WHERE view_name = '{view_name}'",
        )
        last_row = row
        if row:
            status, _lsn, last_err, caught_up = row.split("|", 3)
            if status in ("error", "invalid"):
                raise AssertionError(
                    f"streaming table '{view_name}' entered status={status}: {last_err}"
                )
            if status == "active" and caught_up in ("t", "true"):
                return
        time.sleep(0.05)
    raise TimeoutError(
        f"streaming table '{view_name}' did not catch up to {target_lsn} (last={last_row})"
    )


def assert_multiset_equal(sock_dir: str, target_table: str, ref_sql: str, label: str) -> None:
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


def get_view_worker_pid(sock_dir: str, timeout: float = 10.0) -> int:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        pid_str = psql(
            sock_dir,
            "SELECT pid FROM pg_stat_activity WHERE backend_type = 'dogpaddle pool worker' LIMIT 1",
        )
        if pid_str:
            return int(pid_str)
        time.sleep(0.05)
    raise TimeoutError("no dogpaddle pool worker found in pg_stat_activity")


def get_view_checkpoint_info(sock_dir: str, view_name: str) -> tuple[int, str, str, str, str]:
    row = psql(
        sock_dir,
        f"SELECT view_id, status, COALESCE(applied_lsn::text, ''), "
        f"COALESCE(checkpoint_lsn::text, ''), COALESCE(checkpoint_uuid, '') "
        f"FROM dogpaddle.views WHERE view_name = '{view_name}'",
    )
    vid, status, applied, cp_lsn, cp_uuid = row.split("|", 4)
    return int(vid), status, applied, cp_lsn, cp_uuid


def write_guc_override(pgdata: Path, lines: dict[str, str]) -> None:
    conf_path = pgdata / "dogpaddle_test.conf"
    with open(conf_path, "w", encoding="utf-8") as f:
        for k, v in lines.items():
            f.write(f"{k} = {v}\n")


def main() -> None:
    tmp_root = Path(tempfile.mkdtemp(prefix="dogpaddle-p3-e2e."))
    pgdata = tmp_root / "pgdata"
    storage_dir = tmp_root / "dbsp_storage"
    sock_dir = str(tmp_root)
    server_log = tmp_root / "server.log"

    try:
        print(f"[setup] Initializing PG18 cluster at {pgdata} (port {PORT})")
        run([str(PG_BIN / "initdb"), "--locale=C.UTF-8", "-D", str(pgdata)])
        write_guc_override(
            pgdata,
            {
                "dogpaddle.min_spill_bytes": "0",
                "dogpaddle.max_rss_mb": "256",
                "dogpaddle.checkpoint_interval_tx": "5",
                "dogpaddle.checkpoint_interval_sec": "60",
                "dogpaddle.max_slot_lag_kb": "1048576",
            },
        )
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
dogpaddle.worker_pool_size = 1
include = 'dogpaddle_test.conf'
"""
            )

        run(
            [
                str(PG_BIN / "pg_ctl"),
                "-D",
                str(pgdata),
                "-l",
                str(server_log),
                "-w",
                "start",
            ]
        )
        wait_for_pg(sock_dir)
        psql(sock_dir, "CREATE EXTENSION dogpaddle;")

        # ------------------------------------------------------------------
        # Test 1: Disk spill files, max_rss_mb, and initial checkpoint
        # ------------------------------------------------------------------
        print("[test 1] Disk spill, max_rss_mb, and initial checkpoint persistence...")
        psql(
            sock_dir,
            """
            CREATE TABLE public.customers (
                id   BIGINT PRIMARY KEY,
                tier TEXT NOT NULL,
                bio  TEXT NOT NULL
            );
            CREATE TABLE public.orders (
                id          BIGINT PRIMARY KEY,
                customer_id BIGINT NOT NULL,
                status      TEXT NOT NULL,
                category    TEXT NOT NULL,
                amount      NUMERIC(38, 6) NOT NULL,
                payload     TEXT NOT NULL
            );
            INSERT INTO public.customers VALUES
                (1, 'gold', repeat('A', 12000)),
                (2, 'silver', repeat('B', 12000)),
                (3, 'bronze', 'short');
            INSERT INTO public.orders VALUES
                (101, 1, 'paid', 'books', 123456789012345678901234.123456, repeat('X', 12000)),
                (102, 1, 'paid', 'music', 100.500000, 'm1'),
                (103, 1, 'pending', 'books', 999.000000, 'p1'),
                (104, 2, 'paid', 'books', 50.250000, repeat('Y', 12000));
            """,
        )

        psql(
            sock_dir,
            f"SELECT dogpaddle.create_streaming_table('sales_summary', $q${REF_SQL}$q$);",
        )
        wait_for_catchup(sock_dir, "sales_summary")
        assert_multiset_equal(sock_dir, "public.sales_summary", REF_SQL, "t1-initial")

        view_id, status, applied0, cp_lsn0, cp_uuid0 = get_view_checkpoint_info(
            sock_dir, "sales_summary"
        )
        assert status == "active", f"expected active, got {status}"
        assert cp_uuid0 != "", "expected initial checkpoint_uuid to be persisted"
        assert cp_lsn0 != "", "expected initial checkpoint_lsn to be persisted"
        view_dir = storage_dir / f"view_{view_id}"
        assert view_dir.is_dir(), f"expected DBSP storage dir {view_dir} to exist"
        stored_files = list(view_dir.rglob("*"))
        assert len(stored_files) > 0, f"expected spill/checkpoint files inside {view_dir}"
        print(
            f"[test 1] PASS (view_id={view_id}, cp0={cp_uuid0[:8]}.. at {cp_lsn0}, {len(stored_files)} storage entries)"
        )

        # ------------------------------------------------------------------
        # Test 2: Periodic checkpoint rotation + Warm Resume WITH Silent Replay (SIGTERM)
        # ------------------------------------------------------------------
        print(
            "[test 2] Periodic checkpoint rotation + warm resume with silent replay (SIGTERM)..."
        )
        # 5 source transactions -> reaches dogpaddle.checkpoint_interval_tx = 5
        psql(sock_dir, "INSERT INTO public.orders VALUES (105, 2, 'paid', 'games', 75.000000, 'g1');")
        psql(sock_dir, "INSERT INTO public.orders VALUES (106, 3, 'paid', 'books', 10.000000, 'b1');")
        psql(sock_dir, "UPDATE public.orders SET amount = 110.500000 WHERE id = 102;")
        psql(sock_dir, "UPDATE public.customers SET tier = 'platinum' WHERE id = 1;")
        psql(sock_dir, "INSERT INTO public.orders VALUES (107, 1, 'paid', 'games', 25.000000, 'g2');")
        wait_for_catchup(sock_dir, "sales_summary")
        assert_multiset_equal(sock_dir, "public.sales_summary", REF_SQL, "t2-after-5-txns")

        deadline = time.monotonic() + 5.0
        _, _, applied1, cp_lsn1, cp_uuid1 = get_view_checkpoint_info(sock_dir, "sales_summary")
        while cp_uuid1 == cp_uuid0 and time.monotonic() < deadline:
            time.sleep(0.05)
            _, _, applied1, cp_lsn1, cp_uuid1 = get_view_checkpoint_info(sock_dir, "sales_summary")
        assert cp_uuid1 != cp_uuid0, (
            f"expected periodic checkpoint rotation after 5 txns, still {cp_uuid1}"
        )
        assert (
            psql(sock_dir, f"SELECT ('{cp_lsn1}'::pg_lsn > '{cp_lsn0}'::pg_lsn)::text")
            in ("t", "true")
        ), f"expected checkpoint_lsn to advance ({cp_lsn0} -> {cp_lsn1})"

        # Now apply 2 MORE source txns (below checkpoint_interval_tx = 5) so applied_lsn > checkpoint_lsn!
        psql(sock_dir, "INSERT INTO public.orders VALUES (108, 2, 'paid', 'music', 33.333333, 'm2');")
        psql(sock_dir, "DELETE FROM public.orders WHERE id = 106;")  # retracts customer 3 completely!
        wait_for_catchup(sock_dir, "sales_summary")
        assert_multiset_equal(sock_dir, "public.sales_summary", REF_SQL, "t2-uncheckpointed-gap")

        _, _, applied2, cp_lsn2, cp_uuid2 = get_view_checkpoint_info(sock_dir, "sales_summary")
        assert cp_uuid2 == cp_uuid1, "expected no new checkpoint yet after only 2 txns"
        assert (
            psql(sock_dir, f"SELECT ('{applied2}'::pg_lsn > '{cp_lsn2}'::pg_lsn)::text")
            in ("t", "true")
        ), f"expected applied_lsn ({applied2}) > checkpoint_lsn ({cp_lsn2})"

        # Verify shared slot exists and Decoder already advanced PG confirmed_flush_lsn
        # past checkpoint_lsn (local journal decouples PG pg_wal from view checkpoints).
        slot_cf = psql(
            sock_dir,
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots "
            "WHERE slot_name = 'dogpaddle_slot_shared'",
        )
        assert slot_cf, "expected shared slot 'dogpaddle_slot_shared' to exist"
        assert (
            psql(sock_dir, f"SELECT ('{slot_cf}'::pg_lsn >= '{cp_lsn2}'::pg_lsn)::text")
            in ("t", "true")
        ), f"expected Decoder to advance shared slot ({slot_cf}) >= checkpoint_lsn ({cp_lsn2})"

        # Terminate View BGW with SIGTERM and write 2 more txns while it restarts!
        log_offset = server_log.stat().st_size
        worker_pid = get_view_worker_pid(sock_dir)
        os.kill(worker_pid, signal.SIGTERM)
        psql(sock_dir, "INSERT INTO public.orders VALUES (109, 3, 'paid', 'music', 88.880000, 'm3');")
        psql(sock_dir, "UPDATE public.orders SET status = 'paid' WHERE id = 103;")
        wait_for_catchup(sock_dir, "sales_summary")
        assert_multiset_equal(sock_dir, "public.sales_summary", REF_SQL, "t2-after-warm-resume")

        new_log = server_log.read_text(encoding="utf-8", errors="replace")[log_offset:]
        assert "resumed from checkpoint" in new_log, (
            f"expected warm checkpoint resume in log, got:\n{new_log}"
        )
        assert "silent-replayed tx" in new_log, (
            f"expected silent replay of (checkpoint_lsn, applied_lsn] in log, got:\n{new_log}"
        )
        assert "created slot" not in new_log, (
            f"unexpected cold-start slot recreation during warm resume!\n{new_log}"
        )
        print("[test 2] PASS (checkpoint rotated, slot ack invariant held, warm resume + silent replay verified)")

        # ------------------------------------------------------------------
        # Test 3: Hard PG crash (`kill -9`) recovery via Warm Checkpoint Resume
        # ------------------------------------------------------------------
        print("[test 3] Hard PG crash (kill -9) recovery via warm checkpoint resume...")
        # Ensure we have an uncheckpointed gap applied_lsn > checkpoint_lsn before kill -9
        psql(sock_dir, "INSERT INTO public.orders VALUES (110, 1, 'paid', 'tools', 12.500000, 't1');")
        psql(sock_dir, "UPDATE public.orders SET amount = 60.000000 WHERE id = 104;")
        wait_for_catchup(sock_dir, "sales_summary")
        _, _, applied3, cp_lsn3, _ = get_view_checkpoint_info(sock_dir, "sales_summary")
        if (
            psql(sock_dir, f"SELECT ('{applied3}'::pg_lsn <= '{cp_lsn3}'::pg_lsn)::text")
            in ("t", "true")
        ):
            # If the previous txns happened to hit the 5-tx boundary, add 2 more!
            psql(sock_dir, "INSERT INTO public.orders VALUES (111, 2, 'paid', 'tools', 15.000000, 't2');")
            psql(sock_dir, "UPDATE public.customers SET tier = 'diamond' WHERE id = 2;")
            wait_for_catchup(sock_dir, "sales_summary")
            _, _, applied3, cp_lsn3, _ = get_view_checkpoint_info(sock_dir, "sales_summary")

        assert (
            psql(sock_dir, f"SELECT ('{applied3}'::pg_lsn > '{cp_lsn3}'::pg_lsn)::text")
            in ("t", "true")
        ), f"expected applied_lsn ({applied3}) > checkpoint_lsn ({cp_lsn3}) before kill -9"

        log_offset = server_log.stat().st_size
        worker_pid = get_view_worker_pid(sock_dir)
        os.kill(worker_pid, signal.SIGKILL)
        wait_for_pg(sock_dir)

        # Write 3 more txns after PG crash recovery
        psql(sock_dir, "INSERT INTO public.orders VALUES (112, 3, 'paid', 'tools', 44.000000, 't3');")
        psql(sock_dir, "DELETE FROM public.orders WHERE id = 109;")
        psql(sock_dir, "UPDATE public.orders SET category = 'books' WHERE id = 105;")
        wait_for_catchup(sock_dir, "sales_summary")
        assert_multiset_equal(sock_dir, "public.sales_summary", REF_SQL, "t3-after-sigkill-warm-resume")

        new_log = server_log.read_text(encoding="utf-8", errors="replace")[log_offset:]
        assert "resumed from checkpoint" in new_log, (
            f"expected warm checkpoint resume after kill -9, got:\n{new_log}"
        )
        assert "silent-replayed tx" in new_log, (
            f"expected silent replay after kill -9, got:\n{new_log}"
        )
        assert "created slot" not in new_log, (
            f"unexpected cold-start fallback after kill -9!\n{new_log}"
        )
        print("[test 3] PASS (kill -9 PG crash recovered via warm checkpoint + silent replay, 0 diffs)")

        # ------------------------------------------------------------------
        # Test 4: Self-healing fallback when checkpoint directory is wiped
        # ------------------------------------------------------------------
        print("[test 4] Self-healing fallback when checkpoint directory is deleted...")
        shutil.rmtree(view_dir)
        assert not view_dir.exists()

        log_offset = server_log.stat().st_size
        worker_pid = get_view_worker_pid(sock_dir)
        os.kill(worker_pid, signal.SIGTERM)
        psql(sock_dir, "INSERT INTO public.orders VALUES (113, 1, 'paid', 'books', 7.250000, 'b2');")
        wait_for_catchup(sock_dir, "sales_summary")
        assert_multiset_equal(sock_dir, "public.sales_summary", REF_SQL, "t4-corrupt-fallback")

        new_log = server_log.read_text(encoding="utf-8", errors="replace")[log_offset:]
        assert "warm checkpoint resume unavailable" in new_log, (
            f"expected warm resume fallback warning, got:\n{new_log}"
        )
        assert "falling back to cold-start snapshot resync" in new_log, (
            f"expected cold-start fallback message, got:\n{new_log}"
        )
        assert view_dir.is_dir(), "expected storage directory to be recreated after fallback"
        print("[test 4] PASS (corrupt/missing checkpoint safely fell back to cold start, 0 diffs)")

        # ------------------------------------------------------------------
        # Test 5: WAL replication slot lag circuit breaker via SIGHUP reload
        # ------------------------------------------------------------------
        print("[test 5] WAL replication slot lag circuit breaker (SIGHUP reload)...")
        write_guc_override(
            pgdata,
            {
                "dogpaddle.min_spill_bytes": "0",
                "dogpaddle.max_rss_mb": "256",
                "dogpaddle.checkpoint_interval_tx": "10000",
                "dogpaddle.checkpoint_interval_sec": "3600",
                "dogpaddle.max_slot_lag_kb": "64",
            },
        )
        psql(sock_dir, "SELECT pg_reload_conf();")
        time.sleep(0.3)

        # If the lag fuse didn't already trip immediately on reload, stall the shared
        # Decoder BGW with SIGSTOP while generating ~500 KiB of WAL.
        dec_pid_str = psql(
            sock_dir,
            "SELECT pid FROM pg_stat_activity WHERE backend_type = 'dogpaddle decoder' LIMIT 1",
        )
        decoder_pid = int(dec_pid_str) if dec_pid_str else None
        if decoder_pid is not None:
            os.kill(decoder_pid, signal.SIGSTOP)
        try:
            if decoder_pid is not None:
                for i in range(12):
                    oid = 500 + i
                    psql(
                        sock_dir,
                        f"INSERT INTO public.orders VALUES ({oid}, 1, 'pending', 'bulk', 1.000000, "
                        f"(SELECT string_agg(md5(g::text || '{oid}'), '') FROM generate_series(1, 400) g));",
                    )

            deadline = time.monotonic() + 20.0
            tripped = False
            last_err = ""
            resumed = decoder_pid is None
            while time.monotonic() < deadline:
                row = psql(
                    sock_dir,
                    "SELECT status, COALESCE(last_error, '') FROM dogpaddle.views WHERE view_name = 'sales_summary'",
                )
                status, last_err = row.split("|", 1)
                if not resumed and status == "error" and decoder_pid is not None:
                    try:
                        os.kill(decoder_pid, signal.SIGCONT)
                    except ProcessLookupError:
                        pass
                    resumed = True
                slot_cnt = int(
                    psql(
                        sock_dir,
                        "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'dogpaddle_slot_shared'",
                    )
                )
                if status == "error" and slot_cnt == 0:
                    tripped = True
                    break
                time.sleep(0.1)
        finally:
            if decoder_pid is not None:
                try:
                    os.kill(decoder_pid, signal.SIGCONT)
                except ProcessLookupError:
                    pass

        assert tripped, (
            f"WAL lag circuit breaker did not trip or did not drop slot! last_err={last_err}"
        )
        assert "max_slot_lag_kb" in last_err and "circuit breaker" in last_err, (
            f"unexpected circuit breaker last_error: {last_err}"
        )
        worker_cnt = int(
            psql(
                sock_dir,
                "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'dogpaddle pool worker'",
            )
        )
        assert worker_cnt == 0, f"expected 0 pool workers after circuit breaker, got {worker_cnt}"

        # Restore normal GUC limits and verify refresh_streaming_table recovers cleanly!
        write_guc_override(
            pgdata,
            {
                "dogpaddle.min_spill_bytes": "0",
                "dogpaddle.max_rss_mb": "256",
                "dogpaddle.checkpoint_interval_tx": "5",
                "dogpaddle.checkpoint_interval_sec": "60",
                "dogpaddle.max_slot_lag_kb": "1048576",
            },
        )
        psql(sock_dir, "SELECT pg_reload_conf();")
        time.sleep(0.3)
        psql(sock_dir, "SELECT dogpaddle.refresh_streaming_table('sales_summary');")
        wait_for_catchup(sock_dir, "sales_summary")
        assert_multiset_equal(sock_dir, "public.sales_summary", REF_SQL, "t5-recovered-after-lag-fuse")
        print("[test 5] PASS (WAL lag fuse tripped, dropped slot, stopped worker, and refresh recovered cleanly)")

        # ------------------------------------------------------------------
        # Test 6: Drop cleans up storage dir + slot + pub + table, clean fast stop
        # ------------------------------------------------------------------
        print("[test 6] Drop cleanup (storage dir + slot + pub + table) and fast stop...")
        psql(sock_dir, "SELECT dogpaddle.drop_streaming_table('sales_summary');")
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            if (
                int(
                    psql(
                        sock_dir,
                        "SELECT count(*) FROM dogpaddle.views WHERE view_name = 'sales_summary'",
                    )
                )
                == 0
            ):
                break
            time.sleep(0.05)

        assert not view_dir.exists(), f"storage directory {view_dir} was not cleaned up on drop"
        assert (
            int(
                psql(
                    sock_dir,
                    "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'dogpaddle_slot_shared'",
                )
            )
            == 0
        )
        assert (
            int(
                psql(
                    sock_dir,
                    "SELECT count(*) FROM pg_publication WHERE pubname = 'dogpaddle_pub_shared'",
                )
            )
            == 0
        )
        assert psql(sock_dir, "SELECT to_regclass('public.sales_summary') IS NULL") in ("t", "true")

        run([str(PG_BIN / "pg_ctl"), "-D", str(pgdata), "-m", "fast", "-w", "stop"])
        print("[test 6] PASS (storage dir removed, PG fast stop exited 0)")
        print("\nALL PHASE 3 E2E TESTS PASSED!")
    except Exception:
        if server_log.exists():
            print("\n=== PostgreSQL server.log (tail) ===", file=sys.stderr)
            lines = server_log.read_text(encoding="utf-8", errors="replace").splitlines()
            print("\n".join(lines[-100:]), file=sys.stderr)
        raise
    finally:
        subprocess.run(
            [str(PG_BIN / "pg_ctl"), "-D", str(pgdata), "-m", "immediate", "stop"],
            capture_output=True,
        )
        shutil.rmtree(tmp_root, ignore_errors=True)


if __name__ == "__main__":
    main()
