#!/usr/bin/env python3
"""Performance & correctness E2E suite for the 5-item optimization pass:
1. 100,000-row streaming cold-start bootstrap (server-side CURSOR + chunked UNNEST)
   verifying exact multiset parity against native SQL.
2. High fan-out Join update: updating 1 dimension row produces 10,000+ output delta
   rows applied via batched UNNEST (verifying exact parity & elapsed time).
3. High-frequency GROUP BY updates exercising UNIQUE NULLS NOT DISTINCT + batched
   UPSERT path (including explicit NULL group key insert/update/delete).
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PG_BIN = Path(
    os.environ.get("PG_BIN", "/home/antigravity/.pgrx/18.7/pgrx-install/bin")
)
PORT = int(os.environ.get("DOGPADDLE_TEST_PORT", "55437"))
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


def wait_for_active(sock_dir: str, view_name: str, timeout: float = 60.0) -> None:
    deadline = time.monotonic() + timeout
    last = ""
    while time.monotonic() < deadline:
        last = psql(
            sock_dir,
            f"SELECT status, COALESCE(applied_lsn::text, ''), COALESCE(last_error, '') "
            f"FROM dogpaddle.views WHERE view_name = '{view_name}'",
        )
        parts = last.split("|")
        if parts[0] == "active" and parts[1]:
            return
        if parts[0] in ("error", "invalid"):
            raise RuntimeError(f"view {view_name} entered failed state: {last}")
        time.sleep(0.1)
    raise TimeoutError(f"view {view_name} did not become active in time: {last}")


def wait_for_catchup(sock_dir: str, view_names: list[str], timeout: float = 60.0) -> None:
    target_lsn = psql(
        sock_dir,
        "SELECT pg_logical_emit_message(true, 'dogpaddle_perf_barrier', '')::text",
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
            parts = row.split("|")
            if parts[0] in ("error", "invalid"):
                raise RuntimeError(f"view {name} entered failed state: {row}")
            if parts[0] != "active" or parts[3] not in ("t", "true"):
                all_ok = False
        if all_ok:
            return
        time.sleep(0.05)
    raise TimeoutError(f"timed out waiting for catchup to {target_lsn}: {last_states}")


def assert_multiset_eq(sock_dir: str, target_table: str, expected_sql: str, label: str) -> None:
    diff = psql(
        sock_dir,
        f"""
        WITH lhs AS (
            SELECT *, count(*) OVER (PARTITION BY t.*) AS _dp_mult FROM {target_table} t
        ),
        rhs AS (
            SELECT *, count(*) OVER (PARTITION BY q.*) AS _dp_mult FROM ({expected_sql}) q
        ),
        d1 AS (SELECT * FROM lhs EXCEPT ALL SELECT * FROM rhs),
        d2 AS (SELECT * FROM rhs EXCEPT ALL SELECT * FROM lhs)
        SELECT (SELECT count(*) FROM d1) + (SELECT count(*) FROM d2)
        """,
    )
    if diff != "0":
        sample = psql(
            sock_dir,
            f"""
            (SELECT 'EXTRA', t::text FROM (SELECT * FROM {target_table} EXCEPT ALL ({expected_sql})) t LIMIT 5)
            UNION ALL
            (SELECT 'MISS', q::text FROM (({expected_sql}) EXCEPT ALL SELECT * FROM {target_table}) q LIMIT 5)
            """,
        )
        raise AssertionError(f"[{label}] multiset mismatch (diff={diff}):\n{sample}")


def main() -> None:
    tmp = Path(tempfile.mkdtemp(prefix="dogpaddle_perf_"))
    data_dir = tmp / "data"
    sock_dir = str(tmp / "sock")
    log_file = tmp / "pg.log"
    Path(sock_dir).mkdir(parents=True, exist_ok=True)
    pg_started = False

    try:
        run(
            [
                str(PG_BIN / "initdb"),
                "-D",
                str(data_dir),
                "--auth=trust",
                "--encoding=UTF8",
                "--locale=C",
            ]
        )
        storage_dir = tmp / "dogpaddle_state"
        with (data_dir / "postgresql.conf").open("a", encoding="utf-8") as f:
            f.write(
                f"""
listen_addresses = ''
unix_socket_directories = '{sock_dir}'
port = {PORT}
wal_level = logical
max_replication_slots = 10
max_wal_senders = 10
max_worker_processes = 16
shared_preload_libraries = 'dogpaddle'
dogpaddle.database = '{DBNAME}'
dogpaddle.storage_dir = '{storage_dir}'
dogpaddle.worker_pool_size = 2
dogpaddle.max_bootstrap_workers = 2
dogpaddle.checkpoint_interval_tx = 500
"""
            )
        run(
            [
                str(PG_BIN / "pg_ctl"),
                "-D",
                str(data_dir),
                "-l",
                str(log_file),
                "-w",
                "start",
            ]
        )
        pg_started = True
        try:
            wait_for_pg(sock_dir)
        except Exception:
            if log_file.exists():
                print(log_file.read_text(encoding="utf-8", errors="replace"), file=sys.stderr)
            raise

        psql(sock_dir, "CREATE EXTENSION dogpaddle")

        # ------------------------------------------------------------------
        # Test 1: 100,000-row streaming cold-start bootstrap (Join + Filter)
        # ------------------------------------------------------------------
        psql(
            sock_dir,
            """
            CREATE TABLE public.dim_region (
                region_id INTEGER PRIMARY KEY,
                region_name TEXT NOT NULL
            );
            INSERT INTO public.dim_region
            SELECT g, 'region_' || g FROM generate_series(1, 10) g;

            CREATE TABLE public.fact_events (
                id BIGINT PRIMARY KEY,
                region_id INTEGER NOT NULL,
                amount BIGINT NOT NULL
            );
            INSERT INTO public.fact_events
            SELECT g, ((g - 1) % 10) + 1, (g % 100)::bigint
            FROM generate_series(1, 100000) g;
            """,
        )

        join_sql = (
            "SELECT f.id, r.region_name, f.amount "
            "FROM public.fact_events f "
            "JOIN public.dim_region r ON f.region_id = r.region_id"
        )
        t0 = time.monotonic()
        psql(sock_dir, f"SELECT dogpaddle.create_streaming_table('public.st_events', $${join_sql}$$)")
        wait_for_active(sock_dir, "st_events", timeout=90.0)
        bootstrap_sec = time.monotonic() - t0
        cnt = psql(sock_dir, "SELECT count(*) FROM public.st_events")
        assert cnt == "100000", f"expected 100000 rows, got {cnt}"
        assert_multiset_eq(sock_dir, "public.st_events", join_sql, "100k_bootstrap_join")
        print(f"[PASS] Test 1: 100k-row streaming cold-start join bootstrap in {bootstrap_sec:.2f}s (0 diffs)")

        # ------------------------------------------------------------------
        # Test 2: High fan-out Join update (1 dim row -> 10,000 output rows)
        # ------------------------------------------------------------------
        t1 = time.monotonic()
        psql(sock_dir, "UPDATE public.dim_region SET region_name = 'region_1_updated' WHERE region_id = 1")
        wait_for_catchup(sock_dir, ["st_events"], timeout=60.0)
        fanout_sec = time.monotonic() - t1
        assert_multiset_eq(sock_dir, "public.st_events", join_sql, "10k_fanout_update")
        print(f"[PASS] Test 2: 10,000-row join fan-out UPDATE applied via UNNEST in {fanout_sec:.2f}s (0 diffs)")

        # ------------------------------------------------------------------
        # Test 3: GROUP BY with UNIQUE NULLS NOT DISTINCT + UPSERT (incl. NULL key)
        # ------------------------------------------------------------------
        psql(
            sock_dir,
            """
            CREATE TABLE public.sales (
                id BIGINT PRIMARY KEY,
                grp TEXT,
                val NUMERIC(12, 2) NOT NULL
            );
            INSERT INTO public.sales VALUES
                (1, 'a', 10.00),
                (2, 'a', 20.00),
                (3, NULL, 5.50),
                (4, NULL, 4.50);
            """,
        )
        agg_sql = (
            "SELECT grp, count(*) AS cnt, sum(val) AS total "
            "FROM public.sales GROUP BY grp"
        )
        psql(sock_dir, f"SELECT dogpaddle.create_streaming_table('public.st_sales_agg', $${agg_sql}$$)")
        wait_for_active(sock_dir, "st_sales_agg", timeout=30.0)

        idx_def = psql(
            sock_dir,
            "SELECT indexdef FROM pg_indexes WHERE schemaname = 'public' AND tablename = 'st_sales_agg'",
        )
        assert "UNIQUE INDEX" in idx_def and "NULLS NOT DISTINCT" in idx_def, (
            f"expected UNIQUE NULLS NOT DISTINCT index, got: {idx_def}"
        )

        # Exercise UPSERT on both non-null and NULL group keys + pure DELETE of a group
        psql(
            sock_dir,
            """
            INSERT INTO public.sales VALUES (5, 'a', 15.25), (6, NULL, 2.00), (7, 'temp', 99.00);
            UPDATE public.sales SET val = 7.50 WHERE id = 3;
            """,
        )
        wait_for_catchup(sock_dir, ["st_sales_agg"], timeout=30.0)
        assert_multiset_eq(sock_dir, "public.st_sales_agg", agg_sql, "agg_upsert_with_null")

        # Update + delete NULL group completely to verify keyed DELETE with NULLS NOT DISTINCT
        psql(sock_dir, "DELETE FROM public.sales WHERE id IN (3, 4, 6, 7)")
        wait_for_catchup(sock_dir, ["st_sales_agg"], timeout=30.0)
        assert_multiset_eq(sock_dir, "public.st_sales_agg", agg_sql, "agg_delete_null_group")

        # Burst 2,000 updates in one transaction on a single table -> verify UPSERT coalescing
        t2 = time.monotonic()
        psql(
            sock_dir,
            "INSERT INTO public.sales SELECT g, 'g_' || (g % 50), (g % 100)::numeric(12,2) FROM generate_series(100, 2099) g",
        )
        wait_for_catchup(sock_dir, ["st_sales_agg"], timeout=30.0)
        agg_sec = time.monotonic() - t2
        assert_multiset_eq(sock_dir, "public.st_sales_agg", agg_sql, "agg_burst_2k")
        print(f"[PASS] Test 3: UNIQUE NULLS NOT DISTINCT + UPSERT (incl. NULL key + 2k burst) in {agg_sec:.2f}s (0 diffs)")

        print("ALL PERF E2E TESTS PASSED!")
    finally:
        if pg_started:
            run(
                [str(PG_BIN / "pg_ctl"), "-D", str(data_dir), "-m", "immediate", "stop"],
                check=False,
            )
        if tmp.exists():
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"PERF E2E FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
