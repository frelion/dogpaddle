"""Shared PostgreSQL 18 E2E harness for DogPaddle test suites (Single Source of Truth)."""

from __future__ import annotations

import os
import subprocess
import time
from pathlib import Path

PG_BIN = Path(os.environ.get("PG_BIN", "/home/antigravity/.pgrx/18.7/pgrx-install/bin"))
DBNAME = "postgres"


def run(cmd: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, check=check, text=True, capture_output=True)


def psql(
    sock_dir: str,
    port: int,
    sql: str,
    *,
    expect_error: bool = False,
    dbname: str = DBNAME,
) -> str:
    cmd = [
        str(PG_BIN / "psql"),
        "-h",
        sock_dir,
        "-p",
        str(port),
        "-d",
        dbname,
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


def wait_for_pg(sock_dir: str, port: int, timeout: float = 25.0, dbname: str = DBNAME) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        proc = subprocess.run(
            [str(PG_BIN / "pg_isready"), "-h", sock_dir, "-p", str(port), "-d", dbname],
            text=True,
            capture_output=True,
        )
        if proc.returncode == 0:
            try:
                if psql(sock_dir, port, "SELECT 1", dbname=dbname) == "1":
                    return
            except RuntimeError:
                pass
        time.sleep(0.1)
    raise TimeoutError("PostgreSQL did not become ready in time")


def wait_for_active(sock_dir: str, port: int, view_name: str, timeout: float = 60.0) -> None:
    deadline = time.monotonic() + timeout
    last = ""
    while time.monotonic() < deadline:
        last = psql(
            sock_dir,
            port,
            f"SELECT status, COALESCE(applied_lsn::text, ''), COALESCE(last_error, '') "
            f"FROM dogpaddle.views WHERE view_name = '{view_name}'",
        )
        if last:
            status, applied_lsn, last_err = last.split("|", 2)
            if status in ("error", "invalid"):
                raise AssertionError(f"streaming table '{view_name}' entered status={status}: {last_err}")
            if status == "active" and applied_lsn:
                return
        time.sleep(0.05)
    raise TimeoutError(f"view '{view_name}' did not become active in time: {last}")


def wait_for_catchup(
    sock_dir: str,
    port: int,
    view_names: str | list[str],
    *,
    target_lsn: str | None = None,
    timeout: float = 25.0,
) -> dict[str, str]:
    names = [view_names] if isinstance(view_names, str) else list(view_names)
    if target_lsn is None:
        target_lsn = psql(
            sock_dir,
            port,
            "SELECT pg_logical_emit_message(true, 'dogpaddle_barrier', '')::text",
        )
    deadline = time.monotonic() + timeout
    last_states: dict[str, str] = {}
    while time.monotonic() < deadline:
        applied: dict[str, str] = {}
        all_ok = True
        for name in names:
            row = psql(
                sock_dir,
                port,
                f"SELECT status, COALESCE(applied_lsn::text, ''), COALESCE(last_error, ''), "
                f"(applied_lsn IS NOT NULL AND applied_lsn >= '{target_lsn}'::pg_lsn)::text "
                f"FROM dogpaddle.views WHERE view_name = '{name}'",
            )
            last_states[name] = row
            if not row:
                all_ok = False
                continue
            status, applied_lsn, last_err, caught_up = row.split("|", 3)
            if status in ("error", "invalid"):
                raise AssertionError(f"streaming table '{name}' entered status={status}: {last_err}")
            if status == "active" and caught_up in ("t", "true"):
                applied[name] = applied_lsn
            else:
                all_ok = False
        if all_ok:
            return applied
        time.sleep(0.05)
    raise TimeoutError(
        f"streaming tables {names} did not catch up to {target_lsn} (last={last_states})"
    )


def assert_multiset_equal(
    sock_dir: str,
    port: int,
    target_table: str,
    ref_sql: str,
    label: str,
    *,
    dump_on_fail: bool = True,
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
    diffs = psql(sock_dir, port, diff_sql)
    if diffs:
        extra = ""
        if dump_on_fail:
            mv_dump = psql(sock_dir, port, f"SELECT row_to_json(t)::text FROM {target_table} t")
            ref_dump = psql(sock_dir, port, f"SELECT row_to_json(t)::text FROM ({ref_sql}) t")
            extra = f"\nMV:\n{mv_dump}\nREF:\n{ref_dump}"
        raise AssertionError(f"[{label}] MULTISET MISMATCH on {target_table}!\nDIFFS:\n{diffs}{extra}")


def get_backend_pid(sock_dir: str, port: int, backend_type: str, timeout: float = 15.0) -> int:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        out = psql(
            sock_dir,
            port,
            f"SELECT pid FROM pg_stat_activity WHERE backend_type = '{backend_type}' LIMIT 1",
        )
        if out:
            return int(out)
        time.sleep(0.05)
    raise TimeoutError(f"backend '{backend_type}' not running")
