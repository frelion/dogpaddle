"""Shared PostgreSQL 18 E2E harness for DogPaddle test suites (Single Source of Truth).

Only this module may invoke `initdb` or `pg_ctl` (enforced by `scripts/entropy.py`).
"""

from __future__ import annotations

import os
import random
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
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
    user: str | None = None,
) -> str:
    cmd = [
        str(PG_BIN / "psql"),
        "-h",
        sock_dir,
        "-p",
        str(port),
        "-d",
        dbname,
        *(["-U", user] if user else []),
        "-X",
        "-v",
        "ON_ERROR_STOP=1",
        "-qAt",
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
                raise AssertionError(
                    f"streaming table '{view_name}' entered status={status}: {last_err}"
                )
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
    poll_interval: float = 0.05,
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
                raise AssertionError(
                    f"streaming table '{name}' entered status={status}: {last_err}"
                )
            if status == "active" and caught_up in ("t", "true"):
                applied[name] = applied_lsn
            else:
                all_ok = False
        if all_ok:
            return applied
        time.sleep(poll_interval)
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
    SET bytea_output = 'hex';
    WITH mv AS (SELECT * FROM {target_table}),
         ref AS ({ref_sql}),
         mv_txt AS (SELECT (mv.*)::text COLLATE "C" AS r FROM mv),
         ref_txt AS (SELECT (ref.*)::text COLLATE "C" AS r FROM ref),
         extra AS (SELECT r FROM mv_txt EXCEPT ALL SELECT r FROM ref_txt),
         missing AS (SELECT r FROM ref_txt EXCEPT ALL SELECT r FROM mv_txt)
    SELECT 'EXTRA', r FROM extra
    UNION ALL
    SELECT 'MISSING', r FROM missing;
    """
    diffs = psql(sock_dir, port, diff_sql)
    if diffs:
        extra = ""
        if dump_on_fail:
            mv_dump = psql(sock_dir, port, f"SET bytea_output = 'hex'; SELECT (t.*)::text FROM {target_table} t")
            ref_dump = psql(sock_dir, port, f"SET bytea_output = 'hex'; SELECT (t.*)::text FROM ({ref_sql}) t")
            extra = f"\nMV:\n{mv_dump}\nREF:\n{ref_dump}"
        raise AssertionError(
            f"[{label}] BYTE-EXACT MULTISET MISMATCH on {target_table}!\nDIFFS:\n{diffs}{extra}"
        )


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


class PgCluster:
    """Throw-away PG18 cluster with dogpaddle preloaded (context manager)."""

    def __init__(
        self,
        prefix: str,
        port: int,
        extra_conf: str = "",
        init_overrides: dict[str, str] | None = None,
    ) -> None:
        self.port = port
        self.tmp = Path(tempfile.mkdtemp(prefix=prefix))
        self.data = self.tmp / "data"
        self.sock = str(self.tmp / "sock")
        self.log = self.tmp / "pg.log"
        self.storage = self.tmp / "dp_state"
        self.extra_conf = extra_conf
        self.init_overrides = init_overrides or {}
        self._override_path = self.data / "dogpaddle_override.conf"
        self._started = False

    def _write_overrides(self, overrides: dict[str, str]) -> None:
        with self._override_path.open("w", encoding="utf-8") as f:
            for k, v in overrides.items():
                f.write(f"{k} = {v}\n")

    def __enter__(self) -> PgCluster:
        if self._started:
            return self
        Path(self.sock).mkdir(parents=True, exist_ok=True)
        run(
            [
                str(PG_BIN / "initdb"),
                "-D",
                str(self.data),
                "--auth=trust",
                "--encoding=UTF8",
                "--locale=C",
            ]
        )
        self._write_overrides(self.init_overrides)
        guc_seed_raw = os.environ.get("DP_GUC_SEED")
        guc_seed = int(guc_seed_raw) if guc_seed_raw is not None else 0
        g_rng = random.Random(guc_seed)
        hostile_gucs = {
            "bytea_output": "'escape'" if (guc_seed % 4 != 0 or guc_seed == 0) else "'hex'",
            "datestyle": f"'{g_rng.choice(['German, DMY', 'Postgres, MDY', 'SQL, DMY', 'ISO, YMD'])}'",
            "intervalstyle": f"'{g_rng.choice(['sql_standard', 'postgres_verbose', 'iso_8601', 'postgres'])}'",
            "timezone": f"'{g_rng.choice(['Asia/Kathmandu', 'America/New_York', 'UTC'])}'",
            "extra_float_digits": str(g_rng.choice([-5, 0, 3])),
            "synchronous_commit": "'off'" if g_rng.choice([True, False]) else "'on'",
        }
        hostile_lines = "".join(f"{k} = {v}\n" for k, v in hostile_gucs.items())
        print(f"[harness] DP_GUC_SEED={guc_seed} gucs={hostile_gucs}")
        with (self.data / "postgresql.conf").open("a", encoding="utf-8") as f:
            f.write(
                f"listen_addresses = ''\n"
                f"unix_socket_directories = '{self.sock}'\n"
                f"port = {self.port}\n"
                "wal_level = logical\n"
                "max_replication_slots = 16\n"
                "max_wal_senders = 16\n"
                "max_worker_processes = 20\n"
                "log_min_messages = log\n"
                "shared_preload_libraries = 'dogpaddle'\n"
                f"dogpaddle.database = '{DBNAME}'\n"
                f"dogpaddle.storage_dir = '{self.storage}'\n"
                f"{hostile_lines}"
                "include = 'dogpaddle_override.conf'\n"
                f"{self.extra_conf}\n"
            )
        run([str(PG_BIN / "pg_ctl"), "-D", str(self.data), "-l", str(self.log), "-w", "start"])
        self._started = True
        self.wait_ready()
        self.sql("CREATE EXTENSION dogpaddle")
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if exc_type is not None and self.log.exists():
            lines = self.log.read_text(encoding="utf-8", errors="replace").splitlines()
            print("\n=== FAILURE: last 80 lines of PG server.log ===", file=sys.stderr)
            print("\n".join(lines[-80:]), file=sys.stderr)
        if self._started:
            run([str(PG_BIN / "pg_ctl"), "-D", str(self.data), "-m", "immediate", "stop"], check=False)
            self._started = False
        shutil.rmtree(self.tmp, ignore_errors=True)

    def sql(self, sql: str, **kw) -> str:
        return psql(self.sock, self.port, sql, **kw)

    @property
    def db_oid(self) -> int:
        return int(self.sql("SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database()"))

    @property
    def slot_name(self) -> str:
        return f"dogpaddle_slot_{self.db_oid}"

    @property
    def db_storage(self) -> Path:
        return self.storage / f"db_{self.db_oid}"

    @property
    def journal_dir(self) -> Path:
        return self.db_storage / "journal"

    def slot_count(self, slot_name: str | None = None) -> int:
        target = self.slot_name if slot_name is None else slot_name
        return int(self.sql(f"SELECT count(*) FROM pg_replication_slots WHERE slot_name = '{target}'"))

    def wait_ready(self, timeout: float = 25.0) -> None:
        wait_for_pg(self.sock, self.port, timeout=timeout)

    def wait_active(self, view: str, timeout: float = 120.0) -> None:
        wait_for_active(self.sock, self.port, view, timeout=timeout)

    def catchup(
        self,
        views: str | list[str],
        *,
        target_lsn: str | None = None,
        timeout: float = 120.0,
        poll_interval: float = 0.05,
    ) -> dict[str, str]:
        return wait_for_catchup(
            self.sock,
            self.port,
            views,
            target_lsn=target_lsn,
            timeout=timeout,
            poll_interval=poll_interval,
        )

    def assert_equal(
        self, target: str, ref_sql: str, label: str, *, dump_on_fail: bool = False
    ) -> None:
        assert_multiset_equal(
            self.sock, self.port, target, ref_sql, label, dump_on_fail=dump_on_fail
        )

    def backend_pid(self, backend_type: str, timeout: float = 15.0) -> int:
        return get_backend_pid(self.sock, self.port, backend_type, timeout=timeout)

    def find_latest_pool_pid(self, shard_id: int) -> int:
        needle = f"pool worker shard={shard_id}/"
        for line in reversed(self.log.read_text(encoding="utf-8", errors="replace").splitlines()):
            if needle in line and " started (pid=" in line:
                return int(line.split("pid=")[1].split(",")[0])
        raise RuntimeError(f"could not find PID for pool worker shard={shard_id}")

    def reload_gucs(self, overrides: dict[str, str]) -> None:
        self._write_overrides(overrides)
        self.sql("SELECT pg_reload_conf()")
        time.sleep(0.25)

    def log_offset(self) -> int:
        return self.log.stat().st_size if self.log.exists() else 0

    def log_since(self, offset: int) -> str:
        if not self.log.exists():
            return ""
        return self.log.read_text(encoding="utf-8", errors="replace")[offset:]

    def wait_until(
        self,
        predicate: Callable[[], bool],
        *,
        timeout: float = 15.0,
        interval: float = 0.05,
        err_msg: str = "condition timed out",
    ) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(interval)
        raise AssertionError(err_msg)

    def view_checkpoint_info(self, view_name: str) -> tuple[int, str, str, str, str]:
        row = self.sql(
            f"SELECT view_id, status, COALESCE(applied_lsn::text, ''), "
            f"COALESCE(checkpoint_lsn::text, ''), COALESCE(checkpoint_uuid, '') "
            f"FROM dogpaddle.views WHERE view_name = '{view_name}'"
        )
        vid, status, applied, cp_lsn, cp_uuid = row.split("|", 4)
        return int(vid), status, applied, cp_lsn, cp_uuid

    def _pg_ctl(self, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
        return run([str(PG_BIN / "pg_ctl"), "-D", str(self.data), *args], check=check)

    def fast_stop(self, *, expect_clean_supervisor: bool = True) -> None:
        self._pg_ctl("-m", "fast", "-w", "stop")
        self._started = False
        if expect_clean_supervisor:
            log_text = self.log.read_text(encoding="utf-8", errors="replace")
            assert "dogpaddle: supervisor BGW exited cleanly" in log_text, (
                "supervisor did not log clean exit"
            )

    def stop_immediate(self) -> None:
        if self._started:
            self._pg_ctl("-m", "immediate", "stop", check=False)
            self._started = False

    def promote(self, timeout: float = 20.0) -> None:
        self._pg_ctl("promote")
        self.wait_until(
            lambda: self.sql("SELECT pg_is_in_recovery()") in ("f", "false"),
            timeout=timeout,
            err_msg="standby did not exit recovery after promote",
        )

    def clone_standby(self, port: int) -> PgCluster:
        stby = PgCluster(f"dogpaddle-standby-{port}-", port)
        Path(stby.sock).mkdir(parents=True, exist_ok=True)
        run([
            str(PG_BIN / "pg_basebackup"),
            "-h", self.sock,
            "-p", str(self.port),
            "-D", str(stby.data),
            "-R", "-X", "stream", "-c", "fast",
        ])
        with (stby.data / "postgresql.conf").open("a", encoding="utf-8") as f:
            f.write(
                f"\nunix_socket_directories = '{stby.sock}'\n"
                f"port = {stby.port}\n"
                "hot_standby = on\n"
                f"dogpaddle.storage_dir = '{stby.storage}'\n"
            )
        stby._pg_ctl("-l", str(stby.log), "-w", "start")
        stby._started = True
        stby.wait_ready()
        return stby

    def _proc_mem_mb(self, field: str) -> dict[str, float]:
        pm = int((self.data / "postmaster.pid").read_text().splitlines()[0])
        out: dict[str, float] = {}
        for p in Path("/proc").iterdir():
            if not p.name.isdigit():
                continue
            try:
                stat = (p / "status").read_text()
                ppid = int(next(l for l in stat.splitlines() if l.startswith("PPid:")).split()[1])
                if ppid != pm:
                    continue
                val = next((l for l in stat.splitlines() if l.startswith(field)), None)
                cmd = (
                    (p / "cmdline")
                    .read_bytes()
                    .replace(b"\0", b" ")
                    .decode(errors="replace")
                    .strip()
                )
                if val:
                    out[f"{p.name}:{cmd[:40]}"] = int(val.split()[1]) / 1024
            except (OSError, StopIteration, ValueError):
                continue
        return out

    def current_rss_mb(self) -> dict[str, float]:
        """Live VmRSS (MB) of every postmaster child, keyed by `pid:cmdline`."""
        return self._proc_mem_mb("VmRSS:")

    def peak_rss_mb(self) -> dict[str, float]:
        """VmHWM (MB) of every postmaster child, keyed by `pid:cmdline`."""
        return self._proc_mem_mb("VmHWM:")

    def wait_all_cleaned(self, timeout: float = 15.0) -> None:
        """Wait until all views, slots, dogpaddle publications, and pool workers are gone."""
        self.wait_until(
            lambda: (
                int(self.sql("SELECT count(*) FROM dogpaddle.views")) == 0
                and int(self.sql("SELECT count(*) FROM pg_replication_slots")) == 0
                and int(self.sql("SELECT count(*) FROM pg_publication WHERE pubname LIKE 'dogpaddle_%'")) == 0
                and int(self.sql("SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'dogpaddle pool worker'")) == 0
            ),
            timeout=timeout,
            err_msg="cleanup timed out after dropping views",
        )
