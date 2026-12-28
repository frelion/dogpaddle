#!/usr/bin/env python3
"""Record a REAL DogPaddle tmux demo (PostgreSQL 18) as an asciicast v2 file.

Layout (one real tmux window, three panes):

    +----------------------+-----------------------+
    |                      | incremental result    |
    |  writer: psql (DML)  |  (streaming table)    |
    |                      +-----------------------+
    |                      | native SQL recompute  |
    +----------------------+-----------------------+

A real tmux client is attached inside a pty and its raw terminal output is
recorded with real timestamps, exactly like `asciinema rec`. Keystrokes are
injected with `tmux send-keys`, so everything on screen is genuine.

Usage:  python3 docs/demo/record_demo.py docs/demo/demo.cast
"""

from __future__ import annotations

import codecs
import fcntl
import json
import os
import pty
import shutil
import struct
import subprocess
import sys
import tempfile
import termios
import threading
import time
from pathlib import Path

PG_BIN = Path(os.environ.get("PG_BIN", "/home/antigravity/.pgrx/18.7/pgrx-install/bin"))
PORT = 55440
COLS, ROWS = 110, 32
LEFT_W = 56
TMUX_SOCK = "dogpaddle-demo"

RECOMPUTE_SQL = (
    "SELECT c.tier, COUNT(*) AS orders, SUM(o.amount) AS revenue "
    "FROM orders o JOIN customers c ON c.id = o.customer_id "
    "WHERE o.status = 'paid' GROUP BY c.tier ORDER BY c.tier"
)
VIEW_SQL_LINES = [
    "SELECT dogpaddle.create_streaming_table(",
    "  'revenue_by_tier', $$",
    "  SELECT c.tier, COUNT(*) AS orders,",
    "         SUM(o.amount) AS revenue",
    "  FROM orders o JOIN customers c",
    "    ON c.id = o.customer_id",
    "  WHERE o.status = 'paid'",
    "  GROUP BY c.tier $$);",
]


def tmux(*args: str) -> str:
    p = subprocess.run(["tmux", "-L", TMUX_SOCK, "-f", "/dev/null", *args],
                       text=True, capture_output=True, check=True)
    return p.stdout


def psql_q(sock: str, sql: str) -> str:
    p = subprocess.run(
        [str(PG_BIN / "psql"), "-h", sock, "-p", str(PORT), "-d", "postgres", "-X",
         "-v", "ON_ERROR_STOP=1", "-At", "-c", sql],
        text=True, capture_output=True, check=True,
    )
    return p.stdout.strip()


def catch_up(sock: str, name: str, timeout: float = 25.0) -> None:
    target = psql_q(sock, "SELECT pg_logical_emit_message(true,'dogpaddle_barrier','')::text")
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        row = psql_q(
            sock,
            f"SELECT status || '|' || (applied_lsn IS NOT NULL AND applied_lsn >= '{target}'::pg_lsn)"
            f" FROM dogpaddle.views WHERE view_name='{name}'",
        )
        if row == "active|true":
            return
        if row.startswith(("error", "invalid")):
            raise RuntimeError(row)
        time.sleep(0.05)
    raise TimeoutError(name)


class Recorder:
    """Attach a real tmux client inside a pty and timestamp its raw output."""

    def __init__(self) -> None:
        self.events: list[list] = []
        self.start = 0.0
        self.pid = 0
        self.fd = -1
        self._dec = codecs.getincrementaldecoder("utf-8")(errors="replace")

    def attach(self) -> None:
        self.pid, self.fd = pty.fork()
        if self.pid == 0:
            os.environ["TERM"] = "xterm-256color"
            os.execvp("tmux", ["tmux", "-L", TMUX_SOCK, "-f", "/dev/null", "attach", "-t", "demo"])
        fcntl.ioctl(self.fd, termios.TIOCSWINSZ, struct.pack("HHHH", ROWS, COLS, 0, 0))
        self.start = time.monotonic()
        threading.Thread(target=self._pump, daemon=True).start()

    def _pump(self) -> None:
        while True:
            try:
                data = os.read(self.fd, 65536)
            except OSError:
                return
            if not data:
                return
            text = self._dec.decode(data)
            if text:
                self.events.append([round(time.monotonic() - self.start, 3), "o", text])

    def save(self, path: Path) -> None:
        header = {"version": 2, "width": COLS, "height": ROWS, "timestamp": int(time.time()),
                  "env": {"TERM": "xterm-256color"}}
        with open(path, "w", encoding="utf-8") as f:
            f.write(json.dumps(header) + "\n")
            for ev in self.events:
                f.write(json.dumps(ev, ensure_ascii=False) + "\n")


def keys(target: str, text: str, per_char: float = 0.035) -> None:
    for ch in text:
        if ch == ";":
            # A bare ';' argument is parsed by tmux as a command separator.
            tmux("send-keys", "-t", target, "\\;")
        else:
            tmux("send-keys", "-t", target, "-l", ch)
        time.sleep(per_char)


def type_lines(target: str, lines: list[str], per_char: float = 0.03) -> None:
    for line in lines:
        keys(target, line, per_char)
        tmux("send-keys", "-t", target, "Enter")
        time.sleep(0.12)


def main() -> None:
    out_path = Path(sys.argv[1] if len(sys.argv) > 1 else "docs/demo/demo.cast")
    root = Path(tempfile.mkdtemp(prefix="dogpaddle-demo."))
    pgdata, sock = root / "pgdata", str(root)
    rec = Recorder()
    try:
        subprocess.run([str(PG_BIN / "initdb"), "--locale=C.UTF-8", "-D", str(pgdata)],
                       check=True, capture_output=True)
        with open(pgdata / "postgresql.conf", "a") as f:
            f.write(f"port={PORT}\nunix_socket_directories='{sock}'\nlisten_addresses=''\n"
                    "shared_preload_libraries='dogpaddle'\nwal_level=logical\n"
                    "max_replication_slots=16\nmax_wal_senders=16\nmax_worker_processes=20\n")
        subprocess.run([str(PG_BIN / "pg_ctl"), "-D", str(pgdata), "-l", str(root / "log"), "start", "-w"],
                       check=True, capture_output=True)
        for _ in range(100):
            if subprocess.run([str(PG_BIN / "pg_isready"), "-h", sock, "-p", str(PORT)],
                              capture_output=True).returncode == 0:
                break
            time.sleep(0.1)
        psql_q(sock, "CREATE EXTENSION dogpaddle")
        psql_q(sock, """
            CREATE TABLE customers (id BIGINT PRIMARY KEY, name TEXT, tier TEXT);
            CREATE TABLE orders (id BIGINT PRIMARY KEY, customer_id BIGINT, status TEXT, amount NUMERIC);
            INSERT INTO customers VALUES (1,'Alice','gold'),(2,'Bob','silver'),(3,'Carol','silver');
            INSERT INTO orders VALUES (1,1,'paid',120.50),(2,2,'paid',80.00),(3,3,'pending',45.25);
        """)

        env = f"env PGHOST={sock} PGPORT={PORT} PGDATABASE=postgres PAGER=cat PSQL_PAGER=cat"
        view_watch = (f"{env} watch -t -c -n 0.4 \"psql -X -c "
                      f"'SELECT * FROM revenue_by_tier ORDER BY tier' 2>&1 | head -8\"")
        native_watch = (f"{env} watch -t -c -n 0.4 \"psql -X -c "
                        f"\\\"{RECOMPUTE_SQL}\\\" 2>&1 | head -8\"")
        tmux("new-session", "-d", "-s", "demo", "-x", str(COLS), "-y", str(ROWS),
             f"{env} psql -X")
        tmux("set-option", "-t", "demo", "status", "off")
        tmux("set-option", "-t", "demo", "pane-border-status", "top")
        tmux("set-option", "-t", "demo", "pane-border-style", "fg=colour240")
        tmux("set-option", "-t", "demo", "pane-active-border-style", "fg=colour240")
        tmux("set-option", "-t", "demo", "pane-border-format",
             "#[fg=colour45,bold] #{pane_title} ")
        tmux("select-pane", "-t", "demo:0.0", "-T",
             "WRITER  psql: INSERT / UPDATE / DELETE on source tables")
        tmux("split-window", "-h", "-t", "demo:0.0", "-l", str(COLS - LEFT_W - 1), view_watch)
        tmux("select-pane", "-t", "demo:0.1", "-T",
             "DogPaddle  streaming table (incremental, DBSP)")
        tmux("split-window", "-v", "-t", "demo:0.1", "-l", "11", native_watch)
        tmux("select-pane", "-t", "demo:0.2", "-T",
             "Native PG  full SQL recompute (ground truth)")
        W = "demo:0.0"

        rec.attach()
        time.sleep(1.6)
        # psql setup in the writer pane (clean look).
        keys(W, "\\pset footer off", 0.01)
        tmux("send-keys", "-t", W, "Enter")
        time.sleep(0.2)
        keys(W, "\\set QUIET on", 0.01)
        tmux("send-keys", "-t", W, "Enter")
        time.sleep(0.2)
        tmux("send-keys", "-t", W, "C-l")
        time.sleep(1.8)  # right-top is empty/erroring: no streaming table yet

        def step(sql_lines: list[str], *, view: bool = True, hold: float = 2.4,
                 per_char: float = 0.03) -> None:
            type_lines(W, sql_lines, per_char)
            time.sleep(0.5)
            if view:
                catch_up(sock, "revenue_by_tier")
            time.sleep(hold)
            tmux("send-keys", "-t", W, "C-l")
            time.sleep(0.4)

        # 1) create the streaming table
        type_lines(W, VIEW_SQL_LINES, 0.016)
        time.sleep(0.5)
        catch_up(sock, "revenue_by_tier")
        time.sleep(2.6)
        tmux("send-keys", "-t", W, "C-l")
        time.sleep(0.4)
        # 2) incremental changes
        step(["INSERT INTO orders VALUES (4, 3, 'paid', 200.00);"])
        step(["UPDATE customers SET tier = 'gold' WHERE id = 3;"])
        step(["DELETE FROM orders WHERE id = 1;"])
        # 3) fail-closed
        step(["SELECT dogpaddle.create_streaming_table('bad',",
              "  $$ SELECT id FROM orders ORDER BY id $$);"], view=False, hold=3.2)
        time.sleep(0.6)

        rec.save(out_path)
        print(f"wrote {out_path} ({len(rec.events)} events, {time.monotonic() - rec.start:.1f}s)")
    except Exception:
        for pane in ("demo:0.0", "demo:0.1", "demo:0.2"):
            try:
                print(f"--- {pane} ---\n{tmux('capture-pane', '-p', '-t', pane)}", file=sys.stderr)
            except subprocess.CalledProcessError:
                pass
        raise
    finally:
        subprocess.run(["tmux", "-L", TMUX_SOCK, "kill-server"], capture_output=True)
        subprocess.run([str(PG_BIN / "pg_ctl"), "-D", str(pgdata), "stop", "-m", "immediate"],
                       capture_output=True)
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
