#!/usr/bin/env python3
"""Configurable long-running mixed OLTP + incremental workload soak harness.

Runs 5 concurrent streaming tables (PK filter+JSONB -> downstream DAG agg,
LEFT JOIN+agg, sliding Window with FIRST_VALUE/LAST_VALUE/LAG, partitioned TopK)
under continuous INSERT/UPDATE/DELETE, periodic VACUUM, and rotating fault
injection (pool SIGKILL, pause+resume, manual refresh).

Example:
  python3 -u tests/e2e_soak.py --hours 72 --jsonl-out /tmp/dp_soak.jsonl
  python3 -u tests/e2e_soak.py --duration-sec 60 --report-interval-sec 15 --fault-interval-sec 25
"""

from __future__ import annotations

import argparse
import json
import os
import random
import signal
import time
from pathlib import Path

from harness import PgCluster

_SCHEMA_SQL = """
CREATE TABLE public.sk_customers (
    id   BIGINT PRIMARY KEY,
    tier TEXT NOT NULL
);
CREATE TABLE public.sk_orders (
    id      BIGINT PRIMARY KEY,
    cust_id BIGINT NOT NULL,
    region  TEXT NOT NULL,
    ts      INT NOT NULL,
    status  TEXT NOT NULL,
    amount  NUMERIC(12, 2) NOT NULL,
    meta    JSONB NOT NULL
);
INSERT INTO public.sk_customers SELECT g, (ARRAY['bronze','silver','gold','vip'])[(g % 4) + 1]
FROM generate_series(1, 50) g;
"""


def _bulk_orders_sql(lo: int, hi: int) -> str:
    return (
        f"INSERT INTO public.sk_orders "
        f"SELECT g, ((g % 50) + 1), (ARRAY['us','eu','ap','sa'])[(g % 4) + 1], g::int, "
        f"CASE WHEN g % 5 = 0 THEN 'pending' ELSE 'paid' END, "
        f"(10 + (g % 200))::numeric(12, 2), "
        f"jsonb_build_object('ok', (g % 7 <> 0), 'ch', (ARRAY['web','ios','api'])[(g % 3) + 1]) "
        f"FROM generate_series({lo}, {hi}) g;"
    )

_PAID_SQL = (
    "SELECT id, cust_id, region, amount, meta->>'ch' AS ch "
    "FROM public.sk_orders WHERE status = 'paid' AND meta @> '{\"ok\": true}'::jsonb"
)
_REG_SQL = "SELECT region, COUNT(*) AS cnt, SUM(amount) AS total FROM public.sk_paid GROUP BY region"
_JOIN_SQL = (
    "SELECT c.tier, COUNT(o.id) AS orders, COALESCE(SUM(o.amount), 0::numeric) AS rev "
    "FROM public.sk_customers c LEFT JOIN public.sk_orders o ON o.cust_id = c.id GROUP BY c.tier"
)
_WIN_SQL = (
    "SELECT id, region, ts, "
    "LAG(amount, 1, 0::numeric) OVER (PARTITION BY region ORDER BY ts ASC, id ASC) AS prev_amt, "
    "FIRST_VALUE(amount) OVER (PARTITION BY region ORDER BY ts ASC, id ASC ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS w_fv, "
    "LAST_VALUE(amount) OVER (PARTITION BY region ORDER BY ts ASC, id ASC ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS w_lv "
    "FROM public.sk_orders"
)
_TOPK_SQL = (
    "WITH r AS ("
    "SELECT id, region, amount, ROW_NUMBER() OVER (PARTITION BY region ORDER BY amount DESC, id ASC) AS rn "
    "FROM public.sk_orders) "
    "SELECT id, region, amount, rn FROM r WHERE rn <= 5"
)

_REFS = {
    "sk_paid": _PAID_SQL,
    "sk_reg_agg": f"SELECT region, COUNT(*) AS cnt, SUM(amount) AS total FROM ({_PAID_SQL}) p GROUP BY region",
    "sk_join_agg": _JOIN_SQL,
    "sk_window": _WIN_SQL,
    "sk_topk": _TOPK_SQL,
}
_LEAVES = ("sk_reg_agg", "sk_join_agg", "sk_window", "sk_topk")


def _inject_fault(c: PgCluster, fault_idx: int, rng: random.Random, next_id: int) -> str:
    kind = fault_idx % 3
    if kind == 0:
        pid_out = c.sql("SELECT pid FROM pg_stat_activity WHERE backend_type = 'dogpaddle pool worker' LIMIT 1")
        if pid_out:
            killed = int(pid_out)
            os.kill(killed, signal.SIGKILL)
            # Wait for PG to observe the killed worker, run crash recovery, and respawn both pool workers.
            time.sleep(0.5)
            deadline = time.monotonic() + 30.0
            while time.monotonic() < deadline:
                try:
                    alive = int(c.sql("SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'dogpaddle pool worker'"))
                    old_up = int(c.sql(f"SELECT count(*) FROM pg_stat_activity WHERE pid = {killed}"))
                    act = int(c.sql("SELECT count(*) FROM dogpaddle.views WHERE status = 'active'"))
                    if alive == 2 and old_up == 0 and act == 5:
                        break
                except RuntimeError:
                    pass
                time.sleep(0.2)
            else:
                raise AssertionError("pool worker did not recover after SIGKILL")
        return "sigkill_pool"
    if kind == 1:
        assert c.sql("SELECT dogpaddle.pause_streaming_table('sk_window')") == "t"
        c.sql(_insert_order_sql(next_id, f"{rng.randint(5, 300)}.00", "web"))
        assert c.sql("SELECT dogpaddle.resume_streaming_table('sk_window')") == "t"
        c.wait_active("sk_window", timeout=25.0)
        return "pause_resume_window"
    assert c.sql("SELECT dogpaddle.refresh_streaming_table('sk_topk')") == "t"
    c.wait_active("sk_topk", timeout=25.0)
    return "refresh_topk"


def _insert_order_sql(oid: int, amount: str, ch: str) -> str:
    return (
        f"INSERT INTO public.sk_orders VALUES ({oid}, {(oid % 50) + 1}, 'us', {oid}, "
        f"'paid', {amount}, '{{\"ok\":true,\"ch\":\"{ch}\"}}'::jsonb);"
    )


def _verify_and_report(
    c: PgCluster,
    elapsed_s: float,
    tx_total: int,
    large_txs: int,
    faults: int,
    jsonl_fp,
    label: str,
) -> None:
    for v in _LEAVES:
        assert c.sql(f"SELECT dogpaddle.wait_for_sync('{v}', 60000)") in ("t", "true"), f"sync timeout on {v}"
    for v, ref_sql in _REFS.items():
        c.assert_equal(f"public.{v}", ref_sql, f"{label}-{v}")
    row = c.sql(
        "SELECT pool_workers_alive, active_views, error_views, invalid_views, "
        "journal_bytes, workers_rss_mb, memory_budget_mb, COALESCE(slot_lag_bytes, 0) "
        "FROM dogpaddle.status()"
    )
    alive, act, err, inv, jbytes, rss_mb, mem_mb, lag_b = row.split("|")
    assert int(err) == 0 and int(inv) == 0, f"unhealthy views: error={err} invalid={inv}"
    rss_f, mem_f = float(rss_mb), float(mem_mb)
    if mem_f > 0 and elapsed_s >= 10.0:
        assert rss_f <= mem_f * 1.25, f"RSS leak/breach: {rss_f:.1f} MB > 125% of {mem_f:.1f} MB"
    rec = {
        "label": label,
        "elapsed_s": round(elapsed_s, 1),
        "tx_total": tx_total,
        "large_txs": large_txs,
        "faults": faults,
        "pool_alive": int(alive),
        "active_views": int(act),
        "journal_bytes": int(jbytes),
        "slot_lag_bytes": int(lag_b),
        "workers_rss_mb": round(rss_f, 1),
        "memory_budget_mb": int(mem_f),
    }
    print(f"  [soak {label}] {json.dumps(rec)}")
    if jsonl_fp is not None:
        jsonl_fp.write(json.dumps(rec) + "\n")
        jsonl_fp.flush()


def _inject_large_tx_and_burst(
    c: PgCluster,
    batch_idx: int,
    rows: int,
    prev_range: tuple[int, int] | None,
    next_id: int,
) -> tuple[tuple[int, int], int]:
    if prev_range is not None:
        lo, hi = prev_range
        c.sql(f"DELETE FROM public.sk_orders WHERE id BETWEEN {lo} AND {hi};")
    batch_lo = 1_000_000_000 + batch_idx * (rows + 16)
    batch_hi = batch_lo + rows - 1
    c.sql(_bulk_orders_sql(batch_lo, batch_hi))
    # Follow the chunked tx with 3 rapid single-row OLTP commits to stress burst coalescing.
    for _ in range(3):
        c.sql(_insert_order_sql(next_id, "42.50", "api"))
        next_id += 1
    return (batch_lo, batch_hi), next_id


def run_soak(args: argparse.Namespace) -> None:
    duration_s = args.duration_sec if args.duration_sec is not None else args.hours * 3600.0
    conf = (
        "dogpaddle.worker_pool_size = 2\n"
        "dogpaddle.max_memory_mb = 512\n"
        "dogpaddle.max_disk_mb = 256\n"
        "dogpaddle.checkpoint_interval_tx = 100\n"
        "dogpaddle.checkpoint_interval_sec = 30\n"
    )
    rng = random.Random(20270101)
    jsonl_fp = args.jsonl_out.open("a", encoding="utf-8") if args.jsonl_out else None
    try:
        with PgCluster("dogpaddle-soak-", args.port, conf) as c:
            c.sql(_SCHEMA_SQL + _bulk_orders_sql(1, 400))
            for name, q in (
                ("sk_paid", _PAID_SQL),
                ("sk_reg_agg", _REG_SQL),
                ("sk_join_agg", _JOIN_SQL),
                ("sk_window", _WIN_SQL),
                ("sk_topk", _TOPK_SQL),
            ):
                c.sql(f"SELECT dogpaddle.create_streaming_table('{name}', $q${q}$q$);")
                c.wait_active(name, timeout=30.0)

            start = time.monotonic()
            next_report = start + args.report_interval_sec
            next_fault = start + args.fault_interval_sec
            next_large_tx = start + args.large_tx_interval_sec if args.large_tx_interval_sec > 0 else float("inf")
            next_vacuum = start + 120.0
            next_id = 401
            tx_total = 0
            large_txs = 0
            prev_large_range: tuple[int, int] | None = None
            faults = 0
            print(
                f"[soak] Running for {duration_s:.0f}s "
                f"(report={args.report_interval_sec:.0f}s, fault={args.fault_interval_sec:.0f}s, "
                f"large_tx={args.large_tx_interval_sec:.0f}s x {args.large_tx_rows} rows)"
            )
            while True:
                now = time.monotonic()
                if now >= start + duration_s:
                    break
                # Keep table cardinality bounded while mixing INSERT/UPDATE/DELETE.
                op = rng.random()
                if op < 0.45:
                    reg = rng.choice(("us", "eu", "ap", "sa"))
                    st = "paid" if rng.random() < 0.75 else "pending"
                    ok = "true" if rng.random() < 0.85 else "false"
                    ch = rng.choice(("web", "ios", "api"))
                    c.sql(
                        f"INSERT INTO public.sk_orders VALUES ({next_id}, {rng.randint(1, 50)}, '{reg}', {next_id}, "
                        f"'{st}', {rng.randint(10, 500)}.{rng.randint(0, 99):02d}, '{{\"ok\":{ok},\"ch\":\"{ch}\"}}'::jsonb);"
                    )
                    next_id += 1
                elif op < 0.80:
                    oid = rng.randint(max(1, next_id - 300), next_id - 1)
                    st = "paid" if rng.random() < 0.7 else "refunded"
                    c.sql(
                        f"UPDATE public.sk_orders SET status = '{st}', amount = {rng.randint(5, 450)}.50 "
                        f"WHERE id = {oid};"
                    )
                elif op < 0.93:
                    oid = rng.randint(max(1, next_id - 400), max(1, next_id - 150))
                    c.sql(f"DELETE FROM public.sk_orders WHERE id = {oid};")
                else:
                    cid = rng.randint(1, 50)
                    tier = rng.choice(("bronze", "silver", "gold", "vip"))
                    c.sql(f"UPDATE public.sk_customers SET tier = '{tier}' WHERE id = {cid};")
                tx_total += 1

                now = time.monotonic()
                if now >= next_large_tx:
                    prev_large_range, next_id = _inject_large_tx_and_burst(
                        c, large_txs, args.large_tx_rows, prev_large_range, next_id
                    )
                    large_txs += 1
                    tx_total += 4
                    print(f"  [soak] injected chunked large tx #{large_txs}: {args.large_tx_rows} rows + 3 small txns")
                    next_large_tx = time.monotonic() + args.large_tx_interval_sec
                if now >= next_vacuum:
                    c.sql("VACUUM public.sk_orders, public.sk_customers, public.sk_paid;")
                    next_vacuum = now + 120.0
                if now >= next_fault:
                    kind = _inject_fault(c, faults, rng, next_id)
                    next_id += 1
                    faults += 1
                    print(f"  [soak] injected fault #{faults}: {kind}")
                    next_fault = time.monotonic() + args.fault_interval_sec
                if now >= next_report:
                    _verify_and_report(c, now - start, tx_total, large_txs, faults, jsonl_fp, f"t+{int(now - start)}s")
                    next_report = time.monotonic() + args.report_interval_sec

            _verify_and_report(c, time.monotonic() - start, tx_total, large_txs, faults, jsonl_fp, "final")
            for v in (*_LEAVES, "sk_paid"):
                assert c.sql(f"SELECT dogpaddle.drop_streaming_table('{v}')") == "t"
            c.wait_all_cleaned(timeout=20.0)
            c.fast_stop()
    finally:
        if jsonl_fp is not None:
            jsonl_fp.close()
    print("SOAK TEST PASSED!")


def main() -> None:
    ap = argparse.ArgumentParser(description="DogPaddle configurable soak test harness")
    ap.add_argument("--hours", type=float, default=72.0, help="Target soak duration in hours (default: 72)")
    ap.add_argument("--duration-sec", type=float, default=None, help="Override duration in seconds")
    ap.add_argument("--report-interval-sec", type=float, default=60.0, help="Verification/telemetry interval")
    ap.add_argument("--fault-interval-sec", type=float, default=600.0, help="Fault injection interval")
    ap.add_argument("--large-tx-interval-sec", type=float, default=120.0, help="Chunked large tx interval (0 disables)")
    ap.add_argument("--large-tx-rows", type=int, default=18000, help="Rows per chunked large tx (>16,384 DPJC boundary)")
    ap.add_argument("--port", type=int, default=16570, help="PostgreSQL port")
    ap.add_argument("--jsonl-out", type=Path, default=None, help="Optional JSONL telemetry output path")
    run_soak(ap.parse_args())


if __name__ == "__main__":
    main()
