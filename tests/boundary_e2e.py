#!/usr/bin/env python3
"""Extreme-boundary E2E: huge single transaction, wide fan-out, hot table with many views.

Every scenario ends with exact multiset parity against native SQL; resource peaks are printed.
"""

from __future__ import annotations

import os
import time

from harness import PgCluster

PORT = int(os.environ.get("DOGPADDLE_TEST_PORT", "55438"))
BIG_TX_ROWS = int(os.environ.get("DOGPADDLE_BIG_TX_ROWS", "50000"))
HOT_VIEWS = int(os.environ.get("DOGPADDLE_HOT_VIEWS", "20"))


def test_huge_single_tx(c: PgCluster) -> None:
    print(f"[boundary 1] single transaction with {BIG_TX_ROWS} rows (join + group-by views)")
    c.sql(
        "CREATE TABLE public.b_dim (k INT PRIMARY KEY, name TEXT NOT NULL);"
        "INSERT INTO public.b_dim SELECT g, 'n' || g FROM generate_series(1, 100) g;"
        "CREATE TABLE public.b_fact (id BIGINT PRIMARY KEY, k INT NOT NULL, v BIGINT NOT NULL);"
    )
    join_sql = "SELECT f.id, d.name, f.v FROM public.b_fact f JOIN public.b_dim d ON f.k = d.k"
    agg_sql = "SELECT k, COUNT(*) AS n, SUM(v) AS s FROM public.b_fact GROUP BY k"
    c.sql(f"SELECT dogpaddle.create_streaming_table('b_join', $q${join_sql}$q$)")
    c.sql(f"SELECT dogpaddle.create_streaming_table('b_agg', $q${agg_sql}$q$)")
    c.wait_active("b_join")
    c.wait_active("b_agg")

    t0 = time.monotonic()
    c.sql(
        f"INSERT INTO public.b_fact SELECT g, (g % 100) + 1, g % 1000 FROM generate_series(1, {BIG_TX_ROWS}) g"
    )
    c.catchup(["b_join", "b_agg"], timeout=600)
    dt = time.monotonic() - t0
    c.assert_equal("public.b_join", join_sql, "huge-tx join")
    c.assert_equal("public.b_agg", agg_sql, "huge-tx agg")
    peak = max(c.peak_rss_mb().values())
    print(f"  -> PASS ({BIG_TX_ROWS} rows applied in {dt:.1f}s, 0 diffs, peak worker RSS {peak:.0f} MB)")

    t0 = time.monotonic()
    c.sql(f"UPDATE public.b_fact SET v = v + 1, k = ((k + 1) % 100) + 1 WHERE id % 2 = 0")
    c.sql(f"DELETE FROM public.b_fact WHERE id % 5 = 0")
    c.catchup(["b_join", "b_agg"], timeout=600)
    c.assert_equal("public.b_join", join_sql, "huge update/delete join")
    c.assert_equal("public.b_agg", agg_sql, "huge update/delete agg")
    print(f"  -> PASS (bulk UPDATE+DELETE in {time.monotonic() - t0:.1f}s, 0 diffs)")


def test_hot_table_many_views(c: PgCluster) -> None:
    print(f"[boundary 2] {HOT_VIEWS} views over one hot table under mixed DML")
    c.sql(
        "CREATE TABLE public.h_src (id BIGINT PRIMARY KEY, g INT NOT NULL, v BIGINT NOT NULL);"
        "INSERT INTO public.h_src SELECT i, i % 50, i FROM generate_series(1, 20000) i;"
    )
    refs: dict[str, str] = {}
    for i in range(HOT_VIEWS):
        if i % 2 == 0:
            q = f"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM public.h_src WHERE v >= {i * 100} GROUP BY g"
        else:
            q = f"SELECT id, v FROM public.h_src WHERE g = {i % 50}"
        refs[f"hv_{i}"] = q
        c.sql(f"SELECT dogpaddle.create_streaming_table('hv_{i}', $q${q}$q$)")
    for name in refs:
        c.wait_active(name)
    for rnd in range(10):
        c.sql(
            "INSERT INTO public.h_src SELECT 100000 + %d*1000 + i, i %% 50, i FROM generate_series(1,1000) i;"
            "UPDATE public.h_src SET v = v + 7, g = (g + 1) %% 50 WHERE id %% 13 = %d;"
            "DELETE FROM public.h_src WHERE id %% 17 = %d" % (rnd, rnd, rnd % 17)
        )
    c.catchup(list(refs), timeout=300)
    for name, q in refs.items():
        c.assert_equal(f"public.{name}", q, name)
    print(f"  -> PASS ({HOT_VIEWS} views, 0 diffs)")


def test_observability(c: PgCluster) -> None:
    print("[boundary 3] dogpaddle.status() and dogpaddle.view_status live check")
    row = c.sql(
        "SELECT supervisor_pid, active_views, current_wal_lsn FROM dogpaddle.status()"
    )
    sup_pid_str, active_str, current_lsn = row.split("|")
    assert int(sup_pid_str) > 0, f"expected running supervisor pid, got {row}"
    expected_active = 2 + HOT_VIEWS
    assert int(active_str) == expected_active, (
        f"expected {expected_active} active views, got {active_str}"
    )
    assert current_lsn, f"expected non-empty current_wal_lsn, got {row}"

    vs_cnt = int(
        c.sql(
            "SELECT count(*) FROM dogpaddle.view_status "
            "WHERE status = 'active' AND wal_lag_bytes IS NOT NULL"
        )
    )
    assert vs_cnt == expected_active, (
        f"expected {expected_active} active rows in view_status, got {vs_cnt}"
    )
    print(f"  -> PASS (supervisor_pid={sup_pid_str}, active_views={vs_cnt}, wal={current_lsn})")


def main() -> None:
    conf = "dogpaddle.worker_pool_size = 2\ndogpaddle.max_bootstrap_workers = 2\ndogpaddle.checkpoint_interval_tx = 500\n"
    with PgCluster("dogpaddle_boundary_", PORT, conf) as c:
        test_huge_single_tx(c)
        test_hot_table_many_views(c)
        test_observability(c)
    print("ALL BOUNDARY E2E TESTS PASSED!")


if __name__ == "__main__":
    main()
