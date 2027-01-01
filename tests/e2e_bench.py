#!/usr/bin/env python3
"""On-demand performance baseline and extreme-boundary E2E suite (1x initdb).

Combines legacy perf_e2e.py and boundary_e2e.py on a single PgCluster.
Tune scale via DOGPADDLE_BIG_TX_ROWS (e.g. 500000 on --release) and DOGPADDLE_HOT_VIEWS.
"""

from __future__ import annotations

import os
import subprocess
import time

from harness import DBNAME, PG_BIN, PgCluster

PORT = int(os.environ.get("DOGPADDLE_TEST_PORT", "55435"))
BIG_TX_ROWS = int(os.environ.get("DOGPADDLE_BIG_TX_ROWS", "50000"))
HOT_VIEWS = int(os.environ.get("DOGPADDLE_HOT_VIEWS", "20"))
WIN_PART_SIZES = [
    int(x) for x in os.environ.get("DOGPADDLE_WIN_PART_SIZES", "100,1000,5000").split(",") if x.strip()
]


class _PsqlSession:
    """Persistent psql subprocess avoiding ~5ms fork/exec overhead per query."""

    def __init__(self, c: PgCluster) -> None:
        self._proc = subprocess.Popen(
            [
                str(PG_BIN / "psql"),
                "-h",
                c.sock,
                "-p",
                str(c.port),
                "-d",
                DBNAME,
                "-X",
                "-q",
                "-A",
                "-t",
                "-F",
                "|",
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    def __enter__(self) -> _PsqlSession:
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        assert self._proc.stdin is not None
        self._proc.stdin.close()
        self._proc.wait(timeout=5)

    def query(self, sql: str) -> str:
        assert self._proc.stdin is not None and self._proc.stdout is not None
        self._proc.stdin.write(f"{sql};\nSELECT '__DP_END__';\n")
        self._proc.stdin.flush()
        lines: list[str] = []
        while True:
            line = self._proc.stdout.readline()
            if not line:
                err = self._proc.stderr.read() if self._proc.stderr else ""
                raise RuntimeError(f"psql session closed unexpectedly: {err}")
            stripped = line.rstrip("\n")
            if stripped == "__DP_END__":
                return "\n".join(lines)
            lines.append(stripped)


def _measure_oltp(
    c: PgCluster,
    label: str,
    txns: int,
    insert_fn,
    update_fn,
    delete_fn,
    base_p50: float | None = None,
    catchup_views: list[str] | None = None,
    base_wal: int | None = None,
) -> tuple[float, int]:
    lsn_before = c.sql("SELECT pg_current_wal_lsn()::text") if base_wal is not None or catchup_views is not None else None
    times: list[float] = []
    with _PsqlSession(c) as sess:
        for fn in (insert_fn, update_fn, delete_fn):
            for i in range(1, txns + 1):
                t0 = time.monotonic()
                sess.query(fn(i))
                times.append((time.monotonic() - t0) * 1000.0)
    catchup_ms = 0.0
    if catchup_views:
        t_c = time.monotonic()
        c.catchup(catchup_views, timeout=60.0)
        catchup_ms = (time.monotonic() - t_c) * 1000.0
    wal_bytes = 0
    if lsn_before is not None:
        lsn_after = c.sql("SELECT pg_current_wal_lsn()::text")
        wal_bytes = int(c.sql(f"SELECT pg_wal_lsn_diff('{lsn_after}', '{lsn_before}')::bigint"))
    times.sort()
    total_s = sum(times) / 1000.0
    tps = len(times) / total_s if total_s > 0 else 0.0
    p50 = times[len(times) // 2]
    p95 = times[min(len(times) - 1, int(len(times) * 0.95))]
    p99 = times[min(len(times) - 1, int(len(times) * 0.99))]
    delta = "" if base_p50 is None else f" (p50 {p50 - base_p50:+.3f}ms, {(p50 / base_p50 - 1) * 100:+.1f}%)"
    wal_info = ""
    if lsn_before is not None:
        per_tx = wal_bytes / (3 * txns)
        ratio = f" ({wal_bytes / base_wal:.2f}x)" if base_wal else ""
        tail = f" | catchup={catchup_ms:.1f}ms" if catchup_views else ""
        wal_info = f" | wal={per_tx:.0f}B/tx{ratio}{tail}"
    print(f"  -> {label}: {tps:.0f} TPS | p50={p50:.3f}ms p95={p95:.3f}ms p99={p99:.3f}ms{delta}{wal_info}")
    return p50, wal_bytes


def bench_oltp_write_overhead(c: PgCluster) -> None:
    print("[bench 0] OLTP write-latency baseline (300 single-row INSERT/UPDATE/DELETE txns)")
    txns = 300
    c.sql(
        "CREATE TABLE public.oltp_pk (id BIGINT PRIMARY KEY, grp INT NOT NULL, val BIGINT NOT NULL);"
        "CREATE TABLE public.oltp_bag (k INT NOT NULL, g INT NOT NULL, val INT NOT NULL, pad TEXT NOT NULL);"
        "ALTER TABLE public.oltp_bag REPLICA IDENTITY FULL;"
    )
    pk_ins = lambda i: f"INSERT INTO public.oltp_pk VALUES ({i}, {i % 10}, {i})"
    pk_upd = lambda i: f"UPDATE public.oltp_pk SET val = val + 1 WHERE id = {i}"
    pk_del = lambda i: f"DELETE FROM public.oltp_pk WHERE id = {i}"
    pad = "x" * 2048
    bag_ins = lambda i: f"INSERT INTO public.oltp_bag VALUES ({i}, {i % 10}, {i}, '{pad}')"
    bag_upd = lambda i: f"UPDATE public.oltp_bag SET val = val + 1 WHERE k = {i}"
    bag_del = lambda i: f"DELETE FROM public.oltp_bag WHERE k = {i}"

    base_p50, _ = _measure_oltp(c, "0 views (bare PG)", txns, pk_ins, pk_upd, pk_del)

    pk_q = "SELECT grp, COUNT(*) AS n, SUM(val) AS s FROM public.oltp_pk GROUP BY grp"
    c.sql(f"SELECT dogpaddle.create_streaming_table('oltp_v0', $q${pk_q}$q$)")
    c.wait_active("oltp_v0")
    _measure_oltp(c, "1 active view (PK)", txns, pk_ins, pk_upd, pk_del, base_p50)
    c.catchup("oltp_v0")
    c.assert_equal("public.oltp_v0", pk_q, "oltp-1-pk")

    for k in range(1, 10):
        c.sql(f"SELECT dogpaddle.create_streaming_table('oltp_v{k}', $q${pk_q}$q$)")
    for k in range(1, 10):
        c.wait_active(f"oltp_v{k}")
    _measure_oltp(c, "10 active views (hot PK)", txns, pk_ins, pk_upd, pk_del, base_p50)
    c.catchup([f"oltp_v{k}" for k in range(10)])
    for k in range(10):
        c.assert_equal(f"public.oltp_v{k}", pk_q, f"oltp-10-pk-{k}")

    for k in range(10):
        c.sql(f"SELECT dogpaddle.drop_streaming_table('oltp_v{k}')")
    c.wait_until(
        lambda: int(c.sql("SELECT count(*) FROM dogpaddle.views")) == 0,
        err_msg="oltp PK views did not drop",
    )

    bag_q = "SELECT g, COUNT(*) AS n, SUM(val) AS s FROM public.oltp_bag GROUP BY g"
    c.sql(f"SELECT dogpaddle.create_streaming_table('oltp_bag_v', $q${bag_q}$q$)")
    c.wait_active("oltp_bag_v")
    _measure_oltp(c, "1 active view (RI FULL 2KB)", txns, bag_ins, bag_upd, bag_del, base_p50)
    c.catchup("oltp_bag_v")
    c.assert_equal("public.oltp_bag_v", bag_q, "oltp-bag-2kb")

    c.sql("SELECT dogpaddle.drop_streaming_table('oltp_bag_v')")
    c.wait_until(
        lambda: int(c.sql("SELECT count(*) FROM dogpaddle.views")) == 0,
        err_msg="oltp_bag_v did not drop",
    )
    c.sql("DROP TABLE public.oltp_pk, public.oltp_bag;")


def bench_dag_wal_and_oltp(c: PgCluster) -> None:
    print("[bench 0b] Multi-layer DAG WAL amplification & OLTP isolation (200 I/U/D txns = 600 txns)")
    txns = 200
    c.sql("CREATE TABLE public.dag_src (id BIGINT PRIMARY KEY, grp INT NOT NULL, val BIGINT NOT NULL);")
    ins = lambda i: f"INSERT INTO public.dag_src VALUES ({i}, {i % 10}, {i})"
    upd = lambda i: f"UPDATE public.dag_src SET val = val + 1 WHERE id = {i}"
    dlt = lambda i: f"DELETE FROM public.dag_src WHERE id = {i}"

    # Seed 10 persistent rows (id >= 10000) so post-I/U/D assert_equal checks non-empty aggregates.
    c.sql("INSERT INTO public.dag_src SELECT g, g % 10, g * 3 FROM generate_series(10001, 10010) g;")

    def create_wait(pairs: list[tuple[str, str]]) -> None:
        for name, sql in pairs:
            c.sql(f"SELECT dogpaddle.create_streaming_table('{name}', $q${sql}$q$);")
        for name, _ in pairs:
            c.wait_active(name)

    def drop_all(names: tuple[str, ...]) -> None:
        for v in names:
            c.sql(f"SELECT dogpaddle.drop_streaming_table('{v}')")
        c.wait_until(lambda: int(c.sql("SELECT count(*) FROM dogpaddle.views")) == 0, err_msg=f"{names} did not drop")

    # 1. Bare PG baseline (pass catchup_views=[] to trigger WAL measurement without waiting).
    base_p50, base_wal = _measure_oltp(c, "0 views (bare PG)", txns, ins, upd, dlt, catchup_views=[])

    # 2. Single-layer PK view -> 3. 3-layer chain (src -> L1 -> L2 -> L3).
    create_wait([("dag_l1", "SELECT id, grp, val * 2 AS v2 FROM public.dag_src")])
    _measure_oltp(c, "1-layer (src->L1)", txns, ins, upd, dlt, base_p50, ["dag_l1"], base_wal)
    create_wait([("dag_l2", "SELECT id, grp, v2 + 1 AS v3 FROM public.dag_l1 WHERE grp >= 0")])
    create_wait([("dag_l3", "SELECT grp, COUNT(*) AS cnt, SUM(v3) AS total FROM public.dag_l2 GROUP BY grp")])
    _measure_oltp(c, "3-layer chain (L1->L2->L3)", txns, ins, upd, dlt, base_p50, ["dag_l1", "dag_l2", "dag_l3"], base_wal)
    c.assert_equal("public.dag_l3", "SELECT grp, COUNT(*) AS cnt, SUM(val * 2 + 1) AS total FROM public.dag_src GROUP BY grp", "dag-chain-l3")
    drop_all(("dag_l3", "dag_l2", "dag_l1"))

    # 4. 1->2->1 Diamond DAG (src -> A, B -> C).
    create_wait([
        ("dag_a", "SELECT grp, COUNT(*) AS n_a FROM public.dag_src GROUP BY grp"),
        ("dag_b", "SELECT grp, SUM(val) AS s_b FROM public.dag_src GROUP BY grp"),
    ])
    create_wait([("dag_diamond", "SELECT a.grp, a.n_a, b.s_b FROM public.dag_a a JOIN public.dag_b b ON a.grp = b.grp")])
    _measure_oltp(c, "diamond DAG (src->A,B->C)", txns, ins, upd, dlt, base_p50, ["dag_a", "dag_b", "dag_diamond"], base_wal)
    c.assert_equal("public.dag_diamond", "SELECT grp, COUNT(*) AS n_a, SUM(val) AS s_b FROM public.dag_src GROUP BY grp", "dag-diamond")
    drop_all(("dag_diamond", "dag_a", "dag_b"))
    c.sql("DROP TABLE public.dag_src;")


def bench_bootstrap_and_fanout(c: PgCluster) -> None:
    print("[bench 1] 100k-row streaming cold-start join bootstrap + 10k fan-out UPDATE")
    c.sql(
        """
        CREATE TABLE public.dim_region (region_id INT PRIMARY KEY, region_name TEXT NOT NULL);
        INSERT INTO public.dim_region SELECT g, 'region_' || g FROM generate_series(1, 10) g;
        CREATE TABLE public.fact_events (id BIGINT PRIMARY KEY, region_id INT NOT NULL, amount BIGINT NOT NULL);
        INSERT INTO public.fact_events
        SELECT g, ((g - 1) % 10) + 1, (g % 100)::bigint FROM generate_series(1, 100000) g;
        """
    )
    join_sql = (
        "SELECT f.id, r.region_name, f.amount "
        "FROM public.fact_events f JOIN public.dim_region r ON f.region_id = r.region_id"
    )
    t0 = time.monotonic()
    c.sql(f"SELECT dogpaddle.create_streaming_table('public.st_events', $q${join_sql}$q$)")
    c.wait_active("st_events", timeout=90.0)
    print(f"  -> bootstrap: {time.monotonic() - t0:.2f}s (0 diffs)")
    assert c.sql("SELECT count(*) FROM public.st_events") == "100000"
    c.assert_equal("public.st_events", join_sql, "100k_bootstrap_join")

    t1 = time.monotonic()
    c.sql("UPDATE public.dim_region SET region_name = 'region_1_updated' WHERE region_id = 1")
    c.catchup("st_events", timeout=60.0)
    print(f"  -> 10k fan-out UPDATE: {time.monotonic() - t1:.2f}s (0 diffs)")
    c.assert_equal("public.st_events", join_sql, "10k_fanout_update")


def bench_incremental_vs_refresh(c: PgCluster) -> None:
    print("[bench 1b] SLA vs native PG query & REFRESH MATERIALIZED VIEW (100k rows)")
    agg_sql = (
        "SELECT r.region_name, COUNT(*) AS cnt, SUM(f.amount) AS total_amount "
        "FROM public.fact_events f "
        "JOIN public.dim_region r ON f.region_id = r.region_id "
        "GROUP BY r.region_name"
    )
    c.sql(f"SELECT dogpaddle.create_streaming_table('public.st_region_agg', $q${agg_sql}$q$)")
    c.sql(f"CREATE MATERIALIZED VIEW public.mv_region_agg AS {agg_sql}")
    c.wait_active("st_region_agg", timeout=60.0)
    c.assert_equal("public.st_region_agg", agg_sql, "sla_agg_init")

    def avg_server_ms(sql: str, runs: int = 5) -> float:
        import json

        elapsed = []
        for _ in range(runs):
            raw = c.sql(f"EXPLAIN (ANALYZE, FORMAT JSON) {sql}")
            plan = json.loads(raw)
            elapsed.append(float(plan[0]["Execution Time"]))
        return sum(elapsed) / len(elapsed)

    live_ms = avg_server_ms(f"SELECT * FROM ({agg_sql}) t")
    st_read_ms = avg_server_ms("SELECT * FROM public.st_region_agg")

    with _PsqlSession(c) as sess:
        refresh_samples = []
        for i in range(5):
            sess.query(
                f"UPDATE public.fact_events SET amount = amount + 1 "
                f"WHERE id BETWEEN {i * 10 + 1} AND {i * 10 + 10}"
            )
            t0 = time.monotonic()
            sess.query("REFRESH MATERIALIZED VIEW public.mv_region_agg")
            refresh_samples.append((time.monotonic() - t0) * 1000.0)
        refresh_ms = sum(refresh_samples) / len(refresh_samples)

        dp_samples = []
        for i in range(10):
            base = 100 + i * 10
            t0 = time.monotonic()
            sess.query(
                f"UPDATE public.fact_events SET amount = amount + 1 "
                f"WHERE id BETWEEN {base + 1} AND {base + 10}"
            )
            target_lsn = sess.query(
                "SELECT pg_logical_emit_message(true, 'dogpaddle_barrier', '')::text"
            )
            deadline = time.monotonic() + 30.0
            while time.monotonic() < deadline:
                done = sess.query(
                    f"SELECT (applied_lsn IS NOT NULL AND applied_lsn >= '{target_lsn}'::pg_lsn)::text "
                    "FROM dogpaddle.views WHERE view_name = 'st_region_agg'"
                )
                if done in ("t", "true"):
                    break
                time.sleep(0.001)
            else:
                raise TimeoutError(f"st_region_agg did not catch up to {target_lsn}")
            dp_samples.append((time.monotonic() - t0) * 1000.0)

    dp_samples.sort()
    dp_p50 = dp_samples[len(dp_samples) // 2]
    dp_p95 = dp_samples[min(len(dp_samples) - 1, int(len(dp_samples) * 0.95))]
    c.assert_equal("public.st_region_agg", agg_sql, "sla_agg")

    read_speedup = live_ms / st_read_ms if st_read_ms > 0 else 0.0
    upd_speedup = refresh_ms / dp_p50 if dp_p50 > 0 else 0.0
    print(
        f"  -> read (server Execution Time): native={live_ms:.2f}ms vs st={st_read_ms:.3f}ms ({read_speedup:.0f}x)\n"
        f"  -> update (end-to-end, persistent psql): REFRESH MV={refresh_ms:.2f}ms vs dp p50={dp_p50:.2f}ms p95={dp_p95:.2f}ms ({upd_speedup:.1f}x, 0 diffs)"
    )


def bench_upsert_coalescing(c: PgCluster) -> None:
    print("[bench 2] GROUP BY UNIQUE NULLS NOT DISTINCT + UPSERT (NULL key + 2k burst)")
    c.sql(
        """
        CREATE TABLE public.sales (id BIGINT PRIMARY KEY, grp TEXT, val NUMERIC(12, 2) NOT NULL);
        INSERT INTO public.sales VALUES (1, 'a', 10.00), (2, 'a', 20.00), (3, NULL, 5.50), (4, NULL, 4.50);
        """
    )
    agg_sql = "SELECT grp, count(*) AS cnt, sum(val) AS total FROM public.sales GROUP BY grp"
    c.sql(f"SELECT dogpaddle.create_streaming_table('public.st_sales_agg', $q${agg_sql}$q$)")
    c.wait_active("st_sales_agg", timeout=30.0)

    c.sql(
        """
        INSERT INTO public.sales VALUES (5, 'a', 15.25), (6, NULL, 2.00), (7, 'temp', 99.00);
        UPDATE public.sales SET val = 7.50 WHERE id = 3;
        """
    )
    c.catchup("st_sales_agg", timeout=30.0)
    c.assert_equal("public.st_sales_agg", agg_sql, "agg_upsert_with_null")

    c.sql("DELETE FROM public.sales WHERE id IN (3, 4, 6, 7)")
    c.catchup("st_sales_agg", timeout=30.0)
    c.assert_equal("public.st_sales_agg", agg_sql, "agg_delete_null_group")

    t0 = time.monotonic()
    c.sql(
        "INSERT INTO public.sales "
        "SELECT g, 'g_' || (g % 50), (g % 100)::numeric(12,2) FROM generate_series(100, 2099) g"
    )
    c.catchup("st_sales_agg", timeout=30.0)
    print(f"  -> 2k GROUP BY burst: {time.monotonic() - t0:.2f}s (0 diffs)")
    c.assert_equal("public.st_sales_agg", agg_sql, "agg_burst_2k")


def bench_huge_single_tx(c: PgCluster) -> None:
    print(f"[bench 3] single transaction with {BIG_TX_ROWS} rows (join + group-by views)")
    c.sql(
        """
        CREATE TABLE public.b_dim (k INT PRIMARY KEY, name TEXT NOT NULL);
        INSERT INTO public.b_dim SELECT g, 'n' || g FROM generate_series(1, 100) g;
        CREATE TABLE public.b_fact (id BIGINT PRIMARY KEY, k INT NOT NULL, v BIGINT NOT NULL);
        """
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
    live = max(c.current_rss_mb().values())
    print(
        f"  -> {BIG_TX_ROWS} rows INSERT: {dt:.2f}s (0 diffs, peak VmHWM {peak:.0f} MB, live VmRSS {live:.0f} MB)"
    )

    t1 = time.monotonic()
    c.sql("UPDATE public.b_fact SET v = v + 1, k = ((k + 1) % 100) + 1 WHERE id % 2 = 0")
    c.sql("DELETE FROM public.b_fact WHERE id % 5 = 0")
    c.catchup(["b_join", "b_agg"], timeout=600)
    c.assert_equal("public.b_join", join_sql, "huge update/delete join")
    c.assert_equal("public.b_agg", agg_sql, "huge update/delete agg")
    print(f"  -> bulk UPDATE+DELETE: {time.monotonic() - t1:.2f}s (0 diffs)")


def bench_hot_table_many_views(c: PgCluster) -> None:
    print(f"[bench 4] {HOT_VIEWS} views over one hot table under mixed DML")
    c.sql(
        """
        CREATE TABLE public.h_src (id BIGINT PRIMARY KEY, g INT NOT NULL, v BIGINT NOT NULL);
        INSERT INTO public.h_src SELECT i, i % 50, i FROM generate_series(1, 20000) i;
        """
    )
    refs: dict[str, str] = {}
    for i in range(HOT_VIEWS):
        q = (
            f"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM public.h_src WHERE v >= {i * 100} GROUP BY g"
            if i % 2 == 0
            else f"SELECT id, v FROM public.h_src WHERE g = {i % 50}"
        )
        refs[f"hv_{i}"] = q
        c.sql(f"SELECT dogpaddle.create_streaming_table('hv_{i}', $q${q}$q$)")
    for name in refs:
        c.wait_active(name)
    for rnd in range(10):
        c.sql(
            f"INSERT INTO public.h_src SELECT 100000 + {rnd}*1000 + i, i % 50, i FROM generate_series(1,1000) i;"
            f"UPDATE public.h_src SET v = v + 7, g = (g + 1) % 50 WHERE id % 13 = {rnd};"
            f"DELETE FROM public.h_src WHERE id % 17 = {rnd % 17}"
        )
    c.catchup(list(refs), timeout=300)
    for name, q in refs.items():
        c.assert_equal(f"public.{name}", q, name)
    print(f"  -> PASS ({HOT_VIEWS} views, 0 diffs)")


def bench_large_partition_windows(c: PgCluster) -> None:
    print(f"[bench 5] Large-partition window sync latency (1 active view each, part sizes={WIN_PART_SIZES})")
    for part_size in WIN_PART_SIZES:
        c.sql(
            f"CREATE TABLE public.win_bench_src "
            f"(id BIGINT PRIMARY KEY, grp INT NOT NULL, ts INT NOT NULL, val NUMERIC(12,2) NOT NULL);"
            f"INSERT INTO public.win_bench_src "
            f"SELECT g, ((g - 1) % 2) + 1, ((g - 1) / 2) + 1, ((g % 100) + 1)::numeric(12,2) "
            f"FROM generate_series(1, {part_size * 2}) g;"
        )
        slide_f = "OVER (PARTITION BY grp ORDER BY ts ASC, id ASC ROWS BETWEEN 5 PRECEDING AND 5 FOLLOWING)"
        views = {
            "wb_running": (
                "SELECT id, grp, ts, "
                "SUM(val) OVER (PARTITION BY grp ORDER BY ts ASC, id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS run_sum, "
                "LAG(val, 1, 0::numeric) OVER (PARTITION BY grp ORDER BY ts ASC, id ASC) AS prev_v "
                "FROM public.win_bench_src"
            ),
            "wb_sliding": (
                f"SELECT id, grp, ts, "
                f"SUM(val) {slide_f} AS s_sum, AVG(val) {slide_f} AS s_avg, "
                f"FIRST_VALUE(val) {slide_f} AS s_fv, LAST_VALUE(val) {slide_f} AS s_lv "
                f"FROM public.win_bench_src"
            ),
            "wb_topk": (
                "WITH r AS (SELECT id, grp, ts, val, "
                "ROW_NUMBER() OVER (PARTITION BY grp ORDER BY val DESC, id ASC) AS rn "
                "FROM public.win_bench_src) "
                "SELECT id, grp, ts, val, rn FROM r WHERE rn <= 5"
            ),
        }
        tail_ms: dict[str, float] = {}
        hist_ms: dict[str, float] = {}
        with _PsqlSession(c) as sess:
            def sync_one(vname: str, dml: str) -> float:
                sess.query(dml)
                t0 = time.monotonic()
                assert sess.query(f"SELECT dogpaddle.wait_for_sync('{vname}', 60000)") in ("t", "true")
                return (time.monotonic() - t0) * 1000.0

            for name, q in views.items():
                c.sql(f"SELECT dogpaddle.create_streaming_table('{name}', $q${q}$q$);")
                c.wait_active(name, timeout=120.0)
                tail_ms[name] = sync_one(
                    name, f"INSERT INTO public.win_bench_src VALUES (999999, 1, {part_size + 1}, 123.45);"
                )
                hist_ms[name] = sync_one(
                    name, "UPDATE public.win_bench_src SET val = val + 1.00 WHERE id = 1;"
                )

                c.assert_equal(f"public.{name}", q, f"wb-{part_size}-{name}")
                c.sql(f"SELECT dogpaddle.drop_streaming_table('{name}');")
                c.wait_until(
                    lambda n=name: int(c.sql(f"SELECT count(*) FROM dogpaddle.views WHERE view_name = '{n}'")) == 0,
                    timeout=30.0,
                    err_msg=f"{name} did not drop",
                )
                c.sql(
                    "DELETE FROM public.win_bench_src WHERE id = 999999; "
                    "UPDATE public.win_bench_src SET val = val - 1.00 WHERE id = 1;"
                )
        print(
            f"  -> part={part_size:5d} | tail(ms): run={tail_ms['wb_running']:.1f} sld={tail_ms['wb_sliding']:.1f} topk={tail_ms['wb_topk']:.1f} "
            f"| hist_ts1(ms): run={hist_ms['wb_running']:.1f} sld={hist_ms['wb_sliding']:.1f} topk={hist_ms['wb_topk']:.1f} (0 diffs)"
        )
        c.sql("DROP TABLE public.win_bench_src;")


def main() -> None:
    conf = (
        "dogpaddle.worker_pool_size = 2\n"
        "dogpaddle.checkpoint_interval_tx = 500\n"
    )
    with PgCluster("dogpaddle-bench-", PORT, conf) as c:
        bench_oltp_write_overhead(c)
        bench_dag_wal_and_oltp(c)
        bench_bootstrap_and_fanout(c)
        bench_incremental_vs_refresh(c)
        bench_upsert_coalescing(c)
        bench_huge_single_tx(c)
        bench_hot_table_many_views(c)
        bench_large_partition_windows(c)
    print("\nALL E2E BENCHMARK & BOUNDARY TESTS PASSED!")


if __name__ == "__main__":
    main()
