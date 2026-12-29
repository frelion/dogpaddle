#!/usr/bin/env python3
"""On-demand acceptance suite: Mini-SQLancer fuzz, Mini-Jepsen chaos, and Soak curve.

Runs on a single PG18 cluster via PgCluster (0 extra initdb boilerplate):
  1. Mini-SQLancer: 8 seed-generated valid query shapes + randomized multi-stmt DML.
  2. Mini-Jepsen: corrupt tail .dpj frame + SIGKILL Decoder, corrupt on-disk DBSP
     checkpoint files + self-heal, and 2-wave SIGKILL under live concurrent writes.
  3. Soak curve: continuous mixed DML sampling RSS, journal MB, lag, and status().
"""

from __future__ import annotations

import os
import random
import signal
import threading
import time
from pathlib import Path

from harness import PgCluster

PORT = int(os.environ.get("DOGPADDLE_TEST_PORT", "55436"))
SEED = int(os.environ.get("DOGPADDLE_FUZZ_SEED", "20261228"))
FUZZ_TXS = int(os.environ.get("DOGPADDLE_FUZZ_TXS", "80"))
SOAK_SEC = int(os.environ.get("DOGPADDLE_SOAK_SEC", "15"))

BASE_OVERRIDES = {
    "dogpaddle.min_spill_bytes": "0",
    "dogpaddle.max_memory_mb": "256",
    "dogpaddle.checkpoint_interval_tx": "20",
    "dogpaddle.checkpoint_interval_sec": "60",
    "dogpaddle.max_disk_mb": "16",
}


def _gen_fuzz_queries(rng: random.Random) -> dict[str, str]:
    min_score = rng.choice([-10, 0, 1])
    bad_tag = rng.choice(["'void'", "'skip'"])
    price_cut = rng.choice(["-50.0000", "0.0000", "1.2500"])
    return {
        "fz_0": (
            f"SELECT u.grp, COUNT(*) AS n, COUNT(i.price) AS nn, "
            f"COUNT(DISTINCT i.tag) AS dt, SUM(i.price) AS sp, "
            f"MIN(i.price) AS mn, MAX(i.price) AS mx, AVG(i.price) AS av "
            f"FROM public.f_users u JOIN public.f_items i ON u.uid = i.uid "
            f"WHERE u.score IS NULL OR u.score >= {min_score} GROUP BY u.grp"
        ),
        "fz_1": (
            f"SELECT u.uid, COALESCE(u.grp, 'none') AS grp, i.iid, i.price, "
            f"CASE WHEN n.flag IS TRUE THEN 'yes' ELSE 'no' END AS flagged "
            f"FROM public.f_users u JOIN public.f_items i ON u.uid = i.uid "
            f"LEFT JOIN public.f_notes n ON i.iid = n.iid "
            f"WHERE i.tag IS NULL OR i.tag <> {bad_tag}"
        ),
        "fz_2": (
            f"SELECT COUNT(*) AS c, COALESCE(SUM(price), 0) AS s, "
            f"MIN(price) AS mn, MAX(price) AS mx, AVG(price) AS av "
            f"FROM public.f_items WHERE price IS NULL OR price >= {price_cut}"
        ),
        "fz_3": (
            f"SELECT DISTINCT u.grp, i.tag "
            f"FROM public.f_users u JOIN public.f_items i ON u.uid = i.uid "
            f"WHERE u.score IS NOT NULL OR i.price IS NOT NULL"
        ),
        "fz_4": (
            f"SELECT grp AS k, score AS v FROM public.f_users WHERE score >= {min_score} "
            f"UNION ALL "
            f"SELECT tag AS k, iid AS v FROM public.f_items WHERE price >= {price_cut}"
        ),
        "fz_5": (
            "SELECT u.grp, COUNT(*) AS rows, SUM(u.score) AS total_score "
            "FROM public.f_users u LEFT JOIN public.f_items i ON u.uid = i.uid "
            "WHERE u.grp IS NULL OR u.score >= -5 GROUP BY u.grp"
        ),
        "fz_6": (
            "SELECT iid, uid, tag, price FROM public.f_items "
            f"WHERE (tag IS NOT NULL AND price >= {price_cut}) OR (uid IS NULL)"
        ),
        "fz_7": (
            "SELECT u.grp, i.tag, SUM(i.price) AS sp, COUNT(DISTINCT i.iid) AS di "
            "FROM public.f_users u JOIN public.f_items i ON u.uid = i.uid "
            "GROUP BY u.grp, i.tag"
        ),
    }


def _check_all(c: PgCluster, views: dict[str, str], label: str) -> None:
    c.catchup(list(views), timeout=60.0)
    for name, q in views.items():
        c.assert_equal(f"public.{name}", q, f"{label}:{name}")


def _rand_dml_stmt(rng: random.Random, state: dict[str, int]) -> str:
    op = rng.randrange(12)
    grp = rng.choice(["NULL", "'a'", "'b'", "'c'", "'d'"])
    tag = rng.choice(["NULL", "'hot'", "'cold'", "'void'", "'skip'"])
    score = rng.choice(["NULL", "-10", "-1", "0", "5", "42"])
    price = rng.choice(["NULL", "0", "-12.3456", "99.9999", "1234567890.0001", "-1234567890.0000"])
    if op <= 1:
        uid = rng.randint(1, 20)
        bio = f"repeat('T', {rng.choice([4, 200, 10500])})" if rng.random() < 0.25 else "'short'"
        return f"INSERT INTO public.f_users VALUES ({uid}, {grp}, {score}, {bio}) ON CONFLICT (uid) DO UPDATE SET grp = EXCLUDED.grp, score = EXCLUDED.score, bio = EXCLUDED.bio;"
    if op == 2:
        return f"UPDATE public.f_users SET grp = {grp}, score = {score} WHERE uid = {rng.randint(1, 20)};"
    if op == 3:
        return f"DELETE FROM public.f_users WHERE uid = {rng.randint(1, 20)};"
    if op <= 6:
        state["iid"] += 1
        uid_expr = "NULL" if rng.random() < 0.15 else str(rng.randint(1, 22))
        return f"INSERT INTO public.f_items VALUES ({state['iid']}, {uid_expr}, {tag}, {price});"
    if op == 7:
        old_id = rng.randint(1, state["iid"])
        state["iid"] += 1
        return f"UPDATE public.f_items SET iid = {state['iid']}, price = {price} WHERE iid = {old_id};"
    if op == 8:
        return f"UPDATE public.f_items SET tag = {tag}, price = {price} WHERE iid = {rng.randint(1, state['iid'])};"
    if op == 9:
        return f"DELETE FROM public.f_items WHERE iid = {rng.randint(1, state['iid'])};"
    if op == 10:
        state["nid"] += 1
        flag = rng.choice(["NULL", "true", "false"])
        return f"INSERT INTO public.f_notes VALUES ({state['nid']}, {rng.randint(1, state['iid'])}, {flag});"
    return f"DELETE FROM public.f_notes WHERE nid = {rng.randint(1, max(1, state['nid']))};"


def _create_views(c: PgCluster, views: dict[str, str]) -> None:
    for name, q in views.items():
        c.sql(f"SELECT dogpaddle.create_streaming_table('{name}', $q${q}$q$)")


def _drop_all_and_stop(c: PgCluster, views: dict[str, str], label: str) -> None:
    for name in views:
        c.sql(f"SELECT dogpaddle.drop_streaming_table('{name}')")
    c.wait_until(
        lambda: (
            int(c.sql("SELECT count(*) FROM dogpaddle.views")) == 0
            and int(c.sql("SELECT count(*) FROM pg_replication_slots")) == 0
        ),
        timeout=20.0,
        err_msg=f"{label} cleanup timed out",
    )
    c.fast_stop()


_ITEMS_DDL = (
    "CREATE TABLE public.f_items "
    "(iid BIGINT PRIMARY KEY, uid BIGINT, tag TEXT, price NUMERIC(24,4));"
)


def run_sqlancer_fuzz(c: PgCluster, rng: random.Random) -> tuple[dict[str, str], dict[str, int]]:
    print(f"[fuzz] Mini-SQLancer (seed={SEED}, 8 generated shapes, {FUZZ_TXS} multi-stmt txns)...")
    c.sql(
        f"""
        CREATE TABLE public.f_users (uid BIGINT PRIMARY KEY, grp TEXT, score INT, bio TEXT);
        {_ITEMS_DDL}
        CREATE TABLE public.f_notes (nid BIGINT PRIMARY KEY, iid BIGINT, flag BOOL);
        INSERT INTO public.f_users VALUES
            (1, 'a', 10, repeat('U', 10200)), (2, NULL, -5, 'x'), (3, 'b', NULL, NULL);
        INSERT INTO public.f_items VALUES
            (1, 1, 'hot', 1234567890.0001), (2, 1, 'void', -1234567890.0000),
            (3, 2, NULL, NULL), (4, NULL, 'cold', 7.5000);
        INSERT INTO public.f_notes VALUES (1, 1, true), (2, 3, NULL);
        """
    )
    views = _gen_fuzz_queries(rng)
    _create_views(c, views)
    _check_all(c, views, "fuzz-init")

    state = {"iid": 4, "nid": 2}
    for tx in range(1, FUZZ_TXS + 1):
        stmts = [_rand_dml_stmt(rng, state) for _ in range(rng.randint(1, 4))]
        roll = rng.random()
        if roll < 0.10:
            c.sql("BEGIN;\n" + "\n".join(stmts) + "\nROLLBACK;")
        elif roll < 0.22:
            c.sql(
                "BEGIN;\n" + stmts[0] + "\nSAVEPOINT s;\n"
                + "\n".join(stmts[1:]) + "\nROLLBACK TO SAVEPOINT s;\nCOMMIT;"
            )
        else:
            c.sql("BEGIN;\n" + "\n".join(stmts) + "\nCOMMIT;")
        if tx % 20 == 0 or tx == FUZZ_TXS:
            _check_all(c, views, f"fuzz-tx-{tx}")
    print(f"  -> PASS (8 shapes x {FUZZ_TXS} txns, 0 diffs)")
    return views, state


def run_jepsen_chaos(
    c: PgCluster, views: dict[str, str], rng: random.Random, state: dict[str, int]
) -> None:
    print("[chaos 1/3] Corrupt tail .dpj segment frame + SIGKILL Decoder...")
    _check_all(c, views, "chaos1-pre")
    segs = sorted((c.storage / "journal").glob("seg_*.dpj"))
    assert segs, "expected at least one journal segment file"
    off = c.log_offset()
    with segs[-1].open("ab") as f:
        f.write(b"BAD!" + b"DPJF\xff\x00\x00\x00\x11\x22\x33\x44" + b"\xaa" * 21)
    os.kill(c.backend_pid("dogpaddle decoder"), signal.SIGKILL)
    c.wait_ready()
    c.sql("BEGIN;\n" + _rand_dml_stmt(rng, state) + "\n" + _rand_dml_stmt(rng, state) + "\nCOMMIT;")
    _check_all(c, views, "chaos1-post")
    assert "truncating uncommitted/torn tail" in c.log_since(off), "tail truncation not logged"
    print("  -> PASS (torn/corrupt tail truncated safely, 0 diffs)")

    print("[chaos 2/3] Corrupt on-disk DBSP checkpoint files + self-healing fallback...")
    vid, _, _, _, _ = c.view_checkpoint_info("fz_0")
    vdir = c.storage / f"view_{vid}"
    corrupted = 0
    for p in vdir.rglob("*"):
        if p.is_file():
            p.write_bytes(b"\xDE\xAD\xBE\xEF" * 64)
            corrupted += 1
    assert corrupted > 0, f"no checkpoint files found in {vdir}"
    off = c.log_offset()
    os.kill(c.find_latest_pool_pid(vid % 2), signal.SIGTERM)
    state["iid"] += 1
    c.sql(f"INSERT INTO public.f_items VALUES ({state['iid']}, 1, 'hot', 11.2500);")
    _check_all(c, views, "chaos2-post")
    assert "falling back to cold-start snapshot resync" in c.log_since(off), (
        "corrupt checkpoint did not trigger cold-start self-heal"
    )
    print(f"  -> PASS ({corrupted} checkpoint files corrupted; auto-resynced, 0 diffs)")

    print("[chaos 3/3] 2-wave SIGKILL under live concurrent writer thread...")
    stop_evt = threading.Event()
    writes_ok = 0

    def writer() -> None:
        nonlocal writes_ok
        local_rng = random.Random(SEED + 99)
        while not stop_evt.is_set():
            try:
                iid = 500000 + writes_ok
                score = local_rng.randint(-5, 50)
                c.sql(
                    f"INSERT INTO public.f_users VALUES ({local_rng.randint(1, 20)}, 'live', {score}, 'w') "
                    "ON CONFLICT (uid) DO UPDATE SET score = EXCLUDED.score;"
                    f"INSERT INTO public.f_items VALUES ({iid}, {local_rng.randint(1, 20)}, 'hot', 3.2500);"
                )
                writes_ok += 1
            except Exception:
                time.sleep(0.05)

    t = threading.Thread(target=writer, daemon=True)
    t.start()
    try:
        time.sleep(0.4)
        os.kill(c.find_latest_pool_pid(0), signal.SIGKILL)
        c.wait_ready()
        time.sleep(1.0)
        os.kill(c.backend_pid("dogpaddle decoder"), signal.SIGKILL)
        c.wait_ready()
        time.sleep(1.0)
    finally:
        stop_evt.set()
        t.join(timeout=10.0)
    _check_all(c, views, "chaos3-post")
    print(f"  -> PASS (2-wave SIGKILL with {writes_ok} concurrent writer txns, 0 diffs)")


def _dir_mb(path: Path) -> float:
    if not path.exists():
        return 0.0
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file()) / (1024 * 1024)


def run_soak_curve(
    c: PgCluster, views: dict[str, str], rng: random.Random, state: dict[str, int]
) -> None:
    print(f"[soak] Mixed DML resource curve for {SOAK_SEC}s (sampling every 3s)...")
    print("  elapsed | txns | act/err/inv | slot_lag_B | view_max_lag_B | rss_MB | hwm_MB | journal_MB")
    t0 = time.monotonic()
    next_sample = 0.0
    txns = 0
    while True:
        elapsed = time.monotonic() - t0
        if elapsed >= next_sample:
            act, err, inv, slot_lag = c.sql(
                "SELECT active_views, error_views, invalid_views, slot_lag_bytes FROM dogpaddle.status()"
            ).split("|")
            vlag = c.sql("SELECT COALESCE(MAX(wal_lag_bytes), 0) FROM dogpaddle.view_status")
            rss = max(c.current_rss_mb().values())
            hwm = max(c.peak_rss_mb().values())
            jmb = _dir_mb(c.storage / "journal")
            print(
                f"  {elapsed:6.1f}s | {txns:4d} | {act:>3}/{err:>3}/{inv:>3} | "
                f"{(slot_lag or '0'):>10} | {vlag:>14} | {rss:6.1f} | {hwm:6.1f} | {jmb:10.2f}"
            )
            assert int(err) == 0 and int(inv) == 0, f"unexpected error/invalid views: {err}/{inv}"
            assert jmb <= 64.0, f"journal exceeded 64 MB cap: {jmb:.2f} MB"
            assert rss <= 128.0, f"worker RSS exceeded 128 MB cap: {rss:.1f} MB"
            next_sample += 3.0
        if elapsed >= SOAK_SEC:
            break
        batch = "\n".join(_rand_dml_stmt(rng, state) for _ in range(3))
        c.sql(batch)
        txns += 1

    _check_all(c, views, "soak-final")
    print(f"  -> PASS ({txns} soak txns over {SOAK_SEC}s, 0 errors, 0 diffs)")

    _drop_all_and_stop(c, views, "soak")


def _prod_soak_views() -> dict[str, str]:
    agg = "COUNT(*) AS n, SUM(i.price) AS sp"
    return {
        "ps_v0": f"SELECT u.grp, {agg} FROM public.f_users u JOIN public.f_items i ON u.uid = i.uid WHERE u.score >= 0 GROUP BY u.grp",
        "ps_v1": "SELECT u.uid, u.grp, i.iid, i.price FROM public.f_users u INNER JOIN public.f_items i ON u.uid = i.uid WHERE i.tag = 'hot'",
        "ps_v2": "SELECT u.uid, COALESCE(u.grp, 'none') AS grp, i.iid, i.price FROM public.f_users u LEFT JOIN public.f_items i ON u.uid = i.uid",
        "ps_v3": f"SELECT i.tag, {agg} FROM public.f_items i GROUP BY i.tag HAVING COUNT(*) >= 1",
        "ps_v4": "SELECT DISTINCT u.grp, i.tag FROM public.f_users u JOIN public.f_items i ON u.uid = i.uid",
        "ps_v5": "SELECT grp AS k, score AS v FROM public.f_users WHERE score >= 0 UNION ALL SELECT tag AS k, iid AS v FROM public.f_items WHERE price >= 0",
        "ps_v6": "SELECT COUNT(*) AS cnt, COALESCE(SUM(price), 0) AS total_p, MIN(price) AS mn, MAX(price) AS mx FROM public.f_items",
        "ps_v7": "WITH active_u AS (SELECT uid, LOWER(grp) AS lgrp, score FROM public.f_users WHERE score BETWEEN 0 AND 100) SELECT lgrp, COUNT(*) AS n, SUM(score) AS ss FROM active_u GROUP BY lgrp",
        "ps_v8": "SELECT u.uid AS u_uid, i.uid AS i_uid, i.iid, i.price FROM public.f_users u FULL OUTER JOIN public.f_items i ON u.uid = i.uid WHERE i.tag IN ('hot', 'warm') OR i.tag IS NULL",
        "ps_v9": "SELECT label, val FROM public.f_tags WHERE val >= 0",
        "ps_v10": "SELECT i.tag, COUNT(DISTINCT i.uid) AS du, AVG(i.price) AS ap FROM public.f_items i WHERE i.tag IS NOT NULL GROUP BY i.tag",
        "ps_v11": f"SELECT u.grp, i.tag, {agg} FROM public.f_users u JOIN public.f_items i ON u.uid = i.uid GROUP BY u.grp, i.tag",
        "ps_v12": "SELECT u.uid, u.score, i.price FROM public.f_users u RIGHT JOIN public.f_items i ON u.uid = i.uid WHERE i.price > 0",
        "ps_v13": "SELECT t.grp, SUM(t.score) AS total_s FROM (SELECT grp, score FROM public.f_users WHERE grp IS NOT NULL AND score IS NOT NULL) t GROUP BY t.grp",
        "ps_v14": "SELECT uid, COUNT(*) AS item_cnt, MAX(price) AS max_p FROM public.f_items WHERE uid IS NOT NULL GROUP BY uid HAVING MAX(price) >= 10",
        "ps_v15": "SELECT DISTINCT tag FROM public.f_items WHERE tag IS NOT NULL",
        "ps_v16": "SELECT u.uid, LENGTH(u.grp) AS glen, COUNT(i.iid) AS n FROM public.f_users u LEFT JOIN public.f_items i ON u.uid = i.uid GROUP BY u.uid, u.grp",
        "ps_v17": "SELECT grp AS k FROM public.f_users WHERE grp IS NOT NULL UNION SELECT tag AS k FROM public.f_items WHERE tag IS NOT NULL",
        "ps_v18": "SELECT COUNT(*) AS big_items, COALESCE(SUM(price), 0) AS big_sum FROM public.f_items WHERE price BETWEEN 20 AND 500",
        "ps_v19": "SELECT label, COUNT(*) AS n, SUM(val) AS sv FROM public.f_tags GROUP BY label",
    }


def _pct(vals: list[float], p: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    idx = min(len(s) - 1, int(len(s) * p))
    return s[idx]


def run_prod_soak() -> None:
    duration = int(os.environ.get("DOGPADDLE_PROD_SOAK_SEC", "120"))
    conf = (
        "dogpaddle.worker_pool_size = 4\n"
        "max_connections = 100\n"
    )
    overrides = {
        "dogpaddle.min_spill_bytes": "0",
        "dogpaddle.max_memory_mb": "256",
        "dogpaddle.checkpoint_interval_tx": "1000",
        "dogpaddle.checkpoint_interval_sec": "10",
        "dogpaddle.max_disk_mb": "64",
    }
    print(f"[prod-soak] 20 views, 4 pool workers, 4 writers, 2 readers, probe, {duration}s...")
    with PgCluster("dogpaddle-prod-soak-", PORT, conf, init_overrides=overrides) as c:
        c.sql(
            f"""
            CREATE TABLE public.f_users (uid BIGINT PRIMARY KEY, grp TEXT, score INT);
            {_ITEMS_DDL}
            CREATE TABLE public.f_tags (label TEXT, val INT);
            ALTER TABLE public.f_tags REPLICA IDENTITY FULL;
            INSERT INTO public.f_users SELECT g, (ARRAY['a','b','c','d','e'])[1 + (g % 5)], (g % 90) - 10 FROM generate_series(1, 200) g;
            INSERT INTO public.f_items SELECT g, 1 + (g % 200), (ARRAY['hot','warm','cold','void'])[1 + (g % 4)], (g % 300)::numeric + 0.25 FROM generate_series(1, 1000) g;
            INSERT INTO public.f_tags SELECT (ARRAY['x','y','z'])[1 + (g % 3)], g % 50 FROM generate_series(1, 400) g;
            """
        )
        views = _prod_soak_views()
        _create_views(c, views)
        _check_all(c, views, "prod-soak-init")

        stop_evt = threading.Event()
        errors: list[str] = []
        err_lock = threading.Lock()
        writer_txns = [0, 0, 0, 0]
        reader_qrys = [0, 0]
        sync_ms: list[float] = []
        rss_samples: list[float] = []
        hwm_max = 0.0
        view_names = list(views)

        def record_err(msg: str) -> None:
            with err_lock:
                errors.append(msg)

        def writer(tid: int) -> None:
            rng = random.Random(SEED + tid * 17)
            seq = 0
            base = (tid + 1) * 10_000_000
            while not stop_evt.is_set():
                try:
                    seq += 1
                    iid = base + seq
                    uid = 1 + rng.randrange(200)
                    tag = rng.choice(["'hot'", "'warm'", "'cold'", "'void'"])
                    price = f"{rng.randint(1, 400)}.2500"
                    ins = f"INSERT INTO public.f_items VALUES ({iid}, {uid}, {tag}, {price});"
                    if seq % 25 == 0:
                        c.sql(
                            f"INSERT INTO public.f_items "
                            f"SELECT {base + 5_000_000 + seq * 100} + g, 1 + ((g + {tid}) % 200), {tag}, ((g % 200) + 1.50)::numeric "
                            f"FROM generate_series(1, 100) g;"
                        )
                    elif seq % 5 == 0:
                        c.sql(f"UPDATE public.f_users SET score = {rng.randint(-5, 95)} WHERE uid = {uid};")
                    elif seq % 5 == 1:
                        c.sql(f"INSERT INTO public.f_tags VALUES ('{rng.choice(['x','y','z'])}', {rng.randint(0, 40)});")
                    elif seq % 5 == 2:
                        c.sql(f"{ins} DELETE FROM public.f_items WHERE iid = {max(base + 1, iid - 3)};")
                    else:
                        c.sql(f"{ins} UPDATE public.f_items SET price = {price} WHERE iid = {1 + rng.randrange(1000)};")
                    writer_txns[tid] += 1
                except Exception as exc:
                    record_err(f"writer-{tid}: {exc}")
                    time.sleep(0.1)

        def reader(rid: int) -> None:
            rng = random.Random(SEED + 500 + rid)
            while not stop_evt.is_set():
                try:
                    vn = view_names[rng.randrange(len(view_names))]
                    c.sql(f"SELECT count(*) FROM public.{vn};")
                    c.sql("SELECT view_name, lag_seconds FROM dogpaddle.view_status LIMIT 5;")
                    reader_qrys[rid] += 2
                except Exception as exc:
                    record_err(f"reader-{rid}: {exc}")
                    time.sleep(0.1)

        def probe() -> None:
            seq = 0
            while not stop_evt.is_set():
                try:
                    seq += 1
                    c.sql(f"INSERT INTO public.f_items VALUES ({9_000_000 + seq}, 1, 'hot', 99.5000);")
                    t_s = time.monotonic()
                    ok = c.sql("SELECT dogpaddle.wait_for_sync('ps_v0', 15000);")
                    ms = (time.monotonic() - t_s) * 1000.0
                    if ok not in ("t", "true"):
                        record_err(f"probe timeout at seq={seq}: {ok}")
                    else:
                        sync_ms.append(ms)
                except Exception as exc:
                    record_err(f"probe: {exc}")
                stop_evt.wait(1.0)

        threads = (
            [threading.Thread(target=writer, args=(i,), daemon=True) for i in range(4)]
            + [threading.Thread(target=reader, args=(i,), daemon=True) for i in range(2)]
            + [threading.Thread(target=probe, daemon=True)]
        )
        for t in threads:
            t.start()

        killed_pool = False
        killed_dec = False
        t0 = time.monotonic()
        next_sample = 0.0
        print("  elapsed | w_txns | r_qrys | act/err/inv | tot_rss_MB | max_w_MB | jrn_MB | slot_lag_B | max_vlag_B | max_ms")
        try:
            while True:
                elapsed = time.monotonic() - t0
                if elapsed >= duration / 3 and not killed_pool:
                    killed_pool = True
                    os.kill(c.find_latest_pool_pid(0), signal.SIGTERM)
                    print("  >> injected SIGTERM on pool worker shard 0")
                if elapsed >= (2 * duration) / 3 and not killed_dec:
                    killed_dec = True
                    os.kill(c.backend_pid("dogpaddle decoder"), signal.SIGTERM)
                    print("  >> injected SIGTERM on shared decoder")
                if elapsed >= next_sample:
                    act, err, inv, wrss, jbytes, slag = c.sql(
                        "SELECT active_views, error_views, invalid_views, workers_rss_mb, journal_bytes, slot_lag_bytes "
                        "FROM dogpaddle.status()"
                    ).split("|")
                    vlag, max_ms = c.sql(
                        "SELECT COALESCE(MAX(wal_lag_bytes), 0), COALESCE(MAX(last_apply_ms), 0) FROM dogpaddle.view_status"
                    ).split("|")
                    rss_map = c.current_rss_mb()
                    hwm_map = c.peak_rss_mb()
                    max_w = max(rss_map.values()) if rss_map else 0.0
                    hwm_max = max(hwm_max, max(hwm_map.values()) if hwm_map else 0.0)
                    rss_samples.append(float(wrss))
                    print(
                        f"  {elapsed:6.1f}s | {sum(writer_txns):6d} | {sum(reader_qrys):6d} | "
                        f"{act:>3}/{err:>3}/{inv:>3} | {float(wrss):10.1f} | {max_w:8.1f} | "
                        f"{int(jbytes)/(1024*1024):6.2f} | {(slag or '0'):>10} | {vlag:>10} | {max_ms:>6}"
                    )
                    assert int(err) == 0 and int(inv) == 0, f"error/invalid views: {err}/{inv}"
                    assert int(jbytes) <= 80 * 1024 * 1024, f"journal exceeded cap: {jbytes}"
                    next_sample += 10.0
                if elapsed >= duration:
                    break
                time.sleep(0.5)
        finally:
            stop_evt.set()
            for t in threads:
                t.join(timeout=20.0)

        assert not errors, f"unexpected worker/reader/probe errors ({len(errors)}): {errors[:5]}"
        for name in views:
            assert c.sql(f"SELECT dogpaddle.wait_for_sync('{name}', 30000);") in ("t", "true"), (
                f"wait_for_sync timed out for {name}"
            )
        _check_all(c, views, "prod-soak-final")
        dead_info = c.sql(
            "SELECT relname, n_live_tup, n_dead_tup FROM pg_stat_user_tables "
            "WHERE relname LIKE 'ps_v%' ORDER BY n_dead_tup DESC LIMIT 5"
        )
        print(
            f"\n[prod-soak] SUMMARY ({duration}s): "
            f"writer_txns={sum(writer_txns)}, reader_qrys={sum(reader_qrys)}, "
            f"wait_for_sync_ms p50={_pct(sync_ms,0.5):.1f} p95={_pct(sync_ms,0.95):.1f} p99={_pct(sync_ms,0.99):.1f} (n={len(sync_ms)}), "
            f"workers_rss_mb start={rss_samples[0]:.1f} mid={rss_samples[len(rss_samples)//2]:.1f} end={rss_samples[-1]:.1f} hwm_max={hwm_max:.1f}"
        )
        print(f"  top dead tuples:\n{dead_info}")
        _drop_all_and_stop(c, views, "prod-soak")
    print("\nPROD SOAK ACCEPTANCE TEST PASSED!")


def main() -> None:
    import sys

    if os.environ.get("DOGPADDLE_PROD_SOAK") == "1" or "--prod-soak" in sys.argv:
        run_prod_soak()
        return
    rng = random.Random(SEED)
    conf = "dogpaddle.worker_pool_size = 2\n"
    with PgCluster("dogpaddle-chaos-fuzz-", PORT, conf, init_overrides=BASE_OVERRIDES) as c:
        views, state = run_sqlancer_fuzz(c, rng)
        run_jepsen_chaos(c, views, rng, state)
        run_soak_curve(c, views, rng, state)
    print("\nALL CHAOS, FUZZ & SOAK ACCEPTANCE TESTS PASSED!")


if __name__ == "__main__":
    main()
