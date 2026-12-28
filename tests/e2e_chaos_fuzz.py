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
    "dogpaddle.max_rss_mb": "256",
    "dogpaddle.checkpoint_interval_tx": "20",
    "dogpaddle.checkpoint_interval_sec": "60",
    "dogpaddle.journal_segment_mb": "1",
    "dogpaddle.max_journal_mb": "64",
    "dogpaddle.max_slot_lag_kb": "1048576",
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


def run_sqlancer_fuzz(c: PgCluster, rng: random.Random) -> tuple[dict[str, str], dict[str, int]]:
    print(f"[fuzz] Mini-SQLancer (seed={SEED}, 8 generated shapes, {FUZZ_TXS} multi-stmt txns)...")
    c.sql(
        """
        CREATE TABLE public.f_users (uid BIGINT PRIMARY KEY, grp TEXT, score INT, bio TEXT);
        CREATE TABLE public.f_items (iid BIGINT PRIMARY KEY, uid BIGINT, tag TEXT, price NUMERIC(24,4));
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
    for name, q in views.items():
        c.sql(f"SELECT dogpaddle.create_streaming_table('{name}', $q${q}$q$)")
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
            _, _, _, act, _, err, inv, slot_lag, _ = c.sql("SELECT * FROM dogpaddle.status()").split("|")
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

    for name in views:
        c.sql(f"SELECT dogpaddle.drop_streaming_table('{name}')")
    c.wait_until(
        lambda: (
            int(c.sql("SELECT count(*) FROM dogpaddle.views")) == 0
            and int(c.sql("SELECT count(*) FROM pg_replication_slots")) == 0
        ),
        err_msg="cleanup timed out after soak",
    )
    c.fast_stop()


def main() -> None:
    rng = random.Random(SEED)
    conf = "dogpaddle.worker_pool_size = 2\ndogpaddle.max_bootstrap_workers = 2\n"
    with PgCluster("dogpaddle-chaos-fuzz-", PORT, conf, init_overrides=BASE_OVERRIDES) as c:
        views, state = run_sqlancer_fuzz(c, rng)
        run_jepsen_chaos(c, views, rng, state)
        run_soak_curve(c, views, rng, state)
    print("\nALL CHAOS, FUZZ & SOAK ACCEPTANCE TESTS PASSED!")


if __name__ == "__main__":
    main()
