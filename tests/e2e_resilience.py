#!/usr/bin/env python3
"""Daily Gate 2: Spill, two-phase checkpointing, crash recovery, rolling GC, and lag fuse.

Single PG18 cluster (1x initdb, 1x kill -9) consolidating all resilience coverage
from legacy phase3 and phase4 E2E scripts.
"""

from __future__ import annotations

import os
import shutil
import signal

from harness import PgCluster

PORT = int(os.environ.get("DOGPADDLE_TEST_PORT", "55434"))
POOL_SIZE = 2

SALES_SQL = """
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
TIER_SQL = "SELECT tier, COUNT(*) AS cnt FROM public.customers GROUP BY tier"

BASE_OVERRIDES = {
    "dogpaddle.min_spill_bytes": "0",
    "dogpaddle.max_memory_mb": "256",
    "dogpaddle.checkpoint_interval_tx": "5",
    "dogpaddle.checkpoint_interval_sec": "60",
    "dogpaddle.max_disk_mb": "16",
}


def _lsn_cmp(c: PgCluster, lhs: str, op: str, rhs: str) -> bool:
    return c.sql(f"SELECT ('{lhs}'::pg_lsn {op} '{rhs}'::pg_lsn)::text") in ("t", "true")


def _ensure_uncheckpointed_gap(c: PgCluster, view_name: str, extra_txs: list[str]) -> tuple[str, str]:
    _, _, applied, cp_lsn, _ = c.view_checkpoint_info(view_name)
    if not applied or not cp_lsn or _lsn_cmp(c, applied, "<=", cp_lsn):
        for stmt in extra_txs:
            c.sql(stmt)
        c.catchup(view_name)
        _, _, applied, cp_lsn, _ = c.view_checkpoint_info(view_name)
    assert _lsn_cmp(c, applied, ">", cp_lsn), f"expected {applied} > {cp_lsn} for {view_name}"
    return applied, cp_lsn


def test_spill_and_initial_checkpoint(c: PgCluster) -> tuple[int, int]:
    print("[1/7] Disk spill, max_rss_mb, and initial checkpoint persistence...")
    c.sql(
        """
        CREATE TABLE public.customers (id BIGINT PRIMARY KEY, tier TEXT NOT NULL, bio TEXT NOT NULL);
        CREATE TABLE public.orders (
            id BIGINT PRIMARY KEY, customer_id BIGINT NOT NULL, status TEXT NOT NULL,
            category TEXT NOT NULL, amount NUMERIC(38, 6) NOT NULL, payload TEXT NOT NULL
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
        """
    )
    c.sql(f"SELECT dogpaddle.create_streaming_table('sales_summary', $q${SALES_SQL}$q$)")
    c.sql(f"SELECT dogpaddle.create_streaming_table('cust_tier_cnt', $q${TIER_SQL}$q$)")
    c.catchup(["sales_summary", "cust_tier_cnt"])
    c.assert_equal("sales_summary", SALES_SQL, "t1-sales")
    c.assert_equal("cust_tier_cnt", TIER_SQL, "t1-tier")

    sales_id, status, _, cp_lsn0, cp_uuid0 = c.view_checkpoint_info("sales_summary")
    tier_id, _, _, _, _ = c.view_checkpoint_info("cust_tier_cnt")
    assert sales_id % POOL_SIZE != tier_id % POOL_SIZE, "views should land on distinct shards"
    assert status == "active" and cp_uuid0 and cp_lsn0
    view_dir = c.db_storage / f"view_{sales_id}"
    assert view_dir.is_dir() and any(view_dir.rglob("*")), f"expected spill/cp files in {view_dir}"
    print(f"  -> PASS (sales_id={sales_id} shard={sales_id % POOL_SIZE}, tier_id={tier_id} shard={tier_id % POOL_SIZE})")
    return sales_id, tier_id


def test_checkpoint_rotation_and_sigterm_warm_resume(c: PgCluster, sales_shard: int) -> None:
    print("[2/7] Periodic checkpoint rotation + SIGTERM warm resume with silent replay...")
    _, _, _, cp_lsn0, cp_uuid0 = c.view_checkpoint_info("sales_summary")
    for stmt in (
        "INSERT INTO public.orders VALUES (105, 2, 'paid', 'games', 75.000000, 'g1');",
        "INSERT INTO public.orders VALUES (106, 3, 'paid', 'books', 10.000000, 'b1');",
        "UPDATE public.orders SET amount = 110.500000 WHERE id = 102;",
        "UPDATE public.customers SET tier = 'platinum' WHERE id = 1;",
        "INSERT INTO public.orders VALUES (107, 1, 'paid', 'games', 25.000000, 'g2');",
    ):
        c.sql(stmt)
    c.catchup(["sales_summary", "cust_tier_cnt"])
    c.assert_equal("sales_summary", SALES_SQL, "t2-5tx")

    c.wait_until(
        lambda: c.view_checkpoint_info("sales_summary")[4] != cp_uuid0,
        timeout=5.0,
        err_msg="expected periodic checkpoint rotation after 5 txns",
    )
    _, _, _, cp_lsn1, _ = c.view_checkpoint_info("sales_summary")
    assert _lsn_cmp(c, cp_lsn1, ">", cp_lsn0), f"checkpoint_lsn did not advance ({cp_lsn0} -> {cp_lsn1})"

    # Create uncheckpointed gap (2 < checkpoint_interval_tx=5) and verify slot decoupling.
    c.sql("INSERT INTO public.orders VALUES (108, 2, 'paid', 'music', 33.333333, 'm2');")
    c.sql("DELETE FROM public.orders WHERE id = 106;")
    c.catchup(["sales_summary", "cust_tier_cnt"])
    _, cp_lsn2 = _ensure_uncheckpointed_gap(c, "sales_summary", [])
    slot_cf = c.sql(
        f"SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = '{c.slot_name}'"
    )
    assert slot_cf and _lsn_cmp(c, slot_cf, ">=", cp_lsn2)

    off = c.log_offset()
    os.kill(c.find_latest_pool_pid(sales_shard), signal.SIGTERM)
    c.sql("INSERT INTO public.orders VALUES (109, 3, 'paid', 'music', 88.880000, 'm3');")
    c.sql("UPDATE public.orders SET status = 'paid' WHERE id = 103;")
    c.catchup(["sales_summary", "cust_tier_cnt"])
    c.assert_equal("sales_summary", SALES_SQL, "t2-after-sigterm")
    c.assert_equal("cust_tier_cnt", TIER_SQL, "t2-tier-after-sigterm")

    new_log = c.log_since(off)
    assert "resumed from checkpoint" in new_log and "silent-replayed tx" in new_log, new_log
    assert "created slot" not in new_log, new_log
    print("  -> PASS (checkpoint rotated, slot decoupled, warm resume + silent replay verified)")


def test_hard_sigkill_crash_recovery(c: PgCluster) -> None:
    print("[3/7] Hard crash recovery (single kill -9 on shared Decoder BGW)...")
    _ensure_uncheckpointed_gap(
        c,
        "sales_summary",
        [
            "INSERT INTO public.orders VALUES (110, 1, 'paid', 'tools', 12.500000, 't1');",
            "UPDATE public.orders SET amount = 60.000000 WHERE id = 104;",
        ],
    )
    off = c.log_offset()
    os.kill(c.backend_pid("dogpaddle decoder"), signal.SIGKILL)
    c.wait_ready()

    c.sql("INSERT INTO public.orders VALUES (112, 3, 'paid', 'tools', 44.000000, 't3');")
    c.sql("DELETE FROM public.orders WHERE id = 109;")
    c.sql("UPDATE public.customers SET tier = 'diamond' WHERE id = 2;")
    c.catchup(["sales_summary", "cust_tier_cnt"])
    c.assert_equal("sales_summary", SALES_SQL, "t3-sales-sigkill")
    c.assert_equal("cust_tier_cnt", TIER_SQL, "t3-tier-sigkill")

    new_log = c.log_since(off)
    assert "resumed from checkpoint" in new_log and "silent-replayed tx" in new_log, new_log
    assert "created slot" not in new_log, new_log
    print("  -> PASS (Decoder + both Pool Workers recovered via warm checkpoint, 0 diffs)")


def test_missing_checkpoint_dir_self_heal(c: PgCluster, sales_id: int) -> None:
    print("[4/7] Self-healing cold-start fallback when checkpoint dir is deleted...")
    view_dir = c.db_storage / f"view_{sales_id}"
    shutil.rmtree(view_dir)
    off = c.log_offset()
    os.kill(c.find_latest_pool_pid(sales_id % POOL_SIZE), signal.SIGTERM)
    c.sql("INSERT INTO public.orders VALUES (113, 1, 'paid', 'books', 7.250000, 'b2');")
    c.catchup("sales_summary")
    c.assert_equal("sales_summary", SALES_SQL, "t4-missing-cp")
    new_log = c.log_since(off)
    assert "warm checkpoint resume unavailable" in new_log, new_log
    assert "falling back to cold-start snapshot resync" in new_log, new_log
    assert view_dir.is_dir()
    sales_resyncs = int(
        c.sql("SELECT resync_count FROM dogpaddle.view_status WHERE view_name = 'sales_summary'")
    )
    assert sales_resyncs >= 1, f"expected resync_count >= 1 on sales_summary, got {sales_resyncs}"
    print("  -> PASS (missing checkpoint auto-resynced cleanly, resync_count verified, 0 diffs)")


def test_rolling_journal_trim_and_shard_resync(c: PgCluster, tier_shard: int) -> None:
    print("[5/7] Rolling local journal trim (max_disk_mb=1) + shard auto-resync...")
    c.reload_gucs({**BASE_OVERRIDES, "dogpaddle.max_disk_mb": "1"})
    stopped_pid = c.find_latest_pool_pid(tier_shard)
    off = c.log_offset()
    os.kill(stopped_pid, signal.SIGSTOP)
    try:
        tier_applied_u64 = int(
            c.sql(
                "SELECT (applied_lsn - '0/0'::pg_lsn)::bigint "
                "FROM dogpaddle.views WHERE view_name = 'cust_tier_cnt'"
            )
        )
        for i in range(30):
            c.sql(f"INSERT INTO public.orders VALUES ({200 + i}, 1, 'pending', 'bulk', 1.000000, repeat('X', 90000));")
        c.sql("INSERT INTO public.customers VALUES (99, 'trimmed', 'short');")
        c.catchup("sales_summary")
        c.assert_equal("sales_summary", SALES_SQL, "t5-unpaused-shard")

        manifest_file = c.journal_dir / "journal_manifest"
        c.wait_until(
            lambda: manifest_file.exists()
            and len(manifest_file.read_bytes()) >= 37
            and manifest_file.read_bytes()[:4] == b"DPJM"
            and int.from_bytes(manifest_file.read_bytes()[29:37], "little") > tier_applied_u64,
            timeout=10.0,
            err_msg="rolling journal GC did not advance journal_manifest retained_after_lsn past paused shard applied_lsn",
        )
    finally:
        os.kill(stopped_pid, signal.SIGCONT)

    c.catchup("cust_tier_cnt")
    c.assert_equal("cust_tier_cnt", TIER_SQL, "t5-resynced-shard")
    c.assert_equal("sales_summary", SALES_SQL, "t5-sales-final")
    c.wait_until(
        lambda: "auto-resyncing via cold-start snapshot" in c.log_since(off),
        timeout=5.0,
        err_msg="missing auto-resync log after rolling journal trim",
    )

    # Restart Decoder right after clean rolling GC: must warm-resume with zero false corruption!
    gc_restart_off = c.log_offset()
    dec_before = c.backend_pid("dogpaddle decoder")
    os.kill(dec_before, signal.SIGTERM)
    _wait_new_decoder(c, dec_before, "post-GC SIGTERM")
    c.sql("INSERT INTO public.customers VALUES (100, 'post_gc', 'ok');")
    c.catchup("cust_tier_cnt")
    c.assert_equal("cust_tier_cnt", TIER_SQL, "t5-post-gc-restart")
    assert "detected journal corruption" not in c.log_since(gc_restart_off), c.log_since(gc_restart_off)
    print("  -> PASS (unpaused shard unaffected; lagged shard auto-resynced; post-GC Decoder restart had 0 false corruption)")


def test_wal_slot_lag_circuit_breaker(c: PgCluster) -> None:
    print("[6/7] WAL replication slot lag circuit breaker (SIGHUP reload)...")
    shown = sorted(
        line.split("|", 1)[0]
        for line in c.sql("SHOW ALL").splitlines()
        if line.startswith("dogpaddle.")
    )
    assert shown == [
        "dogpaddle.database",
        "dogpaddle.enabled",
        "dogpaddle.max_disk_mb",
        "dogpaddle.max_memory_mb",
        "dogpaddle.storage_dir",
        "dogpaddle.worker_pool_size",
    ], f"unexpected public GUCs in SHOW ALL: {shown}"
    c.reload_gucs(
        {
            **BASE_OVERRIDES,
            "dogpaddle.checkpoint_interval_tx": "10000",
            "dogpaddle.checkpoint_interval_sec": "3600",
            "dogpaddle.max_disk_mb": "1",
        }
    )
    dec_pid_str = c.sql(
        "SELECT pid FROM pg_stat_activity WHERE backend_type = 'dogpaddle decoder' LIMIT 1"
    )
    dec_pid = int(dec_pid_str) if dec_pid_str else None
    resumed = dec_pid is None
    if dec_pid is not None:
        try:
            os.kill(dec_pid, signal.SIGSTOP)
        except ProcessLookupError:
            resumed = True
    try:
        if not resumed:
            c.sql(
                "INSERT INTO public.orders "
                "SELECT 500 + i, 1, 'pending', 'bulk', 1.000000, "
                "(SELECT string_agg(md5(g::text || ':' || i::text), '') FROM generate_series(1, 400) g) "
                "FROM generate_series(1, 200) i;"
            )

        def fuse_tripped() -> bool:
            nonlocal resumed
            status, last_err = c.sql(
                "SELECT status, COALESCE(last_error, '') FROM dogpaddle.views WHERE view_name = 'sales_summary'"
            ).split("|", 1)
            if not resumed and status == "error" and dec_pid is not None:
                try:
                    os.kill(dec_pid, signal.SIGCONT)
                except ProcessLookupError:
                    pass
                resumed = True
            slot_cnt = c.slot_count()
            return status == "error" and slot_cnt == 0 and "max_disk_mb" in last_err and "circuit breaker" in last_err

        c.wait_until(fuse_tripped, timeout=20.0, interval=0.1, err_msg="WAL lag circuit breaker did not trip")
    finally:
        if not resumed and dec_pid is not None:
            try:
                os.kill(dec_pid, signal.SIGCONT)
            except ProcessLookupError:
                pass

    assert int(c.sql("SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'dogpaddle pool worker'")) == 0
    c.reload_gucs(BASE_OVERRIDES)
    c.sql("SELECT dogpaddle.refresh_streaming_table('sales_summary');")
    c.sql("SELECT dogpaddle.refresh_streaming_table('cust_tier_cnt');")
    c.catchup(["sales_summary", "cust_tier_cnt"])
    c.assert_equal("sales_summary", SALES_SQL, "t6-recovered-sales")
    c.assert_equal("cust_tier_cnt", TIER_SQL, "t6-recovered-tier")
    print("  -> PASS (lag fuse tripped, slot dropped, pools stopped, refresh recovered)")


def test_cleanup_and_fast_stop(c: PgCluster, sales_id: int) -> None:
    print("[7/7] Drop cleanup (storage dirs, journal, slot, pub, pools) + fast stop...")
    c.sql("SELECT dogpaddle.drop_streaming_table('sales_summary');")
    c.sql("SELECT dogpaddle.drop_streaming_table('cust_tier_cnt');")
    c.wait_all_cleaned()
    assert not (c.db_storage / f"view_{sales_id}").exists()
    assert not (c.journal_dir).exists()
    assert c.sql("SELECT to_regclass('public.sales_summary') IS NULL") in ("t", "true")
    c.fast_stop()
    print("  -> PASS (all storage/metadata cleaned + clean fast stop)")


def test_primary_standby_ha_failover(c: PgCluster, sales_id: int) -> None:
    print("[7/7] Real PG 18 Primary->Standby HA failover (pg_basebackup + promote)...")
    c.reload_gucs({**BASE_OVERRIDES, "dogpaddle.max_disk_mb": "128"})
    c.catchup(["sales_summary", "cust_tier_cnt"])
    with c.clone_standby(PORT + 1) as stby:
        assert stby.sql("SELECT pg_is_in_recovery()") in ("t", "true")
        assert int(stby.sql("SELECT count(*) FROM public.sales_summary")) > 0
        assert (
            int(stby.sql("SELECT count(*) FROM pg_stat_activity WHERE backend_type LIKE 'dogpaddle%'"))
            == 0
        )

        # Pre-failover DML on Primary, replicated to Hot Standby.
        c.sql("INSERT INTO public.orders VALUES (901, 1, 'paid', 'ha', 33.500000, 'pre-fo');")
        c.sql("UPDATE public.customers SET tier = 'vip' WHERE id = 1;")
        c.catchup(["sales_summary", "cust_tier_cnt"])
        primary_lsn = c.sql("SELECT pg_current_wal_lsn()::text")
        stby.wait_until(
            lambda: int(stby.sql(f"SELECT (pg_wal_lsn_diff(pg_last_wal_replay_lsn(), '{primary_lsn}'::pg_lsn) >= 0)::int")) == 1,
            timeout=20.0,
            err_msg="standby did not replay up to primary_lsn",
        )

        # Hard-crash Primary and promote Standby.
        c.stop_immediate()
        stby.promote()

        stby.wait_until(
            lambda: int(stby.sql("SELECT count(*) FROM dogpaddle.views WHERE status = 'active'")) == 2
            and stby.slot_count(stby.slot_name) == 1,
            timeout=30.0,
            err_msg="promoted standby did not recreate shared slot and restore active views",
        )

        # Post-failover DML on promoted Standby.
        stby.sql("INSERT INTO public.orders VALUES (902, 2, 'paid', 'ha', 77.250000, 'post-fo');")
        stby.sql("DELETE FROM public.orders WHERE id = 901;")
        stby.sql("INSERT INTO public.customers VALUES (903, 'PostFO', 'gold');")
        for v in ("sales_summary", "cust_tier_cnt"):
            assert stby.sql(f"SELECT dogpaddle.wait_for_sync('{v}', 15000)") in ("t", "true")
        stby.assert_equal("sales_summary", SALES_SQL, "t7-ha-sales")
        stby.assert_equal("cust_tier_cnt", TIER_SQL, "t7-ha-tier")
        st_row = stby.sql(
            "SELECT supervisor_pid, decoder_pid, pool_workers_alive, active_views, error_views, invalid_views "
            "FROM dogpaddle.status()"
        )
        sup, dec, alive, act, err, inv = [int(x) for x in st_row.split("|")]
        assert sup > 0 and dec > 0 and alive == POOL_SIZE and (act, err, inv) == (2, 0, 0), st_row

        test_cleanup_and_fast_stop(stby, sales_id)
    print("  -> PASS (standby stood down in recovery; post-promote slot/resync/DML 0 diffs)")


def test_pause_resume_lifecycle(c: PgCluster) -> None:
    print("[8/11] Pause/resume lifecycle (exclusive warm resume + all-paused pool stop + FIFO overflow)...")
    c.reload_gucs({**BASE_OVERRIDES, "dogpaddle.max_disk_mb": "128"})
    excl_sql = "SELECT k, COUNT(*) AS cnt, SUM(v) AS total FROM public.excl_pause_tbl GROUP BY k"
    c.sql(
        "CREATE TABLE public.excl_pause_tbl (id INT PRIMARY KEY, k TEXT NOT NULL, v INT NOT NULL);"
        "INSERT INTO public.excl_pause_tbl VALUES (1, 'a', 10), (2, 'b', 20);"
    )
    c.sql(f"SELECT dogpaddle.create_streaming_table('st_excl_pause', $q${excl_sql}$q$)")
    c.wait_active("st_excl_pause")
    c.catchup(["sales_summary", "cust_tier_cnt", "st_excl_pause"])
    excl_resync0 = int(c.sql("SELECT resync_count FROM dogpaddle.views WHERE view_name = 'st_excl_pause'"))

    try:
        # 1. Partial pause on an exclusive source table keeps it published and warm-resumes with 0 diffs.
        assert c.sql("SELECT dogpaddle.pause_streaming_table('st_excl_pause')") == "t"
        assert c.sql("SELECT dogpaddle.pause_streaming_table('st_excl_pause')") == "f"
        assert c.sql("SELECT phase FROM dogpaddle.view_status WHERE view_name = 'st_excl_pause'") == "paused"
        assert int(c.sql("SELECT paused_views FROM dogpaddle.status()")) == 1
        assert "paused" in c.sql("SELECT dogpaddle.wait_for_sync('st_excl_pause', 2000)", expect_error=True)
        c.sql(
            "INSERT INTO public.excl_pause_tbl VALUES (3, 'a', 5), (4, 'c', 9);"
            "UPDATE public.excl_pause_tbl SET v = 25 WHERE id = 2;"
            "DELETE FROM public.excl_pause_tbl WHERE id = 1;"
        )
        assert int(c.sql(
            "SELECT count(*) FROM pg_publication_tables "
            "WHERE pubname = 'dogpaddle_pub_shared' AND tablename = 'excl_pause_tbl'"
        )) == 1
        assert int(c.sql("SELECT count(*) FROM public.st_excl_pause WHERE k = 'c'")) == 0
        assert c.sql("SELECT dogpaddle.resume_streaming_table('st_excl_pause')") == "t"
        c.catchup("st_excl_pause")
        c.assert_equal("st_excl_pause", excl_sql, "t8-excl-warm-resume")
        assert int(c.sql("SELECT resync_count FROM dogpaddle.views WHERE view_name = 'st_excl_pause'")) == excl_resync0

        # 2. All views paused stops Pool Workers (frees RAM) while Decoder + shared slot stay alive.
        for vn in ("sales_summary", "cust_tier_cnt", "st_excl_pause"):
            assert c.sql(f"SELECT dogpaddle.pause_streaming_table('{vn}')") == "t"
        c.wait_until(
            lambda: int(c.sql("SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'dogpaddle pool worker'")) == 0,
            timeout=15.0,
            err_msg="pool workers were not stopped when all views paused",
        )
        assert c.slot_count() == 1
        c.sql("INSERT INTO public.customers VALUES (802, 'gap_tier', 'bio2');")
        c.sql("INSERT INTO public.orders VALUES (802, 802, 'paid', 'music', 44.000000, 'p802');")
        c.sql("INSERT INTO public.excl_pause_tbl VALUES (5, 'b', 7);")
        for vn in ("sales_summary", "cust_tier_cnt", "st_excl_pause"):
            assert c.sql(f"SELECT dogpaddle.resume_streaming_table('{vn}')") == "t"
        c.catchup(["sales_summary", "cust_tier_cnt", "st_excl_pause"])
        c.assert_equal("sales_summary", SALES_SQL, "t8-all-resume-sales")
        c.assert_equal("cust_tier_cnt", TIER_SQL, "t8-all-resume-tier")
        c.assert_equal("st_excl_pause", excl_sql, "t8-all-resume-excl")
        assert int(c.sql("SELECT resync_count FROM dogpaddle.views WHERE view_name = 'st_excl_pause'")) == excl_resync0

        # 3. Journal FIFO overflow while paused forces honest trimmed_lsn detection & cold resync.
        # Use batched transactions (< 1 MiB each) so the shared slot keeps up while journal rolls.
        c.reload_gucs({**BASE_OVERRIDES, "dogpaddle.max_disk_mb": "1"})
        assert c.sql("SELECT dogpaddle.pause_streaming_table('st_excl_pause')") == "t"
        c.sql("INSERT INTO public.excl_pause_tbl VALUES (6, 'd', 12);")
        for b in range(14):
            base = 1200 + b * 20
            c.sql(
                "INSERT INTO public.orders "
                f"SELECT {base} + i, 1, 'pending', 'trim', 1.000000, "
                "(SELECT string_agg(md5(g::text || ':' || i::text), '') FROM generate_series(1, 200) g) "
                "FROM generate_series(1, 20) i;"
            )
            c.catchup(["sales_summary", "cust_tier_cnt"])
            c.sql("SELECT pg_log_standby_snapshot();")
        assert c.sql("SELECT dogpaddle.resume_streaming_table('st_excl_pause')") == "t"
        c.wait_until(
            lambda: int(c.sql("SELECT resync_count FROM dogpaddle.views WHERE view_name = 'st_excl_pause'")) > excl_resync0,
            timeout=25.0,
            err_msg="paused view did not auto cold-resync after journal FIFO overflow",
        )
        c.wait_active("st_excl_pause")
        c.catchup("st_excl_pause")
        c.assert_equal("st_excl_pause", excl_sql, "t8-fifo-overflow-excl")
    finally:
        c.reload_gucs({**BASE_OVERRIDES, "dogpaddle.max_disk_mb": "128"})
        c.sql("SELECT dogpaddle.drop_streaming_table('st_excl_pause');")
        c.wait_until(
            lambda: int(c.sql("SELECT count(*) FROM dogpaddle.views WHERE view_name = 'st_excl_pause'")) == 0,
            err_msg="st_excl_pause drop timed out",
        )
        c.sql("DROP TABLE IF EXISTS public.excl_pause_tbl;")
    print("  -> PASS (exclusive warm resume + all-paused pool stop + FIFO overflow cold resync)")


def test_pg_dump_restore_new_oids(c: PgCluster) -> None:
    from harness import DBNAME, PG_BIN, run

    print("[9/9] Real pg_dump / psql restore into fresh cluster with shifted OIDs...")
    bag_sql = "SELECT k, COUNT(*) AS cnt, SUM(v) AS total FROM public.bag_dump GROUP BY k"
    bag_top_sql = "SELECT k, total FROM public.st_bag_dump ORDER BY total DESC, k ASC LIMIT 2"
    bag_top_ref = f"SELECT k, total FROM ({bag_sql}) b ORDER BY total DESC, k ASC LIMIT 2"
    c.sql(
        "CREATE TABLE public.bag_dump (k TEXT, v INT);"
        "ALTER TABLE public.bag_dump REPLICA IDENTITY FULL;"
        "INSERT INTO public.bag_dump VALUES ('x', 10), ('x', 20), ('y', 5);"
    )
    c.sql(f"SELECT dogpaddle.create_streaming_table('st_bag_dump', $q${bag_sql}$q$)")
    c.wait_active("st_bag_dump")
    c.sql(f"SELECT dogpaddle.create_streaming_table('st_bag_top', $q${bag_top_sql}$q$)")
    c.wait_active("st_bag_top")
    assert c.sql("SELECT dogpaddle.wait_for_sync('st_bag_top', 15000)") in ("t", "true")
    c.catchup(["sales_summary", "cust_tier_cnt"])
    assert c.sql("SELECT dogpaddle.pause_streaming_table('cust_tier_cnt')") == "t"

    tbls = ("public.customers", "public.orders", "public.bag_dump")
    src_oids = {t: c.sql(f"SELECT '{t}'::regclass::oid") for t in tbls}
    dump_path = c.tmp / "dogpaddle_dump.sql"
    run([str(PG_BIN / "pg_dump"), "-h", c.sock, "-p", str(c.port), "-d", DBNAME, "-f", str(dump_path)])

    conf = f"dogpaddle.worker_pool_size = {POOL_SIZE}\n"
    try:
        with PgCluster("dogpaddle-restore-", PORT + 20, conf, init_overrides=BASE_OVERRIDES) as dst:
            dst.sql("".join(f"CREATE TABLE public._oid_shift_{i} (id INT);" for i in range(10)))
            run([
                str(PG_BIN / "psql"), "-h", dst.sock, "-p", str(dst.port), "-d", DBNAME,
                "-X", "-v", "ON_ERROR_STOP=1", "--single-transaction", "-f", str(dump_path),
            ])
            for t in tbls:
                dst_oid = dst.sql(f"SELECT '{t}'::regclass::oid")
                assert dst_oid != src_oids[t], f"OID did not shift for {t}: {dst_oid}"
            cols = dst.sql(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'dogpaddle' AND table_name = 'view_sources' ORDER BY column_name"
            ).splitlines()
            assert cols == ["source_schema", "source_table", "view_id"], cols

            dst.wait_until(
                lambda: int(dst.sql(
                    "SELECT count(*) FROM dogpaddle.views "
                    "WHERE view_name IN ('sales_summary', 'st_bag_dump', 'st_bag_top') AND status = 'active'"
                )) == 3,
                timeout=30.0,
                err_msg="restored active views did not auto-resync",
            )
            assert dst.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'cust_tier_cnt'") == "paused"

            dst.sql(
                "INSERT INTO public.customers VALUES (950, 'restored', 'r');"
                "INSERT INTO public.orders VALUES (950, 950, 'paid', 'dump', 55.250000, 'r');"
                "INSERT INTO public.bag_dump VALUES ('z', 7), ('x', 3);"
                "DELETE FROM public.bag_dump WHERE k = 'y' AND v = 5;"
            )
            dst.catchup("sales_summary")
            assert dst.sql("SELECT dogpaddle.wait_for_sync('st_bag_top', 15000)") in ("t", "true")
            dst.assert_equal("sales_summary", SALES_SQL, "t9-restore-sales")
            dst.assert_equal("st_bag_dump", bag_sql, "t9-restore-bag")
            dst.assert_equal("st_bag_top", bag_top_ref, "t9-restore-bag-top")

            assert dst.sql("SELECT dogpaddle.resume_streaming_table('cust_tier_cnt')") == "t"
            dst.wait_active("cust_tier_cnt")
            dst.catchup("cust_tier_cnt")
            dst.assert_equal("cust_tier_cnt", TIER_SQL, "t9-restore-tier")

            dst.sql("ALTER TABLE public.bag_dump ADD COLUMN extra INT;")
            assert dst.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'st_bag_dump'") == "active"
            assert dst.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'st_bag_top'") == "active"
            dst.sql("ALTER TABLE public.bag_dump ALTER COLUMN v TYPE TEXT;")
            assert dst.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'st_bag_dump'") == "invalid"
            assert dst.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'st_bag_top'") == "invalid"
    finally:
        for vn in ("st_bag_top", "st_bag_dump"):
            c.sql(f"SELECT dogpaddle.drop_streaming_table('{vn}');")
            c.wait_until(
                lambda n=vn: int(c.sql(f"SELECT count(*) FROM dogpaddle.views WHERE view_name = '{n}'")) == 0,
                err_msg=f"{vn} drop timed out",
            )
        c.sql("DROP TABLE IF EXISTS public.bag_dump;")
        assert c.sql("SELECT dogpaddle.resume_streaming_table('cust_tier_cnt')") == "t"
        c.wait_active("cust_tier_cnt")
        c.catchup(["sales_summary", "cust_tier_cnt"])
    print("  -> PASS (shifted OIDs, 2-layer DAG auto-resync, paused preserved, bag DML + DDL cascade)")


def test_extension_upgrade_and_plan_version(c: PgCluster) -> None:
    import json
    from pathlib import Path
    from harness import PG_BIN, run

    print("[10/11] Extension upgrade (0.1.1 -> 0.1.5) + legacy NUMERIC recompile + plan_version fail-closed...")
    sharedir = Path(run([str(PG_BIN / "pg_config"), "--sharedir"]).stdout.strip()) / "extension"
    ext_root = c.tmp / "upgrade_ext"
    ext_dir = ext_root / "extension"
    ext_dir.mkdir(parents=True, exist_ok=True)
    for src in sharedir.glob("dogpaddle*"):
        shutil.copy2(src, ext_dir / src.name)
    shutil.copy2(Path(__file__).resolve().parent / "fixtures" / "dogpaddle--0.1.1.sql", ext_dir / "dogpaddle--0.1.1.sql")

    # Hold supervisor stopped while installing 0.1.1 schema and migrating to 0.1.5.
    conf = f"dogpaddle.worker_pool_size = {POOL_SIZE}\ndogpaddle.enabled = off\nextension_control_path = '{ext_root}:$system'\n"
    with PgCluster("dogpaddle-upg-", PORT + 30, conf, init_overrides=BASE_OVERRIDES) as upg:
        upg.sql("DROP EXTENSION IF EXISTS dogpaddle; CREATE EXTENSION dogpaddle VERSION '0.1.1';")
        assert upg.sql("SELECT extversion FROM pg_extension WHERE extname = 'dogpaddle'") == "0.1.1"
        src_sql = "SELECT id, amt + 1.00 AS bumped FROM public.upg_src WHERE amt > 10.50"
        upg.sql(
            "CREATE TABLE public.upg_src (id INT PRIMARY KEY, grp TEXT NOT NULL, amt NUMERIC(10, 2) NOT NULL);"
            "INSERT INTO public.upg_src VALUES (1, 'a', 10.00), (2, 'b', 20.50);"
            "CREATE TABLE public.st_upg (id INT NOT NULL, bumped NUMERIC);"
            "CREATE UNIQUE INDEX ON public.st_upg (id);"
        )
        legacy_plan = {
            "sources": [{"source_id": 0, "relid": 12345, "schema": "public", "table": "upg_src",
                "columns": [{"name": "id", "pg_type": "Int4"}, {"name": "amt", "pg_type": "Numeric"}],
                "pk_col_indices": [0]}],
            "output_columns": [{"name": "id", "pg_type": "Int4"}, {"name": "bumped", "pg_type": "Numeric"}],
            "root": {"Filter": {
                "input": {"Scan": {"source_id": 0}},
                "predicate": {"Binary": {
                    "op": "Gt",
                    "left": {"Column": 1},
                    "right": {"Literal": {"Numeric": {"sign": 1, "msb_exp": 1, "digits": [1, 0, 5]}}},
                }},
            }},
        }
        ins_view = lambda vn, pj, st: upg.sql(
            "INSERT INTO dogpaddle.views (view_name, target_schema, target_table, query_sql, definition_json, status, write_mode) "
            f"VALUES ('{vn}', 'public', '{vn}', $q${src_sql}$q$, '{json.dumps(pj)}'::jsonb, '{st}', 'keyed_upsert');"
        )
        ins_view("st_upg", legacy_plan, "initializing")
        upg.sql("INSERT INTO dogpaddle.view_sources (view_id, source_relid) SELECT view_id, 'public.upg_src'::regclass::oid FROM dogpaddle.views;")
        # Plant an unstamped legacy checkpoint directory, a legacy trimmed_lsn file without
        # journal_manifest, and a pre-existing DEFERRABLE PK-map view to prove upgrade self-heals.
        (upg.db_storage / "view_1").mkdir(parents=True, exist_ok=True)
        upg.journal_dir.mkdir(parents=True, exist_ok=True)
        (upg.journal_dir / "trimmed_lsn").write_bytes((12345).to_bytes(8, "little"))
        upg.sql(
            "CREATE TABLE public.upg_def_src (id INT, v INT NOT NULL, "
            "CONSTRAINT upg_def_src_pkey PRIMARY KEY (id) DEFERRABLE INITIALLY DEFERRED);"
            "CREATE TABLE public.st_upg_def (id INT NOT NULL, v INT NOT NULL);"
        )
        def_plan = {
            "plan_version": 1,
            "sources": [{"source_id": 0, "schema": "public", "table": "upg_def_src",
                "columns": [{"name": "id", "pg_type": "Int4"}, {"name": "v", "pg_type": "Int4"}],
                "pk_col_indices": [0]}],
            "output_columns": [{"name": "id", "pg_type": "Int4"}, {"name": "v", "pg_type": "Int4"}],
            "root": {"Scan": {"source_id": 0}},
        }
        ins_view("st_upg_def", def_plan, "active")
        upg.sql("INSERT INTO dogpaddle.view_sources (view_id, source_relid) SELECT view_id, 'public.upg_def_src'::regclass::oid FROM dogpaddle.views WHERE view_name = 'st_upg_def';")
        upg.sql("ALTER EXTENSION dogpaddle UPDATE TO '0.2.0';")
        assert upg.sql("SELECT extversion FROM pg_extension WHERE extname = 'dogpaddle'") == "0.2.0"
        assert upg.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'st_upg_def'") == "invalid"
        assert "pg_read_all_stats" in upg.sql("SELECT pg_get_viewdef('dogpaddle.view_status'::regclass)")
        assert sorted(upg.sql("SELECT source_schema || '.' || source_table FROM dogpaddle.view_sources ORDER BY 1").splitlines()) == ["public.upg_def_src", "public.upg_src"]
        new_def = upg.sql("SELECT definition_json::text FROM dogpaddle.views WHERE view_name = 'st_upg'")
        assert '"dscale": 2' in new_def or '"dscale":2' in new_def, f"expected recompiled dscale=2: {new_def}"
        upg.sql("ALTER SYSTEM SET dogpaddle.enabled = on;")
        upg.sql("SELECT pg_reload_conf();")
        upg.wait_active("st_upg")
        upg.sql("INSERT INTO public.upg_src VALUES (3, 'a', 15.25), (4, 'a', 10.50);")
        assert upg.sql("SELECT dogpaddle.wait_for_sync('st_upg', 15000)") in ("t", "true")
        upg.assert_equal("st_upg", src_sql, "t10-upg-sync")
        assert upg.sql("SELECT bumped::text FROM public.st_upg WHERE id = 2") == "21.50"
        assert (upg.db_storage / "view_1" / "dogpaddle_cp_format").read_text().strip() == "4"
        assert (upg.journal_dir / "journal_manifest").exists()
        assert not (upg.journal_dir / "trimmed_lsn").exists()
        # Plant a v3 checkpoint format stamp and verify automatic cold-start resync upgrades it to v4.
        (upg.db_storage / "view_1" / "dogpaddle_cp_format").write_text("3")
        upg.sql("SELECT dogpaddle.pause_streaming_table('st_upg')")
        upg.sql("SELECT dogpaddle.resume_streaming_table('st_upg')")
        cp_fmt = upg.db_storage / "view_1" / "dogpaddle_cp_format"
        upg.wait_until(
            lambda: cp_fmt.exists() and cp_fmt.read_text().strip() == "4",
            timeout=20.0,
            err_msg="checkpoint format v3 did not cold-resync to v4",
        )
        upg.catchup("st_upg")
        upg.assert_equal("st_upg", src_sql, "t10-upg-cp-v4")

        ins_view("st_bad_ver", {**legacy_plan, "plan_version": 99}, "initializing")
        upg.sql("UPDATE dogpaddle.views SET status = 'active' WHERE view_name = 'st_bad_ver';")
        upg.wait_until(
            lambda: upg.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'st_bad_ver'") == "error",
            timeout=15.0,
            err_msg="unknown plan_version did not fail closed to error",
        )
        err_txt = upg.sql("SELECT last_error FROM dogpaddle.views WHERE view_name = 'st_bad_ver'")
        assert "plan_version" in err_txt or "99" in err_txt, err_txt
        upg.sql("INSERT INTO public.upg_src VALUES (5, 'c', 22.00);")
        assert upg.sql("SELECT dogpaddle.wait_for_sync('st_upg', 15000)") in ("t", "true")
        upg.assert_equal("st_upg", src_sql, "t10-upg-isolated")
    print("  -> PASS (0.1.1->0.2.0 upgrade, legacy NUMERIC + legacy journal + cp v3->v4 migrated, DEFERRABLE PK-map invalidated, plan_version=99 fail-closed)")


def test_maintenance_mode_drain_and_db_ops() -> None:
    from harness import PG_BIN, psql, run

    print("[11/12] Maintenance mode drain + DB swap + cluster_slots & drop_orphan_slots...")
    m_sql = "SELECT k, COUNT(*) AS cnt, SUM(v) AS total FROM public.m_src GROUP BY k"
    conf = f"dogpaddle.worker_pool_size = {POOL_SIZE}\ndogpaddle.enabled = off\n"
    with PgCluster("dogpaddle-maint-", PORT + 40, conf, init_overrides=BASE_OVERRIDES) as m:
        dbq = lambda db, sql, **kw: psql(m.sock, m.port, sql, dbname=db, **kw)
        db_oid = lambda db: int(dbq(db, "SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database()"))
        reload_sys = lambda **kw: ([m.sql(f"ALTER SYSTEM SET {k} = {v};") for k, v in kw.items()], m.sql("SELECT pg_reload_conf();"))
        m.sql("CREATE DATABASE dp_maint;")
        orig_oid = db_oid("dp_maint")
        dbq("dp_maint", "CREATE EXTENSION dogpaddle;")
        dbq("dp_maint", "CREATE TABLE public.m_src (id INT PRIMARY KEY, k TEXT NOT NULL, v INT NOT NULL); INSERT INTO public.m_src VALUES (1, 'a', 10);")
        dbq("dp_maint", f"SELECT dogpaddle.create_streaming_table('st_m', $q${m_sql}$q$);")

        reload_sys(**{"dogpaddle.database": "'dp_maint'", "dogpaddle.enabled": "on"})
        m.wait_until(lambda: dbq("dp_maint", "SELECT status FROM dogpaddle.views WHERE view_name = 'st_m'") == "active", timeout=25.0)
        assert dbq("dp_maint", "SELECT dogpaddle.wait_for_sync('st_m', 15000)") in ("t", "true")
        assert m.slot_count(f"dogpaddle_slot_{orig_oid}") == 1

        # Dump dp_maint and restore into a brand-new DB while keeping dp_maint + its slot alive.
        dump_file = m.tmp / "dp_maint.sql"
        run([str(PG_BIN / "pg_dump"), "-h", m.sock, "-p", str(m.port), "-d", "dp_maint", "-f", str(dump_file)])
        m.sql("CREATE DATABASE dp_restored;")
        new_oid = db_oid("dp_restored")
        assert new_oid != orig_oid
        run([str(PG_BIN / "psql"), "-h", m.sock, "-p", str(m.port), "-d", "dp_restored", "-v", "ON_ERROR_STOP=1", "-f", str(dump_file)])

        reload_sys(**{"dogpaddle.enabled": "off"})
        m.wait_until(
            lambda: int(m.sql("SELECT count(*) FROM pg_stat_activity WHERE datname = 'dp_maint' AND backend_type LIKE 'dogpaddle%'")) == 0,
            timeout=15.0,
            err_msg="maintenance mode did not drain dogpaddle connections",
        )
        assert dbq("dp_maint", "SELECT supervisor_pid, decoder_pid, pool_workers_alive FROM dogpaddle.status()") == "0|0|0"
        m.sql("CREATE DATABASE dp_maint_clone TEMPLATE dp_maint;")
        m.sql("ALTER DATABASE dp_maint RENAME TO dp_maint_bak;")
        m.sql("ALTER DATABASE dp_restored RENAME TO dp_maint;")
        m.sql("DROP DATABASE dp_maint_clone;")

        # Re-enable on swapped-in dp_maint: must create dogpaddle_slot_<new_oid> without colliding with dp_maint_bak's slot.
        reload_sys(**{"dogpaddle.database": "'dp_maint'", "dogpaddle.enabled": "on"})
        m.wait_until(lambda: dbq("dp_maint", "SELECT status FROM dogpaddle.views WHERE view_name = 'st_m'") == "active", timeout=25.0)
        assert m.slot_count(f"dogpaddle_slot_{orig_oid}") == 1
        assert m.slot_count(f"dogpaddle_slot_{new_oid}") == 1

        # Verify strict cluster_slots ownership, managed-DB check, privilege denial, and drop_orphan_slots safety.
        dbq("dp_maint_bak", "SELECT pg_create_logical_replication_slot('dogpaddle_slot_custom_app', 'pgoutput');")
        dbq("dp_maint_bak", "SELECT pg_create_logical_replication_slot('dogpaddle_slot_99999', 'test_decoding');")
        dbq("dp_maint", "SELECT pg_create_logical_replication_slot('dogpaddle_snap_v42', 'pgoutput');")
        slots_out = dbq(
            "dp_maint",
            "SELECT slot_name, database, is_current_database, active, is_orphan, lifecycle_state "
            "FROM dogpaddle.cluster_slots ORDER BY slot_name",
        )
        assert f"dogpaddle_slot_{orig_oid}|dp_maint_bak|f|f|t|orphan:unmanaged_database" in slots_out, slots_out
        assert f"dogpaddle_slot_{new_oid}|dp_maint|t|t|f|active" in slots_out, slots_out
        assert "dogpaddle_snap_v42|dp_maint|t|f|t|orphan:abandoned_snapshot" in slots_out, slots_out
        assert "dogpaddle_slot_custom_app" not in slots_out and "dogpaddle_slot_99999" not in slots_out, slots_out

        wrong_db_err = dbq("dp_maint_bak", "SELECT * FROM dogpaddle.drop_orphan_slots();", expect_error=True)
        assert "configured dogpaddle.database" in wrong_db_err, wrong_db_err

        dbq("dp_maint", "CREATE ROLE dp_no_priv NOSUPERUSER LOGIN;")
        err_cs = dbq("dp_maint", "SELECT * FROM dogpaddle.cluster_slots;", user="dp_no_priv", expect_error=True)
        err_do = dbq("dp_maint", "SELECT * FROM dogpaddle.drop_orphan_slots();", user="dp_no_priv", expect_error=True)
        assert "permission denied" in err_cs and "permission denied" in err_do, (err_cs, err_do)
        dbq("dp_maint", "DROP ROLE dp_no_priv;")
        dropped = sorted(dbq("dp_maint", "SELECT * FROM dogpaddle.drop_orphan_slots();").splitlines())
        assert dropped == sorted([f"dogpaddle_slot_{orig_oid}", "dogpaddle_snap_v42"]), f"unexpected dropped slots: {dropped}"
        assert m.slot_count(f"dogpaddle_slot_{orig_oid}") == 0
        assert m.slot_count("dogpaddle_snap_v42") == 0
        assert m.slot_count(f"dogpaddle_slot_{new_oid}") == 1
        assert m.slot_count("dogpaddle_slot_custom_app") == 1
        assert m.slot_count("dogpaddle_slot_99999") == 1
        dbq("dp_maint_bak", "SELECT pg_drop_replication_slot('dogpaddle_slot_custom_app'), pg_drop_replication_slot('dogpaddle_slot_99999');")

        dbq("dp_maint", "INSERT INTO public.m_src VALUES (2, 'b', 5);")
        assert dbq("dp_maint", "SELECT dogpaddle.wait_for_sync('st_m', 15000)") in ("t", "true")
        assert int(dbq("dp_maint", "SELECT total FROM public.st_m WHERE k = 'b'")) == 5

        assert dbq("dp_maint", "SELECT dogpaddle.drop_streaming_table('st_m');") == "t"
        m.wait_until(lambda: m.slot_count(f"dogpaddle_slot_{new_oid}") == 0, timeout=15.0)
        reload_sys(**{"dogpaddle.enabled": "off"})
        m.wait_until(
            lambda: int(m.sql("SELECT count(*) FROM pg_stat_activity WHERE datname IN ('dp_maint', 'dp_maint_bak') AND backend_type LIKE 'dogpaddle%'")) == 0,
            timeout=15.0,
        )
        m.sql("DROP DATABASE dp_maint;")
        m.sql("DROP DATABASE dp_maint_bak;")
    print("  -> PASS (enabled=off drained, DB swap isolation, strict cluster_slots/drop_orphan_slots ownership + RBAC)")


def _wait_new_decoder(c: PgCluster, old_pid: int, tag: str) -> None:
    c.wait_until(
        lambda: int(c.sql("SELECT COALESCE((SELECT pid FROM pg_stat_activity WHERE backend_type = 'dogpaddle decoder'), 0)")) not in (0, old_pid),
        timeout=15.0,
        err_msg=f"decoder did not respawn after {tag}",
    )


def test_acked_journal_corruption_and_pub_fence(c: PgCluster) -> None:
    import os
    import signal
    import time

    print("[12/12] ACKed journal CRC/manifest fences + Publication op/filter/column-list fence & auto-heal...")
    c.sql("CREATE TABLE public.crc_src (id INT PRIMARY KEY, k TEXT NOT NULL, v INT NOT NULL);")
    c.sql("INSERT INTO public.crc_src VALUES (1, 'a', 10), (2, 'b', 20);")
    q_lag = "SELECT k, SUM(v) AS total FROM public.crc_src GROUP BY k"
    q_hot = "SELECT COUNT(*) AS cnt, COALESCE(SUM(v), 0) AS total FROM public.crc_src"
    c.sql(f"SELECT dogpaddle.create_streaming_table('st_crc_lag', $q${q_lag}$q$);")
    c.sql(f"SELECT dogpaddle.create_streaming_table('st_crc_hot', $q${q_hot}$q$);")
    c.wait_active("st_crc_lag")
    c.wait_active("st_crc_hot")
    c.catchup(["st_crc_lag", "st_crc_hot"])

    def verify_fault_triggers_cold_resync(row_before: str, tamper_fn, row_after: str, tag: str) -> None:
        prev_resync = int(c.sql("SELECT resync_count FROM dogpaddle.views WHERE view_name = 'st_crc_lag'"))
        assert c.sql("SELECT dogpaddle.pause_streaming_table('st_crc_lag')") == "t"
        c.sql(f"INSERT INTO public.crc_src VALUES {row_before};")
        c.catchup("st_crc_hot")
        old_pid = c.backend_pid("dogpaddle decoder")
        tamper_fn()
        os.kill(old_pid, signal.SIGKILL)
        c.wait_ready()
        _wait_new_decoder(c, old_pid, tag)
        assert c.sql("SELECT dogpaddle.resume_streaming_table('st_crc_lag')") == "t"
        c.wait_active("st_crc_lag")
        c.sql(f"INSERT INTO public.crc_src VALUES {row_after};")
        c.catchup(["st_crc_lag", "st_crc_hot"])
        c.assert_equal("st_crc_lag", q_lag, f"t12-{tag}-lag")
        c.assert_equal("st_crc_hot", q_hot, f"t12-{tag}-hot")
        assert int(c.sql("SELECT resync_count FROM dogpaddle.views WHERE view_name = 'st_crc_lag'")) > prev_resync

    def corrupt_tail_frame() -> None:
        segs = sorted(c.journal_dir.glob("*.dpj"))
        assert segs, "expected journal segments before corruption"
        raw = bytearray(segs[-1].read_bytes())
        raw[-3] ^= 0xFF
        segs[-1].write_bytes(bytes(raw))

    # 1. Corrupt an ACKed .dpj frame while st_crc_lag is paused -> forces cold resync.
    verify_fault_triggers_cold_resync("(3, 'a', 30), (4, 'c', 40)", corrupt_tail_frame, "(5, 'b', 50)", "crc")
    # 2. Delete journal_manifest completely while st_crc_lag is paused -> must force cold resync!
    verify_fault_triggers_cold_resync("(7, 'd', 70)", lambda: (c.journal_dir / "journal_manifest").unlink(), "(8, 'a', 80)", "manifest-missing")

    # 3. Publication fence: tamper with operation flags, row filter, and column list on an ALREADY-published table
    #    while blocking ALTER PUBLICATION; verify new view refuses to bootstrap until healed!
    c.sql(
        """
        CREATE TABLE public.pub_fence_src (id INT PRIMARY KEY, v INT NOT NULL);
        INSERT INTO public.pub_fence_src VALUES (1, 100);
        ALTER PUBLICATION dogpaddle_pub_shared SET TABLE public.crc_src (id, k) WHERE (id > 100);
        ALTER PUBLICATION dogpaddle_pub_shared SET (publish = 'insert');
        CREATE OR REPLACE FUNCTION public._test_block_pub() RETURNS event_trigger LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION 'simulated publication DDL lock/error';
        END;
        $$;
        CREATE EVENT TRIGGER test_block_pub_trig ON ddl_command_start
            WHEN TAG IN ('ALTER PUBLICATION', 'CREATE PUBLICATION')
            EXECUTE FUNCTION public._test_block_pub();
        """
    )
    q_pub = "SELECT id, v FROM public.pub_fence_src"
    q_rf = "SELECT id, k, v FROM public.crc_src"
    c.sql(f"SELECT dogpaddle.create_streaming_table('st_pub_fenced', $q${q_pub}$q$);")
    c.sql(f"SELECT dogpaddle.create_streaming_table('st_pub_rf', $q${q_rf}$q$);")
    time.sleep(2.5)
    assert c.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'st_pub_fenced'") == "initializing"
    assert c.sql("SELECT status FROM dogpaddle.views WHERE view_name = 'st_pub_rf'") == "initializing"

    c.sql("DROP EVENT TRIGGER test_block_pub_trig; DROP FUNCTION public._test_block_pub();")
    c.wait_active("st_pub_fenced")
    c.wait_active("st_pub_rf")
    assert c.sql(
        "SELECT (p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate AND pr.prqual IS NULL AND pr.prattrs IS NULL)::text "
        "FROM pg_publication p JOIN pg_publication_rel pr ON pr.prpubid = p.oid "
        "WHERE p.pubname = 'dogpaddle_pub_shared' AND pr.prrelid = 'public.crc_src'::regclass"
    ) == "true"
    c.sql("INSERT INTO public.pub_fence_src VALUES (2, 200); UPDATE public.crc_src SET v = 99 WHERE id = 1; DELETE FROM public.crc_src WHERE id = 2;")
    c.catchup(["st_crc_lag", "st_crc_hot", "st_pub_fenced", "st_pub_rf"])
    c.assert_equal("st_pub_fenced", q_pub, "t12-pub-unblocked")
    c.assert_equal("st_pub_rf", q_rf, "t12-pub-healed-rf")
    c.assert_equal("st_crc_lag", q_lag, "t12-pub-healed-lag")

    for vn in ("st_crc_lag", "st_crc_hot", "st_pub_fenced", "st_pub_rf"):
        assert c.sql(f"SELECT dogpaddle.drop_streaming_table('{vn}')") == "t"
    c.wait_until(lambda: c.sql("SELECT count(*) FROM dogpaddle.views WHERE view_name LIKE 'st_crc_%' OR view_name LIKE 'st_pub_%'") == "0", timeout=15.0)
    c.sql("DROP TABLE public.crc_src, public.pub_fence_src;")
    print("  -> PASS (ACKed CRC + missing manifest forced resync; Publication op/row-filter/col-list fence held & auto-healed)")


def main() -> None:
    conf = f"dogpaddle.worker_pool_size = {POOL_SIZE}\n"
    with PgCluster("dogpaddle-resilience-", PORT, conf, init_overrides=BASE_OVERRIDES) as c:
        sales_id, tier_id = test_spill_and_initial_checkpoint(c)
        test_checkpoint_rotation_and_sigterm_warm_resume(c, sales_id % POOL_SIZE)
        test_hard_sigkill_crash_recovery(c)
        test_missing_checkpoint_dir_self_heal(c, sales_id)
        test_rolling_journal_trim_and_shard_resync(c, tier_id % POOL_SIZE)
        test_wal_slot_lag_circuit_breaker(c)
        test_pause_resume_lifecycle(c)
        test_pg_dump_restore_new_oids(c)
        test_acked_journal_corruption_and_pub_fence(c)
        test_extension_upgrade_and_plan_version(c)
        test_maintenance_mode_drain_and_db_ops()
        test_primary_standby_ha_failover(c, sales_id)
    print("\nALL E2E RESILIENCE TESTS PASSED!")


if __name__ == "__main__":
    main()
