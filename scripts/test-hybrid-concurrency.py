#!/usr/bin/env python3
"""Verify concurrent hybrid ingestion, flushing, compaction, REPEATABLE READ isolation, and pg_dump/pg_restore."""
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile
import threading

spec = importlib.util.spec_from_file_location(
    "persistent", Path(__file__).with_name("persistent-compare.py")
)
persistent = importlib.util.module_from_spec(spec)
spec.loader.exec_module(persistent)

bench_spec = importlib.util.spec_from_file_location(
    "benchmark", Path(__file__).with_name("benchmark.py")
)
benchmark = importlib.util.module_from_spec(bench_spec)
bench_spec.loader.exec_module(benchmark)


def run_psql(sql, database="pg_lamina_test"):
    return subprocess.run(
        [
            str(benchmark.PG_BIN / "psql"),
            "-XAtq",
            "-v",
            "ON_ERROR_STOP=1",
            "-d",
            database,
            "-c",
            sql,
        ],
        env=benchmark.ENV,
        text=True,
        capture_output=True,
    )


def test_concurrent_inserts_flush_compact_and_readers(admin):
    admin.query(
        "CREATE TABLE hyb_conc_src AS SELECT i::bigint AS id, (i % 17)::bigint AS k, (i * 3)::bigint AS val FROM generate_series(1, 200) i"
    )
    admin.query(
        "SELECT lamina.convert_table_sorted('hyb_conc_src', 'hyb_conc_tbl', ARRAY['k', 'id'])"
    )

    writers = 4
    rows_per_tx = 50
    txs_per_writer = 12
    errors = []
    stop_readers = threading.Event()
    barrier = threading.Barrier(writers + 2)

    writer_clients = [persistent.Postgres("pg_lamina_test") for _ in range(writers)]
    flusher = persistent.Postgres("pg_lamina_test")
    reader = persistent.Postgres("pg_lamina_test")

    def writer_fn(idx):
        try:
            writer_clients[idx].query("SET statement_timeout = '30s'")
            writer_clients[idx].query("SET lamina.ingest_batch_rows = 150")
            barrier.wait(timeout=30)
            for step in range(txs_per_writer):
                base = 10_000 + idx * 10_000 + step * rows_per_tx
                writer_clients[idx].query(
                    f"INSERT INTO hyb_conc_src SELECT j::bigint, (j % 17)::bigint, (j * 3)::bigint FROM generate_series({base + 1}, {base + rows_per_tx}) j"
                )
        except Exception as exc:
            errors.append(("writer", idx, exc))

    def flusher_fn():
        try:
            flusher.query("SET statement_timeout = '30s'")
            barrier.wait(timeout=30)
            for i in range(6):
                flusher.query("SELECT lamina.flush_table('hyb_conc_tbl')")
                if i % 2 == 1:
                    flusher.query("SELECT lamina.compact_table('hyb_conc_tbl')")
        except Exception as exc:
            errors.append(("flusher", exc))

    def reader_fn():
        try:
            reader.query("SET statement_timeout = '30s'")
            barrier.wait(timeout=30)
            prev_n = 0
            while not stop_readers.is_set():
                res = json.loads(
                    reader.query(
                        "SELECT lamina.query('SELECT count(*) AS n, sum(val) AS s FROM hyb_conc_tbl')"
                    )
                )
                assert res["n"] >= prev_n, f"non-monotonic count {res['n']} < {prev_n}"
                assert res["s"] >= res["n"] * 3, f"corrupt sum {res}"
                prev_n = res["n"]
        except Exception as exc:
            errors.append(("reader", exc))

    threads = [threading.Thread(target=writer_fn, args=(i,)) for i in range(writers)]
    threads.append(threading.Thread(target=flusher_fn))
    r_thread = threading.Thread(target=reader_fn)
    try:
        for t in threads:
            t.start()
        r_thread.start()
        for t in threads:
            t.join(timeout=60)
        stop_readers.set()
        r_thread.join(timeout=60)
        assert not errors, f"concurrent hybrid ingestion errors: {errors}"

        heap_agg = json.loads(
            admin.query("SELECT json_build_object('n', count(*), 's', sum(val)) FROM hyb_conc_src")
        )
        # Check exactness before final flush (hybrid union), after flush, and after compact.
        pre_flush = json.loads(
            admin.query(
                "SELECT lamina.query('SELECT count(*) AS n, sum(val) AS s FROM hyb_conc_tbl')"
            )
        )
        assert pre_flush == heap_agg, f"hybrid mismatch: {pre_flush} != {heap_agg}"

        admin.query("SELECT lamina.flush_table('hyb_conc_tbl')")
        post_flush = json.loads(
            admin.query(
                "SELECT lamina.query('SELECT count(*) AS n, sum(val) AS s FROM hyb_conc_tbl')"
            )
        )
        assert post_flush == heap_agg, f"post-flush mismatch: {post_flush} != {heap_agg}"

        compacted = int(admin.query("SELECT lamina.compact_table('hyb_conc_tbl')"))
        assert compacted == heap_agg["n"], f"compacted count {compacted} != {heap_agg['n']}"
        post_compact = json.loads(
            admin.query(
                "SELECT lamina.query('SELECT count(*) AS n, sum(val) AS s FROM hyb_conc_tbl')"
            )
        )
        assert post_compact == heap_agg, f"post-compact mismatch: {post_compact} != {heap_agg}"
    finally:
        stop_readers.set()
        for c in writer_clients:
            c.close()
        flusher.close()
        reader.close()


def test_repeatable_read_and_lock_serialization(admin):
    admin.query(
        "CREATE TABLE hyb_rr_src AS SELECT i::bigint AS id, (i * 10)::bigint AS v FROM generate_series(1, 20) i"
    )
    admin.query("SELECT lamina.convert_table('hyb_rr_src', 'hyb_rr_tbl')")

    reader = persistent.Postgres("pg_lamina_test")
    writer = persistent.Postgres("pg_lamina_test")
    try:
        reader.query("BEGIN ISOLATION LEVEL REPEATABLE READ")
        p1 = json.loads(
            reader.query("SELECT lamina.profile_query('SELECT count(*) AS n, sum(v) AS s FROM hyb_rr_tbl')")
        )
        assert p1["rows"] == [{"n": 20, "s": 2100}]
        assert p1["plan_cache_hit"] is False

        p2 = json.loads(
            reader.query("SELECT lamina.profile_query('SELECT count(*) AS n, sum(v) AS s FROM hyb_rr_tbl')")
        )
        assert p2["rows"] == [{"n": 20, "s": 2100}]
        assert p2["plan_cache_hit"] is True

        # Writer buffers 5 uncommitted/committed rows, then flushes.
        writer.query("SET lamina.ingest_batch_rows = -1")
        writer.query(
            "INSERT INTO hyb_rr_src SELECT i::bigint, (i * 10)::bigint FROM generate_series(21, 25) i"
        )
        # REPEATABLE READ reader still sees 20 rows and warm plan cache hit.
        p3 = json.loads(
            reader.query("SELECT lamina.profile_query('SELECT count(*) AS n, sum(v) AS s FROM hyb_rr_tbl')")
        )
        assert p3["rows"] == [{"n": 20, "s": 2100}]
        assert p3["plan_cache_hit"] is True

        writer.query("BEGIN")
        assert writer.query("SELECT lamina.flush_table('hyb_rr_tbl')") == "5"
        res_lock = run_psql("SET lock_timeout = '150ms'; SELECT lamina.flush_table('hyb_rr_tbl');")
        assert res_lock.returncode != 0, "expected lock_timeout on concurrent flush_table"
        writer.query("COMMIT")

        # REPEATABLE READ reader STILL sees 20 rows until COMMIT!
        p4 = json.loads(
            reader.query("SELECT lamina.profile_query('SELECT count(*) AS n, sum(v) AS s FROM hyb_rr_tbl')")
        )
        assert p4["rows"] == [{"n": 20, "s": 2100}]
        assert p4["plan_cache_hit"] is True
        reader.query("COMMIT")

        # After COMMIT, reader sees all 25 rows with SegmentIdentity invalidating cache.
        p5 = json.loads(
            reader.query("SELECT lamina.profile_query('SELECT count(*) AS n, sum(v) AS s FROM hyb_rr_tbl')")
        )
        assert p5["rows"] == [{"n": 25, "s": 3250}]
        assert p5["plan_cache_hit"] is False
    finally:
        try:
            reader.query("ROLLBACK")
        except Exception:
            pass
        try:
            writer.query("ROLLBACK")
        except Exception:
            pass
        reader.close()
        writer.close()


def test_pg_dump_restore_preserves_deltas_and_triggers():
    src_db = "pg_lamina_m4_dump_src"
    dst_db = "pg_lamina_m4_dump_dst"
    with tempfile.TemporaryDirectory(prefix="pg_lamina_m4_dump_") as tmpdir:
        dump_path = Path(tmpdir) / "lamina_m4.dump"
        try:
            for db in (src_db, dst_db):
                subprocess.run([str(benchmark.PG_BIN / "dropdb"), "--if-exists", db], env=benchmark.ENV, check=True)
            subprocess.run([str(benchmark.PG_BIN / "createdb"), src_db], env=benchmark.ENV, check=True)
            subprocess.run([str(benchmark.PG_BIN / "createdb"), dst_db], env=benchmark.ENV, check=True)

            src = persistent.Postgres(src_db)
            try:
                src.query("CREATE EXTENSION pg_lamina")
                # Shift OIDs by creating a few dummy tables before dump_src so OIDs differ on restore.
                src.query("CREATE TABLE oid_pad_1(x int); CREATE TABLE oid_pad_2(x int); DROP TABLE oid_pad_1, oid_pad_2;")
                src.query("CREATE TABLE dump_src (id bigint, label text); INSERT INTO dump_src SELECT i, 'pre-' || i FROM generate_series(1, 5) i;")
                src.query("SELECT lamina.convert_table_sorted('dump_src', 'dump_tbl', ARRAY['id'])")
                src.query("SET lamina.ingest_batch_rows = -1; INSERT INTO dump_src SELECT i, 'delta-' || i FROM generate_series(6, 8) i;")
                assert json.loads(src.query("SELECT lamina.query('SELECT count(*) AS n FROM dump_tbl')"))["n"] == 8
            finally:
                src.close()

            subprocess.run(
                [str(benchmark.PG_BIN / "pg_dump"), "-Fc", "-f", str(dump_path), src_db],
                env=benchmark.ENV,
                check=True,
            )
            subprocess.run(
                [str(benchmark.PG_BIN / "pg_restore"), "--exit-on-error", "-d", dst_db, str(dump_path)],
                env=benchmark.ENV,
                check=True,
            )

            dst = persistent.Postgres(dst_db)
            try:
                # Buffered delta rows survived pg_dump/pg_restore!
                assert json.loads(dst.query("SELECT lamina.query('SELECT count(*) AS n, sum(id) AS s FROM dump_tbl')")) == {"n": 8, "s": 36}
                # Post-restore INSERT triggers ingestion even if OIDs shifted.
                dst.query("SET lamina.ingest_batch_rows = -1; INSERT INTO dump_src VALUES (9, 'post-9'), (10, 'post-10');")
                assert json.loads(dst.query("SELECT lamina.query('SELECT count(*) AS n, sum(id) AS s FROM dump_tbl')")) == {"n": 10, "s": 55}
                assert dst.query("SELECT lamina.flush_table('dump_tbl')") == "5"
                dst.query("SELECT lamina.detach_staging_table('dump_src', 'dump_tbl')")
                dst.query("INSERT INTO dump_src VALUES (11, 'detached-11')")
                assert json.loads(dst.query("SELECT lamina.query('SELECT count(*) AS n FROM dump_tbl')"))["n"] == 10
                dst.query("SELECT lamina.attach_staging_table('dump_src', 'dump_tbl')")
                dst.query("INSERT INTO dump_src VALUES (12, 'reattached-12')")
                assert dst.query("SELECT lamina.compact_table('dump_tbl')") == "11"
                assert json.loads(dst.query("SELECT lamina.query('SELECT count(*) AS n, sum(id) AS s FROM dump_tbl')")) == {"n": 11, "s": 67}
            finally:
                dst.close()
        finally:
            for db in (src_db, dst_db):
                subprocess.run([str(benchmark.PG_BIN / "dropdb"), "--if-exists", db], env=benchmark.ENV, check=False)


def test_cross_backend_cache_invalidation(admin):
    admin.query(
        "CREATE TABLE hyb_cache_src AS SELECT i::bigint AS id, (i % 5)::integer AS grp, (i * 10)::bigint AS val FROM generate_series(1, 100) i"
    )
    admin.query("SELECT lamina.convert_table_sorted('hyb_cache_src', 'hyb_cache_tbl', ARRAY['id'])")

    session_a = persistent.Postgres("pg_lamina_test")
    session_b = persistent.Postgres("pg_lamina_test")
    try:
        for guc in (
            "lamina.metadata_cache",
            "lamina.plan_cache",
            "lamina.physical_plan_cache",
            "lamina.condition_cache",
            "lamina.row_selection_cache",
        ):
            session_a.query(f"SET {guc} = on")

        q_full = "SELECT count(*) AS n, sum(val) AS s FROM hyb_cache_tbl"
        q_filtered = "SELECT count(*) AS n, sum(val) AS s FROM hyb_cache_tbl WHERE grp = 2 AND id > 50"
        q_gt_1000 = "SELECT count(*) AS n FROM hyb_cache_tbl WHERE id > 1000"
        q_gt_2000 = "SELECT count(*) AS n FROM hyb_cache_tbl WHERE id > 2000"
        q_gt_5000 = "SELECT count(*) AS n FROM hyb_cache_tbl WHERE id > 5000"

        def warm_profile(sql, expected_rows, check_warm=True):
            p1 = json.loads(session_a.query(f"SELECT lamina.profile_query($sql${sql}$sql$)"))
            assert p1["rows"] == expected_rows, f"first run mismatch for {sql}: {p1['rows']} != {expected_rows}"
            p2 = json.loads(session_a.query(f"SELECT lamina.profile_query($sql${sql}$sql$)"))
            assert p2["rows"] == expected_rows, f"warm run mismatch for {sql}: {p2['rows']} != {expected_rows}"
            if check_warm:
                assert p2["plan_cache_hit"] is True, f"expected plan_cache_hit on warm run: {p2}"
                assert p2["physical_plan_cache"]["hit"] is True, f"expected physical_plan_cache hit: {p2}"
            return p1, p2

        # Warm all caches on Session A in steady state (delta = 0).
        warm_profile(q_full, [{"n": 100, "s": 50500}])
        warm_profile(q_filtered, [{"n": 10, "s": 7450}])
        warm_profile(q_gt_1000, [{"n": 0}])
        warm_profile(q_gt_2000, [{"n": 0}])

        # 1. Session B inserts into attached heap table (buffered in delta).
        session_b.query("SET lamina.ingest_batch_rows = -1")
        session_b.query(
            "INSERT INTO hyb_cache_src VALUES (101, 1, 1010), (1002, 2, 10020)"
        )
        p_delta = json.loads(session_a.query(f"SELECT lamina.profile_query($sql${q_full}$sql$)"))
        assert p_delta["rows"] == [{"n": 102, "s": 61530}], p_delta
        assert p_delta["plan_cache_hit"] is False, p_delta
        assert json.loads(session_a.query(f"SELECT lamina.query($sql${q_filtered}$sql$)")) == {"n": 11, "s": 17470}
        assert json.loads(session_a.query(f"SELECT lamina.query($sql${q_gt_1000}$sql$)")) == {"n": 1}

        # 2. Session B flushes delta -> new segment; Session A immediately observes and re-warms.
        assert session_b.query("SELECT lamina.flush_table('hyb_cache_tbl')") == "2"
        p_flush1, _ = warm_profile(q_full, [{"n": 102, "s": 61530}])
        assert p_flush1["plan_cache_hit"] is False, p_flush1
        warm_profile(q_filtered, [{"n": 11, "s": 17470}])
        warm_profile(q_gt_1000, [{"n": 1}])
        warm_profile(q_gt_2000, [{"n": 0}])

        # 3. Session B runs append_table; Session A immediately invalidates caches and re-warms.
        session_b.query("CREATE TABLE hyb_cache_stg (id bigint, grp integer, val bigint)")
        session_b.query("INSERT INTO hyb_cache_stg VALUES (103, 2, 1030), (2005, 0, 20050)")
        assert session_b.query("SELECT lamina.append_table('hyb_cache_stg', 'hyb_cache_tbl')") == "2"
        p_app1, _ = warm_profile(q_full, [{"n": 104, "s": 82610}])
        assert p_app1["plan_cache_hit"] is False, p_app1
        warm_profile(q_filtered, [{"n": 12, "s": 18500}])
        warm_profile(q_gt_1000, [{"n": 2}])
        warm_profile(q_gt_2000, [{"n": 1}])

        # 4. Session B runs compact_table; Session A immediately invalidates caches and re-warms.
        assert session_b.query("SELECT lamina.compact_table('hyb_cache_tbl')") == "104"
        p_cmp1, _ = warm_profile(q_full, [{"n": 104, "s": 82610}])
        assert p_cmp1["plan_cache_hit"] is False, p_cmp1
        warm_profile(q_filtered, [{"n": 12, "s": 18500}])
        warm_profile(q_gt_1000, [{"n": 2}])
        warm_profile(q_gt_2000, [{"n": 1}])
        warm_profile(q_gt_5000, [{"n": 0}])

        # 5. Session B performs immediate-flush attached INSERT (ingest_batch_rows = 0).
        session_b.query("SET lamina.ingest_batch_rows = 0")
        session_b.query("INSERT INTO hyb_cache_src VALUES (5001, 2, 50010)")
        p_imm1, _ = warm_profile(q_full, [{"n": 105, "s": 132620}])
        assert p_imm1["plan_cache_hit"] is False, p_imm1
        warm_profile(q_filtered, [{"n": 13, "s": 68510}])
        warm_profile(q_gt_5000, [{"n": 1}])
    finally:
        session_a.close()
        session_b.close()


def test_insert_and_detach_no_deadlock_with_immediate_flush(admin):
    admin.query(
        "CREATE TABLE hyb_dl_src (id bigint, v bigint)"
    )
    admin.query("SELECT lamina.convert_table('hyb_dl_src', 'hyb_dl_tbl')")

    # 1. Deterministic interleaving: Session A inserts with immediate flush (ingest_batch_rows = 0)
    #    inside an open transaction (holding heap ROW EXCLUSIVE then lamina.tables FOR UPDATE),
    #    while Session B calls detach_staging_table (which locks heap ACCESS EXCLUSIVE first, then
    #    lamina.tables FOR UPDATE) so Session B waits cleanly and never deadlocks with Session A.
    sess_a = persistent.Postgres("pg_lamina_test")
    sess_b = persistent.Postgres("pg_lamina_test")
    try:
        sess_a.query("SET lamina.ingest_batch_rows = 0")
        sess_a.query("BEGIN")
        sess_a.query("INSERT INTO hyb_dl_src VALUES (1, 10), (2, 20)")

        b_err = []

        def run_detach():
            try:
                sess_b.query("SELECT lamina.detach_staging_table('hyb_dl_src', 'hyb_dl_tbl')")
            except Exception as exc:
                b_err.append(exc)

        t = threading.Thread(target=run_detach)
        t.start()
        threading.Event().wait(0.25)
        # Session A does a second immediate-flush INSERT while Session B is waiting on heap lock;
        # previously (lamina.tables -> heap vs heap -> lamina.tables) this deadlocked.
        sess_a.query("INSERT INTO hyb_dl_src VALUES (3, 30)")
        sess_a.query("COMMIT")
        t.join(timeout=30)
        assert not b_err, f"detach_staging_table failed/deadlocked: {b_err}"

        # 2. Concurrent stress loop: immediate-flush inserts vs repeated detach/re-attach.
        sess_a.query("SELECT lamina.attach_staging_table('hyb_dl_src', 'hyb_dl_tbl')")
        stress_errors = []
        stop = threading.Event()
        expected_ids = [1, 2, 3]
        insert_done = []

        def writer_loop():
            try:
                for idx in range(10, 40):
                    sess_a.query(f"INSERT INTO hyb_dl_src VALUES ({idx}, {idx * 10})")
                    insert_done.append(idx)
            except Exception as exc:
                stress_errors.append(("writer", exc))
            finally:
                stop.set()

        def detach_attach_loop():
            try:
                while not stop.is_set():
                    try:
                        sess_b.query(
                            "SELECT lamina.detach_staging_table('hyb_dl_src', 'hyb_dl_tbl')"
                        )
                    except Exception as exc:
                        if "deadlock" in str(exc).lower():
                            stress_errors.append(("detach-deadlock", exc))
                            return
                    try:
                        sess_b.query(
                            "SELECT lamina.attach_staging_table('hyb_dl_src', 'hyb_dl_tbl')"
                        )
                    except Exception as exc:
                        if "deadlock" in str(exc).lower():
                            stress_errors.append(("attach-deadlock", exc))
                            return
            except Exception as exc:
                stress_errors.append(("detach-attach", exc))

        t1 = threading.Thread(target=writer_loop)
        t2 = threading.Thread(target=detach_attach_loop)
        t1.start()
        t2.start()
        t1.join(timeout=60)
        stop.set()
        t2.join(timeout=30)
        assert not stress_errors, f"concurrent insert/detach stress errors: {stress_errors}"

        # Re-attach cleanly, verify no deadlocks occurred and flushed rows match.
        sess_a.query("SELECT lamina.attach_staging_table('hyb_dl_src', 'hyb_dl_tbl')")
        assert len(insert_done) == 30, f"expected 30 inserts, got {len(insert_done)}"
        # Heap rows inserted while detached won't trigger ingest; rows inserted while attached did.
        # Ensure at least the initial deterministic 3 rows are present and heap has all 33.
        heap_n = int(admin.query("SELECT count(*) FROM hyb_dl_src"))
        assert heap_n == len(expected_ids) + len(insert_done), f"unexpected heap count: {heap_n}"
        lamina_n = json.loads(
            admin.query("SELECT lamina.query('SELECT count(*) AS n FROM hyb_dl_tbl')")
        )["n"]
        assert 3 <= lamina_n <= heap_n, f"unexpected lamina count: {lamina_n}"
    finally:
        try:
            sess_a.query("ROLLBACK")
        except Exception:
            pass
        sess_a.close()
        sess_b.close()


def main():
    admin = persistent.Postgres("pg_lamina_test")
    try:
        admin.query(
            "DELETE FROM lamina.tables WHERE name IN ('hyb_conc_tbl', 'hyb_rr_tbl', 'hyb_cache_tbl', 'hyb_dl_tbl')"
        )
        admin.query(
            "DROP TABLE IF EXISTS hyb_conc_src, hyb_rr_src, hyb_cache_src, hyb_cache_stg, hyb_dl_src"
        )

        test_concurrent_inserts_flush_compact_and_readers(admin)
        test_repeatable_read_and_lock_serialization(admin)
        test_pg_dump_restore_preserves_deltas_and_triggers()
        test_cross_backend_cache_invalidation(admin)
        test_insert_and_detach_no_deadlock_with_immediate_flush(admin)
        print("Hybrid concurrency, isolation, cache invalidation, and pg_dump/pg_restore tests passed.")
    finally:
        try:
            admin.query(
                "DELETE FROM lamina.tables WHERE name IN ('hyb_conc_tbl', 'hyb_rr_tbl', 'hyb_cache_tbl', 'hyb_dl_tbl')"
            )
            admin.query(
                "DROP TABLE IF EXISTS hyb_conc_src, hyb_rr_src, hyb_cache_src, hyb_cache_stg, hyb_dl_src"
            )
        finally:
            admin.close()


if __name__ == "__main__":
    main()
