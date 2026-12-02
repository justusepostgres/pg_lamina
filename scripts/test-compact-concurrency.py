#!/usr/bin/env python3
"""Verify concurrent lamina.compact_table serialization, REPEATABLE READ isolation, and live query safety."""
import importlib.util
import json
from pathlib import Path
import subprocess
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


def run_psql(sql):
    return subprocess.run(
        [
            str(benchmark.PG_BIN / "psql"),
            "-XAtq",
            "-v",
            "ON_ERROR_STOP=1",
            "-d",
            "pg_lamina_test",
            "-c",
            sql,
        ],
        env=benchmark.ENV,
        text=True,
        capture_output=True,
    )


def test_for_update_lock_timeout_and_append_serialization(admin):
    admin.query(
        "CREATE TABLE conc_cmp_base AS SELECT i::bigint AS id FROM generate_series(1, 100) i"
    )
    admin.query("SELECT lamina.convert_table_sorted('conc_cmp_base', 'conc_cmp_lock', ARRAY['id'])")
    admin.query(
        "CREATE TABLE conc_cmp_stg1 AS SELECT i::bigint AS id FROM generate_series(50, 149) i"
    )
    admin.query("SELECT lamina.append_table('conc_cmp_stg1', 'conc_cmp_lock')")
    admin.query(
        "CREATE TABLE conc_cmp_stg2 AS SELECT i::bigint AS id FROM generate_series(150, 199) i"
    )

    sess_a = persistent.Postgres("pg_lamina_test")
    sess_b = persistent.Postgres("pg_lamina_test")
    try:
        sess_a.query("BEGIN")
        assert sess_a.query("SELECT lamina.compact_table('conc_cmp_lock')") == "200"

        # Concurrent compact_table and append_table with tight lock_timeout must fail cleanly.
        res_cmp = run_psql("SET lock_timeout = '150ms'; SELECT lamina.compact_table('conc_cmp_lock');")
        assert res_cmp.returncode != 0, "expected lock_timeout on concurrent compact_table"
        assert (
            "lock timeout" in res_cmp.stderr.lower()
            or "canceling statement" in res_cmp.stderr.lower()
        ), f"unexpected stderr: {res_cmp.stderr}"

        res_app = run_psql(
            "SET lock_timeout = '150ms'; SELECT lamina.append_table('conc_cmp_stg2', 'conc_cmp_lock');"
        )
        assert res_app.returncode != 0, "expected lock_timeout on concurrent append_table"

        # Blocking append_table must wait for Session A COMMIT and serialize cleanly after compaction.
        b_err = []
        b_out = []

        def run_b():
            try:
                b_out.append(
                    sess_b.query("SELECT lamina.append_table('conc_cmp_stg2', 'conc_cmp_lock')")
                )
            except Exception as exc:
                b_err.append(exc)

        t = threading.Thread(target=run_b)
        t.start()
        threading.Event().wait(0.25)
        sess_a.query("COMMIT")
        t.join(timeout=30)
        assert not b_err, f"Session B failed after Session A commit: {b_err}"
        assert b_out == ["50"], f"unexpected Session B result: {b_out}"

        ordinals = json.loads(
            admin.query(
                "SELECT json_agg(s.ordinal ORDER BY s.ordinal) FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'conc_cmp_lock'"
            )
        )
        assert ordinals == [0, 1], f"expected [0, 1], got {ordinals}"
        assert admin.query("SELECT row_count FROM lamina.tables WHERE name = 'conc_cmp_lock'") == "250"
        assert (
            json.loads(admin.query("SELECT lamina.query('SELECT count(*) AS n FROM conc_cmp_lock')"))["n"]
            == 250
        )
    finally:
        try:
            sess_a.query("ROLLBACK")
        except Exception:
            pass
        sess_a.close()
        sess_b.close()


def test_repeatable_read_snapshot_and_cache_invalidation(admin):
    admin.query(
        "CREATE TABLE snap_cmp_base AS SELECT i::bigint AS k FROM generate_series(1, 100) i"
    )
    admin.query("SELECT lamina.convert_table_sorted('snap_cmp_base', 'snap_cmp', ARRAY['k'])")
    admin.query(
        "CREATE TABLE snap_cmp_stg AS SELECT i::bigint AS k FROM generate_series(50, 150) i"
    )
    admin.query("SELECT lamina.append_table('snap_cmp_stg', 'snap_cmp')")

    reader = persistent.Postgres("pg_lamina_test")
    writer = persistent.Postgres("pg_lamina_test")
    try:
        reader.query("BEGIN ISOLATION LEVEL REPEATABLE READ")
        p1 = json.loads(
            reader.query("SELECT lamina.profile_query('SELECT count(*) AS n FROM snap_cmp')")
        )
        assert p1["plan_cache_hit"] is False
        assert p1["rows"][0]["n"] == 201

        p2 = json.loads(
            reader.query("SELECT lamina.profile_query('SELECT count(*) AS n FROM snap_cmp')")
        )
        assert p2["plan_cache_hit"] is True
        assert p2["rows"][0]["n"] == 201
        assert (
            int(
                reader.query(
                    "SELECT count(*) FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'snap_cmp'"
                )
            )
            == 2
        )

        # Writer compacts snap_cmp down to 1 segment and commits.
        assert writer.query("SELECT lamina.compact_table('snap_cmp')") == "201"

        # Reader in REPEATABLE READ still sees old snapshot (2 segments, warmed plan cache).
        p3 = json.loads(
            reader.query("SELECT lamina.profile_query('SELECT count(*) AS n FROM snap_cmp')")
        )
        assert p3["plan_cache_hit"] is True
        assert p3["rows"][0]["n"] == 201
        assert (
            int(
                reader.query(
                    "SELECT count(*) FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'snap_cmp'"
                )
            )
            == 2
        )
        reader.query("COMMIT")

        # After COMMIT, SegmentIdentity invalidates METADATA_CACHE / plan cache and reflects compacted segment.
        p4 = json.loads(
            reader.query("SELECT lamina.profile_query('SELECT count(*) AS n FROM snap_cmp')")
        )
        assert p4["plan_cache_hit"] is False, "plan cache must invalidate after compact_table commit"
        assert p4["rows"][0]["n"] == 201
        assert (
            int(
                reader.query(
                    "SELECT count(*) FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'snap_cmp'"
                )
            )
            == 1
        )
        p5 = json.loads(
            reader.query("SELECT lamina.profile_query('SELECT count(*) AS n FROM snap_cmp')")
        )
        assert p5["plan_cache_hit"] is True
    finally:
        try:
            reader.query("ROLLBACK")
        except Exception:
            pass
        reader.close()
        writer.close()


def test_concurrent_readers_during_compaction_loop(admin):
    admin.query("SET lamina.frequency_column = 'tag'")
    admin.query("SET lamina.integer_frequency_column = 'k'")
    admin.query(
        "CREATE TABLE conc_read_base AS SELECT (i % 50)::bigint AS k, 't_' || (i % 7)::text AS tag FROM generate_series(1, 140000) i"
    )
    admin.query(
        "SELECT lamina.convert_table_sorted('conc_read_base', 'conc_read_cmp', ARRAY['tag', 'k'])"
    )
    admin.query("RESET ALL")
    admin.query(
        "CREATE TABLE conc_read_stg AS SELECT (i % 50)::bigint AS k, 't_' || (i % 7)::text AS tag FROM generate_series(1, 5000) i"
    )
    admin.query("SELECT lamina.append_table('conc_read_stg', 'conc_read_cmp')")

    stop = threading.Event()
    errors = []
    reads_done = [0, 0, 0, 0]
    readers = [persistent.Postgres("pg_lamina_test") for _ in range(4)]

    def reader_loop(idx):
        try:
            while not stop.is_set():
                cnt = json.loads(
                    readers[idx].query(
                        "SELECT lamina.query('SELECT count(*) AS n FROM conc_read_cmp')"
                    )
                )["n"]
                assert cnt == 145000, f"unexpected live count {cnt}"
                top = json.loads(
                    readers[idx].query(
                        "SELECT lamina.profile_query('SELECT tag, count(*) AS n FROM conc_read_cmp GROUP BY tag ORDER BY n DESC, tag LIMIT 2')"
                    )
                )
                assert sum(r["n"] for r in top["rows"]) > 0
                reads_done[idx] += 1
        except Exception as exc:
            errors.append((idx, exc))

    threads = [threading.Thread(target=reader_loop, args=(i,)) for i in range(4)]
    try:
        for t in threads:
            t.start()
        for _ in range(4):
            assert admin.query("SELECT lamina.compact_table('conc_read_cmp')") == "145000"
        stop.set()
        for t in threads:
            t.join(timeout=60)
        assert not errors, f"concurrent reader errors during compaction: {errors}"
        assert all(c > 0 for c in reads_done), f"readers did not execute: {reads_done}"
    finally:
        stop.set()
        for r in readers:
            r.close()


def main():
    admin = persistent.Postgres("pg_lamina_test")
    try:
        admin.query(
            "DELETE FROM lamina.tables WHERE name IN ('conc_cmp_lock', 'snap_cmp', 'conc_read_cmp')"
        )
        admin.query(
            "DROP TABLE IF EXISTS conc_cmp_base, conc_cmp_stg1, conc_cmp_stg2, snap_cmp_base, snap_cmp_stg, conc_read_base, conc_read_stg"
        )

        test_for_update_lock_timeout_and_append_serialization(admin)
        test_repeatable_read_snapshot_and_cache_invalidation(admin)
        test_concurrent_readers_during_compaction_loop(admin)
        print("Concurrent compaction and snapshot isolation tests passed.")
    finally:
        try:
            admin.query(
                "DELETE FROM lamina.tables WHERE name IN ('conc_cmp_lock', 'snap_cmp', 'conc_read_cmp')"
            )
            admin.query(
                "DROP TABLE IF EXISTS conc_cmp_base, conc_cmp_stg1, conc_cmp_stg2, snap_cmp_base, snap_cmp_stg, conc_read_base, conc_read_stg"
            )
        finally:
            admin.close()


if __name__ == "__main__":
    main()
