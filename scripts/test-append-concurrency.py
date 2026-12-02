#!/usr/bin/env python3
"""Verify concurrent lamina.append_table serialization via FOR UPDATE on lamina.tables."""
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


def test_barrier_concurrent_appends(admin):
    admin.query(
        "CREATE TABLE conc_base AS SELECT i::bigint AS id, (i * 10)::bigint AS val FROM generate_series(1, 100) i"
    )
    admin.query(
        "SELECT lamina.convert_table_sorted('conc_base', 'conc_app_dest', ARRAY['id'])"
    )

    workers = 8
    for i in range(workers):
        lo = (i + 1) * 1000 + 1
        hi = (i + 1) * 1000 + 50
        admin.query(
            f"CREATE TABLE conc_stg_{i} AS SELECT j::bigint AS id, (j * 10)::bigint AS val FROM generate_series({lo}, {hi}) j"
        )

    barrier = threading.Barrier(workers)
    errors = []
    results = [None] * workers
    clients = [persistent.Postgres("pg_lamina_test") for _ in range(workers)]

    def worker(idx):
        try:
            barrier.wait(timeout=30)
            out = clients[idx].query(
                f"SELECT lamina.append_table('conc_stg_{idx}', 'conc_app_dest')"
            )
            results[idx] = int(out)
        except Exception as exc:
            errors.append((idx, exc))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(workers)]
    try:
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=60)
        assert not errors, f"concurrent append errors: {errors}"
        assert results == [50] * workers, f"unexpected worker results: {results}"
    finally:
        for c in clients:
            c.close()

    row_count = int(
        admin.query("SELECT row_count FROM lamina.tables WHERE name = 'conc_app_dest'")
    )
    assert row_count == 100 + workers * 50, f"unexpected row_count: {row_count}"

    ordinals = json.loads(
        admin.query(
            "SELECT json_agg(s.ordinal ORDER BY s.ordinal) FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'conc_app_dest'"
        )
    )
    assert ordinals == list(range(workers + 1)), f"non-contiguous ordinals: {ordinals}"

    agg = json.loads(
        admin.query(
            "SELECT lamina.query('SELECT count(*) AS n, sum(val) AS s FROM conc_app_dest')"
        )
    )
    expected_sum = sum(i * 10 for i in range(1, 101)) + sum(
        j * 10 for i in range(workers) for j in range((i + 1) * 1000 + 1, (i + 1) * 1000 + 51)
    )
    assert agg == {"n": 500, "s": expected_sum}, f"unexpected aggregate: {agg}"


def test_for_update_lock_timeout_and_commit_serialization(admin):
    admin.query(
        "CREATE TABLE lock_base AS SELECT i::bigint AS id FROM generate_series(1, 10) i"
    )
    admin.query("SELECT lamina.convert_table('lock_base', 'conc_lock_dest')")
    admin.query(
        "CREATE TABLE lock_stg_a AS SELECT i::bigint AS id FROM generate_series(11, 20) i"
    )
    admin.query(
        "CREATE TABLE lock_stg_b AS SELECT i::bigint AS id FROM generate_series(21, 30) i"
    )

    sess_a = persistent.Postgres("pg_lamina_test")
    sess_b = persistent.Postgres("pg_lamina_test")
    try:
        sess_a.query("BEGIN")
        assert sess_a.query("SELECT lamina.append_table('lock_stg_a', 'conc_lock_dest')") == "10"

        # Session B with tight lock_timeout must fail cleanly without partial updates.
        res = run_psql(
            "SET lock_timeout = '150ms'; SELECT lamina.append_table('lock_stg_b', 'conc_lock_dest');"
        )
        assert res.returncode != 0, "expected lock_timeout failure while Session A holds FOR UPDATE"
        assert (
            "lock timeout" in res.stderr.lower() or "canceling statement" in res.stderr.lower()
        ), f"unexpected stderr: {res.stderr}"

        # Session B blocking without lock_timeout must wait for Session A COMMIT and then serialize cleanly.
        b_err = []
        b_out = []

        def run_b():
            try:
                b_out.append(
                    sess_b.query("SELECT lamina.append_table('lock_stg_b', 'conc_lock_dest')")
                )
            except Exception as exc:
                b_err.append(exc)

        t = threading.Thread(target=run_b)
        t.start()
        # Give Session B a moment to block on FOR UPDATE before Session A commits.
        threading.Event().wait(0.25)
        sess_a.query("COMMIT")
        t.join(timeout=30)
        assert not b_err, f"Session B failed after Session A commit: {b_err}"
        assert b_out == ["10"], f"unexpected Session B output: {b_out}"

        ordinals = json.loads(
            admin.query(
                "SELECT json_agg(s.ordinal ORDER BY s.ordinal) FROM lamina.segments s JOIN lamina.tables t ON t.id = s.table_id WHERE t.name = 'conc_lock_dest'"
            )
        )
        assert ordinals == [0, 1, 2], f"unexpected ordinals after lock serialization: {ordinals}"
        assert (
            admin.query("SELECT row_count FROM lamina.tables WHERE name = 'conc_lock_dest'") == "30"
        )
        assert (
            json.loads(
                admin.query("SELECT lamina.query('SELECT count(*) AS n FROM conc_lock_dest')")
            )["n"]
            == 30
        )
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
            "DELETE FROM lamina.tables WHERE name IN ('conc_app_dest', 'conc_lock_dest')"
        )
        for i in range(8):
            admin.query(f"DROP TABLE IF EXISTS conc_stg_{i}")
        admin.query("DROP TABLE IF EXISTS conc_base, lock_base, lock_stg_a, lock_stg_b")

        test_barrier_concurrent_appends(admin)
        test_for_update_lock_timeout_and_commit_serialization(admin)
        print("Concurrent append serialization tests passed.")
    finally:
        try:
            admin.query(
                "DELETE FROM lamina.tables WHERE name IN ('conc_app_dest', 'conc_lock_dest')"
            )
            for i in range(8):
                admin.query(f"DROP TABLE IF EXISTS conc_stg_{i}")
            admin.query("DROP TABLE IF EXISTS conc_base, lock_base, lock_stg_a, lock_stg_b")
        finally:
            admin.close()


if __name__ == "__main__":
    main()
