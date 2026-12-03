#!/usr/bin/env python3
"""Synthetic single-node smoke benchmark, including extension input/output overhead."""
import argparse
import datetime
import json
import os
from pathlib import Path
import platform
import statistics
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
PG_BIN = Path(os.environ.get("PG_BIN", "/opt/homebrew/opt/postgresql@17/bin"))
ENV = dict(
    os.environ,
    PGHOST=os.environ.get("PGHOST", str(ROOT / ".local/socket")),
    PGPORT=os.environ.get("PGPORT", "55437"),
    PGUSER=os.environ.get("PGUSER", "postgres"),
)


def sql(query):
    return subprocess.check_output(
        [str(PG_BIN / "psql"), "-XAtq", "-v", "ON_ERROR_STOP=1", "-d", "pg_lamina_bench", "-c", query],
        env=ENV, text=True,
    ).strip()


def literal(value):
    return "'" + value.replace("'", "''") + "'"


def timing(query):
    return json.loads(sql("EXPLAIN (ANALYZE, FORMAT JSON) " + query))[0]["Execution Time"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--freeze-source", action="store_true", help="VACUUM FREEZE the source before measuring conversion")
    parser.add_argument("--conversion-only", action="store_true")
    parser.add_argument("--label", default="", help="suffix to preserve previous benchmark reports")
    args = parser.parse_args()
    if args.rows < 1 or args.repeats < 1:
        parser.error("rows and repeats must be positive")
    subprocess.run([str(PG_BIN / "dropdb"), "--if-exists", "pg_lamina_bench"], env=ENV, check=True)
    subprocess.run([str(PG_BIN / "createdb"), "pg_lamina_bench"], env=ENV, check=True)
    sql("CREATE EXTENSION pg_lamina")
    sql(f"""CREATE TABLE heap_events AS SELECT
        i::bigint AS id, (i % 1000)::integer AS tenant,
        (i % 10000)::bigint AS amount, (i % 2 = 0) AS active,
        ('region_' || (i % 20))::text AS region,
        md5(i::text) AS payload, (i * 0.125)::double precision AS metric,
        CASE WHEN i % 10 = 0 THEN NULL ELSE (i % 100)::integer END AS nullable
        FROM generate_series(1, {args.rows}) i
    """)
    sql("VACUUM ANALYZE heap_events")
    sql("CREATE TABLE to_convert AS TABLE heap_events")
    if args.freeze_source:
        sql("VACUUM FREEZE to_convert")
    before_lsn = sql("SELECT pg_current_wal_insert_lsn()")
    started = time.perf_counter()
    converted = int(sql("SELECT lamina.convert_table('to_convert', 'events')"))
    conversion_seconds = time.perf_counter() - started
    assert converted == args.rows
    wal = int(sql(f"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), {literal(before_lsn)})::bigint"))
    sizes = json.loads(sql("""SELECT json_build_object(
        'heap_bytes', pg_total_relation_size('heap_events'),
        'parquet_bytes', (SELECT sum(octet_length(data)) FROM lamina.segments),
        'columnar_relation_bytes', pg_total_relation_size('lamina.segments') + pg_total_relation_size('lamina.tables'),
        'segments', (SELECT count(*) FROM lamina.segments))"""))
    queries = {
        "full_aggregate": "SELECT sum(amount) AS total FROM {table}",
        "filtered_group": "SELECT region, sum(amount) AS total, count(*) AS n FROM {table} WHERE tenant < 100 GROUP BY region ORDER BY region",
        "range_filter": f"SELECT sum(amount) AS total FROM {{table}} WHERE id BETWEEN {args.rows // 2} AND {args.rows // 2 + 1000}",
        "group_1000_keys": "SELECT tenant, sum(amount) AS total FROM {table} GROUP BY tenant ORDER BY tenant",
        "nullable_aggregate": "SELECT count(nullable) AS n, sum(nullable) AS total FROM {table}",
    }
    if args.conversion_only:
        queries = {}
    results = []
    for name, template in queries.items():
        heap = template.format(table="heap_events")
        analytical_sql = template.format(table="events")
        analytical = "SELECT * FROM lamina.query(" + literal(analytical_sql) + ")"
        expected = json.loads(sql("SELECT coalesce(json_agg(t), '[]'::json) FROM (" + heap + ") t"))
        actual = [json.loads(line) for line in sql(analytical).splitlines()]
        assert actual == expected, (name, expected, actual)
        # One warm-up each, then alternate execution order. Times are server EXPLAIN
        # execution times, not client launch latency. No result/segment cache exists.
        timing(heap)
        timing(analytical)
        samples = {"heap": [], "columnar": []}
        for i in range(args.repeats):
            order = [("heap", heap), ("columnar", analytical)]
            if i % 2:
                order.reverse()
            for engine, query in order:
                samples[engine].append(timing(query))
        hm, cm = (statistics.median(samples[k]) for k in ("heap", "columnar"))
        io_profile = json.loads(sql("SELECT lamina.profile_query(" + literal(analytical_sql) + ")"))
        io_profile.pop("rows")
        results.append(dict(query=name, heap_ms=hm, columnar_ms=cm, speedup=hm / cm, samples_ms=samples, results_match=True, io_profile=io_profile))
        print(f"{name}: heap={hm:.2f}ms columnar={cm:.2f}ms speedup={hm/cm:.2f}x", flush=True)
    report = dict(
        measured_at=datetime.datetime.now(datetime.timezone.utc).isoformat(),
        platform=platform.platform(), architecture=platform.machine(), logical_cpus=os.cpu_count(),
        postgres=sql("SELECT version()"), rows=args.rows, repeats=args.repeats,
        source_precondition="vacuum_freeze" if args.freeze_source else "fresh_ctas",
        settings=json.loads(sql("SELECT json_object_agg(name, setting) FROM pg_settings WHERE name IN ('shared_buffers', 'work_mem', 'max_parallel_workers_per_gather', 'fsync', 'synchronous_commit')")),
        datafusion_partitions=4, conversion_seconds=conversion_seconds, conversion_wal_bytes=wal,
        sizes=sizes, results=results,
        limitations=["Synthetic in-memory-sized dataset; not ClickBench", "Heap baseline has no indexes; input is ordered by id", "JSON result conversion and runtime startup included", "No ClickHouse comparison", "Fresh psql backend per measurement; OS/PostgreSQL caches warmed"],
    )
    suffix = ("-frozen" if args.freeze_source else "") + ("-conversion" if args.conversion_only else "")
    if args.label:
        if not all(c.isalnum() or c in "-_" for c in args.label):
            parser.error("label must use letters, digits, hyphens or underscores")
        suffix += "-" + args.label
    output = ROOT / "benchmarks" / f"local-{args.rows}{suffix}.json"
    output.parent.mkdir(exist_ok=True)
    output.write_text(json.dumps(report, indent=2) + "\n")
    print(f"Saved {output}")


if __name__ == "__main__":
    main()
