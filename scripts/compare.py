#!/usr/bin/env python3
"""Direct local comparison. Run benchmark.py first to create the common dataset."""
import argparse
import hashlib
import json
import statistics
import subprocess
from pathlib import Path
from benchmark import ROOT, PG_BIN, ENV, sql, literal

CH = ROOT / '.local/bin/clickhouse'
CH_PATH = ROOT / '.local/clickhouse-bench'


def clickhouse(query):
    return subprocess.check_output([
        str(CH), 'local', '--path', str(CH_PATH), '--max_threads', '4',
        '--output_format_json_quote_64bit_integers', '0', '--multiquery', '--query', query,
    ], text=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--repeats', type=int, default=5)
    parser.add_argument('--label', default='range-reads')
    parser.add_argument('--reuse', action='store_true')
    parser.add_argument('--include-planning', action='store_true', help='include PostgreSQL plan time for a more comparable server latency')
    args = parser.parse_args()
    if not all(c.isalnum() or c in '-_' for c in args.label):
        parser.error('invalid label')
    rows = int(sql('SELECT count(*) FROM heap_events'))
    if not args.reuse:
        sql('CREATE EXTENSION IF NOT EXISTS timescaledb')
        sql('DROP TABLE IF EXISTS timescale_events')
        sql('CREATE TABLE timescale_events (LIKE heap_events)')
        sql("SELECT create_hypertable('timescale_events', by_range('id', 1000000))")
        sql('INSERT INTO timescale_events SELECT * FROM heap_events')
        sql("ALTER TABLE timescale_events SET (timescaledb.compress, timescaledb.compress_segmentby='tenant', timescaledb.compress_orderby='id')")
        sql("SELECT compress_chunk(c) FROM show_chunks('timescale_events') c")
        sql('VACUUM ANALYZE timescale_events')
        export = ROOT / '.local/events.tsv'
        with export.open('w') as output:
            subprocess.run([str(PG_BIN / 'psql'), '-Xq', '-v', 'ON_ERROR_STOP=1', '-d', 'pg_analytics_bench', '-c',
                'COPY (SELECT id,tenant,amount,active::int,region,payload,metric,nullable FROM heap_events) TO STDOUT'],
                env=ENV, stdout=output, check=True)
        CH_PATH.mkdir(exist_ok=True)
        clickhouse("DROP TABLE IF EXISTS events; CREATE TABLE events (id Int64, tenant Int32, amount Int64, active Bool, region String, payload String, metric Float64, nullable Nullable(Int32)) ENGINE=MergeTree ORDER BY id; "
                   + "INSERT INTO events SELECT * FROM file(" + literal(str(export)) + ", 'TabSeparated'); OPTIMIZE TABLE events FINAL;")
    queries = {
        'full_aggregate': 'SELECT sum(amount) AS total FROM {table}',
        'filtered_group': 'SELECT region, sum(amount) AS total, count(*) AS n FROM {table} WHERE tenant < 100 GROUP BY region ORDER BY region',
        'range_filter': f'SELECT sum(amount) AS total FROM {{table}} WHERE id BETWEEN {rows//2} AND {rows//2+1000}',
        'group_1000_keys': 'SELECT tenant, sum(amount) AS total FROM {table} GROUP BY tenant ORDER BY tenant',
        'nullable_aggregate': 'SELECT count(nullable) AS n, sum(nullable) AS total FROM {table}',
        'text_filter': "SELECT count(*) AS n FROM {table} WHERE payload LIKE '%abc%'",
        'group_100k_keys': 'SELECT id % 100000 AS k, sum(amount) AS total FROM {table} GROUP BY k ORDER BY total DESC,k LIMIT 100',
    }
    results = []
    for name, template in queries.items():
        expected = json.loads(sql('SELECT json_agg(t) FROM (' + template.format(table='heap_events') + ') t'))
        analytical_sql = template.format(table='events')
        statement = 'SELECT * FROM analytics.query(' + literal(analytical_sql) + ')'
        ts_query = template.format(table='timescale_events')
        actual = [json.loads(line) for line in sql(statement).splitlines()]
        ts_actual = json.loads(sql('SELECT json_agg(t) FROM (' + ts_query + ') t'))
        ch_actual = json.loads(clickhouse(analytical_sql + ' FORMAT JSON'))['data']
        assert actual == expected, (name, 'pg_analytics mismatch')
        assert ts_actual == expected, (name, 'TimescaleDB mismatch')
        assert ch_actual == expected, (name, 'ClickHouse mismatch')
        def run(engine):
            if engine == 'clickhouse':
                return json.loads(clickhouse(analytical_sql + ' FORMAT JSON'))['statistics']['elapsed'] * 1000
            explain = json.loads(sql('EXPLAIN (ANALYZE, FORMAT JSON) ' + (statement if engine == 'pg_analytics' else ts_query)))[0]
            return explain['Execution Time'] + (explain['Planning Time'] if args.include_planning else 0)
        engines = ['pg_analytics', 'timescaledb', 'clickhouse']
        for engine in engines:
            run(engine)
        samples = {engine: [] for engine in engines}
        for i in range(args.repeats):
            for engine in engines[i % 3:] + engines[:i % 3]:
                samples[engine].append(run(engine))
        medians = {engine: statistics.median(values) for engine, values in samples.items()}
        profile = json.loads(sql('SELECT analytics.profile_query(' + literal(analytical_sql) + ')'))
        profile.pop('rows')
        plan = json.loads(sql('EXPLAIN (FORMAT JSON) ' + ts_query))
        results.append(dict(query=name, sql=analytical_sql, results_match=True, medians_ms=medians, samples_ms=samples, io_profile=profile, timescale_plan=plan))
        print(name, medians, flush=True)
    report = dict(
        rows=rows, repeats=args.repeats, results=results,
        postgres_timing='planning_plus_execution' if args.include_planning else 'execution_only',
        extension_settings=json.loads(sql("SELECT json_build_object('batch_size',current_setting('analytics.batch_size',true),'parquet_filter_pushdown',current_setting('analytics.parquet_filter_pushdown',true)) FROM analytics.query('SELECT 1')")),
        source_sha256={str(path.relative_to(ROOT)): hashlib.sha256(path.read_bytes()).hexdigest() for path in sorted((ROOT/'src').glob('*.rs'))},
        postgres=sql('SELECT version()'), timescaledb=sql("SELECT extversion FROM pg_extension WHERE extname='timescaledb'"),
        clickhouse=subprocess.check_output([str(CH),'local','--version'],text=True).strip(),
        clickhouse_sha256=hashlib.file_digest(CH.open('rb'), 'sha256').hexdigest(),
        layouts={'pg_analytics':'Parquet segments, source id order', 'timescaledb':'integer id chunks of 1000000, segmentby tenant, orderby id', 'clickhouse':'MergeTree ORDER BY id, OPTIMIZE FINAL'},
        limits=['Synthetic warm-cache single-node workload smaller than RAM', 'Native macOS, not Kubernetes', 'ClickHouse master binary, version and checksum recorded; not pinned stable release', 'Four DataFusion workers and ClickHouse max_threads; PostgreSQL may add leader to up to four workers', 'Startup excluded by server timing; extension runtime setup included', 'No universal parity claim; larger datasets, ingestion and concurrency still required'],
    )
    path = ROOT / 'benchmarks' / f'comparison-{rows}-{args.label}.json'
    path.write_text(json.dumps(report,indent=2)+'\n')
    print(path)


if __name__ == '__main__':
    main()
