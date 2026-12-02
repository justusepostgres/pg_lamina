#!/usr/bin/env python3
"""Persistent PostgreSQL backends and ClickHouse HTTP session; no result cache."""
import argparse
import hashlib
import http.client
import json
import statistics
import subprocess
import time
from benchmark import ROOT, PG_BIN, ENV, literal


class Postgres:
    def __init__(self, database='pg_analytics_bench'):
        self.process = subprocess.Popen(
            [str(PG_BIN/'psql'), '-XAtq', '-v', 'ON_ERROR_STOP=1', '-d', database],
            env=ENV, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1)

    def query(self, statement):
        self.process.stdin.write(statement.rstrip(';') + ';\n\\echo __PG_ANALYTICS_DONE__\n')
        self.process.stdin.flush()
        lines = []
        while True:
            line = self.process.stdout.readline()
            if not line:
                raise RuntimeError('psql exited during query')
            if line.strip() == '__PG_ANALYTICS_DONE__':
                return ''.join(lines).strip()
            lines.append(line)

    def close(self):
        self.process.stdin.close()
        self.process.wait(timeout=10)


class ClickHouse:
    def __init__(self):
        self.connection = http.client.HTTPConnection('127.0.0.1', 18123, timeout=120)

    def query(self, statement):
        self.connection.request('POST', '/?max_threads=4&max_threads_min_free_memory_per_thread=0&output_format_json_quote_64bit_integers=0&use_query_cache=0', statement.encode())
        response = self.connection.getresponse()
        data = response.read()
        if response.status != 200:
            raise RuntimeError(data.decode())
        return json.loads(data)

    def close(self):
        self.connection.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--label', required=True)
    parser.add_argument('--repeats', type=int, default=9)
    args = parser.parse_args()
    if not args.label or not all(c.isalnum() or c in '-_' for c in args.label):
        parser.error('invalid report label')
    pg, ch = Postgres(), ClickHouse()
    try:
        rows = int(pg.query('SELECT count(*) FROM heap_events'))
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
            expected = json.loads(pg.query('SELECT json_agg(t) FROM ('+template.format(table='heap_events')+') t'))
            aq = template.format(table='events')
            statement = 'SELECT * FROM analytics.query('+literal(aq)+')'
            ts = template.format(table='timescale_events')
            assert [json.loads(line) for line in pg.query(statement).splitlines()] == expected, name
            assert json.loads(pg.query('SELECT json_agg(t) FROM ('+ts+') t')) == expected, name
            assert ch.query(aq+' FORMAT JSON')['data'] == expected, name
            def run(engine):
                started = time.perf_counter()
                if engine == 'clickhouse':
                    result = ch.query(aq+' FORMAT JSON')
                    return dict(server_ms=result['statistics']['elapsed']*1000,
                                client_ms=(time.perf_counter()-started)*1000,
                                read_rows=result['statistics']['rows_read'], read_bytes=result['statistics']['bytes_read'])
                plan = json.loads(pg.query('EXPLAIN (ANALYZE, FORMAT JSON) '+(statement if engine=='pg_analytics' else ts)))[0]
                return dict(server_ms=plan['Planning Time']+plan['Execution Time'],
                            client_ms=(time.perf_counter()-started)*1000,
                            planning_ms=plan['Planning Time'], execution_ms=plan['Execution Time'])
            engines = ['pg_analytics', 'timescaledb', 'clickhouse']
            for engine in engines:
                for _ in range(2): run(engine)
            samples = {engine: [] for engine in engines}
            for i in range(args.repeats):
                for engine in engines[i % 3:]+engines[:i % 3]:
                    samples[engine].append(run(engine))
            medians = {engine: statistics.median(v['server_ms'] for v in values) for engine, values in samples.items()}
            profile = json.loads(pg.query('SELECT analytics.profile_query('+literal(aq)+')'))
            profile.pop('rows')
            results.append(dict(query=name, sql=aq, medians_ms=medians, samples=samples, results_match=True, io_profile=profile))
            print(name, medians, flush=True)
        report = dict(rows=rows, repeats=args.repeats, results=results,
                      postgres=pg.query('SELECT version()'),
                      timescaledb=pg.query("SELECT extversion FROM pg_extension WHERE extname='timescaledb'"),
                      clickhouse=ch.query('SELECT version() AS version FORMAT JSON')['data'][0]['version'],
                      clickhouse_settings=ch.query("SELECT name,value FROM system.settings WHERE name IN ('max_threads','max_threads_min_free_memory_per_thread','max_memory_usage','use_query_cache') FORMAT JSON")['data'],
                      clickhouse_scan_pipeline=ch.query('EXPLAIN PIPELINE SELECT sum(amount) FROM events FORMAT JSON')['data'],
                      extension_settings=json.loads(pg.query("SELECT json_build_object('batch_size',current_setting('analytics.batch_size'),'pushdown',current_setting('analytics.parquet_filter_pushdown'))")),
                      source_sha256={str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((ROOT/'src').glob('*.rs'))},
                      limitations=['Persistent psql and HTTP connection, both servers already running',
                                   'PG planning plus execution vs ClickHouse elapsed; client samples use EXPLAIN output on PG so not equivalent end-to-end result latency',
                                   'No query result cache; OS and database caches warm',
                                   'Synthetic 5M dataset smaller than RAM, different documented physical layouts',
                                   'Native macOS ClickHouse master build; no stable Linux or concurrency claim'])
        path = ROOT/'benchmarks'/f'persistent-{rows}-{args.label}.json'
        path.write_text(json.dumps(report,indent=2)+'\n')
        print(path)
    finally:
        pg.close()
        ch.close()


if __name__ == '__main__':
    main()
