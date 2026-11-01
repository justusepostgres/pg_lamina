#!/usr/bin/env python3
"""Independent ClickHouse validation and repeated timings on official partition 0."""
import argparse
import hashlib
import http.client
import json
import math
import statistics
import subprocess
from benchmark import ROOT, PG_BIN, ENV, literal

OUT = ROOT/'benchmarks/clickbench'


class ClickHouse:
    def __init__(self):
        self.connection = http.client.HTTPConnection('127.0.0.1', 18123, timeout=120)

    def query(self, sql, loading=False):
        settings = '/?max_threads=4&max_threads_min_free_memory_per_thread=0&use_query_cache=0&session_timezone=UTC&max_execution_time=60&max_memory_usage='+('1073741824' if loading else '268435456')
        self.connection.request('POST', settings, sql.encode())
        response = self.connection.getresponse()
        body = response.read().decode()
        if response.status != 200:
            raise RuntimeError(body)
        return json.loads(body) if body.strip() else None


def pg(sql):
    result = subprocess.run([str(PG_BIN/'psql'), '-XAtq', '-v', 'ON_ERROR_STOP=1',
                             '-d', 'pg_analytics_clickbench', '-c',
                             "SET statement_timeout='60s'; "+sql],
                            env=ENV, text=True, capture_output=True)
    if result.returncode:
        raise RuntimeError(result.stderr)
    return result.stdout.strip()


def equal(a, b):
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(equal(x, y) for x, y in zip(a, b))
    if isinstance(a, (float, int)) and isinstance(b, (float, int)):
        return a == b if isinstance(a, int) and isinstance(b, int) else math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-9)
    return a == b


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--prepare', action='store_true')
    parser.add_argument('--repeats', type=int, default=3)
    args = parser.parse_args()
    ch = ClickHouse()
    if args.prepare:
        ch.query('CREATE DATABASE IF NOT EXISTS clickbench')
        create = (OUT/'upstream/clickhouse/create.sql').read_text().replace('CREATE OR REPLACE TABLE hits', 'CREATE TABLE clickbench.hits')
        ch.query(create)
        ch.query("INSERT INTO clickbench.hits SELECT * REPLACE (toDateTime(EventTime,'UTC') AS EventTime,toDateTime(ClientEventTime,'UTC') AS ClientEventTime,toDateTime(LocalEventTime,'UTC') AS LocalEventTime,toDate(EventDate) AS EventDate) FROM file('clickbench/hits_0.parquet',Parquet)", loading=True)
        ch.query('OPTIMIZE TABLE clickbench.hits FINAL', loading=True)
    assert ch.query('SELECT count(*) FROM clickbench.hits FORMAT JSONCompact')['data'] == [[1000000]]
    source = json.loads((OUT/'compatibility-partition-0.json').read_text())
    queries = (OUT/'upstream/clickhouse/queries.sql').read_text().splitlines()
    report = dict(scope='Official partition zero only, 1M rows; not full ClickBench',
                  timing='Fresh PG backend planning+execution vs persistent CH HTTP elapsed, 1 warmup then measured repetitions; warm OS caches',
                  validation='Ordered rows by position, exact integers/strings, float tolerance 1e-9; tie-order mismatches require investigation',
                  repeats=args.repeats,
                  source_sha256={str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((ROOT/'src').glob('*.rs'))},
                  vendor_topk_sha256=hashlib.sha256((ROOT/'vendor/datafusion-physical-plan/src/topk/mod.rs').read_bytes()).hexdigest(),
                  results=[])
    for entry, original in zip(source['queries'], queries):
        item = dict(number=entry['number'], pg_sql=entry['executed_sql'], clickhouse_sql=original)
        try:
            cq = original.rstrip(';').replace('FROM hits', 'FROM clickbench.hits')
            expected = ch.query(cq+' FORMAT JSONCompact')
            # Explicit aliases preserve result-column position through JSONB key sorting.
            aliases = ','.join('c'+str(i) for i in range(len(expected['meta'])))
            aq = 'SELECT * FROM ('+entry['executed_sql'].rstrip(';')+') AS result('+aliases+')'
            actual = [json.loads(line) for line in pg('SELECT * FROM analytics.query('+literal(aq)+')').splitlines()]
            actual = [[row.get('c'+str(i)) for i in range(len(expected['meta']))] for row in actual]
            item.update(expected=expected['data'], actual=actual, status='match' if equal(actual,expected['data']) else 'mismatch')
            samples = {'pg_analytics': [], 'clickhouse': []}
            for repeat in range(args.repeats+1):
                engines = ['pg_analytics','clickhouse'] if repeat % 2 else ['clickhouse','pg_analytics']
                for engine in engines:
                    if engine == 'clickhouse':
                        ms = ch.query(cq+' FORMAT JSONCompact')['statistics']['elapsed']*1000
                    else:
                        plan = json.loads(pg('EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM analytics.query('+literal(entry['executed_sql'])+')'))[0]
                        ms = plan['Planning Time']+plan['Execution Time']
                    if repeat:
                        samples[engine].append(ms)
            item.update(samples_ms=samples, medians_ms={k:statistics.median(v) for k,v in samples.items()})
        except Exception as error:
            item.update(status='error', error=str(error))
        report['results'].append(item)
        (OUT/'comparison-partition-0.json').write_text(json.dumps(report,indent=2)+'\n')
        print(item['number'], item['status'], item.get('medians_ms',item.get('error','')[:180]), flush=True)
    ch.connection.close()


if __name__ == '__main__':
    main()
