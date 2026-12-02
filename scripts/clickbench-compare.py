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
    def __init__(self, memory_mb=256, timeout_seconds=60, loading_memory_mb=1536, external_spill=False):
        if memory_mb < 1 or timeout_seconds < 1 or loading_memory_mb < 1:
            raise ValueError('positive memory and timeout limits required')
        self.memory_bytes = memory_mb * 1024 * 1024
        self.loading_memory_bytes = loading_memory_mb * 1024 * 1024
        self.external_spill = external_spill
        self.timeout_seconds = timeout_seconds
        self.connection = http.client.HTTPConnection('127.0.0.1', 18123, timeout=timeout_seconds+60)

    def query(self, sql, loading=False):
        settings = ('/?max_threads=4&max_threads_min_free_memory_per_thread=0&use_query_cache=0&session_timezone=UTC&output_format_json_quote_64bit_integers=0'
                    +f'&max_execution_time={self.timeout_seconds}&max_memory_usage='
                    +str(self.loading_memory_bytes if loading else self.memory_bytes))
        if loading:
            settings = settings.replace('max_threads=4', 'max_threads=1')
            # Bound import buffering for the 105-column dataset independently
            # of the memory and batch settings used for measured queries.
            settings += ('&max_insert_block_size=16384'
                         '&min_insert_block_size_rows=16384'
                         '&min_insert_block_size_bytes=16777216'
                         '&input_format_parquet_max_block_size=16384')
        elif self.external_spill:
            threshold = self.memory_bytes // 2
            settings += (f'&max_bytes_before_external_group_by={threshold}'
                         f'&max_bytes_before_external_sort={threshold}')
        # A slow PostgreSQL query can outlive ClickHouse's HTTP keepalive.
        # Reconnect after transport errors; retry only read-only requests once.
        for attempt in range(2):
            try:
                self.connection.request('POST', settings, sql.encode())
                response = self.connection.getresponse()
                body = response.read().decode()
                break
            except (OSError, http.client.HTTPException) as error:
                self.connection.close()
                self.connection = http.client.HTTPConnection('127.0.0.1', 18123, timeout=self.timeout_seconds+60)
                readonly = sql.lstrip().upper().startswith(('SELECT ', 'EXPLAIN ', 'EXISTS '))
                if attempt or loading or not readonly or isinstance(error, TimeoutError):
                    raise
        if response.status != 200:
            raise RuntimeError(body)
        return json.loads(body) if body.strip() else None


def pg(sql, database='pg_analytics_clickbench', memory_mb=None, timeout_seconds=60, work_mem_mb=None):
    if timeout_seconds < 1 or (memory_mb is not None and not 1 <= memory_mb <= 65536):
        raise ValueError('invalid query limits')
    if work_mem_mb is not None and not 1 <= work_mem_mb <= 65536:
        raise ValueError('invalid PostgreSQL work_mem')
    settings = f"SET statement_timeout='{timeout_seconds}s'; "
    if memory_mb is not None:
        settings += f'SET analytics.memory_limit_mb={memory_mb}; '
    if work_mem_mb is not None:
        settings += f"SET work_mem='{work_mem_mb}MB'; "
    result = subprocess.run([str(PG_BIN/'psql'), '-XAtq', '-v', 'ON_ERROR_STOP=1',
                             '-d', database, '-c', settings+sql],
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


def positioned_query(number, sql, names):
    """Assign stable names for positional comparison after JSONB serialization."""
    wrapped = 'SELECT * FROM (' + sql.rstrip(';') + ') AS result(' + ','.join(names) + ')'
    if number == 8:
        # This grouped query orders its rows without a LIMIT. Aliasing through
        # a subquery otherwise permits the outer SELECT to discard its order.
        return wrapped + ' ORDER BY c1 DESC, c0'
    return wrapped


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
            aliases = ['c'+str(i) for i in range(len(expected['meta']))]
            aq = positioned_query(entry['number'], entry['executed_sql'], aliases)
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
