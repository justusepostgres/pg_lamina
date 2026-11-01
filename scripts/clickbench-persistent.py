#!/usr/bin/env python3
"""Interleaved three-engine ClickBench timings with persistent connections."""
import argparse
import hashlib
import importlib.util
import json
import platform
import statistics
from pathlib import Path
from benchmark import ROOT, literal
from benchmark_host import snapshot, normal_driver_scheduling, process_scheduling


def module(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(filename))
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--label', required=True)
    parser.add_argument('--repeats', type=int, default=6)
    parser.add_argument('--analytics-table', default='hits')
    args = parser.parse_args()
    if not args.analytics_table or not all(c.islower() or c.isdigit() or c == '_' for c in args.analytics_table) or not (args.analytics_table[0].islower() or args.analytics_table[0] == '_'):
        parser.error('invalid analytical table name')
    if not args.label or not all(c.isalnum() or c in '-_' for c in args.label):
        parser.error('invalid label')
    if args.repeats < 3:
        parser.error('at least three repetitions are required')
    normal_driver_scheduling()
    persistent = module('persistent', 'persistent-compare.py')
    compare = module('compare', 'clickbench-compare.py')
    pg = persistent.Postgres('pg_analytics_clickbench')
    ch = compare.ClickHouse()
    out = ROOT/'benchmarks/clickbench'
    input_queries = json.loads((out/'compatibility-partition-0.json').read_text())['queries']
    ts_queries = (out/'upstream/postgresql/queries.sql').read_text().splitlines()
    ch_queries = (out/'upstream/clickhouse/queries.sql').read_text().splitlines()
    report = dict(scope='Official partition zero, 1M rows; not full ClickBench',
                  timing='Persistent PG backend and CH HTTP connection; two warmups per engine, then rotated three-engine order; PG planning+execution vs CH elapsed',
                  validation='All 43 adapted variants independently validated; original timing SQL retained. Q4, Q28, Q29 excluded from comparison summary for semantic differences.',
                  repeats=args.repeats, analytics_table=args.analytics_table,
                  host_observation_note='Snapshots outside query timing; ps CPU percentages are OS estimates, not isolation proof. Non-engine RSS includes shared memory.',
                  host_start=snapshot(),
                  source_sha256={str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((ROOT/'src').glob('*.rs'))},
                  harness_sha256={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in [Path(__file__), Path(__file__).with_name('benchmark_host.py')]},
                  vendor_patches=json.loads((ROOT/'vendor/patch-manifest.json').read_text()), results=[])
    try:
        pg.query("SET statement_timeout='60s'")
        assert int(pg.query('SELECT count(*) FROM timescale_hits')) == 1000000
        assert ch.query('SELECT count(*) FROM clickbench.hits FORMAT JSONCompact')['data'] == [[1000000]]
        pg.query("SELECT analytics.profile_query('SELECT 1')")
        report['engine_scheduling'] = dict(postgres_backend=process_scheduling(pg.query('SELECT pg_backend_pid()')), clickhouse=process_scheduling(int((ROOT/'.local/clickhouse-server.pid').read_text())))
        if platform.system() == 'Darwin' and any(p['priority'] <= 4 for p in report['engine_scheduling'].values()):
            raise RuntimeError('Benchmark server still has background priority; normalize local server scheduling before timing')
        report['versions'] = dict(postgres=pg.query('SELECT version()'),
                                  pg_analytics=pg.query("SELECT extversion FROM pg_extension WHERE extname='pg_analytics'"),
                                  timescaledb=pg.query("SELECT extversion FROM pg_extension WHERE extname='timescaledb'"),
                                  clickhouse=ch.query('SELECT version() FORMAT JSONCompact')['data'][0][0])
        report['pg_settings'] = json.loads(pg.query("SELECT json_object_agg(name,setting) FROM pg_settings WHERE name LIKE 'analytics.%' OR name IN ('work_mem','max_parallel_workers_per_gather','shared_buffers')"))
        report['ch_settings'] = ch.query("SELECT name,value FROM system.settings WHERE name IN ('max_threads','max_threads_min_free_memory_per_thread','max_memory_usage','use_query_cache') FORMAT JSONCompact")['data']
        for entry, ts, cq in zip(input_queries, ts_queries, ch_queries):
            aq = entry['executed_sql'].replace('FROM hits', 'FROM '+args.analytics_table)
            ts = ts.rstrip(';').replace('FROM hits', 'FROM timescale_hits')
            cq = cq.rstrip(';').replace('FROM hits', 'FROM clickbench.hits')
            item = dict(number=entry['number'], pg_sql=aq, timescale_sql=ts,
                        clickhouse_sql=cq, comparable=entry['number'] not in (4,28,29))
            try:
                def run(engine):
                    if engine == 'clickhouse':
                        return ch.query(cq+' FORMAT JSONCompact')['statistics']['elapsed']*1000
                    statement = ts if engine == 'timescaledb' else 'SELECT * FROM analytics.query('+literal(aq)+')'
                    plan = json.loads(pg.query('EXPLAIN (ANALYZE, FORMAT JSON) '+statement))[0]
                    return plan['Planning Time']+plan['Execution Time']
                engines = ['pg_analytics','timescaledb','clickhouse']
                for engine in engines:
                    for _ in range(2): run(engine)
                samples = {engine:[] for engine in engines}
                for i in range(args.repeats):
                    for engine in engines[i%3:]+engines[:i%3]:
                        samples[engine].append(run(engine))
                profile = json.loads(pg.query('SELECT analytics.profile_query('+literal(aq)+')'))
                profile.pop('rows')
                item.update(status='executed',samples_ms=samples,profile=profile,
                            medians_ms={engine:statistics.median(values) for engine,values in samples.items()})
            except Exception as error:
                item.update(status='error',error=str(error))
                if pg.process.poll() is not None:
                    pg.close()
                    pg = persistent.Postgres('pg_analytics_clickbench')
                    pg.query("SET statement_timeout='60s'")
            item['host_after']=snapshot()
            report['results'].append(item)
            (out/f'persistent-partition-0-{args.label}.json').write_text(json.dumps(report,indent=2)+'\n')
            print(item['number'],item.get('medians_ms',item.get('error')),flush=True)
    finally:
        pg.close()
        ch.connection.close()


if __name__ == '__main__':
    main()
