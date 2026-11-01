#!/usr/bin/env python3
"""Paired Parquet dictionary limits with identical heap input, converted through the public API."""
import argparse
import hashlib
import importlib.util
import json
import re
import statistics
import subprocess
import time
from pathlib import Path
from benchmark import ROOT, PG_BIN, ENV, literal
from benchmark_host import normal_driver_scheduling, snapshot


def module(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(filename))
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


def prepare():
    psql = [str(PG_BIN/'psql'), '-XAtq', '-v', 'ON_ERROR_STOP=1', '-d', 'pg_analytics_clickbench']
    started = time.monotonic()
    sql = """BEGIN;
SET LOCAL max_parallel_workers_per_gather=0;
CREATE TABLE dictionary_source AS TABLE timescale_hits;
CREATE TABLE dictionary_copy AS TABLE dictionary_source;
SET LOCAL analytics.storage_compression='zstd';
SET LOCAL analytics.dictionary_limit_kb=1024;
SELECT analytics.convert_table('dictionary_source','hits_dict_small');
SET LOCAL analytics.dictionary_limit_kb=8192;
SELECT analytics.convert_table('dictionary_copy','hits_dict_large');
COMMIT;
"""
    subprocess.run(psql, input=sql, env=ENV, text=True, check=True)
    return dict(conversion_seconds=time.monotonic()-started,
                dictionary_limits_kb=dict(small=1024,large=8192),
                source='One materialized timescale_hits heap, copied serially before either conversion')


def main():
    normal_driver_scheduling()
    parser = argparse.ArgumentParser()
    parser.add_argument('--prepare',action='store_true')
    args = parser.parse_args()
    path = ROOT/'benchmarks/clickbench/dictionary-cap-partition-0.json'
    preparation = prepare() if args.prepare else None
    persistent = module('persistent','persistent-compare.py')
    sessions = {c:persistent.Postgres('pg_analytics_clickbench') for c in ('small','large')}
    report = dict(scope='1M official partition, dictionary cap A/B, identical row order, persistent backend per codec',
                  timing='Two warmups then six alternating runs; PG EXPLAIN planning plus execution',
                  validation='Timing SQL only; run clickbench-validate.py separately for each table',
                  preparation=preparation, host_start=snapshot(),
                  source_sha256={str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((ROOT/'src').glob('*.rs'))},
                  storage_bytes={}, results=[])
    try:
        for codec, pg in sessions.items():
            pg.query("SET statement_timeout='60s'")
            assert json.loads(pg.query('SELECT analytics.profile_query('+literal(f'SELECT count(*) AS n FROM hits_dict_{codec}')+')'))['rows'] == [{'n':1000000}]
            report['storage_bytes'][codec] = int(pg.query("SELECT sum(octet_length(data)) FROM analytics.segments WHERE table_id=(SELECT id FROM analytics.tables WHERE name="+literal('hits_dict_'+codec)+")"))
        queries = json.loads((ROOT/'benchmarks/clickbench/compatibility-partition-0.json').read_text())['queries']
        for query in queries:
            item = dict(number=query['number'], sql=query['executed_sql'], samples_ms={c:[] for c in sessions})
            def run(codec):
                sql = query['executed_sql'].replace('FROM hits', 'FROM hits_dict_'+codec)
                plan = json.loads(sessions[codec].query('EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM analytics.query('+literal(sql)+')'))[0]
                return plan['Planning Time']+plan['Execution Time']
            for codec in sessions:
                for _ in range(2): run(codec)
            for iteration in range(6):
                for codec in (['small','large'] if iteration%2 else ['large','small']):
                    item['samples_ms'][codec].append(run(codec))
            item['medians_ms'] = {c:statistics.median(s) for c,s in item['samples_ms'].items()}
            item['host_after'] = snapshot()
            report['results'].append(item)
            path.write_text(json.dumps(report,indent=2)+'\n')
            print(item['number'],item['medians_ms'],flush=True)
    finally:
        for pg in sessions.values(): pg.close()


if __name__=='__main__':
    main()
