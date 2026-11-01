#!/usr/bin/env python3
"""Paired codecs with identical heap input, converted through the public API."""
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


def module(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(filename))
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


def prepare():
    source = ROOT/'.local/clickbench/hits_0.parquet'
    psql = [str(PG_BIN/'psql'), '-XAtq', '-v', 'ON_ERROR_STOP=1', '-d', 'pg_analytics_clickbench']
    schema = (ROOT/'benchmarks/clickbench/upstream/postgresql/create.sql').read_text()
    subprocess.run(psql, input=schema.replace('CREATE TABLE hits', 'CREATE TABLE codec_source'),
                   env=ENV, text=True, check=True)
    columns = re.findall(r'^\s+(\w+)\s+(\w+)(?:\([^)]*\))?\s', schema, re.M)
    assert len(columns) == 105
    expressions = [f"toDateTime({n}, 'UTC') AS {n}" if t == 'TIMESTAMP' else
                   f'toDate({n}) AS {n}' if t == 'Date' else n for n,t in columns]
    query = 'SELECT '+','.join(expressions)+f" FROM file('{source}', Parquet) FORMAT TSV"
    export = subprocess.Popen([str(ROOT/'.local/bin/clickhouse'), 'local', '--max_threads', '4', '--query', query], stdout=subprocess.PIPE)
    copy = subprocess.run(psql+['-c','COPY codec_source FROM STDIN'], stdin=export.stdout, env=ENV)
    export.stdout.close()
    status = export.wait()
    assert copy.returncode == status == 0, (copy.returncode, status)
    started = time.monotonic()
    # One stable heap order for both codecs, no parallel CTAS and no row reordering.
    sql = """BEGIN;
SET LOCAL max_parallel_workers_per_gather=0;
CREATE TABLE codec_zstd_source AS TABLE codec_source;
SET LOCAL analytics.storage_compression='zstd';
SELECT analytics.convert_table('codec_zstd_source','hits_codec_zstd');
SET LOCAL analytics.storage_compression='lz4';
SELECT analytics.convert_table('codec_source','hits_codec_lz4');
COMMIT;
"""
    subprocess.run(psql, input=sql, env=ENV, text=True, check=True)
    return dict(dataset_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
                conversion_seconds=time.monotonic()-started)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--prepare',action='store_true')
    args = parser.parse_args()
    path = ROOT/'benchmarks/clickbench/codec-partition-0.json'
    preparation = prepare() if args.prepare else None
    persistent = module('persistent','persistent-compare.py')
    sessions = {c:persistent.Postgres('pg_analytics_clickbench') for c in ('zstd','lz4')}
    report = dict(scope='1M official partition, codec A/B, identical row order, persistent backend per codec',
                  timing='Two warmups then six alternating runs; PG EXPLAIN planning plus execution',
                  validation='Timing SQL only; run clickbench-validate.py separately for each table',
                  preparation=preparation,
                  source_sha256={str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((ROOT/'src').glob('*.rs'))},
                  storage_bytes={}, results=[])
    try:
        for codec, pg in sessions.items():
            pg.query("SET statement_timeout='60s'")
            assert json.loads(pg.query('SELECT analytics.profile_query('+literal(f'SELECT count(*) AS n FROM hits_codec_{codec}')+')'))['rows'] == [{'n':1000000}]
            report['storage_bytes'][codec] = int(pg.query("SELECT sum(octet_length(data)) FROM analytics.segments WHERE table_id=(SELECT id FROM analytics.tables WHERE name="+literal('hits_codec_'+codec)+")"))
        queries = json.loads((ROOT/'benchmarks/clickbench/compatibility-partition-0.json').read_text())['queries']
        for query in queries:
            item = dict(number=query['number'], sql=query['executed_sql'], samples_ms={c:[] for c in sessions})
            def run(codec):
                sql = query['executed_sql'].replace('FROM hits', 'FROM hits_codec_'+codec)
                plan = json.loads(sessions[codec].query('EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM analytics.query('+literal(sql)+')'))[0]
                return plan['Planning Time']+plan['Execution Time']
            for codec in sessions:
                for _ in range(2): run(codec)
            for iteration in range(6):
                for codec in (['zstd','lz4'] if iteration%2 else ['lz4','zstd']):
                    item['samples_ms'][codec].append(run(codec))
            item['medians_ms'] = {c:statistics.median(s) for c,s in item['samples_ms'].items()}
            report['results'].append(item)
            path.write_text(json.dumps(report,indent=2)+'\n')
            print(item['number'],item['medians_ms'],flush=True)
    finally:
        for pg in sessions.values(): pg.close()


if __name__=='__main__':
    main()
