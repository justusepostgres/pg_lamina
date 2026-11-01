#!/usr/bin/env python3
"""Collect plan and range-read evidence for one fixed ordered table layout."""
import hashlib
import importlib.util
import json
from pathlib import Path
from benchmark import ROOT, literal

spec = importlib.util.spec_from_file_location('persistent', Path(__file__).with_name('persistent-compare.py'))
persistent = importlib.util.module_from_spec(spec)
spec.loader.exec_module(persistent)
inputs = json.loads((ROOT/'benchmarks/clickbench/compatibility-partition-0.json').read_text())['queries']
report = dict(scope='Official 1M partition; structural/IO evidence, not a latency comparison',
              source_sha256={str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((ROOT/'src').glob('*.rs'))}, results=[])
for number in (24,25,27):
    item = dict(number=number, tables={})
    for table in ('hits', 'hits_sorted'):
        pg = persistent.Postgres('pg_analytics_clickbench')
        try:
            pg.query("SET statement_timeout='60s'")
            sql = inputs[number-1]['executed_sql'].rstrip(';').replace('FROM hits','FROM '+table)
            plan = [json.loads(line) for line in pg.query('SELECT * FROM analytics.query('+literal('EXPLAIN '+sql)+')').splitlines()]
            profile = json.loads(pg.query('SELECT analytics.profile_query('+literal(sql)+')'))
            profile.pop('rows')
            item['tables'][table] = dict(sql=sql,plan=plan,profile=profile)
        finally:
            pg.close()
    report['results'].append(item)
    (ROOT/'benchmarks/clickbench/ordered-plan-evidence-partition-0.json').write_text(json.dumps(report,indent=2)+'\n')
    print(number,{table:entry['profile']['read_bytes'] for table,entry in item['tables'].items()},flush=True)
