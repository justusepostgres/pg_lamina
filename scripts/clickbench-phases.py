#!/usr/bin/env python3
"""Collect warm phase timings separately from comparative benchmark results."""
import hashlib
import importlib.util
import json
import statistics
from pathlib import Path
from benchmark import ROOT, literal
from benchmark_host import normal_driver_scheduling, snapshot
normal_driver_scheduling()
spec=importlib.util.spec_from_file_location('persistent',Path(__file__).with_name('persistent-compare.py'))
persistent=importlib.util.module_from_spec(spec)
spec.loader.exec_module(persistent)
pg=persistent.Postgres('pg_analytics_clickbench')
report=dict(scope='1M hits_dict_large; warm profiles, no external engine comparison',host_start=snapshot(),
 source_sha256={str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((ROOT/'src').glob('*.rs'))},results=[])
try:
 for q in json.loads((ROOT/'benchmarks/clickbench/compatibility-partition-0.json').read_text())['queries']:
  sql=q['executed_sql'].replace('FROM hits','FROM hits_dict_large')
  command='SELECT analytics.profile_query('+literal(sql)+')'
  pg.query(command)
  samples=[json.loads(pg.query(command)) for _ in range(5)]
  item=dict(number=q['number'],sql=sql,elapsed_ms=statistics.median(x['elapsed_ms'] for x in samples),
    phases_ms={key:statistics.median(x['phases_ms'][key] for x in samples) for key in samples[0]['phases_ms']},
    read_bytes=samples[0]['read_bytes'],read_requests=samples[0]['read_requests'])
  report['results'].append(item)
  print(item,flush=True)
  (ROOT/'benchmarks/clickbench/phases-regex-reuse-partition-0.json').write_text(json.dumps(report,indent=2)+'\n')
finally:
 pg.close()
