#!/usr/bin/env python3
"""Paired fixed SPI plan reuse; identical analytical data and execution settings."""
import hashlib
import importlib.util
import json
import statistics
from pathlib import Path
from benchmark import ROOT, literal
from benchmark_host import normal_driver_scheduling, snapshot, process_scheduling
normal_driver_scheduling()
spec=importlib.util.spec_from_file_location('persistent',Path(__file__).with_name('persistent-compare.py'))
persistent=importlib.util.module_from_spec(spec)
spec.loader.exec_module(persistent)
sessions={m:persistent.Postgres('pg_analytics_clickbench') for m in ('off','on')}
report=dict(scope='1M hits_dict_large; SPI prepared read plans on/off',
 timing='Two warmups then eight alternating PG planning+execution samples',host_start=snapshot(),
 source_sha256={str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((ROOT/'src').glob('*.rs'))},results=[])
try:
 for mode,pg in sessions.items():
  pg.query("SET statement_timeout='60s'; SET analytics.prepared_reads="+mode)
 report['scheduling']={m:process_scheduling(int(pg.query('SELECT pg_backend_pid()'))) for m,pg in sessions.items()}
 for q in json.loads((ROOT/'benchmarks/clickbench/compatibility-partition-0.json').read_text())['queries']:
  sql=q['executed_sql'].replace('FROM hits','FROM hits_dict_large')
  item=dict(number=q['number'],sql=sql,samples_ms={m:[] for m in sessions})
  def run(mode):
   result=json.loads(sessions[mode].query('EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM analytics.query('+literal(sql)+')'))[0]
   return result['Planning Time']+result['Execution Time']
  for mode in sessions:
   for _ in range(2):run(mode)
  for i in range(8):
   for mode in (['off','on'] if i%2 else ['on','off']):item['samples_ms'][mode].append(run(mode))
  item['medians_ms']={m:statistics.median(s) for m,s in item['samples_ms'].items()}
  item['profiles']={}
  for mode,pg in sessions.items():
   profile=json.loads(pg.query('SELECT analytics.profile_query('+literal(sql)+')'))
   profile.pop('rows')
   item['profiles'][mode]=profile
  item['host_after']=snapshot()
  report['results'].append(item)
  (ROOT/'benchmarks/clickbench/prepared-reads-partition-0.json').write_text(json.dumps(report,indent=2)+'\n')
  print(item['number'],item['medians_ms'],flush=True)
finally:
 for pg in sessions.values():pg.close()
