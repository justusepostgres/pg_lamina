#!/usr/bin/env python3
"""Paired regex execution with fixed storage, SQL and memory settings."""
import hashlib
import importlib.util
import json
import statistics
from pathlib import Path
from benchmark import ROOT, literal
from benchmark_host import normal_driver_scheduling, snapshot, process_scheduling

normal_driver_scheduling()
spec = importlib.util.spec_from_file_location('persistent', Path(__file__).with_name('persistent-compare.py'))
persistent = importlib.util.module_from_spec(spec)
spec.loader.exec_module(persistent)
queries = json.loads((ROOT/'benchmarks/clickbench/compatibility-partition-0.json').read_text())['queries']
q29 = queries[28]['executed_sql']
report = dict(scope='1M rows, regex reuse on/off, same storage and SQL; not full ClickBench',
              timing='Two warmups then eight alternating PG planning+execution samples',
              source_sha256={str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((ROOT/'src').glob('*.rs'))},
              host_start=snapshot(), results=[])
sessions = {mode:persistent.Postgres('pg_analytics_clickbench') for mode in ('off','on')}
try:
    for mode, pg in sessions.items():
        pg.query("SET statement_timeout='60s'; SET analytics.regex_reuse="+mode)
    report['scheduling'] = {m:process_scheduling(int(pg.query('SELECT pg_backend_pid()'))) for m,pg in sessions.items()}
    for table in ('hits','hits_dict_large'):
        cases = dict(q29=q29.replace('FROM hits','FROM '+table),
            q29_dotall=q29.replace("'^https", "'(?s)^https").replace('FROM hits','FROM '+table),
            unique_strings=f"SELECT sum(length(regexp_replace(concat(referer, CAST(watchid AS VARCHAR)), 'https?', 'HTTP'))) AS n FROM {table}",
            cheap_pattern=f"SELECT sum(length(regexp_replace(referer, 'a', 'b'))) AS n FROM {table}")
        for case, sql in cases.items():
            item = dict(table=table,case=case,sql=sql,samples_ms={m:[] for m in sessions})
            outputs = {m:pg.query('SELECT * FROM analytics.query('+literal(sql)+')') for m,pg in sessions.items()}
            assert outputs['on'] == outputs['off'], (table,case,outputs)
            item['output_match'] = True
            def run(mode):
                result = json.loads(sessions[mode].query('EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM analytics.query('+literal(sql)+')'))[0]
                return result['Planning Time']+result['Execution Time']
            for mode in sessions:
                for _ in range(2): run(mode)
            for i in range(8):
                for mode in (['off','on'] if i%2 else ['on','off']):
                    item['samples_ms'][mode].append(run(mode))
            item['medians_ms'] = {m:statistics.median(s) for m,s in item['samples_ms'].items()}
            item['host_after'] = snapshot()
            report['results'].append(item)
            (ROOT/'benchmarks/clickbench/regex-reuse-partition-0.json').write_text(json.dumps(report,indent=2)+'\n')
            print(table,case,item['medians_ms'],flush=True)
finally:
    for pg in sessions.values(): pg.close()
