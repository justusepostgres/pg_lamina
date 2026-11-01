#!/usr/bin/env python3
"""Repeat deterministic ClickBench queries under both 256 MiB memory policies."""
import hashlib
import argparse
import re
import importlib.util
import json
import subprocess
from pathlib import Path
from benchmark import ROOT, PG_BIN, ENV, literal
from benchmark_host import normal_driver_scheduling

spec=importlib.util.spec_from_file_location('validation',Path(__file__).with_name('clickbench-validate.py'))
validation=importlib.util.module_from_spec(spec)
spec.loader.exec_module(validation)


def main():
    normal_driver_scheduling()
    parser=argparse.ArgumentParser()
    parser.add_argument("--table",default="hits")
    parser.add_argument('--batch-size',type=int,default=32768)
    parser.add_argument('--repeats',type=int,default=10)
    parser.add_argument('--label',default='')
    parser.add_argument('--query',type=int,choices=[33,40],default=33)
    args=parser.parse_args()
    if not all(c.isalnum() or c in '-_' for c in args.label):
        parser.error('invalid label')
    if not re.fullmatch(r"[a-z_][a-z0-9_]*",args.table):
        parser.error("invalid table")
    out=ROOT/'benchmarks/clickbench'
    original=json.loads((out/'comparison-partition-0.json').read_text())['results'][args.query-1]['pg_sql'].replace('FROM hits', 'FROM '+args.table)
    expected=json.loads((out/'timescale-validation-partition-0.json').read_text())['results'][args.query-1]['expected']
    width=len(expected[0])
    sql='SELECT * FROM ('+validation.deterministic(original,width)+') AS result('+','.join('c'+str(i) for i in range(width))+')'
    report=dict(table=args.table,query=args.query,sql=sql,memory_bytes=256*1024*1024,batch_size=args.batch_size,
                vendor_topk_sha256=hashlib.sha256((ROOT/'vendor/datafusion-physical-plan/src/topk/mod.rs').read_bytes()).hexdigest(),
                vendor_repartition_sha256=hashlib.sha256((ROOT/'vendor/datafusion-physical-plan/src/repartition/mod.rs').read_bytes()).hexdigest(),
                vendor_group_views_sha256=hashlib.sha256((ROOT/'vendor/datafusion-physical-plan/src/aggregates/group_values/multi_group_by/bytes_view.rs').read_bytes()).hexdigest(),
                source_sha256={str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((ROOT/'src').glob('*.rs'))},samples=[])
    for iteration in range(args.repeats):
        for mode in (['off','on'] if iteration%2 else ['on','off']):
            command="SET statement_timeout='60s'; SET analytics.batch_size="+str(args.batch_size)+"; SET analytics.fair_spill_pool="+mode+"; SELECT analytics.profile_query("+literal(sql)+')'
            result=subprocess.run([str(PG_BIN/'psql'),'-XAtq','-v','ON_ERROR_STOP=1','-d','pg_analytics_clickbench','-c',command],env=ENV,text=True,capture_output=True)
            item=dict(iteration=iteration,fair_spill=mode)
            if result.returncode:
                item.update(status='error',error=result.stderr)
            else:
                profile=json.loads(result.stdout)
                rows=[[row['c'+str(i)] for i in range(width)] for row in profile.pop('rows')]
                # The derived table may not preserve order; all ties were resolved
                # inside LIMIT, so exact row multiset membership is required.
                # Numeric formatting (e.g. 1 vs 1.0) must not influence ordering.
                actual=sorted(rows,key=tuple)
                reference=sorted(expected,key=tuple)
                item.update(status='match' if validation.compare.equal(actual,reference) else 'mismatch',profile=profile)
            report['samples'].append(item)
            suffix='-'+args.label if args.label else ''
            (out/f'memory-policy-q{args.query}-batch-{args.batch_size}{suffix}.json').write_text(json.dumps(report,indent=2)+'\n')
            print(iteration,mode,item['status'],item.get('profile',{}).get('elapsed_ms'),flush=True)


if __name__=='__main__':
    main()
