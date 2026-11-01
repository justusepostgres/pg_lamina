#!/usr/bin/env python3
"""Same-session paired filter-pushdown experiment, all 43 ClickBench queries."""
import importlib.util
import argparse
import hashlib
import json
import statistics
from pathlib import Path
from benchmark import ROOT, literal

spec = importlib.util.spec_from_file_location('persistent', Path(__file__).with_name('persistent-compare.py'))
persistent = importlib.util.module_from_spec(spec)
spec.loader.exec_module(persistent)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--batch-size',type=int,default=32768)
    args=parser.parse_args()
    out = ROOT/'benchmarks/clickbench'
    inputs = json.loads((out/'compatibility-partition-0.json').read_text())
    report = dict(scope='1M official partition, persistent backend per query, filter pushdown off/on paired; four measured runs after one warmup per setting',batch_size=args.batch_size,
                  vendor_topk_sha256=hashlib.sha256((ROOT/'vendor/datafusion-physical-plan/src/topk/mod.rs').read_bytes()).hexdigest(),
                  source_sha256={str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((ROOT/'src').glob('*.rs'))}, results=[])
    for entry in inputs['queries']:
        pg = persistent.Postgres('pg_analytics_clickbench')
        item = dict(number=entry['number'], sql=entry['executed_sql'], samples={})
        try:
            pg.query("SET statement_timeout='60s'")
            pg.query('SET analytics.batch_size='+str(args.batch_size))
            sql = entry['executed_sql']
            order = ['off','on'] if entry['number'] % 2 else ['on','off']
            for mode in order:
                pg.query('SET analytics.parquet_filter_pushdown='+mode)
                samples=[]
                for iteration in range(5):
                    profile=json.loads(pg.query('SELECT analytics.profile_query('+literal(sql)+')'))
                    # Original queries with LIMIT/ties need their independent
                    # validation report; do not claim repeated row equality here.
                    if iteration:
                        samples.append({k:v for k,v in profile.items() if k!='rows'})
                item['samples'][mode]=samples
            item['medians_ms']={mode:statistics.median(s['elapsed_ms'] for s in samples) for mode,samples in item['samples'].items()}
            item['status']='executed'
        except Exception as error:
            item.update(status='error',error=str(error))
        finally:
            pg.close()
        report['results'].append(item)
        filename = 'filter-pushdown-partition-0.json' if args.batch_size == 32768 else f'filter-pushdown-partition-0-batch-{args.batch_size}.json'
        (out/filename).write_text(json.dumps(report,indent=2)+'\n')
        print(item['number'], item.get('medians_ms',item.get('error')),flush=True)


if __name__=='__main__':
    main()
