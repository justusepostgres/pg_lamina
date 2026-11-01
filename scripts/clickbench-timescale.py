#!/usr/bin/env python3
"""Load TimescaleDB and measure the official ClickBench PostgreSQL dialect."""
import argparse
import importlib.util
import json
import re
import statistics
import subprocess
import time
from pathlib import Path

spec = importlib.util.spec_from_file_location('compare', Path(__file__).with_name('clickbench-compare.py'))
compare = importlib.util.module_from_spec(spec)
spec.loader.exec_module(compare)
pg, ROOT, OUT = compare.pg, compare.ROOT, compare.OUT


def prepare():
    schema = (OUT/'upstream/postgresql/create.sql').read_text()
    pg('CREATE EXTENSION IF NOT EXISTS timescaledb; '+schema.replace('CREATE TABLE hits','CREATE TABLE timescale_hits'))
    pg("SELECT create_hypertable('timescale_hits', by_range('eventtime', INTERVAL '6 hours'))")
    columns = re.findall(r'^\s+(\w+)\s+(\w+)(?:\([^)]*\))?\s',schema,re.M)
    assert len(columns) == 105
    expressions = [f"toDateTime({name},'UTC') AS {name}" if ty=='TIMESTAMP'
                   else f'toDate({name}) AS {name}' if ty=='Date' else name for name,ty in columns]
    query = 'SELECT '+','.join(expressions)+f" FROM file('{ROOT}/.local/clickbench/hits_0.parquet',Parquet) FORMAT TSV"
    started = time.monotonic()
    export = subprocess.Popen([str(ROOT/'.local/bin/clickhouse'),'local','--max_threads','4','--query',query],stdout=subprocess.PIPE)
    copy = subprocess.run([str(compare.PG_BIN/'psql'),'-XAtq','-v','ON_ERROR_STOP=1','-d','pg_analytics_clickbench','-c','COPY timescale_hits FROM STDIN'],env=compare.ENV,stdin=export.stdout)
    export.stdout.close()
    status = export.wait()
    if copy.returncode or status:
        raise RuntimeError('Timescale load failed')
    pg("ALTER TABLE timescale_hits SET (timescaledb.compress,timescaledb.compress_segmentby='counterid',timescaledb.compress_orderby='eventtime,userid')")
    pg("SELECT compress_chunk(c) FROM show_chunks('timescale_hits') c")
    # VACUUM must run outside the multi-command transaction used by pg().
    subprocess.run([str(compare.PG_BIN/'psql'),'-XAtq','-v','ON_ERROR_STOP=1','-d','pg_analytics_clickbench','-c','VACUUM ANALYZE timescale_hits'],env=compare.ENV,check=True)
    return time.monotonic()-started


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--prepare',action='store_true')
    parser.add_argument('--repeats',type=int,default=3)
    args = parser.parse_args()
    setup_seconds = prepare() if args.prepare else None
    assert pg('SELECT count(*) FROM timescale_hits') == '1000000'
    queries = (OUT/'upstream/postgresql/queries.sql').read_text().splitlines()
    report = dict(scope='Official partition zero, 1M rows only',
                  version=pg("SELECT extversion FROM pg_extension WHERE extname='timescaledb'"),
                  layout='6-hour eventtime chunks; segmentby counterid; orderby eventtime,userid; all chunks compressed',
                  setup_seconds=setup_seconds,repeats=args.repeats,
                  timing='Fresh backend PG planning+execution; one warmup then measured repetitions',
                  validation='Query execution only; independent result checks pending',results=[])
    for number,sql in enumerate(queries,1):
        sql=sql.rstrip(';').replace('FROM hits','FROM timescale_hits')
        item=dict(number=number,sql=sql)
        try:
            # row_to_json on a composite retains distinct column positions even
            # when SELECT contains repeated default names such as sum().
            rows=pg('SELECT row_to_json(result) FROM ('+sql+') result')
            samples=[]
            for iteration in range(args.repeats+1):
                plan=json.loads(pg('EXPLAIN (ANALYZE, FORMAT JSON) '+sql))[0]
                if iteration:
                    samples.append(plan['Planning Time']+plan['Execution Time'])
            item.update(status='executed_unverified',rows_json_text=rows,samples_ms=samples,
                        median_ms=statistics.median(samples),plan=plan)
        except Exception as error:
            item.update(status='error',error=str(error))
        report['results'].append(item)
        (OUT/'timescale-partition-0.json').write_text(json.dumps(report,indent=2)+'\n')
        print(number,item['status'],item.get('median_ms',item.get('error','')[:120]),flush=True)


if __name__ == '__main__':
    main()
