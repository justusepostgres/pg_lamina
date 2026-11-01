#!/usr/bin/env python3
"""Load official partition zero into a new dedicated PG database, then convert it."""
import hashlib
import json
import re
import subprocess
import time
from benchmark import ROOT, PG_BIN, ENV

DB = 'pg_analytics_clickbench'
SOURCE = ROOT / '.local/clickbench/hits_0.parquet'
UPSTREAM = ROOT / 'benchmarks/clickbench/upstream'


def main():
    # createdb deliberately fails if this database already exists.
    subprocess.run([str(PG_BIN/'createdb'), DB], env=ENV, check=True)
    psql = [str(PG_BIN/'psql'), '-XAtq', '-v', 'ON_ERROR_STOP=1', '-d', DB]
    schema = (UPSTREAM/'postgresql/create.sql').read_text()
    subprocess.run(psql, input='CREATE EXTENSION pg_analytics;\n'+schema,
                   env=ENV, text=True, check=True)
    columns = re.findall(r'^\s+(\w+)\s+(\w+)(?:\([^)]*\))?\s', schema, re.M)
    assert len(columns) == 105, f'unexpected schema width: {len(columns)}'
    expressions = []
    for name, ty in columns:
        if ty == 'TIMESTAMP':
            expressions.append(f"toDateTime({name}, 'UTC') AS {name}")
        elif ty == 'Date':
            expressions.append(f'toDate({name}) AS {name}')
        else:
            expressions.append(name)
    query = 'SELECT '+','.join(expressions)+f" FROM file('{SOURCE}', Parquet) FORMAT TSV"
    started = time.monotonic()
    export = subprocess.Popen([str(ROOT/'.local/bin/clickhouse'), 'local', '--max_threads', '4', '--query', query], stdout=subprocess.PIPE)
    copy = subprocess.run(psql+['-c', 'COPY hits FROM STDIN'], stdin=export.stdout, env=ENV)
    export.stdout.close()
    export_status = export.wait()
    if copy.returncode or export_status:
        raise RuntimeError(f'load failed: copy={copy.returncode}, export={export_status}')
    load_seconds = time.monotonic()-started
    started = time.monotonic()
    rows = subprocess.check_output(psql+['-c', "SELECT analytics.convert_table('hits','hits')"], env=ENV, text=True).strip()
    report = dict(dataset_url='https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_0.parquet',
                  sha256=hashlib.sha256(SOURCE.read_bytes()).hexdigest(), bytes=SOURCE.stat().st_size,
                  rows=int(rows), columns=len(columns), load_seconds=load_seconds,
                  conversion_seconds=time.monotonic()-started,
                  scope='Official partition zero only; not full ClickBench',
                  timestamp_mapping='Parquet epoch seconds to UTC naive PostgreSQL timestamp',
                  date_mapping='Parquet epoch days to PostgreSQL date')
    (ROOT/'benchmarks/clickbench/load-partition-0.json').write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps(report,indent=2))


if __name__ == '__main__':
    main()
