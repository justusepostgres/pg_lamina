#!/usr/bin/env python3
"""Attempt every official DataFusion query against the converted PG partition."""
import hashlib
import json
import re
import subprocess
import time
from benchmark import ROOT, PG_BIN, ENV, literal


def main():
    original = (ROOT/'benchmarks/clickbench/upstream/datafusion/queries.sql').read_text().splitlines()
    results = []
    for number, sql in enumerate(original, 1):
        # PG's official schema uses unquoted names (folded to lowercase).
        adapted = re.sub(r'"(\w+)"', lambda m: '"'+m[1].lower()+'"', sql)
        # Upstream DataFusion reads Parquet seconds; conversion preserves SQL timestamps.
        adapted = re.sub(r'to_timestamp_seconds\(("\w+")\)', r'\1', adapted)
        started = time.monotonic()
        completed = subprocess.run(
            [str(PG_BIN/'psql'), '-XAtq', '-v', 'ON_ERROR_STOP=1', '-d', 'pg_analytics_clickbench',
             '-c', "SET statement_timeout='60s'; SELECT analytics.profile_query("+literal(adapted)+')'],
            env=ENV, text=True, capture_output=True)
        result = dict(number=number, original_sql=sql, executed_sql=adapted,
                      wall_seconds=time.monotonic()-started)
        if completed.returncode:
            result.update(status='error', error=completed.stderr.strip())
        else:
            result.update(status='executed_unverified', profile=json.loads(completed.stdout))
        results.append(result)
        print(number, result['status'], round(result['wall_seconds'],3), flush=True)
        report = dict(scope='Official partition zero, 1M rows; compatibility run, not full ClickBench',
                      result_validation='Execution only; independent result comparison pending',
                      source_sha256={str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest()
                                     for p in sorted((ROOT/'src').glob('*.rs'))}, queries=results)
        (ROOT/'benchmarks/clickbench/compatibility-partition-0.json').write_text(json.dumps(report,indent=2)+'\n')


if __name__ == '__main__':
    main()
