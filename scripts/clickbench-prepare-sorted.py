#!/usr/bin/env python3
"""Create one event-time ordered variant from the validated TimescaleDB rows."""
import hashlib
import json
import subprocess
import time
from benchmark import ROOT, PG_BIN, ENV

psql = [str(PG_BIN/'psql'), '-XAtq', '-v', 'ON_ERROR_STOP=1', '-d', 'pg_analytics_clickbench']
started = time.monotonic()
# CREATE and conversion deliberately reject existing objects. Ordering is fixed
# for all queries, never chosen per query. The original table is preserved.
sql = """BEGIN;
SET LOCAL analytics.storage_compression='zstd';
SET LOCAL work_mem='64MB';
CREATE TABLE sorted_hits_source AS TABLE timescale_hits;
SELECT analytics.convert_table_sorted('sorted_hits_source','hits_sorted',ARRAY['eventtime','searchphrase']);
COMMIT;
"""
result = subprocess.check_output(psql, input=sql, env=ENV, text=True)
report = dict(scope='1M official ClickBench partition zero, optional ordered layout',
              source='Previously validated timescale_hits, all columns and rows',
              keys=['eventtime','searchphrase'], ordering='ASC NULLS LAST, text COLLATE C',
              codec='zstd', preparation_seconds=time.monotonic()-started, output=result,
              source_sha256={str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((ROOT/'src').glob('*.rs'))})
size_sql = "SELECT sum(octet_length(data)) FROM analytics.segments WHERE table_id=(SELECT id FROM analytics.tables WHERE name='hits_sorted')"
report['storage_bytes'] = int(subprocess.check_output(psql+['-c',size_sql],env=ENV,text=True))
(ROOT/'benchmarks/clickbench/load-partition-0-sorted.json').write_text(json.dumps(report,indent=2)+'\n')
print(json.dumps(report,indent=2))
