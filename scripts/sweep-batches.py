#!/usr/bin/env python3
"""Measure vector batch sizes on the existing dataset without changing storage."""
import json
import statistics
import argparse
from benchmark import ROOT, sql, literal

queries = {
    'nullable_aggregate': 'SELECT count(nullable) AS n, sum(nullable) AS total FROM events',
    'filtered_group': 'SELECT region, sum(amount) AS total FROM events WHERE tenant < 100 GROUP BY region ORDER BY region',
    'group_1000_keys': 'SELECT tenant, sum(amount) AS total FROM events GROUP BY tenant ORDER BY tenant',
    'text_filter': "SELECT count(*) AS n FROM events WHERE payload LIKE '%abc%'",
    'group_100k_keys': 'SELECT id % 100000 AS k, sum(amount) AS total FROM events GROUP BY k ORDER BY total DESC,k LIMIT 100',
}
parser = argparse.ArgumentParser()
parser.add_argument('--pushdown', action='store_true', help='compare decoder filter pushdown at batch size 32768')
args = parser.parse_args()
configurations = {str(n): f'SET analytics.batch_size={n}; ' for n in (8192, 32768, 131072)}
if args.pushdown:
    configurations = {mode: f'SET analytics.batch_size=32768; SET analytics.parquet_filter_pushdown={mode}; ' for mode in ('off', 'on')}
results = []
for name, query in queries.items():
    samples = {size: [] for size in configurations}
    expected = None
    for repetition in range(6):
        sizes = list(samples)
        sizes = sizes[repetition % len(sizes):] + sizes[:repetition % len(sizes)]
        for size in sizes:
            profile = json.loads(sql(configurations[size] + f'SELECT analytics.profile_query({literal(query)})'))
            rows = profile.pop('rows')
            if expected is None:
                expected = rows
            assert rows == expected, (name, size)
            if repetition:
                samples[size].append(profile)
    for size, values in samples.items():
        result = dict(query=name, configuration=size, settings=configurations[size],
                      median_ms=statistics.median(v['elapsed_ms'] for v in values),
                      execution_ms=statistics.median(v['phases_ms']['execute'] for v in values),
                      samples=values)
        results.append(result)
        print(name, size, result['median_ms'], result['execution_ms'], flush=True)
filename = 'pushdown-sweep-5000000.json' if args.pushdown else 'batch-sweep-5000000.json'
(ROOT/'benchmarks'/filename).write_text(json.dumps(results,indent=2)+'\n')
