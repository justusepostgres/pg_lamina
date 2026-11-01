#!/usr/bin/env python3
"""Summarize a complete persistent three-engine report without dropping errors."""
import argparse
import json
import statistics
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument('report', type=Path)
args = parser.parse_args()
report = json.loads(args.report.read_text())
rows = report['results']
assert len(rows) == 43 and {r['number'] for r in rows} == set(range(1, 44)), 'incomplete benchmark'
errors = [r['number'] for r in rows if r['status'] != 'executed']
assert not errors, f'failed queries: {errors}'
comparable = [r for r in rows if r['comparable']]
summary = dict(scope=report['scope'], timing=report['timing'],
               report=args.report.name, analytics_table=report.get('analytics_table'),
               engine_scheduling=report.get('engine_scheduling'),
               completed=len(rows), comparable=len(comparable),
               excluded=[r['number'] for r in rows if not r['comparable']], comparisons={})
for engine in ('timescaledb', 'clickhouse'):
    ratios = [r['medians_ms']['pg_analytics']/r['medians_ms'][engine] for r in comparable]
    summary['comparisons'][engine] = dict(faster_queries=sum(r < 1 for r in ratios),
                                         median_latency_ratio=statistics.median(ratios))
observations = [report.get('host_start', {})] + [r.get('host_after', {}) for r in rows]
loads = [o['non_engine_cpu_percent'] for o in observations if 'non_engine_cpu_percent' in o]
if loads:
    summary['host_observations'] = dict(non_engine_cpu_percent_min=min(loads),
                                        non_engine_cpu_percent_max=max(loads),
                                        note=report.get('host_observation_note'))
summary['sample_spread'] = {
    engine: dict(median_max_to_min_ratio=statistics.median(
        max(r['samples_ms'][engine])/min(r['samples_ms'][engine]) for r in comparable
        if min(r['samples_ms'][engine]) > 0))
    for engine in ('pg_analytics', 'timescaledb', 'clickhouse')
}
output = args.report.with_name(args.report.stem+'-summary.json')
output.write_text(json.dumps(summary, indent=2)+'\n')
print(json.dumps(summary, indent=2))
