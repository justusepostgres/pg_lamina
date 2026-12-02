#!/usr/bin/env python3
"""Summarize a persistent comparison without dropping errors or missing queries."""
import argparse
import json
import statistics
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument('report', type=Path)
args = parser.parse_args()
report = json.loads(args.report.read_text())
rows = report['results']
coverage = report.get('query_coverage', 'complete_suite')
assert coverage in ('complete_suite', 'selected_queries_only'), 'invalid query coverage'
expected = report.get('requested_queries', list(range(1, 44)))
assert expected and len(set(expected)) == len(expected) and all(type(n) is int and 1 <= n <= 43 for n in expected)
if coverage == 'complete_suite':
    assert set(expected) == set(range(1, 44)), 'incomplete suite request'
else:
    assert len(expected) < 43, 'incorrect subset label'
assert len(rows) == len(expected) and {r['number'] for r in rows} == set(expected), 'incomplete benchmark'
errors = [r['number'] for r in rows if r['status'] != 'executed']
assert not errors, f'failed queries: {errors}'
comparable = [r for r in rows if r['comparable']]
engines = report.get('measured_engines', ['pg_analytics', 'timescaledb', 'clickhouse'])
assert len(set(engines))==len(engines) and 'pg_analytics' in engines and len(engines)>=2
assert set(engines)<= {'pg_analytics','timescaledb','clickhouse'}
assert all(set(r['medians_ms'])==set(r['samples_ms'])==set(engines) for r in rows), 'inconsistent engine coverage'
summary = dict(scope=report['scope'], timing=report['timing'],
               schedule=report.get('schedule', 'unspecified_in_report'),
               cache_scope=report.get('cache_scope'),
               query_coverage=coverage, requested_queries=expected,
               measured_engines=engines,
               comparison_coverage='all_three_engines' if len(engines)==3 else 'two_engine_comparison',
               report=args.report.name, analytics_table=report.get('analytics_table'),
               engine_scheduling=report.get('engine_scheduling'),
               completed=len(rows), comparable=len(comparable),
               excluded=[r['number'] for r in rows if not r['comparable']], comparisons={})
summary['comparable_sum_of_medians_ms'] = {
    engine: sum(r['medians_ms'][engine] for r in comparable) for engine in engines
}
for engine in (e for e in engines if e != 'pg_analytics'):
    ratios = [r['medians_ms']['pg_analytics']/r['medians_ms'][engine] for r in comparable]
    summary['comparisons'][engine] = dict(faster_queries=sum(r < 1 for r in ratios),
                                         median_latency_ratio=statistics.median(ratios),
                                         geometric_mean_latency_ratio=statistics.geometric_mean(ratios) if all(r > 0 for r in ratios) else None)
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
    for engine in engines
}
output = args.report.with_name(args.report.stem+'-summary.json')
output.write_text(json.dumps(summary, indent=2)+'\n')
print(json.dumps(summary, indent=2))
