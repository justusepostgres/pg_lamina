import json
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1]/'scripts/clickbench-summarize.py'


class CoverageTests(unittest.TestCase):
    def summarize(self, requested, completed, coverage=None, engines=None):
        report = {'scope': 'test fixture', 'timing': 'test fixture', 'results': []}
        if engines is not None:
            report['measured_engines'] = engines
        else:
            engines = ('pg_analytics', 'timescaledb', 'clickhouse')
        if coverage is not None:
            report.update(query_coverage=coverage, requested_queries=requested)
        for n in completed:
            report['results'].append({'number': n, 'status': 'executed', 'comparable': n not in (4, 28, 29),
                'samples_ms': {e: [1, 2, 3] for e in engines},
                'medians_ms': {e: 2 for e in engines}})
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/'report.json'
            path.write_text(json.dumps(report))
            result = subprocess.run(['python3', str(SCRIPT), str(path)], capture_output=True, text=True)
            return result.returncode, json.loads(result.stdout) if result.returncode == 0 else None

    def test_declared_subset_stays_explicit(self):
        code, summary = self.summarize([2, 21], [2, 21], 'selected_queries_only')
        self.assertEqual(code, 0)
        self.assertEqual(summary['query_coverage'], 'selected_queries_only')
        self.assertEqual(summary['completed'], 2)

    def test_partial_or_duplicate_results_rejected(self):
        for requested, completed, coverage in [([2, 21], [2], 'selected_queries_only'),
                                                ([2, 21], [2, 2], 'selected_queries_only'),
                                                ([2, 21], [2, 21], None),
                                                ([2, 21], [2, 21], 'complete_suite')]:
            self.assertNotEqual(self.summarize(requested, completed, coverage)[0], 0)

    def test_legacy_full_report_remains_complete(self):
        code, summary = self.summarize(None, range(1, 44))
        self.assertEqual(code, 0)
        self.assertEqual(summary['query_coverage'], 'complete_suite')
        self.assertEqual(summary['comparable'], 40)

    def test_two_engine_full_suite_preserves_query_coverage(self):
        code, summary = self.summarize(list(range(1, 44)), range(1, 44),
                                       'complete_suite', ['pg_analytics', 'clickhouse'])
        self.assertEqual(code, 0)
        self.assertEqual(summary['query_coverage'], 'complete_suite')
        self.assertEqual(summary['comparison_coverage'], 'two_engine_comparison')
        self.assertEqual(summary['comparable'], 40)
        self.assertEqual(set(summary['comparisons']), {'clickhouse'})
        self.assertEqual(summary['comparable_sum_of_medians_ms'], {'pg_analytics': 80, 'clickhouse': 80})
        self.assertEqual(summary['comparisons']['clickhouse']['geometric_mean_latency_ratio'], 1)

    def test_two_engine_partial_suite_rejected(self):
        code, _ = self.summarize(list(range(1, 44)), range(1, 43),
                                'complete_suite', ['pg_analytics', 'clickhouse'])
        self.assertNotEqual(code, 0)
