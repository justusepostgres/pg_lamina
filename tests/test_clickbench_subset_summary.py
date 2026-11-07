import json
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1]/'scripts/clickbench-summarize.py'


class CoverageTests(unittest.TestCase):
    def summarize(self, requested, completed, coverage=None):
        report = {'scope': 'test fixture', 'timing': 'test fixture', 'results': []}
        if coverage is not None:
            report.update(query_coverage=coverage, requested_queries=requested)
        for n in completed:
            report['results'].append({'number': n, 'status': 'executed', 'comparable': n not in (4, 28, 29),
                'samples_ms': {e: [1, 2, 3] for e in ('pg_analytics', 'timescaledb', 'clickhouse')},
                'medians_ms': {e: 2 for e in ('pg_analytics', 'timescaledb', 'clickhouse')}})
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
