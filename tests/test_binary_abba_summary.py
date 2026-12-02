import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location('abba', Path(__file__).resolve().parents[1] / 'scripts/summarize-binary-abba.py')
abba = importlib.util.module_from_spec(spec)
spec.loader.exec_module(abba)


def fixtures():
    reports = []
    for index, mode in enumerate(['baseline', 'candidate', 'candidate', 'baseline']):
        first = index in (0, 1)
        values = [100, 110, 120] if first else [130, 140, 150]
        if mode == 'candidate':
            values = [v / 2 for v in values]
        reports.append({'measurement_block': {'index': index, 'mode': mode},
                        'extension_binary_sha256': 'a' * 64 if mode == 'baseline' else 'b' * 64,
                        'segment_identity_sha256': 'c' * 64, 'pg_settings': {'work_mem': '262144'},
                        'query_memory_mb': 2048, 'expected_rows': 99997497, 'repeats': 3,
                        'measured_engines': ['pg_analytics'], 'query_coverage': 'complete_suite',
                        'results': [{'number': n, 'pg_sql': f'query {n}', 'status': 'executed',
                                     'comparable': n not in (4, 28, 29), 'samples_ms': {'pg_analytics': values[:]}}
                                    for n in range(1, 44)]})
    return reports


class SummaryTest(unittest.TestCase):
    def test_known_medians_and_exclusions(self):
        r = abba.summarize(fixtures(), 'a' * 64, 'b' * 64)
        self.assertEqual(r['candidate_faster_queries'], 40)
        self.assertEqual(r['median_candidate_over_baseline'], 0.5)
        self.assertEqual(r['results'][0]['medians_ms'], {'baseline': 125, 'candidate': 62.5})

    def test_rejects_mixed_experiments(self):
        for key, value in [('extension_binary_sha256', 'wrong'), ('segment_identity_sha256', 'd' * 64),
                           ('pg_settings', {'work_mem': 'different'}), ('query_memory_mb', 4096),
                           ('measurement_block', {'index': 2, 'mode': 'baseline'}), ('measured_engines', ['clickhouse'])]:
            with self.subTest(key=key):
                reports = fixtures()
                reports[2][key] = value
                with self.assertRaises(ValueError):
                    abba.summarize(reports, 'a' * 64, 'b' * 64)

    def test_rejects_incomplete_or_invalid_measurements(self):
        for mutate in [lambda r: r[1]['results'].pop(),
                       lambda r: r[1]['results'][0].update(status='error'),
                       lambda r: r[1]['results'][0].update(pg_sql='changed'),
                       lambda r: r[1]['results'][0]['samples_ms']['pg_analytics'].__setitem__(0, float('nan')),
                       lambda r: r[1]['results'][0]['samples_ms']['pg_analytics'].__setitem__(0, -1)]:
            reports = fixtures()
            mutate(reports)
            with self.assertRaises(ValueError):
                abba.summarize(reports, 'a' * 64, 'b' * 64)


if __name__ == '__main__':
    unittest.main()
