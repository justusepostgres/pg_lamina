import copy
import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location(
    'read_context_summary', Path(__file__).resolve().parents[1] / 'scripts/summarize-read-contexts.py')
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def fixture():
    samples = []
    for repeat in range(3):
        for context, scale in [('isolated_warm', 1), ('comparator_primed', 2)]:
            samples.append({
                'repeat': repeat, 'context': context,
                'profile': {'elapsed_ms': 100 * scale, 'read_service_ms': 80 * scale,
                            'read_bytes': 1000, 'read_requests': 2},
                'postgres_buffers': [{'Execution Time': 1000 * scale,
                    'Plan': {'Shared I/O Read Time': 300 * scale,
                             'Shared Read Blocks': 20, 'Shared Hit Blocks': 10,
                             'Plans': [{'Shared I/O Read Time': 300 * scale}]}}],
            })
    return {'status': 'passed', 'pg_settings': {'track_io_timing': 'on'},
            'binary_sha256': 'fixture', 'segment_identity_sha256': 'fixture',
            'results': [{'number': 32, 'read_contexts': samples}]}


class ReadContextSummaryTests(unittest.TestCase):
    def test_separate_executions_and_nested_counters(self):
        result = module.summarize(fixture())['results'][0]
        warm = result['context_medians']['isolated_warm']
        self.assertEqual(warm['profile_read_service_fraction'], .8)
        self.assertEqual(warm['explain_shared_io_fraction'], .3)
        self.assertEqual(result['paired_primed_to_warm_ratios']['profile_elapsed_ms'], [2, 2, 2])

    def test_incomplete_failed_or_duplicate_evidence_is_rejected(self):
        for change in ('failed', 'partial', 'duplicate', 'io_off'):
            with self.subTest(change=change):
                report = fixture()
                if change == 'failed': report['status'] = 'failed'
                if change == 'partial': report['results'][0]['read_contexts'].pop()
                if change == 'duplicate': report['results'][0]['read_contexts'].append(
                    copy.deepcopy(report['results'][0]['read_contexts'][0]))
                if change == 'io_off': report['pg_settings']['track_io_timing'] = 'off'
                with self.assertRaises(ValueError): module.summarize(report)

    def test_nonfinite_and_invalid_timings_are_rejected(self):
        for value in (float('nan'), float('inf'), -1, 0, True):
            with self.subTest(value=value):
                report = fixture()
                report['results'][0]['read_contexts'][0]['profile']['elapsed_ms'] = value
                with self.assertRaises(ValueError): module.summarize(report)


if __name__ == '__main__':
    unittest.main()
