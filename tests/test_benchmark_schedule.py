import importlib.util
from pathlib import Path
import sys
import unittest

SCRIPTS = Path(__file__).resolve().parents[1] / 'scripts'
sys.path.insert(0, str(SCRIPTS))
spec = importlib.util.spec_from_file_location('persistent_schedule', SCRIPTS / 'clickbench-persistent.py')
harness = importlib.util.module_from_spec(spec)
spec.loader.exec_module(harness)


class ScheduleTests(unittest.TestCase):
    def test_no_other_engine_between_warmup_and_measured_block(self):
        engines = ['pg_analytics', 'timescaledb', 'clickhouse']
        first = []
        for query in range(1, 7):
            schedule = harness.execution_schedule(engines, 3, query, 'engine-blocks')
            self.assertEqual(len(schedule), 15)
            first.append(schedule[0][0])
            for engine in engines:
                positions = [i for i, event in enumerate(schedule) if event[0] == engine]
                self.assertEqual(positions, list(range(positions[0], positions[0] + 5)))
                self.assertEqual([(phase, i) for e, phase, i in schedule if e == engine],
                                 [('warmup', 0), ('warmup', 1), ('sample', 0), ('sample', 1), ('sample', 2)])
        self.assertEqual(first, engines * 2)

    def test_rotated_default_order_is_preserved(self):
        schedule = harness.execution_schedule(['a', 'b', 'c'], 3, 5, 'rotated-samples')
        self.assertEqual([e for e, _, _ in schedule], list('aabbcc' + 'abc' + 'bca' + 'cab'))

    def test_subset_uses_actual_query_number_and_single_engine_works(self):
        self.assertEqual(harness.execution_schedule(['a', 'b', 'c'], 3, 23, 'engine-blocks')[0][0], 'b')
        self.assertEqual(len(harness.execution_schedule(['a'], 6, 43, 'engine-blocks')), 8)


if __name__ == '__main__':
    unittest.main()
