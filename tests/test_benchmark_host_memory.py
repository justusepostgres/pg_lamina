import importlib.util
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location(
    'benchmark_host', Path(__file__).resolve().parents[1]/'scripts/benchmark_host.py')
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class HostMemoryTests(unittest.TestCase):
    def test_units_unlimited_cap_and_missing_process(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root/'42').mkdir()
            (root/'42/status').write_text('Name: private-name\nVmRSS: 100 kB\nRssAnon: 60 kB\nRssFile: 40 kB\n')
            (root/'memory.max').write_text('max\n')
            (root/'memory.current').write_text('8192\n')
            (root/'memory.events').write_text('oom 0\noom_kill 0\n')
            result = module.linux_memory_observation([(42, 'postgres'), (43, 'clickhouse')], root, root)
            self.assertEqual(result['engine_process_memory'], [{
                'pid': 42, 'engine': 'postgres', 'VmRSS_bytes': 102400,
                'RssAnon_bytes': 61440, 'RssFile_bytes': 40960}])
            self.assertEqual(result['visible_cgroup_memory']['memory.max'], 'max')
            self.assertEqual(result['visible_cgroup_memory']['memory.current'], 8192)
            self.assertNotIn('private-name', str(result))

    def test_missing_and_malformed_cgroups_do_not_break_benchmark(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root/'memory.current').write_text('unavailable')
            (root/'memory.events').write_text('bad row fields')
            result = module.linux_memory_observation([], root, root)
            self.assertNotIn('visible_cgroup_memory', result)


if __name__ == '__main__':
    unittest.main()
