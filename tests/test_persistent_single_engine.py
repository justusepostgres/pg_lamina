"""A binary-only timing run must not touch comparator engines or their data."""
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[1] / 'scripts'
sys.path.insert(0, str(SCRIPTS))
spec = importlib.util.spec_from_file_location('clickbench_persistent', SCRIPTS/'clickbench-persistent.py')
harness = importlib.util.module_from_spec(spec)
spec.loader.exec_module(harness)


class SingleEngineTest(unittest.TestCase):
    def test_binary_screen_never_contacts_comparators(self):
        for policy in ('rotated-samples', 'engine-blocks'):
            with self.subTest(policy=policy):
                self.check_binary_screen(policy)

    def test_three_engine_blocks_keep_profile_outside_samples(self):
        self.check_binary_screen('engine-blocks', ['pg_analytics', 'timescaledb', 'clickhouse'])

    def test_per_execution_host_observations_are_optional_and_paired(self):
        for policy in ('rotated-samples', 'engine-blocks'):
            self.check_binary_screen(policy, observations=True)

    def test_candidate_uses_session_private_functions_and_reports_its_digest(self):
        self.check_binary_screen('engine-blocks', candidate=True)

    def check_binary_screen(self, policy, engines=None, observations=False, candidate=False):
        engines = engines or ['pg_analytics']
        statements = []
        executions = []
        snapshots = []
        def snapshot():
            snapshots.append(len(snapshots))
            return {'observation': snapshots[-1]}

        class Postgres:
            def __init__(self, _database):
                pass

            def query(self, sql):
                statements.append(sql)
                if 'timescale' in sql and 'timescaledb' not in engines:
                    raise AssertionError('comparator PostgreSQL data accessed')
                if sql == 'SELECT count(*) FROM timescale_hits':
                    return '1000000'
                if sql.startswith('EXPLAIN'):
                    executions.append('timescaledb' if 'timescale_hits' in sql else 'pg_analytics')
                    return json.dumps([{'Planning Time': 1, 'Execution Time': 2}])
                if sql.startswith(('SELECT * FROM analytics.query', 'SELECT * FROM pg_temp.query')):
                    return '{"n":1000000}'
                if sql.startswith(('SELECT analytics.profile_query', 'SELECT pg_temp.profile_query')):
                    if 'FROM hits' in sql:
                        executions.append('profile')
                    return '{"rows":[]}'
                if 'pg_settings' in sql:
                    return '{}'
                if 'pg_backend_pid' in sql:
                    return '123'
                return 'test'

            def close(self):
                pass

        class ClickHouse:
            def __init__(self, *_args, **_kwargs):
                self.connection = types.SimpleNamespace(close=lambda: None)

            def query(self, sql):
                if 'clickhouse' not in engines:
                    raise AssertionError('ClickHouse contacted during binary-only screen')
                if sql.startswith('SELECT count(*)'):
                    return {'data': [[1000000]]}
                if sql.startswith('SELECT version()'):
                    return {'data': [['fixture']]}
                if 'system.' in sql:
                    return {'data': []}
                executions.append('clickhouse')
                return {'statistics': {'elapsed': 0.003}, 'data': []}

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root/'.local').mkdir()
            (root/'.local/clickhouse-server.pid').write_text('321')
            out = root/'benchmarks/clickbench'
            for engine in ('postgresql', 'clickhouse'):
                p = out/'upstream'/engine/'queries.sql'
                p.parent.mkdir(parents=True)
                p.write_text('SELECT 1 FROM hits;\n' * 43)
            (out/'compatibility-partition-0.json').write_text(json.dumps({'queries': [
                {'number': n, 'executed_sql': 'SELECT 1 FROM hits'} for n in range(1, 44)]}))
            (root/'vendor').mkdir()
            (root/'vendor/patch-manifest.json').write_text('{}')
            (root/'Cargo.lock').write_text('fixture')
            (root/'pg_analytics.so').write_bytes(b'fixture library')
            candidate_path = root/"candidate's library.so"
            if candidate:
                candidate_path.write_bytes(b'candidate')
            modules = {'persistent': types.SimpleNamespace(Postgres=Postgres),
                       'compare': types.SimpleNamespace(ClickHouse=ClickHouse)}
            with patch.object(harness, 'ROOT', root), \
                 patch.object(harness, 'module', side_effect=lambda name, _: modules[name]), \
                 patch.object(harness, 'snapshot', side_effect=snapshot), \
                 patch.object(harness, 'normal_driver_scheduling'), \
                 patch.object(harness, 'process_scheduling', return_value={}), \
                 patch.object(harness.platform, 'system', return_value='Linux'), \
                 patch.object(harness.subprocess, 'check_output', return_value=str(root)), \
                 patch.object(sys, 'argv', ['benchmark', '--label', 'single', '--queries', '1', '--engines', *engines, '--repeats', '3', '--schedule', policy] + (['--sample-host-observations'] if observations else []) + (['--candidate-library', str(candidate_path)] if candidate else [])):
                harness.main()
            report = json.loads((out/'persistent-partition-0-single.json').read_text())
            if candidate:
                self.assertEqual(report['extension_binary_sha256'], hashlib.sha256(b'candidate').hexdigest())
                self.assertIn("LOAD '" + str(candidate_path.resolve()).replace("'", "''") + "'", statements)
                self.assertEqual(sum(x.startswith('CREATE FUNCTION pg_temp.') for x in statements), 2)
                self.assertFalse(any('analytics.query(' in x or 'analytics.profile_query(' in x for x in statements))
            self.assertEqual(report['results'][0]['samples_ms'], {engine: [3, 3, 3] for engine in engines})
            self.assertEqual(report['results'][0]['status'], 'executed')
            self.assertEqual(report['measured_engines'], engines)
            self.assertEqual(report['schedule'], policy)
            self.assertEqual(report['sample_host_observations'], observations)
            self.assertEqual(len(snapshots), 2 + (10 * len(engines) if observations else 0))
            for index, trace in enumerate(report['results'][0]['execution_trace']):
                self.assertEqual(trace['status'], 'executed')
                if observations:
                    self.assertEqual(trace['host_before']['observation'], 1 + index * 2)
                    self.assertEqual(trace['host_after']['observation'], 2 + index * 2)
                else:
                    self.assertNotIn('host_before', trace)
                    self.assertNotIn('host_after', trace)
            self.assertEqual(len(report['results'][0]['execution_trace']), 5 * len(engines))
            if 'clickhouse' not in engines:
                self.assertNotIn('ch_settings', report)
            self.assertEqual(sum(sql.startswith('EXPLAIN') for sql in statements),
                             10 if 'timescaledb' in engines else 5)
            if len(engines) == 3:
                self.assertEqual(executions, ['pg_analytics'] * 5 + ['profile']
                                 + ['timescaledb'] * 5 + ['clickhouse'] * 5)


if __name__ == '__main__':
    unittest.main()
