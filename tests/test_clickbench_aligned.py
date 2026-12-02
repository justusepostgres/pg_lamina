import json
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from clickbench_aligned import statement, validation_statements, verify


class AlignedComparisonTest(unittest.TestCase):
    def test_deterministic_variants_validate_the_queries_that_were_timed(self):
        for number in (4, 28, 29):
            timed = {'pg': statement(number, 'converted'),
                     'ch': statement(number, 'db.converted', clickhouse=True),
                     'timescaledb': statement(number, 'timescale_hits')}
            self.assertEqual(validation_statements(number, timed, 'old PG', 'old CH', 'converted', []),
                             (timed['pg'], timed['ch'], timed['timescaledb']))

    def test_wide_row_check_preserves_source_columns_and_tie_order(self):
        sql = 'SELECT * FROM phrase_hits ORDER BY 1,2 LIMIT 10'
        native = sql.replace('FROM phrase_hits', 'FROM db.phrase_hits')
        pg, ch, ts = validation_statements(24, {}, sql, native, 'converted', ['z', 'a"b'])
        self.assertEqual(pg, 'SELECT "z","a""b" FROM converted ORDER BY 1,2 LIMIT 10')
        self.assertEqual(ch, 'SELECT * FROM db.converted ORDER BY 1,2 LIMIT 10')
        self.assertEqual(ts, pg.replace('FROM converted', 'FROM timescale_hits'))

    def check(self, reference, analytical, timescale):
        pg, ch = Mock(), Mock()
        ch.query.return_value = {'data': reference}
        pg.query.side_effect = [json.dumps({'rows': analytical}),
                                '\n'.join(map(json.dumps, timescale))]
        return verify(pg, ch, 'SELECT a', 'SELECT b', 'SELECT c')

    def test_only_the_average_uses_float_tolerance(self):
        row = {'k': 'é', 'l': 1e18, 'c': 10000000000000000}
        observed = dict(row, l=row['l'] + 4096)
        self.assertEqual(self.check([row], [observed], [row])['rows'], [row])
        with self.assertRaisesRegex(ValueError, 'column c'):
            self.check([row], [dict(row, c=row['c']+1)], [row])
        with self.assertRaisesRegex(ValueError, 'column k'):
            self.check([row], [row], [dict(row, k='e')])

    def test_two_engine_verification_checks_only_timed_engines(self):
        pg, ch = Mock(), Mock()
        pg.query.return_value = json.dumps({'rows': [{'l': 2.5}]})
        ch.query.return_value = {'data': [{'l': 2.5}]}
        result = verify(pg, ch, 'SELECT a', None, 'SELECT c')
        self.assertEqual(result['checked_engines'], ['pg_analytics', 'clickhouse'])
        pg.query.assert_called_once()

    def test_empty_or_truncated_results_do_not_qualify(self):
        with self.assertRaisesRegex(ValueError, 'empty reference'):
            self.check([], [], [])
        with self.assertRaisesRegex(ValueError, 'returned 0 rows'):
            self.check([{'l': 1}], [{'l': 1}], [])
