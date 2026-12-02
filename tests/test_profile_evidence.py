import sys
import unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from profile_evidence import validate_execution_profile


class ProfileEvidenceTests(unittest.TestCase):
    def native(self):
        return {'execution_plan': 'ExactTopCount: certified parallel two-pass count/top-K',
                'exact_top_count': {'used': True, 'passes': 2, 'first_pass_ms': 2.5,
                                    'second_pass_and_rank_ms': 0.0}}

    def test_operator_metrics(self):
        self.assertEqual(validate_execution_profile({'execution_plan': 'ScanExec: metrics=[elapsed_compute=3ms]'}), 'datafusion')

    def test_native_metrics(self):
        self.assertEqual(validate_execution_profile(self.native()), 'exact_top_count')

    def test_missing_or_unknown_evidence_rejected(self):
        for plan in [None, '', 'ScanExec', 'OtherNative: fast']:
            with self.subTest(plan=plan), self.assertRaises(AssertionError):
                validate_execution_profile({'execution_plan': plan})

    def test_native_claim_requires_usage_and_both_passes(self):
        for key, value in [('used', False), ('used', 1), ('passes', 1)]:
            p = self.native()
            p['exact_top_count'][key] = value
            with self.subTest(key=key, value=value), self.assertRaises(AssertionError):
                validate_execution_profile(p)

    def test_native_timing_must_be_finite_and_nonnegative(self):
        for key in ['first_pass_ms', 'second_pass_and_rank_ms']:
            for value in [None, True, -1, float('nan'), float('inf'), '2ms']:
                p = self.native()
                p['exact_top_count'][key] = value
                with self.subTest(key=key, value=value), self.assertRaises(AssertionError):
                    validate_execution_profile(p)


if __name__ == '__main__':
    unittest.main()
