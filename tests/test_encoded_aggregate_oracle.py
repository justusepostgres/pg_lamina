import importlib.util
import math
from pathlib import Path
import unittest

spec=importlib.util.spec_from_file_location('oracle',Path(__file__).resolve().parents[1]/'scripts/encoded_aggregate_oracle.py')
oracle=importlib.util.module_from_spec(spec);spec.loader.exec_module(oracle)

class OracleTests(unittest.TestCase):
    def test_measured_one_ulp_difference_and_strict_boundary(self):
        target=1513.4879349030107
        expected=[{'s':7280088,'n':99997497,'a':target}]
        value=target
        for steps in range(4):
            self.assertEqual(oracle.multi_matches([{'s':7280088,'n':99997497,'a':value}],expected),steps<=2)
            value=math.nextafter(value,math.inf)

    def test_integer_mismatch_and_nonfinite_are_never_tolerated(self):
        expected=[{'s':7280088,'n':99997497,'a':1513.4879349030107}]
        for key in ('s','n'):
            for bad in (expected[0][key]+1,float(expected[0][key]),True):
                actual=[dict(expected[0],**{key:bad})]
                self.assertFalse(oracle.multi_matches(actual,expected))
        for bad in (float('nan'),float('inf'),True,None):
            self.assertFalse(oracle.multi_matches([dict(expected[0],a=bad)],expected))
        self.assertFalse(oracle.multi_matches([],expected))
        self.assertFalse(oracle.multi_matches([dict(expected[0],extra=1)],expected))

if __name__=='__main__':unittest.main()
