import sys
import unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
from selection_oracle import normalize_rows

class OracleTests(unittest.TestCase):
    def test_type_aware_formats_and_order_preserved(self):
        rows=[['2013-07-01 20:01:09','2013-07-01 20:01:09','2.5',9], [None,'x',None,8]]
        meta=[{'type':'DateTime'}, {'type':'String'}, {'type':'Nullable(Float64)'}, {'type':'Int64'}]
        self.assertEqual(normalize_rows(rows,meta),[['2013-07-01T20:01:09','2013-07-01 20:01:09',2.5,9],[None,'x',None,8]])
        self.assertEqual(rows[0][0],'2013-07-01 20:01:09')
    def test_precise_timestamps_and_dates(self):
        self.assertEqual(normalize_rows([['2013-07-01 20:01:09.123456','2013-07-01']],
            [{'type':'DateTime64(6)'},{'type':'Date'}]),[['2013-07-01T20:01:09.123456','2013-07-01']])
    def test_width_mismatch_rejected(self):
        with self.assertRaises(ValueError):normalize_rows([[1,2]],[{'type':'Int64'}])

if __name__=='__main__':unittest.main()
