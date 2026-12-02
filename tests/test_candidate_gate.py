import importlib.util,json,unittest,hashlib,io,tarfile,tempfile
from pathlib import Path
spec=importlib.util.spec_from_file_location('gate',Path(__file__).resolve().parents[1]/'scripts/cloud/candidate_gate.py')
gate=importlib.util.module_from_spec(spec);spec.loader.exec_module(gate)
class GateTests(unittest.TestCase):
    def report(self):
        return {'expected_rows':99997497,'extension_binary_sha256':'baseline','results':[{'number':i,'status':'executed'} for i in range(1,44)]}
    def check(self,state,report=None,installed='baseline'):
        return gate.ready_evidence(state,json.dumps(report or self.report()).encode(),installed,'baseline')
    def test_live_process_always_blocks(self):
        for state in ['R','S','D','T']:
            with self.subTest(state=state),self.assertRaises(RuntimeError):self.check(state)
    def test_stale_or_failed_run_does_not_authorize_upgrade(self):
        report=self.report();report['results'].pop()
        for state in [None,'Z']:
            with self.subTest(state=state),self.assertRaises(RuntimeError):self.check(state,report)
    def test_duplicate_query_or_unfinished_status_blocks(self):
        report=self.report();report['results'][-1]['number']=1
        with self.assertRaises(RuntimeError):self.check('Z',report)
        report=self.report();report['results'][-1]['status']='running'
        with self.assertRaises(RuntimeError):self.check('Z',report)
    def test_wrong_binary_or_dataset_blocks(self):
        with self.assertRaises(RuntimeError):self.check('Z',installed='candidate')
        report=self.report();report['expected_rows']=1000000
        with self.assertRaises(RuntimeError):self.check('Z',report)
    def test_terminal_complete_run_preserves_errors(self):
        report=self.report();report['results'][32]['status']='error'
        for state in [None,'Z']:
            result=self.check(state,report);self.assertEqual(result['baseline_errors'],[33])
class ExtractionTests(unittest.TestCase):
    def test_valid_regular_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp);data=b'valid source';member=tarfile.TarInfo('src/lib.rs');member.size=len(data)
            with tarfile.open(path/'source.tar','w') as tar:tar.addfile(member,io.BytesIO(data))
            gate.extract_sources(path/'source.tar',path/'output',{'src/lib.rs':hashlib.sha256(data).hexdigest()})
            self.assertEqual((path/'output/src/lib.rs').read_bytes(),data)
    def test_link_traversal_and_wrong_hash_rejected(self):
        for kind in ['link','traversal','hash']:
            with self.subTest(kind=kind),tempfile.TemporaryDirectory() as tmp:
                path=Path(tmp);name='../escape' if kind=='traversal' else 'src/lib.rs';member=tarfile.TarInfo(name);data=b'code'
                if kind=='link':member.type=tarfile.SYMTYPE;member.linkname='/etc/passwd'
                else:member.size=len(data)
                with tarfile.open(path/'source.tar','w') as tar:tar.addfile(member,io.BytesIO(data))
                expected='wrong' if kind=='hash' else hashlib.sha256(data).hexdigest()
                with self.assertRaises(RuntimeError):gate.extract_sources(path/'source.tar',path/'output',{name:expected})
if __name__=='__main__':unittest.main()
