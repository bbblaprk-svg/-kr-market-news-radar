import sqlite3, tempfile, unittest
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from .result_recovery import recovered_cycle, save_daily, load_daily

NOW=datetime.fromisoformat('2026-12-08T23:20:00+09:00')
AT='2026-12-08T19:59:00+09:00'

def payload(**overrides):
    return dict(dict(scope='ZERO_BASE_ALL_KIS_ROWS_READONLY_V17',entry_eligible=False,coverage_status='READY',generated_at=AT,reference_date='2026-12-08',evaluated_codes=['005930'],candidates=[]),**overrides)

class RecoveryTests(unittest.TestCase):
    def test_cycle_reference_never_live(self):
        row=dict(market='KRX',at=AT,status='READY',payload=dict(status='READY',scan_at=AT,rows_scanned=2378))
        calls=[]
        def records(*args):calls.append(args);return {'rows':[row]}
        ops=SimpleNamespace(store=SimpleNamespace(records=records),runtime={})
        z=recovered_cycle(ops,'KRX',NOW)
        self.assertEqual(z['status'],'REFERENCE_ONLY');self.assertFalse(z['entry_eligible']);self.assertEqual(z['metadata']['rows_scanned'],2378)
        self.assertEqual(calls,[('cycles','KRX',1,0)]);self.assertEqual(ops.runtime,{})
        self.assertIsNone(recovered_cycle(ops,'NXT',NOW))
        row['at']='2026-12-09T00:00:00+09:00';self.assertIsNone(recovered_cycle(ops,'KRX',NOW))
    def test_cycle_missing_and_mismatched_clock(self):
        self.assertIsNone(recovered_cycle(SimpleNamespace(),'KRX',NOW))
        row=dict(market='KRX',at=AT,status='READY',payload=dict(status='READY',scan_at='2026-12-08T19:58:00+09:00'))
        self.assertIsNone(recovered_cycle(SimpleNamespace(store=SimpleNamespace(records=lambda *a:{'rows':[row]})),'KRX',NOW))
    def test_save_reload_and_retain(self):
        with tempfile.TemporaryDirectory() as d:
            ops=SimpleNamespace(store=SimpleNamespace(path=Path(d)/'operations.sqlite3'))
            self.assertEqual(save_daily(ops,payload(),NOW),'SAVED_LOCAL_REFERENCE')
            self.assertEqual(load_daily(ops,NOW),payload())
            self.assertEqual(save_daily(ops,payload(evaluated_codes=[]),NOW),'NOT_SAVED_UNVERIFIED')
            self.assertEqual(save_daily(ops,payload(coverage_status='PARTIAL_VERIFIED'),NOW),'RETAINED_PRIOR_REFERENCE')
            self.assertEqual(load_daily(ops,NOW),payload())
            self.assertFalse(list(Path(d).glob('.v17-reference-*')))
    def test_reject_future_wrong_venue_live_and_corrupt(self):
        with tempfile.TemporaryDirectory() as d:
            ops=SimpleNamespace(store=SimpleNamespace(path=Path(d)/'operations.sqlite3'))
            for z in [payload(generated_at='2026-12-09T00:00:00+09:00'),payload(entry_eligible=True),payload(candidates=[dict(venue='NXT',signal_reference_date='2026-12-08')]),payload(candidates=[dict(venue='KRX',signal_reference_date='2026-12-07')])]:
                self.assertEqual(save_daily(ops,z,NOW),'NOT_SAVED_UNVERIFIED')
            (Path(d)/'v17_completed_daily_reference_v1.json').write_text('{corrupt')
            self.assertIsNone(load_daily(ops,NOW))
    def test_real_sqlite_cycle_survives_reopen(self):
        import ast,json
        # Exercise the actual Store.records method without importing omitted
        # broker/calendar modules from this incremental upload package.
        source=Path(__file__).with_name('engine.py').read_text(encoding='utf-8')
        tree=ast.parse(source)
        cls=next(x for x in tree.body if isinstance(x,ast.ClassDef) and x.name=='Store')
        method=next(x for x in cls.body if isinstance(x,ast.FunctionDef) and x.name=='records')
        env={'json':json}
        exec(compile(ast.Module(body=[method],type_ignores=[]),'engine.py','exec'),env)
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/'operations.sqlite3'
            with sqlite3.connect(path) as c:
                c.execute('CREATE TABLE cycles(id INTEGER PRIMARY KEY,at TEXT,market TEXT,status TEXT,payload TEXT)')
                for market,n in [('KRX',2378),('NXT',443)]:
                    c.execute('INSERT INTO cycles(at,market,status,payload) VALUES(?,?,?,?)',(AT,market,'PENDING',json.dumps(dict(status='PENDING',scan_at=AT,rows_scanned=n))))
            class ReadStore:
                records=env['records']
                def connect(self):
                    c=sqlite3.connect(path);c.row_factory=sqlite3.Row;return c
            for market,n in [('KRX',2378),('NXT',443)]:
                z=recovered_cycle(SimpleNamespace(store=ReadStore()),market,NOW)
                self.assertEqual(z['metadata']['rows_scanned'],n)
                self.assertFalse(z['entry_eligible'])
    def test_unavailable_disk(self):
        self.assertEqual(save_daily(SimpleNamespace(),payload(),NOW),'PENDING_REFERENCE_STORAGE')
        self.assertIsNone(load_daily(SimpleNamespace(),NOW))
