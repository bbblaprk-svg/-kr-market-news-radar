import sqlite3
import unittest
from types import SimpleNamespace
from .daily_history_evidence import exact_window_counts, exact_window_dates, history_scope, history_view

class DailyEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.conn=sqlite3.connect(':memory:')
        self.addCleanup(self.conn.close)
        self.conn.execute('CREATE TABLE bars(provider TEXT,venue TEXT,symbol TEXT,timestamp TEXT,open REAL,high REAL,low REAL,close REAL,volume REAL)')
        self.store=SimpleNamespace(conn=self.conn)
        self.days=['2026-12-07','2026-12-08']
    def row(self, day, symbol='005930', venue='KRX', provider='LS', o=10, h=12, l=9, c=11, v=100):
        self.conn.execute('INSERT INTO bars VALUES(?,?,?,?,?,?,?,?,?)',(provider,venue,symbol,day,o,h,l,c,v))
    def test_real_exact_dates_and_duplicates(self):
        for d in self.days:self.row(d)
        self.row(self.days[0]);self.row('2026-12-09')
        self.assertEqual(exact_window_counts(self.store,self.days),{'005930':2})
    def test_nxt_and_other_provider_not_krx_evidence(self):
        self.row(self.days[0]);self.row(self.days[1],venue='NXT');self.row(self.days[1],provider='KIS')
        self.assertEqual(exact_window_counts(self.store,self.days),{'005930':1})
    def test_invalid_ohlcv_cannot_complete(self):
        self.row(self.days[0]);self.row(self.days[1],l=12);self.row(self.days[1],v=-1);self.row(self.days[1],h=float('inf'))
        self.assertEqual(exact_window_counts(self.store,self.days),{'005930':1})
    def test_unknown_and_empty_window_distinguished(self):
        self.assertIsNone(exact_window_counts(SimpleNamespace(),self.days))
        self.assertIsNone(exact_window_counts(self.store,[]))
        self.assertIsNone(exact_window_counts(self.store,[self.days[0]]*2))
        self.assertEqual(exact_window_counts(self.store,self.days),{})
    def test_symbol_specific_readback(self):
        self.row(self.days[0]);self.row(self.days[0],symbol='000660')
        self.assertEqual(exact_window_counts(self.store,self.days,'000660'),{'000660':1})
    def test_legacy_nxt_cycle_not_daily_failure(self):
        raw=dict(history_ready_symbols=0,history_stale_symbols=444)
        x=history_view('NXT',raw)
        self.assertIsNone(x['history_ready_symbols']);self.assertIsNone(x['history_stale_symbols'])
        self.assertEqual(x['history_reference_venue'],'KRX')
        self.assertIsNone(x['history_reference_ready_symbols'])
        self.assertEqual(raw['history_stale_symbols'],444)
    def test_nxt_reference_separate(self):
        x=history_scope('NXT',0,444,234,210,'2026-12-08')
        self.assertEqual(x['history_reference_ready_symbols'],234)
        self.assertEqual(x['history_reference_pending_symbols'],210)
        self.assertIsNone(x['history_stale_symbols'])
    def test_krx_counts_preserved(self):
        self.assertEqual(history_view('KRX',dict(history_ready_symbols=1214,history_stale_symbols=1164))['history_stale_symbols'],1164)
    def test_220_date_hole_cannot_be_hidden_by_older_candle(self):
        from datetime import date,timedelta
        days=[(date(2026,1,1)+timedelta(days=i)).isoformat() for i in range(220)]
        for i,d in enumerate(days):
            if i!=12:self.row(d)
        self.row('2025-12-31')
        self.assertEqual(exact_window_counts(self.store,days)['005930'],219)
        self.row(days[12]);self.assertEqual(exact_window_counts(self.store,days)['005930'],220)

class WorkerSourceTests(unittest.TestCase):
    """Execute the actual worker class against SQLite and a mock broker; the
    full production module graph is separately exercised in CI."""
    def test_depth_repair_without_double_counting_recent(self):
        import ast, tempfile, threading, time, json
        from pathlib import Path
        from datetime import date,datetime,timedelta,timezone
        from unittest.mock import patch
        import os
        root=Path(__file__).parent
        src=ast.parse((root/'history_repair.py').read_text())
        cls=next(n for n in src.body if isinstance(n,ast.ClassDef) and n.name=='KRXHistoryRepair')
        cur=datetime(2026,12,8,23,30,tzinfo=timezone(timedelta(hours=9)))
        # This fixture supplies a closed-session calendar, not market data.
        sessions=[];d=cur.date()
        while len(sessions)<220:
            if d.weekday()<5:sessions.append(d.isoformat())
            d-=timedelta(days=1)
        sessions.reverse()
        scope=lambda r,required,present:SimpleNamespace(state='COMPLETE' if set(required)<=set(present) else 'MISSING',reason=None,missing=set(required)-set(present))
        env=dict(json=json,os=os,threading=threading,time=time,date=date,datetime=datetime,timedelta=timedelta,Path=Path,
                 recent_sessions=lambda day,n:sessions[-n:],is_snapshot_session=lambda d:d in sessions,classify_window=scope,
                 now=lambda:cur,stamp=lambda t=None:(t or cur).isoformat(),code=lambda r:r['code'],
                 expected_closed_daily_date=lambda *a:sessions[-1],valid_code=lambda c:len(c)==6,number=float,
                 exact_window_counts=exact_window_counts,exact_window_dates=exact_window_dates)
        exec(compile(ast.Module(body=[cls],type_ignores=[]),str(root/'history_repair.py'),'exec'),env)
        R=env['KRXHistoryRepair']
        with tempfile.TemporaryDirectory() as tmp, sqlite3.connect(':memory:') as conn:
            conn.execute('CREATE TABLE bars(provider TEXT,venue TEXT,symbol TEXT,timestamp TEXT,open REAL,high REAL,low REAL,close REAL,volume REAL)')
            # A has only recent six valid bars; B has one missing recent day.
            def insert(c,days):
                conn.executemany('INSERT INTO bars VALUES(?,?,?,?,?,?,?,?,?)',[('LS','KRX',c,d,10,12,9,11,100) for d in days])
            insert('000001',sessions[-6:]);insert('000002',sessions[:-1]);
            db=Path(tmp)/'bars.db'
            worker=SimpleNamespace(venue='KRX',store=SimpleNamespace(conn=conn,path=db))
            ops=SimpleNamespace(history=SimpleNamespace(path=db),authority_audit={'KRX':{'membership_matched':True}},source=lambda m:([{'code':'000001','market_cap_100m':1000},{'code':'000002','market_cap_100m':1000}],{},True,'fixture',[]))
            def fetch(cls,w,c,expected,current):insert(c,sessions)
            def validate(cls,w,c,expected,required):
                assert exact_window_counts(w.store,required,c).get(c)==len(required)
            with patch.object(R,'_fetch_safe_krx_ohlc',classmethod(fetch)),patch.object(R,'_validate_latest',classmethod(validate)),patch.dict(os.environ,{'KRX_DAILY_REPAIR_ENABLED':'true'}):
                z=R(ops,lambda m:worker,state_path=str(Path(tmp)/'state.json'),sleep=lambda x:None,clock=lambda:cur).batch(cur,max_calls=2,pacing=0)
            self.assertEqual(z['ready'],2)
            self.assertEqual(z['stale'],0)
            self.assertEqual(z['unverified_missing'],0)
            self.assertEqual(z['batch_recent_recovered'],1)
            self.assertEqual(z['batch_depth_recovered'],2)
            self.assertEqual(z['depth220_ready'],2)
            self.assertEqual(z['depth220_pending'],0)


class TopdownWindowTests(unittest.TestCase):
    def test_exact_window_after_numeric_validation(self):
        import ast
        from pathlib import Path
        from datetime import date,timedelta
        from typing import Optional
        import pandas as pd
        days=[(date(2026,1,1)+timedelta(days=i)).isoformat() for i in range(221)]
        tree=ast.parse((Path(__file__).parent/'topdown_fullscan_adapter_v1.py').read_text())
        fn=next(n for n in ast.walk(tree) if isinstance(n,ast.FunctionDef) and n.name=='_closed_daily')
        env=dict(pd=pd,Optional=Optional,e=SimpleNamespace(last_closed_session=lambda c:days[-1],recent_sessions=lambda day,n:days[-n:]))
        exec(compile(ast.Module(body=[fn],type_ignores=[]),'<topdown-window>','exec'),env)
        run=env['_closed_daily']; bars=[dict(date=d,open=10,high=12,low=9,close=11,volume=100) for d in days]
        self.assertEqual(len(run(None,{'A':bars},'A',None)),221)
        for bad in (float('inf'),float('nan'),0,-1):
            copy=[dict(x) for x in bars];copy[12]['close']=bad
            self.assertIsNone(run(None,{'A':copy},'A',None))
        copy=bars[:12]+bars[13:]+[dict(bars[-1])]
        self.assertIsNone(run(None,{'A':copy},'A',None))
