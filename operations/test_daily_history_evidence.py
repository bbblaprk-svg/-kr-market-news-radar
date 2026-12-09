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
            worker=SimpleNamespace(venue='KRX',ls=SimpleNamespace(get_daily_bars=lambda *a:None),store=SimpleNamespace(conn=conn,path=db,upsert=lambda *a:None))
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
        from datetime import datetime
        from .topdown_fullscan_adapter_v1 import TopdownRuntime
        from .trading_calendar import recent_sessions
        self.engine = TopdownRuntime.__new__(TopdownRuntime)
        current = datetime(2026,12,9,17)
        days = recent_sessions("2026-12-09",221)
        def run(_,hist,c,unused):
            return self.engine._closed_daily(hist,c,current)
        bars=[dict(date=d,open=10,high=12,low=9,close=11,volume=100) for d in days]
        self.assertEqual(len(run(None,{'A':bars},'A',None)),221)
        for bad in (float('inf'),float('nan'),0,-1):
            copy=[dict(x) for x in bars];copy[12]['close']=bad
            self.assertIsNone(run(None,{'A':copy},'A',None))
        copy=bars[:12]+bars[13:]+[dict(bars[-1])]
        self.assertIsNone(run(None,{'A':copy},'A',None))

    def test_exposes_reason_for_latest_missing_and_older_gap(self):
        from . import topdown_fullscan_adapter_v1 as a
        from .trading_calendar import recent_sessions
        cls = a.TopdownRuntime
        worker = cls.__new__(cls)
        days = recent_sessions("2026-12-09",221)
        bars = [dict(date=d,open=10,high=12,low=9,close=11,volume=100) for d in days]
        audit = lambda x: worker._closed_daily_evidence({"A":x}, "A", days[-1], days[1:])
        self.assertEqual(audit(bars[:-1])[1:], ("EXPECTED_CLOSE_MISSING", [days[-1]]))
        self.assertEqual(audit(bars[-70:])[1], "FEWER_THAN_220_BARS_IN_READER")
        self.assertEqual(audit(bars[:15]+bars[16:])[1:],
                         ("EXACT_WINDOW_INVALID_OR_INCOMPLETE", [days[15]]))
        self.assertEqual(audit(bars)[1:], ("VERIFIED", []))



class RecentDepthContractTests(unittest.TestCase):
    """Reproduce both production failures with actual worker code, SQLite,
    original six-session fixture dates and controlled calendar/authority inputs.
    The untouched original repository tests also run in CI."""
    def setUp(self):
        import ast, tempfile, threading, time, json, math, os
        from pathlib import Path
        from datetime import date,datetime,timedelta,timezone
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.cur=datetime(2026,11,15,20,tzinfo=timezone(timedelta(hours=9)))
        self.days=['2026-11-06','2026-11-09','2026-11-10','2026-11-11','2026-11-12','2026-11-13']
        old=[];d=date(2026,11,5)
        while len(old)<214:
            if d.weekday()<5:old.append(d.isoformat())
            d-=timedelta(days=1)
        self.full=list(reversed(old))+self.days
        def scope(r,required,present):
            missing=set(required)-set(present)
            return SimpleNamespace(state='COMPLETE' if not missing else 'DATA_PENDING',reason=None,missing=missing)
        def number(v):
            try:
                v=float(v);return v if math.isfinite(v) else None
            except (ValueError,TypeError):return None
        src=ast.parse((Path(__file__).parent/'history_repair.py').read_text())
        cls=next(n for n in src.body if isinstance(n,ast.ClassDef) and n.name=='KRXHistoryRepair')
        self.env=dict(json=json,os=os,threading=threading,time=time,date=date,datetime=datetime,timedelta=timedelta,Path=Path,
                 recent_sessions=lambda day,n:self.full[-n:],is_snapshot_session=lambda d:d in self.full,classify_window=scope,
                 now=lambda:self.cur,stamp=lambda t=None:(t or self.cur).isoformat(),code=lambda r:r['code'],
                 expected_closed_daily_date=lambda *a:self.days[-1],valid_code=lambda c:len(c)==6,number=number,
                 exact_window_counts=exact_window_counts,exact_window_dates=exact_window_dates)
        exec(compile(ast.Module(body=[cls],type_ignores=[]),str(Path(__file__).parent/'history_repair.py'),'exec'),self.env)
        self.R=self.env['KRXHistoryRepair']
    def fixture(self, dates, names=('000001','0120G0'), aligned=True, native=False):
        from pathlib import Path
        from datetime import date
        import threading
        import pandas as pd
        p=Path(self.tmp.name)/'hist.sqlite'
        conn=sqlite3.connect(p);self.addCleanup(conn.close)
        conn.execute('CREATE TABLE bars(provider TEXT,venue TEXT,symbol TEXT,timestamp TEXT,open REAL,high REAL,low REAL,close REAL,volume REAL,turnover REAL)')
        def insert(c,ds):
            conn.executemany('INSERT INTO bars VALUES(?,?,?,?,?,?,?,?,?,?)',[('LS','KRX',c,d,100,101,99,100,100,1000) for d in ds]);conn.commit()
        for c in names:insert(c,dates)
        def last_date(provider,venue,c):
            z=conn.execute('SELECT MAX(timestamp) FROM bars WHERE provider=? AND venue=? AND symbol=?',(provider,venue,c)).fetchone()[0]
            return date.fromisoformat(z) if z else None
        def read(provider,venue,c,limit=1):
            return pd.read_sql_query('SELECT timestamp,open,high,low,close,volume FROM bars WHERE provider=? AND venue=? AND symbol=? ORDER BY timestamp DESC LIMIT ?',conn,params=(provider,venue,c,limit))
        store=SimpleNamespace(path=p,conn=conn,_lock=threading.RLock(),last_date=last_date,read=read)
        w=SimpleNamespace(venue='KRX',store=store,calls=[])
        def bootstrap(c):w.calls.append(c);insert(c,[self.days[-1]])
        w.bootstrap_one=bootstrap
        if native:
            w.ls=SimpleNamespace(get_daily_bars=lambda *a:None);store.upsert=lambda *a:None
        rows=[{'market':'KRX','code':c,'market_cap_100m':800} for c in names]
        ops=SimpleNamespace(history=SimpleNamespace(path=p),authority_audit={'KRX':{'membership_matched':aligned}},source=lambda m:(rows,{},True,'KIS_LATEST',[]))
        r=self.R(ops,lambda venue:w,state_path=Path(self.tmp.name)/'state.json',sleep=lambda x:None,clock=lambda:self.cur)
        return r,w,insert
    def test_original_recent_ready_and_no_duplicate_bootstrap(self):
        r,w,_=self.fixture(self.days[:-1])
        z=r.batch(self.cur,max_calls=2,pacing=0)
        self.assertEqual((z['updated'],z['ready'],z['stale']),(2,2,0))
        z=r.batch(self.cur,max_calls=2,pacing=0)
        self.assertEqual(z['status'],'READY')
        self.assertEqual(w.calls,['000001','0120G0'])
        self.assertEqual(z['depth220_status'],'PENDING')
        self.assertEqual(z['depth220_repair_reason'],'NATIVE_DEPTH_ADAPTER_UNAVAILABLE')
    def test_original_cross_snapshot_pending_and_no_depth_call(self):
        r,w,_=self.fixture(self.days,names=('000001',),aligned=False,native=True)
        z=r.batch(self.cur,max_calls=1,pacing=0)
        self.assertEqual(z['status'],'PENDING')
        self.assertEqual(z['reason'],'KIS_CROSS_SNAPSHOT_UNIVERSE_DELTA_UNVERIFIED')
        self.assertEqual((z['ready'],z['stale']),(1,0))
        self.assertEqual(z['depth220_batch_attempted'],0)
        self.assertEqual(w.calls,[])
    def test_native_depth_failure_cannot_overwrite_recent_ready(self):
        r,w,_=self.fixture(self.days,names=('000001',),native=True)
        def fail(*a):raise RuntimeError('HTTP 503')
        w.ls.get_daily_bars=fail
        z=r.batch(self.cur,max_calls=1,pacing=0)
        self.assertEqual(z['status'],'READY')
        self.assertEqual(z['depth220_status'],'PENDING')
        self.assertEqual(z['depth220_repair_reason'],'LS_DEPTH_FETCH_FAILED')
        self.assertNotIn('000001',r.failed_until)
        self.assertIn('000001',r.depth_failed_until)
    def test_depth_inventory_error_does_not_disable_recent_worker(self):
        r,w,_=self.fixture(self.days[:-1],names=('000001',))
        def fail(*a):raise RuntimeError('depth unavailable')
        self.env['exact_window_counts']=fail
        z=r.batch(self.cur,max_calls=1,pacing=0)
        self.assertEqual(z['ready'],1)
        self.assertEqual(z['stale'],0)
        self.assertEqual(z['depth220_status'],'PENDING')
        self.assertEqual(z['depth220_repair_reason'],'DEPTH_INVENTORY_UNVERIFIED')
        self.assertEqual(r.batch(self.cur,max_calls=1,pacing=0)['status'],'READY')


    def test_recent_cooldown_does_not_stop_independent_depth(self):
        import pandas as pd
        from datetime import date
        r,w,insert=self.fixture(self.days[:-1],native=True)
        insert('0120G0',[self.days[-1]])
        r.failed_until['000001']=self.env['time'].monotonic()+60
        def fetch(symbol,*unused):
            w.calls.append(symbol)
            return pd.DataFrame([dict(timestamp=d,open=100,high=101,low=99,close=100,volume=100) for d in self.full])
        def upsert(provider,venue,symbol,frame):
            w.store.conn.execute("DELETE FROM bars WHERE provider=? AND venue=? AND symbol=?",(provider,venue,symbol))
            insert(symbol,frame.timestamp)
        w.ls.get_daily_bars=fetch
        w.store.upsert=upsert
        z=r.batch(self.cur,max_calls=2,pacing=0)
        self.assertEqual(w.calls,['0120G0'])
        self.assertEqual((z['ready'],z['stale'],z['depth220_ready']),(1,1,1))
        self.assertEqual(z['reason'],'LS_SYMBOL_RETRY_COOLDOWN')
        self.assertEqual(z['depth220_batch_attempted'],1)
        self.assertEqual(z['batch_depth_recovered'],1)
        # The next batch reads the same persisted 220 days without refetching.
        self.assertEqual(r.batch(self.cur,max_calls=2,pacing=0)['depth220_ready'],1)
        self.assertEqual(w.calls,['0120G0'])

    def test_depth_work_has_active_cadence_but_broker_circuit_wins(self):
        wait=self.R.retry_wait
        state=dict(status='READY',depth220_repair_status='REPAIRING',depth220_batch_attempted=1)
        self.assertEqual(wait(state),45)
        self.assertEqual(wait(dict(state,depth220_repair_reason='LS_BROKER_CIRCUIT_OPEN')),900)
        self.assertEqual(wait(dict(state,status='PAUSED')),600)

    def test_busy_recent_queue_reserves_depth_within_same_call_budget(self):
        recent = list(range(100))
        depth = list(range(100,110))
        plan = self.R.plan_batch(recent,depth,30)
        self.assertEqual(len(plan),30)
        self.assertEqual(plan[:24],recent[:24])
        self.assertEqual(plan[24:],depth[:6])
        self.assertEqual(self.R.plan_batch(recent,depth,1),recent[:1])
        self.assertEqual(self.R.plan_batch(recent,depth[:1],30),recent[:29]+depth[:1])
