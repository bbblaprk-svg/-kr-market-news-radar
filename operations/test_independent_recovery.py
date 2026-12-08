import json,sqlite3,tempfile,unittest
from pathlib import Path
from types import SimpleNamespace
from . import engine as e
from .nxt_evidence_contract import nextday_origin,nextday_watch
from .limit_attack import LimitAttackTracker
from .flow_evidence import read_program
from .topdown_fullscan_adapter_v1 import TopdownRuntime
import pandas as pd

class RecoveryTests(unittest.TestCase):
    def test_nxt_clock(self):
        for clock,day in [("2026-12-08T16:00:00+09:00","2026-12-07"),("2026-12-08T19:59:59+09:00","2026-12-07"),("2026-12-08T20:00:00+09:00","2026-12-08"),("2026-12-09T08:00:00+09:00","2026-12-08"),("2026-12-12T12:00:00+09:00","2026-12-11")]:
            self.assertEqual(nextday_origin(e,e.dt(clock)),day)
    def test_nxt_retained_watch_not_buy(self):
        with tempfile.TemporaryDirectory() as d:
            ops=SimpleNamespace(store=SimpleNamespace(path=Path(d)/"db"))
            snap={"trade_date":"2026-12-08","captured_at":"2026-12-08T20:00:00+09:00","lanes":{"NXT_POST_ACCEL_LANE":[{"market":"NXT","venue":"NXT","code":"466100","classification":"WATCH","price":24400,"price_asof":"2026-12-08T19:59:17+09:00"}]}}
            out=nextday_watch(ops,e,e.dt("2026-12-08T22:37:00+09:00"),snap)
            self.assertEqual(out["origin_trade_date"],"2026-12-08")
            self.assertEqual(out["rows"][0]["decision"],"WAIT")
            self.assertIsNone(out["rows"][0]["current_price"])
            self.assertEqual(out["status"],"PENDING")
    def test_limit_closed_freeze_and_duplicate(self):
        with tempfile.TemporaryDirectory() as d:
            tr=LimitAttackTracker(Path(d)/"state.json")
            t=e.dt("2026-12-08T10:00:00+09:00")
            row=dict(code="005930",market="KRX",price=108,change_rate=8,volume=1000,source_timestamp=t.isoformat(),source_timestamp_quality="EXCHANGE_TIMESTAMP",quality="LIVE")
            tr.refresh([row],t)
            before=json.dumps(tr.states,sort_keys=True)
            tr.refresh([row],t)
            self.assertEqual(before,json.dumps(tr.states,sort_keys=True))
            closed=e.dt("2026-12-08T22:30:00+09:00")
            row.update(source_timestamp=closed.isoformat(),source_timestamp_quality="REQUEST_TIMESTAMP",quality="REST_CURRENT",price=120,change_rate=20)
            self.assertEqual(tr.refresh([row],closed)["status"],"SESSION_CLOSED")
            self.assertEqual(before,json.dumps(tr.states,sort_keys=True))
    def test_program_last_ready_not_closed_attempt(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/"ledger.db"
            with sqlite3.connect(path) as c:
                c.executescript("""CREATE TABLE ls_program_runs(run_id TEXT,market TEXT,status TEXT,completed_at TEXT,market_rows INT);
                CREATE TABLE ls_program_market(id INT,market TEXT,run_id TEXT,segment TEXT,unit TEXT,date TEXT,time TEXT,total_net REAL,total_buy REAL,total_sell REAL,arb_net REAL,nonarb_net REAL);
                CREATE TABLE ls_program_ranking(id INT,market TEXT,run_id TEXT,segment TEXT,rank_no INT,code TEXT,name TEXT,price REAL,change_pct REAL,net_qty REAL,net_amt REAL);
                INSERT INTO ls_program_runs VALUES('a','KRX','READY','2026-12-08T15:30:00+09:00',1),('b','KRX','PENDING','2026-12-08T22:30:00+09:00',0);
                INSERT INTO ls_program_market VALUES(1,'KRX','a','KOSPI','AMOUNT','20261208','153000',12,20,8,3,9);""")
            z=read_program(SimpleNamespace(db_path=path),"KRX",e.dt("2026-12-08T22:37:00+09:00"))
            self.assertEqual(z["status"],"REFERENCE_ONLY")
            self.assertEqual(z["latest_attempt"]["run_id"],"b")
            self.assertEqual(z["last_ready"]["run_id"],"a")
            self.assertEqual(z["program_rows"][0]["total_net"],12)
            self.assertIsNone(z["foreign_net"])
    def test_v17_input_contract(self):
        # Compare exact native six-column input against optional-null turnover.
        x=pd.DataFrame([dict(date="2026-12-08",open=1,high=2,low=1,close=2,volume=4,turnover=None)])
        self.assertEqual(len(x.dropna()),0)
        self.assertEqual(len(x[["date","open","high","low","close","volume"]].dropna()),1)
        from . import integration
        import inspect
        s=inspect.getsource(integration.attach)
        self.assertIn("columns=['date','open','high','low','close','volume']",s)
        self.assertIn("COMPLETED_DAILY_REFERENCE_ONLY",s)
    def test_broker_busy_retry_no_false_ready(self):
        x=object.__new__(TopdownRuntime)
        x._stage=lambda *a,**kw:None
        calls=[]
        def t(code,*a):
            calls.append(code)
            raise RuntimeError("BROKER_SLOT_BUSY")
        x._t8412=t
        _,_,audit,pending=x._four_hour_prove([{"code":"005930","name":"test"}],e.dt("2026-12-08T10:00:00+09:00"),None)
        self.assertEqual(calls,["005930","005930"])
        self.assertEqual(audit["four_hour_pending_count"],1)
        self.assertEqual(audit["four_hour_broker_busy_retried"],1)
        self.assertEqual(audit["four_hour_ready_count"],0)
        self.assertEqual(pending,{"005930"})

    def test_actual_v17_engine_with_missing_optional_turnover(self):
        import ast,hashlib,importlib.util,sys
        from . import integration
        from .trading_calendar import recent_sessions
        from .engine import code,number,stamp
        from pathlib import Path
        # The actual native engine is a Dockerfile COPY heredoc, not a guessed substitute.
        docker=Path(__file__).resolve().parents[1]/"Dockerfile.alpha500-onebox.txt"
        if not docker.exists():self.skipTest("native Dockerfile source unavailable")
        raw=docker.read_text(encoding="utf-8")
        native=raw.split("COPY <<'V17_ORIGINAL_ENGINE_20261109' /app/v17_original_engine.py\n",1)[1].split("\nV17_ORIGINAL_ENGINE_20261109\n",1)[0]
        mod=SimpleNamespace(__name__="v17_test_native")
        import types
        real=types.ModuleType("v17_test_native")
        sys.modules[real.__name__]=real
        self.addCleanup(sys.modules.pop,real.__name__,None)
        exec(compile(native,"v17_original_engine.py","exec"),real.__dict__)
        bridge=types.ModuleType("v17_original_ls_bridge");bridge.V17=real
        from unittest.mock import patch
        src=ast.parse(Path(integration.__file__).read_text(encoding="utf-8"))
        fn=next(n for n in ast.walk(src) if isinstance(n,ast.FunctionDef) and n.name=="v17_all")
        # Actual nested function, same native engine and exact input path.
        env=dict(integration.__dict__,ops=SimpleNamespace(),v17_daily_cache={})
        exec(compile(ast.Module(body=[fn],type_ignores=[]),integration.__file__,"exec"),env)
        current=e.dt("2026-12-08T22:40:00+09:00")
        dates=recent_sessions("2026-12-08",200)
        bars=[dict(date=d,open=100+i*.1,high=102+i*.1,low=98+i*.1,close=101+i*.1,volume=10000+i,turnover=None) for i,d in enumerate(dates)]
        with patch.dict(sys.modules,{"v17_original_ls_bridge":bridge}):
            z=env["v17_all"]([{"code":"005930","market_cap_100m":2000}],{"005930":bars},current)
            self.assertEqual(z["history_pending"],0,z)
            self.assertEqual(z["evaluated_codes"],["005930"])
            self.assertFalse(z["entry_eligible"])
            older=env["v17_all"]([{"code":"005930","market_cap_100m":2000}],{"005930":bars[:-1]},current)
            self.assertEqual(older["history_pending_reasons"],{"MISSING_REQUIRED_SESSION":1})
    def test_closed_nxt_reference_cannot_be_overwritten(self):
        from .nxt_evidence_contract import project_row
        t=e.dt("2026-12-08T22:30:00+09:00")
        src=dict(code="466100",market="NXT",venue="NXT",lane="NXT_POST_ACCEL_LANE",classification="WATCH",price=24400,price_asof="2026-12-08T19:59:17+09:00",quote_quality="REST_CURRENT")
        registry=dict(src,price=24450,price_asof=t.isoformat(),timestamp_quality="REQUEST_TIMESTAMP")
        z=project_row(src,registry,e,t,False)
        self.assertEqual(z["price"],24400)
        self.assertEqual(z["price_origin"],"EOD_RETAINED")
        self.assertFalse(z["entry_eligible"])
