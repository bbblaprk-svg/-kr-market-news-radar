import ast
import gzip
import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path

from operations.minute_readback import KST, scan


class MinuteReadBack(unittest.TestCase):
    now = datetime(2026, 12, 9, 17, 53, tzinfo=KST)
    valid = ["2026-12-09T17:52", 100, 103, 99, 101, 400]

    def checkpoint(self, directory, rows, stamp=None, compressed=True):
        fmt = {"saved_at_kst": (stamp or self.now).isoformat(), "series": rows}
        p = Path(directory) / ("save.json.gz" if compressed else "save.json")
        with (gzip.open(p,"wt") if compressed else p.open("w")) as f:
            json.dump(fmt,f)
        return p

    def series(self, ls, venue="NXT", date="2026-12-09"):
        return dict(venue=venue,symbol="005930",trade_date=date,bars=ls,current=self.valid)

    def test_disk_roundtrip_read_in_separate_call(self):
        with tempfile.TemporaryDirectory() as t:
            p = self.checkpoint(t,[self.series([self.valid])])
            one = scan(p,"NXT",self.now)
            two = scan(p,"NXT",self.now)
            self.assertEqual(one,two)
            self.assertEqual(one["rows_read"],1)
            self.assertEqual(one["sample"]["005930"]["last_minute"],"2026-12-09T17:52")
            self.assertEqual(one["in_progress_excluded"],1)
            self.assertEqual(one["broker_crosscheck"],"UNVERIFIED")
            self.assertFalse(one["eligible_for_buy"])

    def test_market_and_date_not_mixed(self):
        with tempfile.TemporaryDirectory() as t:
            p = self.checkpoint(t,[self.series([self.valid],"KRX"),
                                   self.series([self.valid],"NXT","2026-12-08")],compressed=False)
            self.assertEqual(scan(p,"NXT",self.now)["rows_read"],0)
            self.assertEqual(scan(p,"KRX",self.now)["rows_read"],1)

    def test_duplicates_future_invalid_not_read_back(self):
        future = ["2026-12-09T17:53", *self.valid[1:]]
        invalid = ["2026-12-09T17:51",100,103,99,101,-1]
        with tempfile.TemporaryDirectory() as t:
            p = self.checkpoint(t,[self.series([self.valid,self.valid,future,invalid])])
            result=scan(p,"NXT",self.now)
            self.assertEqual((result["rows_read"],result["duplicate_rows"],result["invalid_rows"]),(0,1,2))

    def test_missing_corrupt_and_previous_day(self):
        with tempfile.TemporaryDirectory() as t:
            p = Path(t)/"invalid.json.gz"
            self.assertEqual(scan(p,"NXT",self.now)["reason"],"CHECKPOINT_FILE_MISSING")
            p.write_bytes(b"bad")
            self.assertEqual(scan(p,"NXT",self.now)["reason"],"CHECKPOINT_READ_ERROR")
            p = self.checkpoint(t,[],self.now.replace(day=8))
            self.assertEqual(scan(p,"NXT",self.now)["reason"],"CHECKPOINT_CLOCK_OR_DATE_MISMATCH")

    def test_installer_registered_once_and_reaches_reader(self):
        tree=ast.parse((Path(__file__).parent/"install.py").read_text())
        fn=next(x for x in tree.body if isinstance(x,ast.FunctionDef) and x.name=="_install_minute_readback")
        env={}
        exec(compile(ast.Module(body=[fn],type_ignores=[]),"<hook>","exec"),env)
        patch=env[fn.name]
        fixture="""from urllib.parse import urlparse
class BaseHTTPRequestHandler:
    def _json(self,a,b): return a,b
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        path = urlparse(self.path).path
        if path.startswith("/api/operations/"): return "wrong generic handler"
"""
        rendered=patch(fixture)
        self.assertEqual(rendered,patch(rendered))
        env={}
        exec(rendered,env)
        handler=env["Handler"]()
        handler.path="/api/operations/minute-checkpoint?market=KRX"
        self.assertEqual(handler.do_GET()[1]["reason"],"CHECKPOINT_PATH_UNAVAILABLE")
        handler.path="/api/operations/minute-checkpoint?market=OTHER"
        self.assertEqual(handler.do_GET()[0],400)
