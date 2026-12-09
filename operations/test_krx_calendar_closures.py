from datetime import datetime
import json
from pathlib import Path
import sqlite3
from types import SimpleNamespace
import unittest
from zoneinfo import ZoneInfo
from .daily_history_evidence import exact_window_counts
from .trading_calendar import is_snapshot_session, last_closed_session, recent_sessions

CLOSED = ('2026-06-03', '2026-07-17')

class OfficialClosureTests(unittest.TestCase):
    def test_declared_closures_omit_only_corrected_days(self):
        src = json.loads(Path(__file__).with_name('krx_calendar_2025_2027.json').read_text())
        self.assertEqual({r['date'] for r in src['official_closure_overrides']}, set(CLOSED))
        for day in CLOSED:
            self.assertIs(is_snapshot_session(day), False)
            self.assertIsNone(recent_sessions(day, 6))
        for day in ('2026-06-02', '2026-06-04', '2026-07-16', '2026-07-20'):
            self.assertIs(is_snapshot_session(day), True)

    def test_last_closed_day_cannot_target_exchange_holiday(self):
        kst = ZoneInfo('Asia/Seoul')
        for now,prev in (('2026-06-03T21:00:00','2026-06-02'),
                         ('2026-07-17T21:00:00','2026-07-16'),
                         ('2026-07-20T10:00:00','2026-07-16'),
                         ('2026-07-20T16:00:00','2026-07-20')):
            self.assertEqual(last_closed_session(datetime.fromisoformat(now).replace(tzinfo=kst)), prev)

    def test_exact_220_replaces_both_closures_not_shorter_window(self):
        days=recent_sessions('2026-12-09',220)
        self.assertEqual(len(set(days)),220)
        self.assertEqual(days[-1],'2026-12-09')
        self.assertTrue(set(days).isdisjoint(CLOSED))
        six=['2026-12-02','2026-12-03','2026-12-04','2026-12-07','2026-12-08','2026-12-09']
        self.assertEqual(days[-6:],six)
        self.assertEqual(recent_sessions('2026-12-09',6),six)
        self.assertIsNone(recent_sessions('2028-01-03',220))

    def test_real_day_missing_cannot_be_filled_by_holiday_or_other_venue(self):
        with sqlite3.connect(':memory:') as db:
            db.execute('CREATE TABLE bars(provider TEXT,venue TEXT,symbol TEXT,timestamp TEXT,open INT,high INT,low INT,close INT,volume INT)')
            days=recent_sessions('2026-12-09',220)
            rows=[('LS','KRX','005930',d,10,12,9,11,100) for d in days]
            rows += [('LS','KRX','000660',d,10,12,9,11,100) for d in days[1:]+list(CLOSED)]
            rows += [('LS','NXT','000660',days[0],10,12,9,11,100)]
            db.executemany('INSERT INTO bars VALUES (?,?,?,?,?,?,?,?,?)',rows)
            self.assertEqual(exact_window_counts(SimpleNamespace(conn=db),days),{'005930':220,'000660':219})
