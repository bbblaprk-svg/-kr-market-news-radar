"""R11 regression: a symbol retry cooldown must not stop the whole repair batch.

Before this change `KRXHistoryRepair.batch()` returned immediately whenever every
stale symbol happened to be inside its 1800s retry cooldown, so the 60 symbol
depth-220 repair never ran and the KRX status stayed `PENDING` all day. The batch
must now skip only the cooling symbols, keep repairing depth for the rest and
publish `PARTIAL` (with the cooling symbols counted) instead of pretending to be
stuck.
"""
from __future__ import annotations

import sqlite3
import tempfile
import threading
import time
import unittest
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd

from .engine import KST
from .history_repair import KRXHistoryRepair
from .trading_calendar import recent_sessions

EXPECTED = '2026-11-13'
CURRENT = datetime(2026, 11, 15, 20, 0, tzinfo=KST)   # Sunday: repair window is open
MANIFEST = {'status': 'READY', 'market': 'KRX', 'round_id': '20261113_143514_KRX',
            'started_at': '2026-11-13T05:35:14+00:00', 'completed_at': '2026-11-13T05:43:43+00:00'}
REQUIRED = recent_sessions(EXPECTED, 6)
DEPTH = recent_sessions(EXPECTED, 220)


def _bars(days, start_price=10000):
    rows = []
    for i, day in enumerate(days):
        price = start_price + i
        rows.append((day, price, price + 50, price - 50, price + 10, 1000 + i))
    return rows


class FakeStore:
    """Native-shaped store: one SQLite connection plus the three reader calls."""

    def __init__(self, path):
        self.path = str(path)
        self.conn = sqlite3.connect(str(path), check_same_thread=False)
        self.conn.execute('''CREATE TABLE bars(provider TEXT, venue TEXT, symbol TEXT, timestamp TEXT,
                             open REAL, high REAL, low REAL, close REAL, volume REAL)''')
        self.conn.commit()
        self._lock = threading.RLock()
        self.upserts = []

    def insert(self, symbol, rows):
        with self._lock:
            self.conn.executemany(
                "INSERT INTO bars VALUES('LS','KRX',?,?,?,?,?,?,?)",
                [(symbol, d, o, h, l, c, v) for d, o, h, l, c, v in rows])
            self.conn.commit()

    def upsert(self, provider, venue, symbol, df):
        self.upserts.append(symbol)
        rows = [(sym, str(r['timestamp'])[:10], r['open'], r['high'], r['low'], r['close'], r['volume'])
                for sym, r in ((symbol, row) for _, row in df.iterrows())]
        with self._lock:
            self.conn.executemany(
                "INSERT INTO bars VALUES(?,?,?,?,?,?,?,?,?)",
                [('LS', 'KRX', s, d, o, h, l, c, v) for s, d, o, h, l, c, v in rows])
            self.conn.commit()

    def last_date(self, provider, venue, symbol):
        with self._lock:
            row = self.conn.execute(
                "SELECT MAX(timestamp) FROM bars WHERE provider='LS' AND venue='KRX' AND symbol=?",
                (symbol,)).fetchone()
        return date.fromisoformat(row[0]) if row and row[0] else None

    def read(self, provider, venue, symbol, limit=260):
        with self._lock:
            rows = self.conn.execute(
                "SELECT timestamp,open,high,low,close,volume FROM bars "
                "WHERE provider='LS' AND venue='KRX' AND symbol=? ORDER BY timestamp DESC LIMIT ?",
                (symbol, limit)).fetchall()
        return pd.DataFrame(rows, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])


class FakeLS:
    """t8410-shaped daily bars: a full 220-session window ending on EXPECTED."""

    def __init__(self, store):
        self.store = store
        self.calls = []

    def get_daily_bars(self, symbol, start, end):
        self.calls.append(symbol)
        frame = pd.DataFrame(_bars(DEPTH), columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
        # Only what the provider returns; the store upsert is what must persist it.
        return frame.assign(timestamp=[d for d in DEPTH])


class FakeHistory:
    venue = 'KRX'

    def __init__(self, store):
        self.store = store
        self.ls = FakeLS(store)


class FakeOperations:
    def __init__(self, rows):
        self.rows = rows
        self.authority_audit = {'KRX': {'membership_matched': True}}

    def source(self, market):
        return self.rows, MANIFEST, True, '/api/ledger/live/rows', []


ROWS = [
    {'code': '000001', 'market': 'KRX', 'market_cap_100m': 900},
    {'code': '000002', 'market': 'KRX', 'market_cap_100m': 800},
    {'code': '000003', 'market': 'KRX', 'market_cap_100m': 700},
]


class CooldownPartialBatchTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = FakeStore(Path(self.tmp.name) / 'history.db')
        # 000001 is current for the six sessions but misses the oldest depth day,
        # so it is a depth-220 repair target. 000002/000003 are behind (stale).
        self.store.insert('000001', _bars(DEPTH[1:]))
        self.store.insert('000002', _bars(DEPTH[:-8]))
        self.store.insert('000003', _bars(DEPTH[:-8]))
        self.history = FakeHistory(self.store)

    def repair(self):
        return KRXHistoryRepair(FakeOperations(list(ROWS)), lambda venue: self.history,
                                state_path=Path(self.tmp.name) / 'state.json', sleep=lambda s: None)

    def test_batch_runs_depth_repair_while_stale_symbols_cool_down(self):
        repair = self.repair()
        repair.failed_until = {'000002': time.monotonic() + 1800, '000003': time.monotonic() + 1800}
        out = repair.batch(CURRENT, max_calls=5, pacing=0)
        self.assertEqual(out['status'], 'PARTIAL')
        self.assertEqual(out['reason'], 'LS_SYMBOL_RETRY_COOLDOWN')
        self.assertEqual(out['recent_cooldown_skipped'], 2)
        self.assertEqual(out['recent_cooldown_examples'], ['000002', '000003'])
        # The depth-220 repair of the healthy symbol is no longer blocked.
        self.assertEqual(self.history.ls.calls, ['000001'])
        self.assertEqual(out['batch_attempted'], 1)
        self.assertEqual(out['depth220_batch_attempted'], 1)
        self.assertEqual(out['batch_depth_recovered'], 1)
        self.assertEqual(out['depth220_ready'], 1)
        self.assertEqual(out['depth220_pending'], 2)   # the two stale symbols are still short
        self.assertEqual(self.store.upserts, ['000001'])
        self.assertEqual(out['stale'], 2)   # still honestly reported as stale

    def test_partial_state_is_persisted(self):
        repair = self.repair()
        repair.failed_until = {'000002': time.monotonic() + 1800, '000003': time.monotonic() + 1800}
        repair.batch(CURRENT, max_calls=5, pacing=0)
        import json
        saved = json.loads((Path(self.tmp.name) / 'state.json').read_text(encoding='utf-8'))
        self.assertEqual(saved['status'], 'PARTIAL')
        self.assertEqual(saved['recent_cooldown_skipped'], 2)
        self.assertEqual(saved['reason'], 'LS_SYMBOL_RETRY_COOLDOWN')

    def test_cooldown_expiry_returns_to_recent_repair(self):
        repair = self.repair()
        repair.failed_until = {'000002': time.monotonic() + 1800, '000003': time.monotonic() + 1800}
        repair.batch(CURRENT, max_calls=5, pacing=0)
        self.assertNotIn('000002', self.history.ls.calls)
        repair.failed_until = {}
        out = repair.batch(CURRENT, max_calls=5, pacing=0)
        self.assertIn('000002', self.history.ls.calls)
        self.assertIn('000003', self.history.ls.calls)
        self.assertEqual(out['recent_cooldown_skipped'], 0)
        self.assertNotEqual(out['status'], 'PARTIAL')

    def test_empty_batch_does_not_loop_on_cooldown(self):
        # Everything is current and deep enough: nothing eligible, no busy loop
        # beyond one pass, and no stale PENDING claim.
        store = FakeStore(Path(self.tmp.name) / 'complete.db')
        store.insert('000001', _bars(DEPTH))
        history = FakeHistory(store)
        repair = KRXHistoryRepair(FakeOperations([ROWS[0]]), lambda venue: history,
                                  state_path=Path(self.tmp.name) / 'state2.json', sleep=lambda s: None)
        out = repair.batch(CURRENT, max_calls=5, pacing=0)
        self.assertEqual(out['depth220_pending'], 0)
        self.assertEqual(out['batch_attempted'], 0)
        self.assertEqual(history.ls.calls, [])


if __name__ == '__main__':
    unittest.main()
