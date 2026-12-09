from datetime import datetime
from pathlib import Path
import tempfile
import unittest

from operations.minute_archive import normalize_krx_pilot, insert, read_back, KST


class Archive(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db=Path(self.tmp.name)/"ok.sqlite"
        self.now=datetime(2026,12,9,17,51,tzinfo=KST)
        self.raw=dict(trade_date="20261209",minute_kst="175000",code="005930",
                      open="100",high="102",low="99",close="101",volume="500")
        self.rows=normalize_krx_pilot([self.raw])

    def test_restart_roundtrip_and_idempotent_retry(self):
        insert(self.db,self.rows,self.now)
        insert(self.db,self.rows,self.now)
        self.assertEqual(list(read_back(self.db,self.rows).values()),self.rows)

    def test_same_key_price_revision_does_not_overwrite(self):
        insert(self.db,self.rows,self.now)
        altered=normalize_krx_pilot([dict(self.raw,close="102")])
        with self.assertRaisesRegex(ValueError,"REVISION_CONFLICT"):
            insert(self.db,altered,self.now)
        self.assertEqual(list(read_back(self.db,self.rows).values()),self.rows)

    def test_current_and_invalid_bar_blocked(self):
        with self.assertRaisesRegex(ValueError,"BAR_STILL_OPEN"):
            insert(self.db,self.rows,self.now.replace(minute=50,second=59))
        with self.assertRaisesRegex(ValueError,"INVALID_KIS_OHLCV"):
            normalize_krx_pilot([dict(self.raw,low="200")])

    def test_duplicate_source_bar_blocked(self):
        with self.assertRaisesRegex(ValueError,"DUPLICATE_INPUT_BAR"):
            insert(self.db,self.rows*2,self.now)
