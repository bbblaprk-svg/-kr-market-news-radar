import os,sqlite3,tempfile, unittest
from unittest.mock import patch
from datetime import datetime
from pathlib import Path
from operations.broker_minute_consumer import read_batch,shadow_evaluate,KST
import re, sys, types
container=Path(__file__).resolve().parents[1]/'Dockerfile.alpha500-onebox.txt'
match=re.search(r"(?ms)^COPY [^\n]*VPA_LS_V2_EOF[^\n]*\n(.*?)^VPA_LS_V2_EOF$",container.read_text(encoding='utf-8'))
if not match:
 raise RuntimeError('Cannot locate the Radar minute decision engine in its Dockerfile.')
ref=types.ModuleType('_broker_minute_radar_reference')
sys.modules[ref.__name__]=ref
exec(compile(match[1],str(container),'exec'),ref.__dict__)
LSVolumeDirectionBridge,_Series,MinuteBar=ref.LSVolumeDirectionBridge,ref._Series,ref.MinuteBar
class TestConsumer(unittest.TestCase):
 def setUp(self):
  self.s=tempfile.TemporaryDirectory(); self.addCleanup(self.s.cleanup)
  self.db=Path(self.s.name)/'db'
  with sqlite3.connect(self.db) as c:
   c.execute('create table validation_bars(provider,venue,day,code,minute,open,high,low,close,volume)')
   for venue in ('NX','J'):
    for m in range(22,33):
     c.execute('insert into validation_bars values(?,?,?,?,?,?,?,?,?,?)',('KIS',venue,'20261209','005930',f'18{m:02}00',500,520,490,510,20))
  self.asof=datetime(2026,12,9,18,32,10,tzinfo=KST)
 def read(self):
  return read_batch(self.db,'NXT','NXT_AFTER','005930',self.asof)
 def test_entrypoint(self):
  r=self.read();self.assertEqual(len(r.bars),10);self.assertEqual(r.bars[-1][0].minute,31)
  with patch.dict(os.environ,{'RESULT_DIR':self.s.name,'VOLUME_DIRECTION_HISTORY_PATH':str(Path(self.s.name)/'history'),'VOLUME_DIRECTION_STATE_PATH':str(Path(self.s.name)/'state')}):
   got=shadow_evaluate(r,LSVolumeDirectionBridge(),_Series,MinuteBar)
  self.assertTrue(got['evaluated']);self.assertFalse(got['entry_eligible'])
 def test_missing_does_not_fall_back_to_krx(self):
  with sqlite3.connect(self.db) as c: c.execute("delete from validation_bars where venue='NX' and minute='182600'")
  b=self.read();self.assertEqual(b.status,'MISSING_COMPLETED_MINUTES');self.assertEqual(b.missing,('182600',));self.assertFalse(b.bars)
 def test_duplicate(self):
  with sqlite3.connect(self.db) as c: c.execute("insert into validation_bars select * from validation_bars where venue='NX' and minute='182600'")
  self.assertEqual(self.read().status,'BAD_OR_DUPLICATE_ROW')
 def test_wrong_session(self):
  with self.assertRaisesRegex(ValueError,'VENUE_SESSION'): read_batch(self.db,'KRX','NXT_AFTER','005930',self.asof)
 def test_db_absent(self):
  self.db.unlink(); self.assertEqual(self.read().status,'ARCHIVE_UNAVAILABLE')
 def test_no_bar_from_before_session(self):
  self.asof=self.asof.replace(hour=15,minute=35); self.assertEqual(self.read().status,'SESSION_WARMUP_OR_CLOSED')
 def test_date_no_reuse(self):
  self.asof=self.asof.replace(day=10);self.assertEqual(self.read().status,'MISSING_COMPLETED_MINUTES')

