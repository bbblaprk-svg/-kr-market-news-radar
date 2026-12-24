import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from . import engine as e
from .limit_attack import LimitAttackTracker
from .runtime_hotfix_v10 import _install_operations_audit
from .topdown_fullscan_adapter_v1 import TopdownRuntime


class BoardTransport(unittest.TestCase):
    def test_registry_1583_pages_and_change_detection(self):
        with tempfile.TemporaryDirectory() as tmp:
            ops=e.Operations(data_dir=tmp)
            with ops.store.connect() as db:
                for i in range(1583):
                    code=f'{i:06}'
                    row={'market':'KRX','lane':'V17_ACTION_PRE','code':code,'classification':'WATCH',
                         'candidate_seen_at':'2026-12-21T10:00:00+09:00'}
                    db.execute('INSERT INTO candidates VALUES (?,?,?,?,?,?,?,?,?,?)',
                        ('KRX:V17_ACTION_PRE:'+code,'KRX','V17_ACTION_PRE',code,1,json.dumps(row),None,None,1,None))
            with patch.object(e.Operations,'api',e.Operations.api),patch.object(e.Operations,'local',e.Operations.local):
                _install_operations_audit(e)
                u='/api/operations/board?market=KRX&lane=V17_ACTION_PRE&view=all&limit=300'
                offset=0; codes=[]; revision=None; counts=[]
                while offset is not None:
                    status,d=ops.api(u+f'&offset={offset}'+(f'&pool_revision={revision}' if revision else ''))
                    self.assertEqual(status,200)
                    self.assertEqual(d['total'],1583)
                    self.assertEqual(d['page_row_count'],len(d['rows']))
                    revision=d['pool_revision']
                    codes.extend(z['code'] for z in d['rows'])
                    counts.append(len(d['rows']))
                    offset=d['next_offset']
                self.assertEqual(counts,[300,300,300,300,300,83])
                self.assertEqual(len(set(codes)),1583)
                with ops.store.connect() as db:
                    db.execute("UPDATE candidates SET active=0 WHERE code='000000'")
                self.assertEqual(ops.api(u+'&offset=300&pool_revision='+revision)[0],409)

    def test_final_krx_projection_keeps_real_limit_attack(self):
        row={'code':'005930','market':'KRX','limit_attack_state':'LIMIT_ATTACK'}
        payload={'rows':[row],'total':1,'board_status':'READY','limit_attack':{'status':'READY'},'scan':{}}
        with patch.object(e.Operations,'api',lambda self,raw:(200,payload)),patch.object(e.Operations,'local',e.Operations.local):
            _install_operations_audit(e)
            status,d=e.Operations.api(SimpleNamespace(runtime={}),'/api/operations/board?market=KRX&lane=LIMIT_ATTACK')
        self.assertEqual((status,d['total'],d['rows']), (200,1,[row]))
        self.assertEqual(d['producer_scope'],'KRX_LIMIT_ATTACK_SIDECAR')

    def test_limit_empty_input_is_not_verified_zero(self):
        with tempfile.TemporaryDirectory() as tmp:
            tr=LimitAttackTracker(Path(tmp)/'state.json')
            current=datetime(2026,12,22,9,40,tzinfo=e.KST)
            z=tr.refresh([],current)
            self.assertEqual(z['status'],'PENDING')
            self.assertEqual(z['valid_new_quote_symbols'],0)
            self.assertEqual(tr.board('KRX')['status'],'PENDING')

    def test_daily_pending_reason_is_not_a_reject(self):
        obj=object.__new__(TopdownRuntime)
        reason={}
        with patch.object(e,'last_closed_session',return_value='2026-12-21'):
            self.assertIsNone(obj._closed_daily({},'005930',None,reason))
            self.assertEqual(reason['005930'],'HISTORY_ROWS_UNAVAILABLE')
            self.assertIsNone(obj._closed_daily({'005930':[{'date':'2026-12-20'}]},'005930',None,reason))
            self.assertEqual(reason['005930'],'EXPECTED_DAILY_DATE_MISSING')
            self.assertIsNone(obj._closed_daily({'005930':[{'date':'2026-12-21'}]},'005930',None,reason))
            self.assertEqual(reason['005930'],'INSUFFICIENT_220_DAILY_BARS')
