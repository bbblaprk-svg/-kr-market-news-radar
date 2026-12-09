import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch
import threading, time
from pathlib import Path
from tempfile import TemporaryDirectory
try:
    from operations import ls_fullmarket_feed_v1 as m
except ImportError:
    import ls_fullmarket_feed_v1 as m

KST=timezone(timedelta(hours=9))
class Fixture:
    def __init__(self):
        self.now=datetime(2026,12,9,10,0,tzinfo=KST)
        self.calls=[]
        self.ls=SimpleNamespace(_post_tr=self.post)
        self.env={'market_session_now':self.session,'now_kst_iso':lambda:self.now.isoformat(),'ENGINE':SimpleNamespace(ls=self.ls)}
        self.obj=SimpleNamespace(venue='KRX',exchgubun='K',ls=self.ls)
        self.feed=m.Feed(self.env,lambda venue:{'000001':'a','000002':'b','0015S0':'alpha'})
    def session(self,now=None):
        n=now or self.now
        return {'scan_allowed':True,'venue':'KRX' if n.hour<15 else 'NXT','session':'KRX_REGULAR' if n.hour<15 else 'NXT_AFTER'}
    def post(self,path,tr,body):
        self.calls.append((tr,body))
        if tr=='t8407':
            a=body['t8407InBlock']['shcode']; rows=[{'shcode':a[i:i+6],'price':100} for i in range(0,len(a),6)]
            data={'rsp_cd':'00000','t8407OutBlock1':rows}
        else:data={'rsp_cd':'00000','t8450OutBlock':{'price':200,'exchname':'NXT'}}
        return SimpleNamespace(json=lambda:data)
    def original(self,obj,codes):
        self.calls.append(('legacy',list(codes)))
        return {c:{'price':100,'shcode':c} for c in codes}

class Tests(unittest.TestCase):
    def test_membership_and_duplicate(self):
        row={'code':'000001','market':'KRX','market_division':'J','name':'a'}
        self.assertEqual(m.membership({'total':1,'rows':[row]},'KRX'),{'000001':'a'})
        for data in [{'total':2,'rows':[row]},{'total':2,'rows':[row,row]},{'total':1,'rows':[dict(row,market='NXT')]}]:
            with self.assertRaises(ValueError):m.membership(data,'KRX')
    def test_krx_exact_identity_duplicate_and_wrong_market(self):
        rows=[{'shcode':'000001','price':100},{'shcode':'000001','price':200},{'shcode':'000002','price':100,'exchname':'NXT'},{'price':100},{'shcode':'000003','price':'nan'}]
        self.assertEqual(m.parse_quotes({'t8407OutBlock1':rows},'KRX',['000001','000002','000003']),{})
    def test_nxt_single_request_and_wrong_identity(self):
        self.assertEqual(m.parse_quotes({'t8450OutBlock':{'price':100,'exchname':'NXT'}},'NXT',['000001'])['000001']['price'],100)
        self.assertEqual(m.parse_quotes({'t8450OutBlock':{'price':100,'shcode':'000002'}},'NXT',['000001']),{})
        self.assertEqual(m.parse_quotes({'t8450OutBlock':{'price':100,'exchname':'KRX'}},'NXT',['000001']),{})
    def test_no_silent_rate_error(self):
        with self.assertRaisesRegex(ValueError,'IGW00201'):m.parse_quotes({'rsp_cd':'IGW00201'},'KRX',['000001'])
    def test_background_reused_by_foreground(self):
        f=Fixture(); tag=m.market_tag(f.env); f.feed.refresh(tag)
        self.assertTrue(f.feed.background_batch(f.ls,tag,['000001']))
        self.assertEqual(f.feed.foreground(f.original,f.obj,['000001','000002']),{'000001':{'shcode':'000001','price':100},'000002':{'shcode':'000002','price':100}})
        self.assertEqual(len(f.calls),2);self.assertEqual(f.calls[-1],('legacy',['000002']))
        f.feed.foreground(f.original,f.obj,['000002']);self.assertEqual(len(f.calls),2)
        self.assertEqual(f.feed.reused,2)
    def test_foreground_priority(self):
        f=Fixture();f.feed.waiting=1
        self.assertFalse(f.feed.background_batch(f.ls,m.market_tag(f.env),['000001']));self.assertEqual(f.calls,[])
    def test_request_clock_and_unsupported_visible(self):
        f=Fixture();tag=m.market_tag(f.env);f.feed.refresh(tag);f.feed.background_batch(f.ls,tag,['000001','000002'])
        x=f.feed.api('KRX',0,10);self.assertEqual(x['total'],3);self.assertEqual(x['rest_current'],2);self.assertEqual(x['unsupported_codes'],['0015S0']);self.assertEqual(x['status'],'PARTIAL')
        self.assertEqual(x['rows'][0]['source_timestamp_quality'],'REQUEST_TIMESTAMP')
        self.assertEqual(x['direct_parser_rest_current'],2)
    def test_no_relabel_after_session_change(self):
        f=Fixture();tag=m.market_tag(f.env);f.feed.refresh(tag);f.feed.background_batch(f.ls,tag,['000001'])
        f.now=f.now.replace(hour=16); new=m.market_tag(f.env);f.feed.refresh(new);f.feed.background_batch(f.ls,new,['000001'])
        self.assertEqual(f.feed.api('KRX',0,3)['rest_current'],0)
        self.assertEqual(f.feed.api('KRX',0,3)['rows'][0]['quality'],'REFERENCE_ONLY')
        self.assertEqual(f.feed.api('NXT',0,3)['rows'][0]['quote']['price'],200)
    def test_reject_midflight_venue_change(self):
        f=Fixture();tag=m.market_tag(f.env);f.feed.refresh(tag)
        original=f.ls._post_tr
        def changing(*a):
            r=original(*a);f.now=f.now.replace(hour=16);return r
        f.ls._post_tr=changing
        f.feed.background_batch(f.ls,tag,['000001']);self.assertEqual(f.feed.api('KRX')['covered'],0)
    def test_stale_cache_does_not_refresh_on_read(self):
        f=Fixture();tag=m.market_tag(f.env);f.feed.refresh(tag);f.feed.background_batch(f.ls,tag,['000001'])
        r=f.feed.cache[(tag,'000001')];r['mono']-=60
        self.assertEqual(f.feed.api('KRX')['rest_current'],0)
        self.assertEqual(f.feed.api('KRX')['rest_current'],0)
    def test_membership_error_never_ready(self):
        f=Fixture();tag=m.market_tag(f.env)
        f.feed.members=lambda v:(_ for _ in ()).throw(ValueError('incomplete'))
        self.assertIsNone(f.feed.refresh(tag));self.assertEqual(f.feed.api('KRX')['status'],'PENDING_MEMBERSHIP')
    def test_foreground_batch_50(self):
        f=Fixture();codes=[f'{i:06}' for i in range(1,2379)]
        f.feed.foreground(f.original,f.obj,codes)
        self.assertEqual(len(f.calls),48);self.assertEqual(sum(len(c) for _,c in f.calls),2378)
        self.assertTrue(all(len(c)<=50 for _,c in f.calls))
    def test_foreground_source_clock_not_promoted(self):
        f=Fixture();tag=m.market_tag(f.env);f.feed.refresh(tag);f.feed.foreground(f.original,f.obj,['000001'])
        x=f.feed.api('KRX',0,3);self.assertEqual(x['direct_parser_rest_current'],0);self.assertEqual(x['legacy_request_bound_rest_current'],1)
        self.assertEqual(x['rows'][0]['quality'],'REST_CURRENT_LEGACY_REFERENCE')
    def test_api_install_and_legacy_route(self):
        f=Fixture();f.env.update(Handler=type('Handler',(),{'do_GET':lambda self:'old','_json':lambda self,s,d:(s,d)}),LIVE_LOCK=threading.Lock(),LIVE_QUOTE_META={},WS_STALE_SECONDS=8,_quote_is_fresh=lambda c:False,_quote_source=lambda c:"",get_engine=lambda:f.env["ENGINE"])
        cls=type('History',(),{'multi_quotes':lambda obj,codes:{}})
        with patch('importlib.import_module',return_value=SimpleNamespace(FastHistory500=cls)),patch.object(m.Feed,'start'):
            m.install(f.env);m.install(f.env)
        h=f.env['Handler']();h.path='/legacy';self.assertEqual(h.do_GET(),'old')
        h.path='/api/ls-fullmarket/status?market=KRX';self.assertEqual(h.do_GET()[0],200)
        h.path='/api/ls-fullmarket/status?market=OTHER';self.assertEqual(h.do_GET()[0],400)
        f.env['LIVE_QUOTE_META']['000001']={'venue':'NXT','source':'WS:NS3','updated_kst':f.now.isoformat(),'recv_monotonic':time.monotonic()}
        self.assertFalse(f.env['_quote_is_fresh']('000001'));self.assertEqual(f.env['_quote_source']('000001'),'')
        f.env['LIVE_QUOTE_META']['000001']['venue']='KRX';self.assertTrue(f.env['_quote_is_fresh']('000001'))

    def test_full_nxt_single_request_coverage(self):
        f=Fixture();f.now=f.now.replace(hour=16);tag=m.market_tag(f.env)
        codes=[f'{i:06}' for i in range(1,445)]
        f.feed.members=lambda v:{c:c for c in codes};f.feed.refresh(tag)
        for c in codes:self.assertTrue(f.feed.background_batch(f.ls,tag,[c]))
        x=f.feed.api('NXT');self.assertEqual(x['total'],444);self.assertEqual(x['rest_current'],444)
        self.assertEqual(len(f.calls),444);self.assertTrue(all(t=='t8450' and b['t8450InBlock']['exchgubun']=='N' for t,b in f.calls))
    def test_build_hook_idempotent_preserves_guard_and_docstring(self):
        source='def main():\n    """old"""\n    latest = load_latest()\n\nif __name__ == "__main__":\n    main()\n'
        with TemporaryDirectory() as d:
            p=Path(d)/'app.py';p.write_text(source)
            self.assertEqual(m.inject_main(p),'PATCHED');out=p.read_text()
            self.assertIn('\nif __name__ == "__main__":\n    main()',out)
            self.assertIn('    """old"""\n    # LS_FULLMARKET_FEED_V1_HOOK',out)
            self.assertEqual(m.inject_main(p),'ALREADY_PATCHED');self.assertEqual(out,p.read_text())
    def test_build_rejects_missing_main(self):
        with TemporaryDirectory() as d:
            p=Path(d)/'app.py';p.write_text('pass\n')
            with self.assertRaises(RuntimeError):m.inject_main(p)
    def test_fairness_after_waiting(self):
        f=Fixture();f.feed.waiting=1;f.feed.bg_wait_since=time.monotonic()-4
        self.assertTrue(f.feed.background_batch(f.ls,m.market_tag(f.env),['000001']))
        self.assertEqual(len(f.calls),1)
    def test_conflicting_legacy_quote_not_published(self):
        f=Fixture();tag=m.market_tag(f.env);f.feed.refresh(tag)
        f.feed.foreground(lambda obj,codes:{'000001':{'price':100,'exchname':'NXT'}},f.obj,['000001'])
        self.assertEqual(f.feed.api('KRX')['covered'],0)

if __name__=='__main__':unittest.main(verbosity=2)
