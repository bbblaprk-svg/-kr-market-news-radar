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
        f=Fixture();f.env.update(Handler=type('Handler',(),{'do_GET':lambda self:'old','_json':lambda self,s,d:(s,d)}),LIVE_LOCK=threading.Lock(),LIVE_QUOTE_META={},WS_STALE_SECONDS=8,_quote_is_fresh=lambda c:False,_quote_source=lambda c:"",_set_live_quote=lambda *a:None,get_engine=lambda:f.env["ENGINE"])
        cls=type('History',(),{'multi_quotes':lambda obj,codes:{}})
        with patch('importlib.import_module',return_value=SimpleNamespace(FastHistory500=cls)),patch.object(m.Feed,'start'):
            m.install(f.env);m.install(f.env)
        h=f.env['Handler']();h.path='/legacy';self.assertEqual(h.do_GET(),'old')
        h.path='/api/ls-fullmarket/status?market=KRX';self.assertEqual(h.do_GET()[0],200)
        h.path='/api/ls-fullmarket/status?market=OTHER';self.assertEqual(h.do_GET()[0],400)
        f.env['LIVE_QUOTE_META']['000001']={'venue':'NXT','source':'WS:NS3','updated_kst':f.now.isoformat(),'recv_monotonic':time.monotonic()}
        self.assertFalse(f.env['_quote_is_fresh']('000001'));self.assertEqual(f.env['_quote_source']('000001'),'')
        f.env['LIVE_QUOTE_META']['000001'].update(venue='KRX',source='WS:S3_');f.env['_set_live_quote']('000001',{'price':100,'chetime':'100000'},'WS:S3_','KRX');self.assertTrue(f.env['_quote_is_fresh']('000001'))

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

class V11Tests(unittest.TestCase):
    def test_alpha_probe_exact_response(self):
        f=Fixture(); tag=m.market_tag(f.env); f.feed.refresh(tag)
        self.assertTrue(f.feed.alpha_batch(f.ls,tag,'0015S0'))
        x=f.feed.api('KRX'); self.assertEqual(x['alpha_probe_status']['0015S0']['state'],'VERIFIED');self.assertEqual(x['unsupported_codes'],[])
        self.assertEqual(f.calls[0][1]['t8407InBlock']['shcode'],'0015S0')
    def test_alpha_probe_unreturned(self):
        f=Fixture();tag=m.market_tag(f.env);f.feed.refresh(tag)
        f.ls._post_tr=lambda *a:SimpleNamespace(json=lambda:{'t8407OutBlock1':[]})
        self.assertTrue(f.feed.alpha_batch(f.ls,tag,'0015S0'));self.assertTrue(f.feed.alpha_batch(f.ls,tag,'0015S0'))
        x=f.feed.api('KRX');self.assertIn('0015S0',x['unsupported_codes']);self.assertEqual(x['bg_calls'],1)
    def test_nxt_alpha_requires_identity(self):
        self.assertEqual(m.parse_quotes({'t8450OutBlock':{'price':100}},'NXT',['0015S0']),{})
        self.assertEqual(m.parse_quotes({'t8450OutBlock':{'price':100,'shcode':'N0015S0','exchname':'NXT'}},'NXT',['0015S0'])['0015S0']['price'],100)
    def test_missing_numeric_reason(self):
        f=Fixture();tag=m.market_tag(f.env);f.feed.refresh(tag)
        f.ls._post_tr=lambda *a:SimpleNamespace(json=lambda:{'t8407OutBlock1':[]})
        f.feed.background_batch(f.ls,tag,['000001'])
        self.assertIn({'code':'000001','name':'a','reason':'NO_VALID_EXACT_RESPONSE'},f.feed.api('KRX')['missing_codes'])
    def test_shadow_is_read_only_and_session_scoped(self):
        f=Fixture();tag=m.market_tag(f.env);f.feed.refresh(tag);f.feed.background_batch(f.ls,tag,['000001'])
        self.assertEqual(f.feed.shadow('KRX',['000001','000002'])['matched'],1)
        self.assertEqual(len(f.calls),1);f.now=f.now.replace(hour=16)
        self.assertEqual(f.feed.shadow('KRX',['000001'])['matched'],0)
    def test_foreground_mismatched_quote_not_returned(self):
        f=Fixture();self.assertEqual(f.feed.foreground(lambda obj,codes:{'000001':{'price':100,'exchname':'NXT'}},f.obj,['000001']),{})
    def test_shadow_board_joins_without_broker_calls(self):
        f=Fixture();tag=m.market_tag(f.env);f.feed.refresh(tag);f.feed.background_batch(f.ls,tag,['000001'])
        f.env['OPERATIONS']=SimpleNamespace(api=lambda path:(200,{'market':'KRX','total':4,'rows':[{'code':'000001'},{'code':'000002'}],'status':'PENDING'}))
        x=f.feed.shadow_board('KRX');self.assertEqual(x['matched'],1);self.assertEqual(x['candidate_total'],4);self.assertFalse(x['entry_eligible']);self.assertEqual(len(f.calls),1)
        self.assertEqual(f.feed.shadow_board('NXT')['status'],'PENDING_ENGINE_BOARD')
    def test_probe_budget(self):
        f=Fixture();tag=m.market_tag(f.env);names={f'00{i:02}A0':str(i) for i in range(37)}
        self.assertEqual(len(f.feed.probe_schedule(tag,names)),4)
    def test_verified_alpha_batched_separately(self):
        f=Fixture();tag=m.market_tag(f.env);names={f'00{i:02}A0':str(i) for i in range(37)}
        for c in names:f.feed.probes[(tag,c)]={'state':'VERIFIED','mono':time.monotonic()}
        self.assertEqual(len(f.feed.verified_alpha_batches(tag,names)),1)
        self.assertEqual(len(f.feed.verified_alpha_batches(tag,names)[0]),37)
        self.assertEqual(f.feed.probe_schedule(tag,names),[])

class FinalTests(unittest.TestCase):
    def test_conflicting_identifiers(self):
        self.assertEqual(m.parse_quotes({'t8407OutBlock1':[{'shcode':'000001','ex_shcode':'000002','price':100}]},'KRX',['000001']),{})
        self.assertEqual(m.parse_quotes({'t8450OutBlock':{'shcode':'000001','exchname':'NXT','exchgubun':'K','price':100}},'NXT',['000001']),{})
    def test_invalid_nxt_code_no_positional_fallback(self):
        self.assertEqual(m.parse_quotes({'t8450OutBlock':{'shcode':'bad','price':100}},'NXT',['000001']),{})
    def test_alpha_probe_fairness(self):
        f=Fixture();tag=m.market_tag(f.env);names={f'00{i:02}A0':str(i) for i in range(37)}
        first=f.feed.probe_schedule(tag,names)
        for c in first:f.feed.probes[(tag,c)]={'state':'PROBE_ERROR','mono':time.monotonic()-600}
        self.assertFalse(set(first)&set(f.feed.probe_schedule(tag,names)))
    def test_verified_ws_event_and_session(self):
        f=Fixture();tag=m.market_tag(f.env);f.feed.refresh(tag)
        self.assertTrue(f.feed.observe_ws('000001',{'price':100,'chetime':'100000'},'WS:S3_','KRX'))
        self.assertEqual(f.feed.api('KRX')['ws_verified_fresh'],1)
        self.assertFalse(f.feed.observe_ws('000002',{'price':100,'chetime':'095900'},'WS:S3_','KRX'))
        self.assertFalse(f.feed.observe_ws('000002',{'price':100,'chetime':'100000'},'WS:NS3','KRX'))
        self.assertEqual(f.feed.api('KRX')['ws_event_counts']['rejected'],2)
        f.now=f.now.replace(hour=16);self.assertEqual(f.feed.api('KRX')['ws_verified_fresh'],0)
        self.assertTrue(f.feed.observe_ws('000001',{'price':200,'chetime':'160000'},'WS:NS3','NXT'))
        self.assertEqual(len(f.feed.ws_events),1)
    def test_ws_out_of_order_missing_future(self):
        f=Fixture();f.now=f.now.replace(second=5)
        self.assertTrue(f.feed.observe_ws('000001',{'price':100,'chetime':'100004'},'WS:S3_','KRX'))
        for q in ({'price':100,'chetime':'100003'},{'price':100,'chetime':'100006'},{'price':100}):self.assertFalse(f.feed.observe_ws('000001',q,'WS:S3_','KRX'))
        self.assertEqual(f.feed.ws_counts['out_of_order'],1)
        self.assertEqual(f.feed.ws_counts['rejected'],2)
    def test_membership_identity_change_removes_cache(self):
        f=Fixture();tag=m.market_tag(f.env);f.feed.refresh(tag);f.feed.background_batch(f.ls,tag,['000001'])
        f.feed.universes[tag]['mono']-=301;f.feed.members=lambda v:{'000001':'different'};f.feed.refresh(tag)
        self.assertEqual(f.feed.api('KRX')['covered'],0)
    def test_ws_age_not_refreshed_by_api(self):
        f=Fixture();tag=m.market_tag(f.env);f.feed.refresh(tag);f.feed.observe_ws('000001',{'price':100,'chetime':'100000'},'WS:S3_','KRX')
        f.feed.ws_events[(tag,'000001')]['mono']-=9
        self.assertEqual(f.feed.api('KRX')['ws_verified_fresh'],0)
        self.assertEqual(f.feed.api('KRX')['ws_verified_symbols'],1)

    def test_ws_price_never_overwrites_rest(self):
        f=Fixture();tag=m.market_tag(f.env);f.feed.refresh(tag);f.feed.background_batch(f.ls,tag,['000001'])
        f.feed.observe_ws('000001',{'price':101,'chetime':'100000'},'WS:S3_','KRX')
        row=f.feed.api('KRX',0,1)['rows'][0]
        self.assertEqual(row['quote']['price'],100);self.assertEqual(row['ws_price'],101)
        self.assertEqual(row['source_timestamp_quality'],'REQUEST_TIMESTAMP');self.assertEqual(row['ws_quality'],'EVENT_CURRENT')
        self.assertEqual(row['ws_event_timestamp'],'2026-12-09T10:00:00+09:00')
    def test_ws_audit_error_does_not_raise_into_socket(self):
        f=Fixture();writes=[]
        f.env.update(Handler=type('Handler',(),{'do_GET':lambda self:'old','_json':lambda self,s,d:(s,d)}),LIVE_LOCK=threading.Lock(),LIVE_QUOTE_META={},WS_STALE_SECONDS=8,_quote_is_fresh=lambda c:False,_quote_source=lambda c:'',_set_live_quote=lambda *a:writes.append(a),get_engine=lambda:f.env['ENGINE'])
        cls=type('History',(),{'multi_quotes':lambda obj,codes:{}})
        with patch('importlib.import_module',return_value=SimpleNamespace(FastHistory500=cls)),patch.object(m.Feed,'start'):
            m.install(f.env)
        feed=f.env['_LS_FULLMARKET_FEED']
        with patch.object(feed,'observe_ws',side_effect=RuntimeError('fixture')):
            f.env['_set_live_quote']('000001',{'price':100,'chetime':'100000'},'WS:S3_','KRX')
        self.assertEqual(writes,[]);self.assertEqual(feed.ws_counts['audit_errors'],1)
        f.env['_set_live_quote']('000001',{'price':100,'chetime':'100000'},'WS:S3_','KRX')
        self.assertEqual(len(writes),1)

if __name__=='__main__':unittest.main(verbosity=2)
