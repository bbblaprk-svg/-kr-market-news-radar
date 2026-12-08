import unittest
from types import SimpleNamespace
from .engine import dt
from .flow_evidence import FlowCache,project_kis_flow
from .independent_result_hub import manifest,install_hub

class EvidenceHubTests(unittest.TestCase):
    def setUp(self):
        self.current=dt("2026-12-08T22:50:00+09:00")
        self.row={"venue":"KRX","market":"KOSPI","source_investor":"KIS_FHPTJ04030000","source_program":"KIS_FHPPG04600101_KRX","foreign_net_amt":-1057935,"institution_net_amt":290990,"program_net_amt":-215185,"source_time":"2026-12-08T22:49:30+09:00"}
        self.raw={"status":"READY","latest":{"KRX:KOSPI":self.row}}
    def test_closed_request_clock_reference(self):
        z=project_kis_flow(self.raw,"KRX",self.current)
        self.assertEqual(z["market_rows"][0]["foreign_net_amt"],-1057935)
        self.assertEqual(z["market_rows"][0]["clock_quality"],"SESSION_CLOSED_REFERENCE")
        self.assertIsNone(z["personal_net"])
        self.assertFalse(z["entry_eligible"])
    def test_no_nxt_investor_copy_and_no_rank_leak(self):
        self.raw["latest"]["NXT:KOSPI"]=dict(self.row,venue="NXT",source_program="KIS_FHPPG04600101_NXT",program_net_amt=18078)
        self.raw["rankings"]={"ts":self.row["source_time"],"data":{"KOSPI":{"FOREIGN":{"BUY":[{"code":"005930"}]}}}}
        z=project_kis_flow(self.raw,"NXT",self.current)
        self.assertIsNone(z["market_rows"][0]["foreign_net_amt"])
        self.assertEqual(z["market_rows"][0]["program_net_amt"],18078)
        self.assertEqual(z["stock_flow_rank"],{})
    def test_bad_source_stale_or_missing_is_not_zero(self):
        self.row["source_program"]="STALE:KIS_FHPPG04600101_KRX:Error"
        self.row["institution_net_amt"]=None
        z=project_kis_flow(self.raw,"KRX",self.current)
        self.assertIsNone(z["market_rows"][0]["program_net_amt"])
        self.assertIsNone(z["market_rows"][0]["institution_net_amt"])
    def test_flow_cache_one_request_and_failure_backoff(self):
        calls=[];clock=[0]
        def fetch(url):
            calls.append(url)
            if len(calls)>1:raise RuntimeError("offline")
            return self.raw
        c=FlowCache(SimpleNamespace(kis="http://test",fetch=fetch),clock=lambda:clock[0])
        for _ in range(20):self.assertIs(c.get()[0],self.raw)
        self.assertEqual(len(calls),1)
        clock[0]=61
        self.assertEqual(c.get()[1],"RuntimeError")
        self.assertIs(c.get()[0],self.raw)
        self.assertEqual(len(calls),2)
    def test_hub_independent_and_venue_specific(self):
        ops=SimpleNamespace(kis="http://test",runtime={"markets":{"KRX":{"status":"PENDING","rows_scanned":2378}}},api=lambda path:(404,{}))
        app={"load_latest_for_venue":lambda market:{"venue":"NXT","timestamp_kst":"2026-12-08T19:47:00+09:00","sector_energy":[{"energy":75}]}}
        z=manifest(ops,app,"KRX",self.current)
        self.assertEqual(z["engine_status"],"PENDING")
        self.assertEqual(z["sector_reference"]["rows"],[])
        self.assertIn("TOPDOWN",z["sources"])
        self.assertNotIn("NXT_NEXTDAY",z["sources"])
        self.assertFalse(z["entry_eligible"])
        install_hub(ops,app)
        self.assertEqual(ops.api("/api/operations/engine-results?market=BAD")[0],400)
        self.assertEqual(ops.api("/api/other")[0],404)

    def test_recovered_cycle_is_separate_from_live_runtime(self):
        at="2026-12-08T19:47:00+09:00"
        row={"market":"NXT","at":at,"status":"READY","payload":{"scan_at":at,"status":"READY","rows_scanned":443,"lanes":{"NXT_POST_ACCEL_LANE":{"status":"READY"}}}}
        ops=SimpleNamespace(kis="http://test",runtime={},store=SimpleNamespace(records=lambda *a:{"rows":[row]}))
        z=manifest(ops,{},"NXT",self.current)
        self.assertEqual(z["engine_status"],"PENDING")
        self.assertEqual(z["runtime_recovery_status"],"REFERENCE_ONLY")
        self.assertEqual(z["last_recorded_cycle"]["metadata"]["rows_scanned"],443)
        self.assertIsNone(z["sources"]["NXT_POST_ACCEL_LANE"]["producer_meta"])
        self.assertEqual(z["sources"]["NXT_POST_ACCEL_LANE"]["historical_producer_meta"]["status"],"READY")
        self.assertFalse(z["entry_eligible"])
        self.assertEqual(ops.runtime,{})
