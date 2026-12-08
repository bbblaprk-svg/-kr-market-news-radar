"""Pure offline tests for permanent KRX/NXT lifecycle invariants."""
import unittest
from .candidate_integrity import EvaluationEvidence, verified_scope, data_hold, quote_label, empty_lane_message, native_nxt_minute_proven

class CandidateIntegrityTests(unittest.TestCase):
    def test_current_krx_full_6_bars_authorizes_only_evaluated_code(self):
        p=verified_scope('KRX','RE_EXPLOSION_25',{'005930','0120G0'},source_complete=True,
                         last_close='2026-11-16',expected_close='2026-11-16')
        self.assertTrue(p.can_expire('0120G0','KRX','RE_EXPLOSION_25'))
        self.assertFalse(p.can_expire('000660','KRX','RE_EXPLOSION_25'))
        self.assertFalse(p.can_expire('005930','NXT','RE_EXPLOSION_25'))
    def test_old_close_must_never_clear_a_newer_kis_day(self):
        p=verified_scope('KRX','RE_EXPLOSION_25',{'005930'},source_complete=True,
                         last_close='2026-11-13',expected_close='2026-11-16')
        self.assertFalse(p.can_expire('005930','KRX','RE_EXPLOSION_25'))
    def test_empty_set_cannot_trigger_market_exit(self):
        p=verified_scope('KRX','RE_EXPLOSION_25',set(),source_complete=True,
                         last_close='2026-11-16',expected_close='2026-11-16')
        self.assertFalse(p.can_expire('005930','KRX','RE_EXPLOSION_25'))
    def test_nxt_and_krx_same_code_never_mix(self):
        p=verified_scope('NXT','NXT_POST_ACCEL_LANE',{'005930'},source_complete=True)
        self.assertTrue(p.can_expire('005930','NXT','NXT_POST_ACCEL_LANE'))
        self.assertFalse(p.can_expire('005930','KRX','NXT_POST_ACCEL_LANE'))
        with self.assertRaises(ValueError):
            EvaluationEvidence('NXT','RE_EXPLOSION_25',frozenset(),True)
    def test_data_hold_is_idempotent_even_after_fifty_missing_scans(self):
        p={'classification':'PRIME','decision':'PRIME','candidate_lifecycle':'CONFIRMED_THIS_CYCLE',
           'candidate_seen_at':'2026-11-13T15:00+09:00','candidate_miss_count':1,
           'signal_id':'confirmed-signal-id','gate_pending':[]}
        for n in range(50):
            p=data_hold(p,at='2026-11-16T19:00+09:00')
        self.assertEqual(p['classification'],'WATCH')
        self.assertEqual(p['decision'],'PENDING')
        self.assertEqual(p['candidate_lifecycle'],'DATA_HOLD')
        self.assertEqual(p['candidate_miss_count'],1)
        self.assertEqual(p['prior_verified_classification'],'PRIME')
        self.assertEqual(p['candidate_seen_at'],'2026-11-13T15:00+09:00')
        self.assertEqual(p['signal_id'],'confirmed-signal-id')
    def test_data_hold_does_not_resurrect_old_stale_state(self):
        p=data_hold({'candidate_stale':True,'candidate_miss_count':3,'gate_pending':[]},at='T')
        self.assertEqual(p['candidate_lifecycle'],'HIDDEN_STALE')
    def test_quote_timestamp_does_not_claim_exchange(self):
        self.assertIn('체결시각 미검증',quote_label({'price':107400,'quote_quality':'REST_CURRENT',
                         'timestamp_quality':'REQUEST_TIMESTAMP'}))
        self.assertIn('지연',quote_label({'price':107400,'quote_quality':'REST_STALE',
                         'timestamp_quality':'REQUEST_TIMESTAMP'}))
        self.assertEqual(quote_label({'price':'UNAVAILABLE'}),'시세 미수신')
    def test_empty_after_stale_daily_is_not_no_stocks(self):
        s={'status':'PENDING','re25_universe_status':'PENDING_PARTIAL_HISTORY',
           're25_evaluable_symbols':0,'rows_scanned':2404}
        self.assertIn('DATA_PENDING',empty_lane_message('KRX','RE_EXPLOSION_25',s))
        self.assertIn('0/2404',empty_lane_message('KRX','RE_EXPLOSION_25',s))
        self.assertIn('0건',empty_lane_message('KRX','RE_EXPLOSION_25',
                                {'re25_universe_status':'COMPLETE'}))
    def test_nxt_native_session_time_has_strict_proof(self):
        from datetime import datetime,timezone,timedelta
        current=datetime(2026,11,16,19,50,tzinfo=timezone(timedelta(hours=9)))
        r={'venue':'NXT','nxt_last_at':'2026-11-16T19:48','nxt_bar_count':70,
           'nxt_span_minutes':69,'nxt_recent60_count':60}
        self.assertTrue(native_nxt_minute_proven(r,current))
        self.assertFalse(native_nxt_minute_proven(dict(r,nxt_last_at='2026-11-16T15:30'),current))
        self.assertFalse(native_nxt_minute_proven(dict(r,venue='KRX'),current))
        self.assertFalse(native_nxt_minute_proven(dict(r,nxt_recent60_count=44),current))
        self.assertFalse(native_nxt_minute_proven(dict(r,nxt_last_at='UNAVAILABLE'),current))
    def test_unknown_scope_fails_closed(self):
        with self.assertRaises(ValueError):
            EvaluationEvidence('UNKNOWN','RE_EXPLOSION_25',frozenset(),True)


class NxtEvidenceContractTests(unittest.TestCase):
    def test_snapshot_rejects_mixed_venue_and_duplicates(self):
        from .nxt_evidence_contract import snapshot_rows_valid
        row={"market":"NXT","venue":"NXT","code":"005930"}
        base={"trade_date":"2026-11-27","lanes":{"NXT_POST_ACCEL_LANE":[row]}}
        self.assertTrue(snapshot_rows_valid(base))
        self.assertFalse(snapshot_rows_valid(dict(base,lanes={"NXT_POST_ACCEL_LANE":[dict(row,venue="KRX")]})))
        self.assertFalse(snapshot_rows_valid(dict(base,lanes={"NXT_POST_ACCEL_LANE":[row,row]})))
    def test_eod_price_visible_but_never_entry(self):
        from .nxt_evidence_contract import project_row
        from . import engine as e
        current=e.dt("2026-11-30T08:00:00+09:00")
        row={"market":"NXT","venue":"NXT","code":"005930","lane":"NXT_POST_ACCEL_LANE","price":10000,"price_asof":"2026-11-27T19:50:00+09:00","quote_quality":"REST_CURRENT","classification":"PRIME","decision":"BUY","native_entry_gate_status":"PASS"}
        result=project_row(row,None,e,current,False)
        self.assertEqual(result["price"],10000)
        self.assertEqual(result["quote_quality"],"REST_STALE")
        self.assertEqual(result["decision"],"PENDING")
        self.assertFalse(result["entry_eligible"])
    def test_native_proof_rejects_prior_day_even_if_age_limit_large(self):
        from datetime import datetime
        current=datetime.fromisoformat("2026-11-30T16:30:00+09:00")
        r={"venue":"NXT","nxt_last_at":"2026-11-27T19:50:00+09:00","nxt_bar_count":70,"nxt_span_minutes":69,"nxt_recent60_count":60}
        self.assertFalse(native_nxt_minute_proven(r,current,999999))
    def test_unknown_no_chase_does_not_pass(self):
        from .nxt_lane_repair_r8_2 import _enforce_row
        from datetime import datetime
        current=datetime.fromisoformat("2026-11-27T19:00:00+09:00")
        f={"venue":"NXT","nxt_last_at":"2026-11-27T18:59:00+09:00","gate_status":"PASS","nxt_bar_count":60,"nxt_span_minutes":60,"nxt_recent60_count":60,"entry_price":100,"stop_price":95,"target_price":112}
        row={"classification":"ARMED","lane":"NXT_POST_ACCEL_LANE","no_chase":None}
        z=_enforce_row(row,f,current)
        self.assertEqual(z["gates"]["NO_CHASE"],"PENDING")
        self.assertEqual(z["classification"],"WATCH")

    def test_distinct_source_proof_not_wall_clock_retries(self):
        import tempfile
        from datetime import timedelta
        from pathlib import Path
        from . import engine as e
        now=e.dt("2026-11-27T18:00:00+09:00")
        with tempfile.TemporaryDirectory() as td:
            store=e.Store(Path(td)/"db.sqlite")
            row={"market":"NXT","lane":"NXT_POST_ACCEL_LANE","code":"005930","name":"test","classification":"WATCH","decision":"PENDING","gate_pending":[]}
            store.reconcile("NXT",row["lane"],[row],{"005930":"a"},now)
            for i in range(1,4):store.reconcile("NXT",row["lane"],[],{"005930":"b"},now+timedelta(minutes=i))
            r=store.records("candidates","NXT")["rows"][0]["payload"]
            self.assertEqual(r["candidate_miss_count"],1)
            store.reconcile("NXT",row["lane"],[],{"005930":"c"},now+timedelta(minutes=4))
            store.reconcile("NXT",row["lane"],[],{"005930":"d"},now+timedelta(minutes=5))
            self.assertEqual(store.records("candidates","NXT")["total"],0)
            event=store.records("events","NXT")["rows"][0]
            self.assertEqual(event["event"],"EXIT")
            self.assertEqual(event["payload"]["candidate_miss_count"],3)
    def test_registry_observed_is_not_new_until_verified(self):
        import tempfile
        from pathlib import Path
        from . import engine as e
        now=e.dt("2026-11-27T18:00:00+09:00")
        with tempfile.TemporaryDirectory() as td:
            store=e.Store(Path(td)/"db.sqlite")
            row={"market":"NXT","lane":"NXT_POST_ACCEL_LANE","code":"005930","name":"test","classification":"WATCH","decision":"PENDING","gate_pending":[]}
            store.reconcile("NXT",row["lane"],[dict(row)],set(),now)
            self.assertEqual(store.records("events","NXT")["rows"][0]["event"],"OBSERVED")
            self.assertEqual(store.records("candidates","NXT")["rows"][0]["occurrences"],0)
            store.reconcile("NXT",row["lane"],[dict(row)],{"005930":"a"},now)
            self.assertEqual(store.records("events","NXT")["rows"][0]["event"],"NEW")
            self.assertEqual(store.records("candidates","NXT")["rows"][0]["occurrences"],1)

    def test_native_clock_normalizes_only_real_intraday_timestamp(self):
        from .candidate_integrity import native_nxt_timestamp
        from . import engine as e
        self.assertEqual(native_nxt_timestamp("2026-11-27T18:59"),"2026-11-27T18:59:00+09:00")
        self.assertIsNone(native_nxt_timestamp("2026-11-27"))
        self.assertIsNone(e.dt("2026-11-27T18:59"))
    def test_conflicting_market_tags_are_unusable(self):
        from . import engine as e
        self.assertIsNone(e.venue({"venue":"NXT","market":"KRX"}))
        self.assertEqual(e.venue({"venue":"NXT","market":"KOSDAQ"}),"NXT")
    def test_fresh_price_does_not_require_live_entry_eligibility(self):
        from .nxt_evidence_contract import project_row
        from . import engine as e
        now=e.dt("2026-11-27T18:59:30+09:00")
        row={"market":"NXT","venue":"NXT","code":"005930","lane":"NXT_POST_ACCEL_LANE","price":10000,"price_asof":"2026-11-27T18:59:00+09:00","quote_quality":"REST_CURRENT","classification":"WATCH"}
        z=project_row(row,None,e,now,False)
        self.assertEqual(z["price"],10000)
        self.assertEqual(z["quote_quality"],"REST_CURRENT")
        self.assertFalse(z["entry_eligible"])
        self.assertEqual(z["decision"],"PENDING")


    def test_entry_positive_and_negative_matrix(self):
        from .nxt_evidence_contract import project_row, REQUIRED
        from . import engine as e
        now=e.dt("2026-11-27T18:59:30+09:00")
        ts="2026-11-27T18:59:00+09:00"
        src={"market":"NXT","venue":"NXT","code":"005930","lane":"NXT_POST_ACCEL_LANE","price":10000,"price_asof":ts,"quote_quality":"FRESH","classification":"ARMED","native_entry_gate_status":"PASS","no_chase":False}
        reg=dict(src,classification="PRIME",decision="PRIME",data_status="READY",candidate_lifecycle="CONFIRMED_THIS_CYCLE",candidate_seen_at=ts,signal_asof=ts,timestamp_quality="EXCHANGE_TIMESTAMP",change_pct=3,stop_price=9700,target_price=10700,ls_price=10000,ls_venue="NXT",ls_asof=ts,ls_crosscheck=True,gates={k:"PASS" for k in REQUIRED})
        self.assertTrue(project_row(src,reg,e,now,True)["entry_eligible"])
        cases=[
            {"market":"KRX"},{"candidate_lifecycle":"DATA_HOLD"},{"data_status":"PENDING"},
            {"ls_venue":"KRX"},{"ls_asof":"2026-11-27T18:00:00+09:00"},{"ls_crosscheck":None},
            {"ls_price":10100},{"runtime_no_chase":True},{"change_pct":10},{"change_pct":None},
            {"stop_price":9400,"target_price":10500},{"price":10400},{"timestamp_quality":"REQUEST_TIMESTAMP"},
            {"gates":dict(reg["gates"],NEWS="PENDING")},{"gates":dict(reg["gates"],MARKET_STATE="FAIL")}
        ]
        for overrides in cases:
            with self.subTest(overrides=overrides):
                self.assertFalse(project_row(src,dict(reg,**overrides),e,now,True)["entry_eligible"])
        newer=dict(src,price=11000,price_asof="2026-11-27T18:59:20+09:00",classification="REJECT",no_chase=True)
        z=project_row(newer,reg,e,now,True)
        self.assertFalse(z["entry_eligible"])
        self.assertEqual(z["price"],11000)
        self.assertFalse(project_row(src,reg,e,now,False)["entry_eligible"])

    def test_zero_price_explicitly_unavailable(self):
        from .nxt_evidence_contract import project_row
        from . import engine as e
        now=e.dt("2026-11-27T18:59:30+09:00")
        row={"market":"NXT","venue":"NXT","code":"005930","lane":"NXT_POST_ACCEL_LANE","price":0,"price_asof":"2026-11-27T18:59:00+09:00"}
        z=project_row(row,None,e,now,True)
        self.assertIsNone(z["price"])
        self.assertEqual(z["quote_quality"],"UNAVAILABLE")
        self.assertFalse(z["entry_eligible"])
