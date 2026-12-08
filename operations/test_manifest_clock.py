"""Actual KIS immutable scheduler-envelope regression, no broker I/O."""
import copy
import tempfile
import unittest
from datetime import datetime
from unittest.mock import patch
from . import engine as e

def actual_manifest():
    inner=dict(round_id="20261208_090804_KRX",
        ledger_version="MARKET_LEDGER_V1_4_3_HYBRID_FRESHNESS_SAFE",
        market="KRX",status="READY",trigger="scheduler",
        scheduled_slot="09:08:KRX",immutable=True)
    return dict(inner,manifest=dict(inner),started_at="2026-12-08T00:08:05.186094+00:00",
        completed_at="2026-12-08T00:17:28.899239+00:00")

class ManifestClockTests(unittest.TestCase):
    def test_actual_production_envelope(self):
        self.assertEqual(e.closed_trade_date_from_manifest(actual_manifest(),"KRX"),"2026-12-08")
    def test_exact_legacy_still_strict(self):
        z=actual_manifest()
        z.pop("manifest")
        self.assertIsNone(e.closed_trade_date_from_manifest(z,"KRX"))
        z["started_at"]="2026-12-08T00:08:04+00:00"
        self.assertEqual(e.closed_trade_date_from_manifest(z,"KRX"),"2026-12-08")
    def test_bounded_lag_not_arbitrary_clock(self):
        for at in ("2026-12-08T00:08:03.9+00:00","2026-12-08T00:08:09.000001+00:00",
                   "2026-12-08T00:09:05+00:00","2026-12-07T00:08:05+00:00",
                   "2026-12-08T00:08:05"):
            z=actual_manifest();z["started_at"]=at
            self.assertIsNone(e.closed_trade_date_from_manifest(z,"KRX"),at)
        z=actual_manifest();z["started_at"]="2026-12-08T00:08:09+00:00"
        self.assertEqual(e.closed_trade_date_from_manifest(z,"KRX"),"2026-12-08")
    def test_conflicts_and_unverified_metadata_fail_closed(self):
        for path,value in [
            (("market",),"NXT"),(("status",),"COLLECTING"),(("immutable",),False),
            (("completed_at",),"2026-12-08T00:08:03+00:00"),
            (("completed_at",),"2026-12-09T00:17:28+00:00"),
            (("trade_date",),"2026-12-07"),
            (("ledger_version",),"OTHER"),
            (("manifest","round_id"),"20261208_090804_NXT"),
            (("manifest","market"),"NXT"),(("manifest","venue"),"NXT"),
            (("manifest","status"),"PARTIAL"),(("manifest","immutable"),False),
            (("manifest","scheduled_slot"),"09:09:KRX"),
            (("manifest","trade_date"),"2026-12-07"),(("manifest","trigger"),"manual")]:
            z=actual_manifest(); target=z
            for k in path[:-1]:target=target[k]
            target[path[-1]]=value
            self.assertIsNone(e.closed_trade_date_from_manifest(z,"KRX"),path)
    def test_source_no_spurious_date_error_but_no_price_promotion(self):
        m=actual_manifest()
        row={"market":"KRX","code":"005930","price":100,
             "source_timestamp":"2026-12-08T00:17:28+00:00","source_timestamp_quality":"REQUEST_TIMESTAMP"}
        def fetch(url):
            return {"market":"KRX","rows":[dict(row)],"total":1,"manifest":copy.deepcopy(m)}
        with tempfile.TemporaryDirectory() as d:
            ops=e.Operations(d,fetch=fetch)
            rows,manifest,complete,path,errors=ops.source("KRX")
            self.assertTrue(complete)
            self.assertNotIn("KIS_READY_SNAPSHOT_DATE_UNVERIFIED",errors)
            self.assertEqual(e.closed_trade_date_from_manifest(manifest,"KRX"),"2026-12-08")
            self.assertEqual(rows[0]["source_timestamp_quality"],"REQUEST_TIMESTAMP")
    def test_current_intraday_is_not_closed_daily_in_base(self):
        self.assertIsNone(e.expected_closed_daily_date(actual_manifest(),e.dt("2026-12-08T12:50:00+09:00"),"KRX"))

if __name__=="__main__":unittest.main()
