"""Regression tests for reference-row isolation and user-approved cap contract."""
import tempfile
import unittest

from . import engine as e
from . import runtime_hotfix_v10 as runtime
from .test_manifest_clock import actual_manifest


class SnapshotBaseReferenceTests(unittest.TestCase):
    def setUp(self):
        self.manifest = actual_manifest()
        self.member = {"market": "KRX", "code": "005930", "name": "삼성전자"}
        self.ready_rows = [dict(self.member)]

    def row(self, code, quality, source_timestamp, **extra):
        return {
            "market": "KRX",
            "code": code,
            "name": code,
            "quality": quality,
            "source": "KIS_REST_BATCH30_KRX",
            "source_timestamp": source_timestamp,
            **extra,
        }

    def test_old_snapshot_seed_outside_verified_ready_set_is_reference_only(self):
        stale_seed = self.row(
            "159910", "SNAPSHOT_BASE", "2026-12-08T00:07:00+00:00"
        )
        authority, references = e.split_snapshot_base_reference_rows(
            [self.member, stale_seed], self.ready_rows, self.manifest, "KRX"
        )
        self.assertEqual([r["code"] for r in authority], ["005930"])
        self.assertEqual([r["code"] for r in references], ["159910"])

    def test_current_extra_symbol_is_never_hidden_by_snapshot_logic(self):
        extra = self.row("159910", "LIVE", "2026-12-08T00:09:00+00:00")
        authority, references = e.split_snapshot_base_reference_rows(
            [self.member, extra], self.ready_rows, self.manifest, "KRX"
        )
        self.assertEqual([r["code"] for r in authority], ["005930", "159910"])
        self.assertEqual(references, [])
        audit = e.universe_membership_audit(
            authority, self.ready_rows, len(authority), len(self.ready_rows), self.manifest
        )
        self.assertEqual(audit["status"], "PENDING_CROSS_SNAPSHOT_MEMBERSHIP_DIFF")
        self.assertEqual(audit["live_only_examples"], ["159910"])

    def test_recent_or_unclocked_snapshot_extra_remains_pending(self):
        for timestamp in ("2026-12-08T00:09:00+00:00", None):
            with self.subTest(timestamp=timestamp):
                extra = self.row("159910", "SNAPSHOT_BASE", timestamp)
                authority, references = e.split_snapshot_base_reference_rows(
                    [self.member, extra], self.ready_rows, self.manifest, "KRX"
                )
                self.assertEqual(len(authority), 2)
                self.assertEqual(references, [])

    def test_snapshot_base_inside_ready_set_remains_membership_evidence(self):
        base_member = self.row(
            "005930", "SNAPSHOT_BASE", "2026-12-08T00:07:00+00:00"
        )
        authority, references = e.split_snapshot_base_reference_rows(
            [base_member], self.ready_rows, self.manifest, "KRX"
        )
        self.assertEqual(authority, [base_member])
        self.assertEqual(references, [])

    def test_other_venue_snapshot_row_is_not_excluded_from_this_market(self):
        other_venue = self.row(
            "159910", "SNAPSHOT_BASE", "2026-12-08T00:07:00+00:00", market="NXT"
        )
        authority, references = e.split_snapshot_base_reference_rows(
            [self.member, other_venue], self.ready_rows, self.manifest, "KRX"
        )
        self.assertEqual(len(authority), 2)
        self.assertEqual(references, [])
        old_krx = self.row(
            "159910", "SNAPSHOT_BASE", "2026-12-08T00:07:00+00:00", market="KRX"
        )
        authority, references = e.split_snapshot_base_reference_rows(
            [old_krx], [other_venue], self.manifest, "KRX"
        )
        self.assertEqual(authority, [])
        self.assertEqual(references, [old_krx])

    def test_unverified_manifest_does_not_exclude_any_row(self):
        bad_manifest = dict(self.manifest, status="PARTIAL")
        stale_seed = self.row(
            "159910", "SNAPSHOT_BASE", "2026-12-08T00:07:00+00:00"
        )
        authority, references = e.split_snapshot_base_reference_rows(
            [self.member, stale_seed], self.ready_rows, bad_manifest, "KRX"
        )
        self.assertEqual(len(authority), 2)
        self.assertEqual(references, [])

    def test_source_separates_only_verified_old_snapshot_reference(self):
        stale_seed = self.row(
            "159910", "SNAPSHOT_BASE", "2026-12-08T00:07:00+00:00"
        )
        live_rows = [dict(self.member), stale_seed]

        def fetch(url):
            if "/api/ledger/latest/rows?" in url:
                return {
                    "market": "KRX",
                    "rows": [dict(self.member)],
                    "total": 1,
                    "manifest": dict(self.manifest),
                }
            if "/api/ledger/live/rows?" in url:
                return {"market": "KRX", "rows": live_rows, "total": 2}
            raise AssertionError(url)

        with tempfile.TemporaryDirectory() as directory:
            ops = e.Operations(directory, fetch=fetch)
            rows, manifest, complete, path, errors = ops.source("KRX")
            audit = ops.authority_audit["KRX"]

        self.assertTrue(complete)
        self.assertEqual([r["code"] for r in rows], ["005930"])
        self.assertNotIn("KIS_CROSS_SNAPSHOT_UNIVERSE_DELTA_UNVERIFIED", errors)
        self.assertEqual(audit["status"], "MATCHED_CODES_UNVERIFIED_SAME_SESSION")
        self.assertTrue(audit["membership_matched"])
        self.assertEqual(audit["live_reported_total"], 2)
        self.assertEqual(audit["live_authority_total"], 1)
        self.assertEqual(audit["snapshot_base_reference_rows_excluded"], 1)
        self.assertEqual(audit["snapshot_base_reference_examples"], ["159910"])


class MarketCapFloorTests(unittest.TestCase):
    def test_contract_has_floor_but_no_ceiling(self):
        self.assertIsNone(runtime._cap_ceiling())
        common = {"price": 100, "stop_price": 95, "target_price": 110, "change_pct": 0}
        for cap in (700, 30_000, 30_001, 8_806_717):
            with self.subTest(cap=cap):
                gates = runtime._entry_policy({**common, "market_cap_100m": cap})
                self.assertIs(gates["CAP_700"], True)
                self.assertNotIn("CAP_MAX", gates)
        below = runtime._entry_policy({**common, "market_cap_100m": 699})
        unknown = runtime._entry_policy({**common, "market_cap_100m": None})
        self.assertIs(below["CAP_700"], False)
        self.assertIsNone(unknown["CAP_700"])

    def test_only_legacy_cap_max_failure_is_removed_from_reclassification(self):
        row = {"gates": {"CAP_MAX": "FAIL", "CAP_700": "PASS", "NO_CHASE": "PASS"}}
        runtime._reclassify_gates(row)
        self.assertNotIn("CAP_MAX", row["gates"])
        self.assertEqual(row["gates"]["CAP_700"], "PASS")
        self.assertEqual(row["gates"]["NO_CHASE"], "PASS")

    def test_default_daily_discovery_does_not_cut_off_large_cap_rows(self):
        required = [f"2026-01-{day:02d}" for day in range(1, 22)]
        rows = []
        histories = {}
        for index in range(10):
            code = f"{index:06d}"
            rows.append({
                "code": code,
                "name": f"S{index}",
                "market": "KRX",
                "market_cap_100m": 100_000 + index,
                "common_stock_confirmed": True,
                "change_pct": 0,
                "price": 100,
            })
            histories[code] = [
                {"date": day, "close": 100 + offset, "volume": 1_000,
                 "turnover": 1_000_000}
                for offset, day in enumerate(required)
            ]
        proof = set()
        runtime._independent_daily_discovery(rows, histories, required, proof=proof)
        self.assertEqual(len(proof), 10)
        self.assertEqual(proof, {row["code"] for row in rows})

    def test_large_cap_does_not_bypass_existing_hard_entry_gates(self):
        hard_gates = (
            "MARKET_STATE", "NEWS", "NO_CHASE", "SECURITY_COMMON",
            "CAP_700", "RR_GE_2", "LIVE_LOCATION_2R_MAX6",
        )
        for gate in hard_gates:
            with self.subTest(gate=gate):
                row = {
                    "market_cap_100m": 30_001,
                    "gates": {name: "PASS" for name in hard_gates},
                }
                row["gates"][gate] = "FAIL"
                runtime._reclassify_gates(row)
                self.assertEqual(row["classification"], "REJECT")
                self.assertNotEqual(row["decision"], "PRIME")

    def test_large_cap_keeps_actual_live_rr_and_no_chase_checks(self):
        good = runtime._entry_policy({
            "market_cap_100m": 30_001, "price": 100, "stop_price": 95,
            "target_price": 110, "change_pct": 0,
        })
        self.assertIs(good["CAP_700"], True)
        self.assertIs(good["LIVE_LOCATION_2R_MAX6"], True)
        self.assertIs(good["NO_CHASE"], True)

        below_2r = runtime._entry_policy({
            "market_cap_100m": 30_001, "price": 100, "stop_price": 95,
            "target_price": 109, "change_pct": 0,
        })
        chased = runtime._entry_policy({
            "market_cap_100m": 30_001, "price": 100, "stop_price": 95,
            "target_price": 110, "change_pct": 5.01,
        })
        self.assertIs(below_2r["LIVE_LOCATION_2R_MAX6"], False)
        self.assertIs(chased["NO_CHASE"], False)

    def test_unknown_freshness_session_or_daily_gate_stays_pending(self):
        pending_gates = (
            "DATA_FRESH", "SIGNAL_FRESH", "SESSION", "KRX_DAILY_CURRENT",
        )
        for gate in pending_gates:
            with self.subTest(gate=gate):
                gates = {
                    "MARKET_STATE": "PASS", "NEWS": "PASS",
                    "NO_CHASE": "PASS", "SECURITY_COMMON": "PASS",
                    "CAP_700": "PASS", "RR_GE_2": "PASS",
                    "LIVE_LOCATION_2R_MAX6": "PASS", "LANE_SETUP": "PASS",
                    "ENTRY_CONFIRM": "PASS", "DATA_FRESH": "PASS",
                    "SIGNAL_FRESH": "PASS", "SESSION": "PASS",
                    "KRX_DAILY_CURRENT": "PASS",
                }
                gates[gate] = "PENDING"
                row = {"market_cap_100m": 30_001, "lane": "V17_ACTION_PRE", "gates": gates}
                runtime._reclassify_gates(row)
                self.assertEqual(row["decision"], "PENDING")
                self.assertNotEqual(row["classification"], "PRIME")

    def test_entry_confirmation_failure_remains_armed_not_prime(self):
        gates = {
            "MARKET_STATE": "PASS", "NEWS": "PASS", "NO_CHASE": "PASS",
            "SECURITY_COMMON": "PASS", "CAP_700": "PASS", "RR_GE_2": "PASS",
            "LIVE_LOCATION_2R_MAX6": "PASS", "DATA_FRESH": "PASS",
            "SIGNAL_FRESH": "PASS", "SESSION": "PASS", "LANE_SETUP": "PASS",
            "ENTRY_CONFIRM": "FAIL",
        }
        row = {"market_cap_100m": 30_001, "lane": "V17_ACTION_PRE", "gates": gates}
        runtime._reclassify_gates(row)
        self.assertEqual(row["classification"], "ARMED")
        self.assertNotEqual(row["decision"], "PRIME")


if __name__ == "__main__":
    unittest.main()
