import unittest
import threading
from types import SimpleNamespace
from . import engine as e
from .topdown_fullscan_adapter_v1 import TopdownRuntime
from .v17_native_readout import read_native,install_native_readout

class LockTests(unittest.TestCase):
    def runtime(self):
        x=object.__new__(TopdownRuntime)
        x.native_scan_guard_installed=True
        x.native_scan_lock=threading.Lock()
        x.ops_lock=threading.Lock()
        return x
    def test_contended_ops_does_not_hold_native(self):
        x=self.runtime()
        with x.ops_lock:
            with self.assertRaisesRegex(RuntimeError,"BROKER_SLOT_BUSY"):
                with x._broker_slot(0):self.fail("must not call broker")
            self.assertTrue(x.native_scan_lock.acquire(False))
            x.native_scan_lock.release()
    def test_contended_native_does_not_hold_ops(self):
        x=self.runtime()
        with x.native_scan_lock:
            with self.assertRaisesRegex(RuntimeError,"BROKER_SLOT_BUSY"):
                with x._broker_slot(0):self.fail("must not call broker")
            self.assertTrue(x.ops_lock.acquire(False))
            x.ops_lock.release()
    def test_success_and_exception_release_both(self):
        x=self.runtime()
        with self.assertRaisesRegex(ValueError,"test"):
            with x._broker_slot(0):
                self.assertTrue(x.ops_lock.locked())
                self.assertTrue(x.native_scan_lock.locked())
                raise ValueError("test")
        self.assertFalse(x.ops_lock.locked())
        self.assertFalse(x.native_scan_lock.locked())
    def test_read_only_full_master_not_blocked_by_ops(self):
        x=self.runtime()
        x.lock=threading.Lock()
        x.latest={}
        x._save_latest=lambda:None
        def reached():
            raise ValueError("FULL_MASTER_REACHED")
        x._full_master=reached
        with x.ops_lock:
            z=x.run(e.dt("2026-12-08T10:00:00+09:00"))
            self.assertEqual(z["error_detail"],"FULL_MASTER_REACHED")
            self.assertTrue(x.ops_lock.locked())
        self.assertFalse(x.native_scan_lock.locked())
        self.assertFalse(x.lock.locked())

class NativeReadoutTests(unittest.TestCase):
    def setUp(self):
        self.now=e.dt("2026-12-08T10:00:00+09:00")
        self.payload={"status":"READY","generated_at":"2026-12-08T09:59:00+09:00",
                      "round_id":"20261208_095800_KRX","candidates":[
                      {"code":"005930","name":"삼성전자","status":"PRE","price":100},
                      {"symbol":"0120G0","name":"Test","venue":"KRX","pre_status":"PRE_EXPLOSION_ARMED"}],
                      "watch":[{"symbol":"005930","venue":"KRX"}]}
    def read(self):
        return read_native({"V17_ORIGINAL_BRIDGE":SimpleNamespace(latest=lambda:self.payload)},self.now)
    def test_native_rows_without_operations_lock_or_entry_promotion(self):
        z=self.read()
        self.assertEqual(z["status"],"READY")
        self.assertEqual(z["total"],2)
        self.assertTrue(all(r["decision"]=="PENDING" and not r["entry_eligible"] for r in z["rows"]))
    def test_mixed_venue_and_stale_fail_closed(self):
        self.payload["watch"].append({"code":"000660","venue":"NXT"})
        z=self.read()
        self.assertEqual(z["status"],"PENDING")
        self.assertEqual(z["unverified_row_count"],1)
        self.payload["watch"]=[]
        self.payload["generated_at"]="2026-12-07T10:00:00+09:00"
        self.assertEqual(self.read()["status"],"PENDING")
    def test_scope_unknown_not_fabricated(self):
        self.payload.pop("round_id")
        self.payload["watch"]=[]  # isolate untagged row; tagged duplicate is valid evidence
        z=self.read()
        self.assertEqual(z["total"],1)
        self.assertEqual(z["status"],"PENDING")
    def test_route_is_independent_and_delegates_other_paths(self):
        ops=SimpleNamespace(api=lambda p:(404,{}),lock=threading.Lock())
        install_native_readout(ops,{"V17_ORIGINAL_BRIDGE":SimpleNamespace(latest=lambda:self.payload)})
        with ops.lock:
            self.assertEqual(ops.api("/api/operations/v17-native")[0],200)
            self.assertEqual(ops.api("/api/operations/status")[0],404)
