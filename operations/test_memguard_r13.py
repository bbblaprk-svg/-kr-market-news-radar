"""Unit tests for R13 cgroup-based runtime memory guard (operations/runtime_memguard_r12.py)."""
from pathlib import Path
import os
import tempfile
import time
import unittest
from unittest import mock

from operations import runtime_memguard_r12 as mg

MODULE_PATH = str(Path(mg.__file__).resolve())

ENV = {
    "MEMGUARD_SOFT_MB": "300",
    "MEMGUARD_SOFT_CGROUP_MB": "420",
    "MEMGUARD_HARD_MB": "420",
    "MEMGUARD_HARD_CGROUP_MB": "0",
    "MEMGUARD_INTERVAL_SECONDS": "1",
    "MEMGUARD_TRIM_MIN_SECONDS": "5",
    "MEMGUARD_RECYCLE": "false",
}


class CgroupParsingTests(unittest.TestCase):
    def setUp(self):
        self.ns = mg._fresh_ns(MODULE_PATH)

    def test_cgroup_v2_current_stat_anon_and_limit(self):
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "memory.current").write_text(str(486 * 1024 * 1024), encoding="utf-8")
            Path(tmp, "memory.stat").write_text(
                "anon %d\nfile %d\nkernel %d\n" % (
                    342 * 1024 * 1024, 141 * 1024 * 1024, 5 * 1024 * 1024), encoding="utf-8")
            Path(tmp, "memory.max").write_text(str(512 * 1024 * 1024), encoding="utf-8")
            self.assertEqual(
                self.ns["_memguard_cgroup_kb"](tmp),
                (486 * 1024, 342 * 1024, 512 * 1024, "cgroup_v2"),
            )

    def test_cgroup_v2_memory_max_unlimited_marker(self):
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "memory.current").write_text(str(100 * 1024 * 1024), encoding="utf-8")
            Path(tmp, "memory.stat").write_text("anon %d\n" % (60 * 1024 * 1024), encoding="utf-8")
            Path(tmp, "memory.max").write_text("max", encoding="utf-8")
            self.assertEqual(
                self.ns["_memguard_cgroup_kb"](tmp),
                (100 * 1024, 60 * 1024, 0, "cgroup_v2"),
            )

    def test_cgroup_v1_fallback(self):
        with tempfile.TemporaryDirectory() as tmp:
            v1 = Path(tmp, "memory")
            v1.mkdir()
            (v1 / "memory.usage_in_bytes").write_text(str(400 * 1024 * 1024), encoding="utf-8")
            (v1 / "memory.stat").write_text(
                "rss %d\ntotal_rss %d\n" % (1, 300 * 1024 * 1024), encoding="utf-8")
            (v1 / "memory.limit_in_bytes").write_text(str(512 * 1024 * 1024), encoding="utf-8")
            self.assertEqual(
                self.ns["_memguard_cgroup_kb"](tmp),
                (400 * 1024, 300 * 1024, 512 * 1024, "cgroup_v1"),
            )
            # cgroup v1 "unlimited" sentinel is reported as 0 (unknown limit).
            (v1 / "memory.limit_in_bytes").write_text(str(1 << 60), encoding="utf-8")
            self.assertEqual(self.ns["_memguard_cgroup_kb"](tmp)[2], 0)

    def test_proc_fallback_when_cgroup_files_absent(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(self.ns["_memguard_cgroup_kb"](tmp), (0, 0, 0, "proc"))
        # Real /proc/self/status fallback still yields a positive VmRSS.
        self.assertGreater(self.ns["_memguard_rss_kb"](), 0)

    def test_snapshot_uses_proc_source_when_cgroup_missing(self):
        self.ns["_memguard_cgroup_kb"] = lambda root=None: (0, 0, 0, "proc")
        self.ns["_memguard_rss_kb"] = lambda: 123 * 1024
        snap = self.ns["_memguard_snapshot"]()
        self.assertEqual(snap["source"], "proc")
        self.assertEqual(snap["rss_kb"], 123 * 1024)
        self.assertEqual(snap["cgroup_current_kb"], 0)

    def test_stats_shape_keeps_r12_fields_and_adds_cgroup_fields(self):
        st = self.ns["memguard_stats"]()
        for key in ("version", "started", "rss_kb", "after_trim_kb", "peak_kb", "trims",
                    "soft_mb", "hard_mb", "recycle_enabled",
                    "cgroup_current_kb", "cgroup_anon_kb", "cgroup_limit_kb", "source",
                    "soft_cgroup_mb", "hard_cgroup_mb", "interval_seconds"):
            self.assertIn(key, st)
        self.assertEqual(st["version"], "RUNTIME_MEMGUARD_R13")


class GuardTriggerTests(unittest.TestCase):
    def _snap(self, *, source="cgroup_v2", rss_mb=250, cur_mb=400, anon_mb=250, limit_mb=512):
        return {
            "source": source,
            "rss_kb": rss_mb * 1024,
            "cgroup_current_kb": cur_mb * 1024,
            "cgroup_anon_kb": anon_mb * 1024,
            "cgroup_limit_kb": limit_mb * 1024,
        }

    def _wait_for(self, predicate, timeout=6.0):
        deadline = time.time() + timeout
        while not predicate() and time.time() < deadline:
            time.sleep(0.05)
        return predicate()

    def test_soft_trim_triggers_on_anon_threshold(self):
        with mock.patch.dict(os.environ, ENV, clear=False):
            ns = mg._fresh_ns(MODULE_PATH)
            snap = self._snap(cur_mb=400, anon_mb=305)  # anon >= 300MB, current < 420MB
            ns["_memguard_snapshot"] = lambda: dict(snap)
            ns["install_memguard"]()
            ok = self._wait_for(lambda: ns["memguard_stats"]().get("trims", 0) >= 1)
            ns["_MEMGUARD_STOP"].set()
            self.assertTrue(ok, "anon >= 300MB should trigger gc.collect()+malloc_trim")
            st = ns["memguard_stats"]()
            self.assertGreaterEqual(st["after_trim_anon_kb"], 0)
            self.assertIn("after_trim_cgroup_kb", st)

    def test_soft_trim_triggers_on_cgroup_current_threshold(self):
        with mock.patch.dict(os.environ, ENV, clear=False):
            ns = mg._fresh_ns(MODULE_PATH)
            snap = self._snap(cur_mb=425, anon_mb=250)  # current >= 420MB, anon < 300MB
            ns["_memguard_snapshot"] = lambda: dict(snap)
            ns["install_memguard"]()
            ok = self._wait_for(lambda: ns["memguard_stats"]().get("trims", 0) >= 1)
            ns["_MEMGUARD_STOP"].set()
            self.assertTrue(ok, "cgroup current >= 420MB should trigger trim")

    def test_hard_recycle_triggers_on_anon_threshold(self):
        env = dict(ENV, MEMGUARD_RECYCLE="true")
        with mock.patch.dict(os.environ, env, clear=False):
            rec = mg._RecordingOs(os)
            ns = mg._fresh_ns(MODULE_PATH, os_mod=rec)
            snap = self._snap(cur_mb=480, anon_mb=425)  # anon >= 420MB
            ns["_memguard_snapshot"] = lambda: dict(snap)
            ns["install_memguard"]()
            ok = self._wait_for(lambda: 75 in rec.exit_codes)
            ns["_MEMGUARD_STOP"].set()
            self.assertTrue(ok, "anon >= 420MB should exit(75) for controlled recycle")

    def test_page_cache_heavy_current_does_not_recycle(self):
        # 2026-12-24 live: memory.current ~470-480MB with anon ~250MB + file cache ~210MB.
        # Reclaimable page cache must not trigger a hard recycle loop.
        env = dict(ENV, MEMGUARD_RECYCLE="true")
        with mock.patch.dict(os.environ, env, clear=False):
            rec = mg._RecordingOs(os)
            ns = mg._fresh_ns(MODULE_PATH, os_mod=rec)
            snap = self._snap(cur_mb=490, anon_mb=260)
            ns["_memguard_snapshot"] = lambda: dict(snap)
            ns["install_memguard"]()
            time.sleep(1.3)
            ns["_MEMGUARD_STOP"].set()
            self.assertEqual(rec.exit_codes, [], "page cache in memory.current must not trigger recycle")

    def test_optional_hard_cgroup_threshold(self):
        env = dict(ENV, MEMGUARD_RECYCLE="true", MEMGUARD_HARD_CGROUP_MB="500")
        with mock.patch.dict(os.environ, env, clear=False):
            rec = mg._RecordingOs(os)
            ns = mg._fresh_ns(MODULE_PATH, os_mod=rec)
            snap = self._snap(cur_mb=505, anon_mb=260)
            ns["_memguard_snapshot"] = lambda: dict(snap)
            ns["install_memguard"]()
            ok = self._wait_for(lambda: 75 in rec.exit_codes)
            ns["_MEMGUARD_STOP"].set()
            self.assertTrue(ok, "opt-in MEMGUARD_HARD_CGROUP_MB should recycle on cgroup current")

    def test_no_trigger_below_thresholds(self):
        env = dict(ENV, MEMGUARD_RECYCLE="true")
        with mock.patch.dict(os.environ, env, clear=False):
            rec = mg._RecordingOs(os)
            ns = mg._fresh_ns(MODULE_PATH, os_mod=rec)
            snap = self._snap(cur_mb=400, anon_mb=299)  # under every threshold
            ns["_memguard_snapshot"] = lambda: dict(snap)
            ns["install_memguard"]()
            time.sleep(1.3)
            ns["_MEMGUARD_STOP"].set()
            self.assertEqual(rec.exit_codes, [])
            self.assertEqual(ns["memguard_stats"]().get("trims", 0), 0)

    def test_proc_fallback_uses_rss_for_soft_and_hard(self):
        with mock.patch.dict(os.environ, ENV, clear=False):
            ns = mg._fresh_ns(MODULE_PATH)
            ns["_memguard_cgroup_kb"] = lambda root=None: (0, 0, 0, "proc")
            ns["_memguard_rss_kb"] = lambda: 305 * 1024
            ns["install_memguard"]()
            ok = self._wait_for(lambda: ns["memguard_stats"]().get("trims", 0) >= 1)
            ns["_MEMGUARD_STOP"].set()
            self.assertTrue(ok, "proc fallback: VmRSS >= soft_mb should trim")
            self.assertEqual(ns["memguard_stats"]().get("source"), "proc")

        env = dict(ENV, MEMGUARD_RECYCLE="true")
        with mock.patch.dict(os.environ, env, clear=False):
            rec = mg._RecordingOs(os)
            ns = mg._fresh_ns(MODULE_PATH, os_mod=rec)
            ns["_memguard_cgroup_kb"] = lambda root=None: (0, 0, 0, "proc")
            ns["_memguard_rss_kb"] = lambda: 425 * 1024
            ns["install_memguard"]()
            ok = self._wait_for(lambda: 75 in rec.exit_codes)
            ns["_MEMGUARD_STOP"].set()
            self.assertTrue(ok, "proc fallback: VmRSS >= hard_mb should exit(75)")

    def test_from_r12_thresholds_are_default(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            for k in ENV:
                os.environ.pop(k, None)
            ns = mg._fresh_ns(MODULE_PATH)
            res = ns["install_memguard"]()
            ns["_MEMGUARD_STOP"].set()
            self.assertEqual(res["soft_mb"], 300)
            self.assertEqual(res["soft_cgroup_mb"], 420)
            self.assertEqual(res["hard_mb"], 420)
            self.assertEqual(res["hard_cgroup_mb"], 0)
            self.assertEqual(res["interval"], 5.0)


class ApplyTests(unittest.TestCase):
    def _base_source(self):
        return (
            "import os\n"
            "class Handler(BaseHTTPRequestHandler):\n"
            "    def do_GET(self):\n"
            '        d = {}\n'
            '    d["ls_configured"] = bool(os.getenv("LS_APP_KEY") and os.getenv("LS_APP_SECRET"))\n'
            "    OPERATIONS.start()  # independent read-only scan loop\n"
            "    server = ThreadingHTTPServer((\"0.0.0.0\", PORT), Handler)\n"
        )

    def test_apply_injects_block_and_hooks_idempotently(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp, "app.py")
            p.write_text(self._base_source(), encoding="utf-8")
            self.assertEqual(mg.apply(p), "RUNTIME_MEMGUARD_R13_APPLIED")
            s = p.read_text(encoding="utf-8")
            self.assertIn("RUNTIME_MEMGUARD_R13", s)
            self.assertEqual(s.count("    install_memguard()\n"), 1)
            self.assertEqual(s.count('    d["memguard"] = memguard_stats()\n'), 1)
            self.assertEqual(mg.apply(p), "RUNTIME_MEMGUARD_R13_ALREADY_APPLIED")
            s2 = p.read_text(encoding="utf-8")
            self.assertEqual(s, s2)

    def test_upgrade_from_r12_block_in_place(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp, "app.py")
            p.write_text(self._base_source(), encoding="utf-8")
            mg.apply(p)
            # Simulate a source previously patched by R12 (old marker strings only).
            legacy = p.read_text(encoding="utf-8").replace("RUNTIME_MEMGUARD_R13", "RUNTIME_MEMGUARD_R12")
            p.write_text(legacy, encoding="utf-8")
            self.assertEqual(mg.apply(p), "RUNTIME_MEMGUARD_R13_UPGRADED_FROM_R12")
            s = p.read_text(encoding="utf-8")
            self.assertIn("RUNTIME_MEMGUARD_R13", s)
            self.assertNotIn("RUNTIME_MEMGUARD_R12", s)
            self.assertEqual(s.count("    install_memguard()\n"), 1)
            self.assertEqual(mg.apply(p), "RUNTIME_MEMGUARD_R13_ALREADY_APPLIED")


if __name__ == "__main__":
    unittest.main()
