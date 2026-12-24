"""R13 runtime memory guard for the 512MB / 0.5 vCPU radar instance.

R12 guarded only PID1 VmRSS (/proc/self/status, soft 400MB / hard 486MB) while
the Render limit is enforced on the whole container cgroup (512MiB): PID1 +
the ~43MB common-gate sidecar + kernel file cache.  The platform OOM-killed the
instance before the guard ever reached its own threshold (9 OOM events since
2026-12-17, 0 MEMGUARD_RECYCLE logs).

R13 keeps the same guard thread and controlled-recycle contract, but reads the
container cgroup instead of only /proc/self/status:

1. Every MEMGUARD_INTERVAL_SECONDS (default 5s) it reads:
   - cgroup v2: /sys/fs/cgroup/memory.current (total) + memory.stat anon +
     memory.max (limit)
   - cgroup v1 fallback: /sys/fs/cgroup/memory/memory.usage_in_bytes +
     memory.stat total_rss + memory.limit_in_bytes
   - /proc/self/status VmRSS fallback when no cgroup file is available
   and records rss/cgroup/anon peaks in memguard_stats() (also exposed as
   STATE["memguard"] in /api/status).
2. Soft trim (gc.collect() + libc malloc_trim(0), at most once per
   MEMGUARD_TRIM_MIN_SECONDS, default 45s) when:
   - anon >= MEMGUARD_SOFT_MB (default 300MB), OR
   - cgroup current >= MEMGUARD_SOFT_CGROUP_MB (default 420MB)
   (proc fallback: VmRSS >= MEMGUARD_SOFT_MB).
3. Hard controlled recycle (os._exit(75), same path used by
   ls_auth_recovery_r9 / R12) when anon >= MEMGUARD_HARD_MB (default 420MB),
   evaluated after any trim in the same tick.  Anon is the unreclaimable
   working set; cgroup memory.current also counts reclaimable file cache and
   sits near the 512MiB limit during normal operation (measured 2026-12-24:
   current 470MB with anon only 248MB + file cache 210MB), so it is NOT used
   as the default hard signal.  Optional last resort:
   MEMGUARD_HARD_CGROUP_MB (default 0 = off).
   (proc fallback: VmRSS >= MEMGUARD_HARD_MB.)
   Set MEMGUARD_RECYCLE=false to disable the exit (trim-only mode).
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

MARKER = "RUNTIME_MEMGUARD_R13"
OLD_MARKER = "RUNTIME_MEMGUARD_R12"

BLOCK = r'''
# RUNTIME_MEMGUARD_R13: container cgroup memory guard (cgroup v2 first, v1/proc fallback; trim arenas + controlled recycle).
import ctypes as _mg_ctypes

_MEMGUARD_STOP = threading.Event()
_MEMGUARD_CGROUP_ROOT = "/sys/fs/cgroup"
_MEMGUARD_STATE = {
    "version": "RUNTIME_MEMGUARD_R13",
    "started": False,
    "source": "proc",
    "rss_kb": 0,
    "cgroup_current_kb": 0,
    "cgroup_anon_kb": 0,
    "cgroup_limit_kb": 0,
    "peak_kb": 0,
    "peak_cgroup_kb": 0,
    "peak_anon_kb": 0,
    "after_trim_kb": 0,
    "after_trim_cgroup_kb": 0,
    "after_trim_anon_kb": 0,
    "trims": 0,
    "soft_mb": 0,
    "soft_cgroup_mb": 0,
    "hard_mb": 0,
    "hard_cgroup_mb": 0,
    "interval_seconds": 0,
    "recycle_enabled": True,
}


def _memguard_rss_kb():
    try:
        with open("/proc/self/status", "r", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
    except Exception:
        pass
    return 0


def _memguard_read_int(path):
    try:
        with open(path, "r", encoding="utf-8") as fh:
            raw = fh.read().strip()
        if not raw or raw == "max":
            return 0
        return int(raw)
    except Exception:
        return 0


def _memguard_read_memstat(path):
    stat = {}
    try:
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                parts = line.split()
                if len(parts) >= 2:
                    try:
                        stat[parts[0]] = int(parts[1])
                    except Exception:
                        pass
    except Exception:
        pass
    return stat


def _memguard_cgroup_kb(root=None):
    """Return (current_kb, anon_kb, limit_kb, source) from cgroup v2, then v1, else zeros/proc."""
    base = root or _MEMGUARD_CGROUP_ROOT
    cur_b = _memguard_read_int(os.path.join(base, "memory.current"))
    if cur_b > 0:
        stat = _memguard_read_memstat(os.path.join(base, "memory.stat"))
        anon_b = int(stat.get("anon", 0))
        limit_b = _memguard_read_int(os.path.join(base, "memory.max"))
        return cur_b // 1024, anon_b // 1024, (limit_b // 1024 if limit_b else 0), "cgroup_v2"
    v1 = os.path.join(base, "memory")
    cur_b = _memguard_read_int(os.path.join(v1, "memory.usage_in_bytes"))
    if cur_b > 0:
        stat = _memguard_read_memstat(os.path.join(v1, "memory.stat"))
        anon_b = int(stat.get("total_rss", stat.get("rss", 0)))
        limit_b = _memguard_read_int(os.path.join(v1, "memory.limit_in_bytes"))
        if limit_b > (1 << 50):
            limit_b = 0
        return cur_b // 1024, anon_b // 1024, (limit_b // 1024 if limit_b else 0), "cgroup_v1"
    return 0, 0, 0, "proc"


def _memguard_snapshot():
    rss = _memguard_rss_kb()
    cur, anon, limit, source = _memguard_cgroup_kb()
    return {
        "source": source,
        "rss_kb": rss,
        "cgroup_current_kb": cur,
        "cgroup_anon_kb": anon,
        "cgroup_limit_kb": limit,
    }


def _memguard_should_trim(snap, soft_mb, soft_cgroup_mb):
    if snap.get("source") != "proc":
        anon = int(snap.get("cgroup_anon_kb") or 0)
        cur = int(snap.get("cgroup_current_kb") or 0)
        return (anon > 0 and anon >= soft_mb * 1024) or (cur > 0 and cur >= soft_cgroup_mb * 1024)
    return int(snap.get("rss_kb") or 0) >= soft_mb * 1024


def _memguard_should_recycle(snap, hard_mb, hard_cgroup_mb=0):
    if snap.get("source") != "proc":
        anon = int(snap.get("cgroup_anon_kb") or 0)
        if anon > 0 and anon >= hard_mb * 1024:
            return True
        cur = int(snap.get("cgroup_current_kb") or 0)
        return bool(hard_cgroup_mb) and cur > 0 and cur >= hard_cgroup_mb * 1024
    return int(snap.get("rss_kb") or 0) >= hard_mb * 1024


def _memguard_malloc_trim():
    try:
        _mg_ctypes.CDLL("libc.so.6").malloc_trim(0)
        return True
    except Exception:
        return False


def _memguard_trim():
    """Release freed arenas: CPython cyclic GC + glibc malloc_trim(0)."""
    import gc as _mg_gc
    _mg_gc.collect()
    return _memguard_malloc_trim()


def _memguard_record(snap):
    rss = int(snap.get("rss_kb") or 0)
    cur = int(snap.get("cgroup_current_kb") or 0)
    anon = int(snap.get("cgroup_anon_kb") or 0)
    _MEMGUARD_STATE["source"] = snap.get("source") or "proc"
    _MEMGUARD_STATE["rss_kb"] = rss
    _MEMGUARD_STATE["cgroup_current_kb"] = cur
    _MEMGUARD_STATE["cgroup_anon_kb"] = anon
    _MEMGUARD_STATE["cgroup_limit_kb"] = int(snap.get("cgroup_limit_kb") or 0)
    if rss > int(_MEMGUARD_STATE.get("peak_kb") or 0):
        _MEMGUARD_STATE["peak_kb"] = rss
    if cur > int(_MEMGUARD_STATE.get("peak_cgroup_kb") or 0):
        _MEMGUARD_STATE["peak_cgroup_kb"] = cur
    if anon > int(_MEMGUARD_STATE.get("peak_anon_kb") or 0):
        _MEMGUARD_STATE["peak_anon_kb"] = anon


def memguard_stats():
    out = dict(_MEMGUARD_STATE)
    snap = _memguard_snapshot()
    out.update(snap)
    rss = int(snap.get("rss_kb") or 0)
    if rss > int(out.get("peak_kb") or 0):
        out["peak_kb"] = rss
    cur = int(snap.get("cgroup_current_kb") or 0)
    if cur > int(out.get("peak_cgroup_kb") or 0):
        out["peak_cgroup_kb"] = cur
    anon = int(snap.get("cgroup_anon_kb") or 0)
    if anon > int(out.get("peak_anon_kb") or 0):
        out["peak_anon_kb"] = anon
    return out


def install_memguard():
    """Start the guard thread once. Safe to call from main() only."""
    if _MEMGUARD_STATE.get("started"):
        return {"started": False, "reason": "ALREADY_STARTED"}
    soft_mb = max(64, int(os.getenv("MEMGUARD_SOFT_MB", "300")))
    soft_cgroup_mb = max(64, int(os.getenv("MEMGUARD_SOFT_CGROUP_MB", "420")))
    hard_mb = max(64, int(os.getenv("MEMGUARD_HARD_MB", "420")))
    hard_cgroup_mb = max(0, int(os.getenv("MEMGUARD_HARD_CGROUP_MB", "0")))
    interval = max(1.0, float(os.getenv("MEMGUARD_INTERVAL_SECONDS", "5")))
    trim_min = max(5.0, float(os.getenv("MEMGUARD_TRIM_MIN_SECONDS", "45")))
    recycle = os.getenv("MEMGUARD_RECYCLE", "true").strip().lower() in {"1", "true", "yes", "y", "on"}
    _MEMGUARD_STATE.update({
        "soft_mb": soft_mb,
        "soft_cgroup_mb": soft_cgroup_mb,
        "hard_mb": hard_mb,
        "hard_cgroup_mb": hard_cgroup_mb,
        "interval_seconds": interval,
        "recycle_enabled": recycle,
    })
    _memguard_record(_memguard_snapshot())

    def _loop():
        _MEMGUARD_STATE["started"] = True
        last_trim = 0.0
        last_log = 0.0
        print("MEMGUARD_R13_STARTED source=%s soft_mb=%d soft_cgroup_mb=%d hard_mb=%d hard_cgroup_mb=%d interval=%.0fs recycle=%s pid=%d rss_mb=%.1f cgroup_mb=%.1f anon_mb=%.1f limit_mb=%.1f" % (
            _MEMGUARD_STATE["source"], soft_mb, soft_cgroup_mb, hard_mb, hard_cgroup_mb, interval, recycle, os.getpid(),
            _MEMGUARD_STATE["rss_kb"] / 1024.0, _MEMGUARD_STATE["cgroup_current_kb"] / 1024.0,
            _MEMGUARD_STATE["cgroup_anon_kb"] / 1024.0, _MEMGUARD_STATE["cgroup_limit_kb"] / 1024.0), flush=True)
        while not _MEMGUARD_STOP.is_set():
            try:
                snap = _memguard_snapshot()
                _memguard_record(snap)
                now_m = time.monotonic()
                if _memguard_should_trim(snap, soft_mb, soft_cgroup_mb) and (now_m - last_trim) >= trim_min:
                    before = snap
                    _memguard_trim()
                    last_trim = now_m
                    after = _memguard_snapshot()
                    _memguard_record(after)
                    _MEMGUARD_STATE["trims"] = int(_MEMGUARD_STATE.get("trims") or 0) + 1
                    _MEMGUARD_STATE["after_trim_kb"] = after.get("rss_kb") or 0
                    _MEMGUARD_STATE["after_trim_cgroup_kb"] = after.get("cgroup_current_kb") or 0
                    _MEMGUARD_STATE["after_trim_anon_kb"] = after.get("cgroup_anon_kb") or 0
                    print("MEMGUARD_TRIM source=%s anon_mb=%.1f->%.1f cgroup_mb=%.1f->%.1f rss_mb=%.1f->%.1f freed_mb=%.1f soft_mb=%d soft_cgroup_mb=%d trims=%d" % (
                        after.get("source") or "proc",
                        (before.get("cgroup_anon_kb") or 0) / 1024.0, (after.get("cgroup_anon_kb") or 0) / 1024.0,
                        (before.get("cgroup_current_kb") or 0) / 1024.0, (after.get("cgroup_current_kb") or 0) / 1024.0,
                        (before.get("rss_kb") or 0) / 1024.0, (after.get("rss_kb") or 0) / 1024.0,
                        ((before.get("rss_kb") or 0) - (after.get("rss_kb") or 0)) / 1024.0,
                        soft_mb, soft_cgroup_mb, _MEMGUARD_STATE["trims"]), flush=True)
                    snap = after
                    last_log = now_m
                if _memguard_should_recycle(snap, hard_mb, hard_cgroup_mb) and recycle:
                    print("MEMGUARD_RECYCLE source=%s cgroup_mb=%.1f anon_mb=%.1f rss_mb=%.1f peak_cgroup_mb=%.1f peak_mb=%.1f hard_mb=%d hard_cgroup_mb=%d action=CONTROLLED_EXIT_75_RENDER_RESTARTS" % (
                        snap.get("source") or "proc",
                        (snap.get("cgroup_current_kb") or 0) / 1024.0, (snap.get("cgroup_anon_kb") or 0) / 1024.0,
                        (snap.get("rss_kb") or 0) / 1024.0,
                        _MEMGUARD_STATE["peak_cgroup_kb"] / 1024.0, _MEMGUARD_STATE["peak_kb"] / 1024.0,
                        hard_mb, hard_cgroup_mb), flush=True)
                    os._exit(75)
                if (now_m - last_log) >= 300:
                    print("MEMGUARD_HEARTBEAT source=%s cgroup_mb=%.1f anon_mb=%.1f rss_mb=%.1f peak_cgroup_mb=%.1f peak_mb=%.1f trims=%d" % (
                        snap.get("source") or "proc",
                        (snap.get("cgroup_current_kb") or 0) / 1024.0, (snap.get("cgroup_anon_kb") or 0) / 1024.0,
                        (snap.get("rss_kb") or 0) / 1024.0,
                        _MEMGUARD_STATE["peak_cgroup_kb"] / 1024.0, _MEMGUARD_STATE["peak_kb"] / 1024.0,
                        _MEMGUARD_STATE["trims"]), flush=True)
                    last_log = now_m
            except Exception as exc:
                try:
                    print("MEMGUARD_ERROR %s: %s" % (type(exc).__name__, str(exc)[:160]), flush=True)
                except Exception:
                    pass
            _MEMGUARD_STOP.wait(interval)

    threading.Thread(target=_loop, name="memguard", daemon=True).start()
    return {"started": True, "soft_mb": soft_mb, "soft_cgroup_mb": soft_cgroup_mb, "hard_mb": hard_mb,
            "hard_cgroup_mb": hard_cgroup_mb, "interval": interval, "recycle": recycle}
'''

HANDLER_ANCHOR = "class Handler(BaseHTTPRequestHandler):\n"
MAIN_ANCHOR = "    OPERATIONS.start()  # independent read-only scan loop\n"
STATE_ANCHOR = '    d["ls_configured"] = bool(os.getenv("LS_APP_KEY") and os.getenv("LS_APP_SECRET"))\n'


def apply(path: str | Path) -> str:
    target = Path(path)
    source = target.read_text(encoding="utf-8")
    if MARKER in source:
        compile(source, str(target), "exec")
        return "RUNTIME_MEMGUARD_R13_ALREADY_APPLIED"
    if OLD_MARKER in source:
        # Same-file upgrade from R12: replace only the injected block. The
        # install_memguard() / memguard_stats() hooks stay untouched.
        old_start = source.find("# RUNTIME_MEMGUARD_R12:")
        handler_pos = source.find(HANDLER_ANCHOR, old_start if old_start >= 0 else 0)
        if old_start < 0 or handler_pos < 0:
            raise RuntimeError("RUNTIME_MEMGUARD_R12_UPGRADE_ANCHOR_MISMATCH")
        source = source[:old_start] + BLOCK + "\n" + source[handler_pos:]
        for token in ("    install_memguard()\n", '    d["memguard"] = memguard_stats()\n'):
            if token not in source:
                raise RuntimeError("RUNTIME_MEMGUARD_R12_UPGRADE_HOOK_MISSING:" + token.strip())
        source = source.replace("RUNTIME_MEMGUARD_R12", "RUNTIME_MEMGUARD_R13")
        compile(source, str(target), "exec")
        target.write_text(source, encoding="utf-8")
        return "RUNTIME_MEMGUARD_R13_UPGRADED_FROM_R12"
    for name, anchor in (("handler", HANDLER_ANCHOR), ("main", MAIN_ANCHOR), ("state", STATE_ANCHOR)):
        if source.count(anchor) != 1:
            raise RuntimeError(f"RUNTIME_MEMGUARD_R13_ANCHOR_MISMATCH:{name}:{source.count(anchor)}")
    source = source.replace(HANDLER_ANCHOR, BLOCK + "\n" + HANDLER_ANCHOR, 1)
    source = source.replace(MAIN_ANCHOR, MAIN_ANCHOR + "    install_memguard()\n", 1)
    source = source.replace(STATE_ANCHOR, STATE_ANCHOR + '    d["memguard"] = memguard_stats()\n', 1)
    compile(source, str(target), "exec")
    target.write_text(source, encoding="utf-8")
    return "RUNTIME_MEMGUARD_R13_APPLIED"


def _fresh_ns(path: str, os_mod=None, time_mod=None, threading_mod=None, extra=None) -> dict:
    import os as _os
    import time as _time
    import threading as _threading
    ns = {
        "os": os_mod or _os,
        "time": time_mod or _time,
        "threading": threading_mod or _threading,
    }
    if extra:
        ns.update(extra)
    exec(compile(BLOCK, str(path), "exec"), ns)
    return ns


class _RecordingOs:
    """Proxy over the real os module that records _exit codes instead of leaving the process."""
    def __init__(self, real_os):
        self._real = real_os
        self.exit_codes = []

    def __getattr__(self, name):
        return getattr(self._real, name)

    def _exit(self, code):
        self.exit_codes.append(code)
        raise SystemExit(code)


def selftest(path: str | Path) -> str:
    import os as _os
    import tempfile as _tempfile
    import time as _time

    source = Path(path).read_text(encoding="utf-8")
    for token in ("RUNTIME_MEMGUARD_R13", "def install_memguard", "def memguard_stats",
                  "def _memguard_cgroup_kb", "_memguard_trim()", "os._exit(75)",
                  "    install_memguard()", 'd["memguard"] = memguard_stats()'):
        if token not in source:
            raise RuntimeError(f"RUNTIME_MEMGUARD_SELFTEST_TOKEN_MISSING:{token}")

    ns = _fresh_ns(path)
    if ns["_memguard_rss_kb"]() <= 0:
        raise RuntimeError("RUNTIME_MEMGUARD_SELFTEST_RSS_UNAVAILABLE")
    stats = ns["memguard_stats"]()
    needed = ("trims", "source", "rss_kb", "cgroup_current_kb", "cgroup_anon_kb", "cgroup_limit_kb",
              "peak_kb", "peak_cgroup_kb", "peak_anon_kb", "after_trim_kb", "soft_mb", "soft_cgroup_mb",
              "hard_mb", "hard_cgroup_mb", "interval_seconds", "recycle_enabled")
    if not isinstance(stats, dict) or any(k not in stats for k in needed):
        raise RuntimeError("RUNTIME_MEMGUARD_SELFTEST_STATS_SHAPE")

    # 1) cgroup v2 parsing from a synthetic root.
    with _tempfile.TemporaryDirectory(prefix="memguard_r13_v2_") as tmp:
        Path(tmp, "memory.current").write_text(str(480 * 1024 * 1024), encoding="utf-8")
        Path(tmp, "memory.stat").write_text(
            "anon %d\nfile %d\n" % (310 * 1024 * 1024, 140 * 1024 * 1024), encoding="utf-8")
        Path(tmp, "memory.max").write_text(str(512 * 1024 * 1024), encoding="utf-8")
        got = ns["_memguard_cgroup_kb"](tmp)
        if got != (480 * 1024, 310 * 1024, 512 * 1024, "cgroup_v2"):
            raise RuntimeError(f"RUNTIME_MEMGUARD_SELFTEST_CGROUP_V2_PARSE:{got}")

    # 2) cgroup v1 fallback parsing.
    with _tempfile.TemporaryDirectory(prefix="memguard_r13_v1_") as tmp:
        v1 = Path(tmp, "memory"); v1.mkdir()
        (v1 / "memory.usage_in_bytes").write_text(str(400 * 1024 * 1024), encoding="utf-8")
        (v1 / "memory.stat").write_text("total_rss %d\n" % (300 * 1024 * 1024), encoding="utf-8")
        (v1 / "memory.limit_in_bytes").write_text(str(512 * 1024 * 1024), encoding="utf-8")
        got = ns["_memguard_cgroup_kb"](tmp)
        if got != (400 * 1024, 300 * 1024, 512 * 1024, "cgroup_v1"):
            raise RuntimeError(f"RUNTIME_MEMGUARD_SELFTEST_CGROUP_V1_PARSE:{got}")

    # 3) no cgroup files -> proc source, zero cgroup values.
    with _tempfile.TemporaryDirectory(prefix="memguard_r13_proc_") as tmp:
        got = ns["_memguard_cgroup_kb"](tmp)
        if got != (0, 0, 0, "proc"):
            raise RuntimeError(f"RUNTIME_MEMGUARD_SELFTEST_PROC_FALLBACK_PARSE:{got}")

    os_env_backup = {k: _os.environ.get(k) for k in (
        "MEMGUARD_SOFT_MB", "MEMGUARD_SOFT_CGROUP_MB", "MEMGUARD_HARD_MB", "MEMGUARD_INTERVAL_SECONDS",
        "MEMGUARD_TRIM_MIN_SECONDS", "MEMGUARD_RECYCLE")}
    try:
        _os.environ.update({"MEMGUARD_SOFT_MB": "300", "MEMGUARD_SOFT_CGROUP_MB": "420",
                            "MEMGUARD_HARD_MB": "420", "MEMGUARD_HARD_CGROUP_MB": "0",
                            "MEMGUARD_INTERVAL_SECONDS": "1",
                            "MEMGUARD_TRIM_MIN_SECONDS": "5", "MEMGUARD_RECYCLE": "false"})

        # 4) soft trim on anon threshold (cgroup current below soft_cgroup).
        ns1 = _fresh_ns(path)
        snap1 = {"source": "cgroup_v2", "rss_kb": 250 * 1024, "cgroup_current_kb": 400 * 1024,
                 "cgroup_anon_kb": 310 * 1024, "cgroup_limit_kb": 512 * 1024}
        ns1["_memguard_snapshot"] = lambda: dict(snap1)
        if not ns1["install_memguard"]().get("started"):
            raise RuntimeError("RUNTIME_MEMGUARD_SELFTEST_NOT_STARTED")
        deadline = _time.time() + 6
        while ns1["memguard_stats"]().get("trims", 0) < 1 and _time.time() < deadline:
            _time.sleep(0.05)
        ns1["_MEMGUARD_STOP"].set()
        if ns1["memguard_stats"]().get("trims", 0) < 1:
            raise RuntimeError("RUNTIME_MEMGUARD_SELFTEST_TRIM_NOT_CALLED")

        # 5) soft trim on cgroup_current threshold even when anon is low.
        ns1b = _fresh_ns(path)
        snap1b = {"source": "cgroup_v2", "rss_kb": 250 * 1024, "cgroup_current_kb": 425 * 1024,
                  "cgroup_anon_kb": 250 * 1024, "cgroup_limit_kb": 512 * 1024}
        ns1b["_memguard_snapshot"] = lambda: dict(snap1b)
        ns1b["install_memguard"]()
        deadline = _time.time() + 6
        while ns1b["memguard_stats"]().get("trims", 0) < 1 and _time.time() < deadline:
            _time.sleep(0.05)
        ns1b["_MEMGUARD_STOP"].set()
        if ns1b["memguard_stats"]().get("trims", 0) < 1:
            raise RuntimeError("RUNTIME_MEMGUARD_SELFTEST_TRIM_CGROUP_NOT_CALLED")

        # 6) hard recycle on anon threshold (os._exit(75) recorded by proxy).
        _os.environ["MEMGUARD_RECYCLE"] = "true"
        rec = _RecordingOs(_os)
        ns2 = _fresh_ns(path, os_mod=rec)
        snap2 = {"source": "cgroup_v2", "rss_kb": 300 * 1024, "cgroup_current_kb": 490 * 1024,
                 "cgroup_anon_kb": 425 * 1024, "cgroup_limit_kb": 512 * 1024}
        ns2["_memguard_snapshot"] = lambda: dict(snap2)
        ns2["install_memguard"]()
        deadline = _time.time() + 6
        while not rec.exit_codes and _time.time() < deadline:
            _time.sleep(0.05)
        ns2["_MEMGUARD_STOP"].set()
        if 75 not in rec.exit_codes:
            raise RuntimeError(f"RUNTIME_MEMGUARD_SELFTEST_RECYCLE_NOT_CALLED:{rec.exit_codes}")

        # 6b) page-cache-heavy total (current > 470, anon low) must NOT recycle.
        rec_b = _RecordingOs(_os)
        ns2b = _fresh_ns(path, os_mod=rec_b)
        snap2b = {"source": "cgroup_v2", "rss_kb": 250 * 1024, "cgroup_current_kb": 480 * 1024,
                  "cgroup_anon_kb": 250 * 1024, "cgroup_limit_kb": 512 * 1024}
        ns2b["_memguard_snapshot"] = lambda: dict(snap2b)
        ns2b["install_memguard"]()
        _time.sleep(1.2)
        ns2b["_MEMGUARD_STOP"].set()
        if rec_b.exit_codes:
            raise RuntimeError(f"RUNTIME_MEMGUARD_SELFTEST_FALSE_RECYCLE_ON_PAGECACHE:{rec_b.exit_codes}")

        # 7) /proc fallback: with no cgroup data, thresholds apply to VmRSS.
        _os.environ["MEMGUARD_RECYCLE"] = "false"
        ns3 = _fresh_ns(path)
        ns3["_memguard_cgroup_kb"] = lambda root=None: (0, 0, 0, "proc")
        ns3["_memguard_rss_kb"] = lambda: 305 * 1024
        ns3["install_memguard"]()
        deadline = _time.time() + 6
        while ns3["memguard_stats"]().get("trims", 0) < 1 and _time.time() < deadline:
            _time.sleep(0.05)
        ns3["_MEMGUARD_STOP"].set()
        st3 = ns3["memguard_stats"]()
        if st3.get("source") != "proc" or st3.get("trims", 0) < 1:
            raise RuntimeError(f"RUNTIME_MEMGUARD_SELFTEST_PROC_FALLBACK_TRIM:{st3.get('source')}:{st3.get('trims')}")
    finally:
        for k, v in os_env_backup.items():
            if v is None:
                _os.environ.pop(k, None)
            else:
                _os.environ[k] = v
    return "RUNTIME_MEMGUARD_R13_SELFTEST_PASS"


if __name__ == "__main__":
    if len(sys.argv) < 2:
        raise SystemExit("usage: runtime_memguard_r12.py /app/오백종목_통합엔진_웹서비스_V1_0.py [--selftest]")
    print(apply(sys.argv[1]))
    if "--selftest" in sys.argv:
        print(selftest(sys.argv[1]))
