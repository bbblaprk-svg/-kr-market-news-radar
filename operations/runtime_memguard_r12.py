"""R12 runtime memory guard for the 512MB / 0.5 vCPU radar instance.

Measured on the live Render instance (2026-12-17 08:10-08:40 KST):

* The web process (PID 1) held 435MB RSS (VmHWM 474MB) of the 512MB container
  limit before the market opened, plus the ~34MB common-gate sidecar process.
  Only ~40MB of headroom remained.
* The memory is flat while idle (436MB -> 432MB over 4 minutes) and climbs only
  during live sessions (WS ticks, live rank/sector loops, scans). When a
  transient peak (per-request board payload + scan) crosses 512MB the instance
  is OOM-killed by the platform ("Ran out of memory (used over 512MB)").
* There is no gc.collect(), no malloc_trim(), no MALLOC_ARENA_MAX and no
  self-recycle guard anywhere in the service. Python arenas and glibc malloc
  arenas keep freed memory mapped, so the resident high-water mark only rises
  until the next kill.

This module only adds a guard thread -- it changes no collector, no decision
logic and no payload:

1. Every MEMGUARD_INTERVAL_SECONDS (default 10s) it reads VmRSS from
   /proc/self/status and records the peak in memguard_stats() (also exposed as
   STATE["memguard"] in /api/status).
2. At or above MEMGUARD_SOFT_MB (default 400MB) it runs gc.collect() and
   libc malloc_trim(0) (at most once per MEMGUARD_TRIM_MIN_SECONDS, default 45s)
   to return freed arenas to the OS, and logs MEMGUARD_TRIM rss/after values.
3. At or above MEMGUARD_HARD_MB (default 486MB) it logs MEMGUARD_RECYCLE and
   exits with code 75 -- the same controlled process-recycle path already used
   by ls_auth_recovery_r9 -- so Render restarts the service in a few seconds
   instead of the platform OOM-killing the instance mid-request.
   Set MEMGUARD_RECYCLE=false to disable the exit (trim-only mode).
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

MARKER = "RUNTIME_MEMGUARD_R12"

BLOCK = r'''
# RUNTIME_MEMGUARD_R12: 512MB instance memory guard (trim arenas + controlled recycle).
import ctypes as _mg_ctypes

_MEMGUARD_STOP = threading.Event()
_MEMGUARD_STATE = {
    "version": "RUNTIME_MEMGUARD_R12",
    "started": False,
    "rss_kb": 0,
    "after_trim_kb": 0,
    "peak_kb": 0,
    "trims": 0,
    "soft_mb": 0,
    "hard_mb": 0,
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


def memguard_stats():
    out = dict(_MEMGUARD_STATE)
    rss = _memguard_rss_kb()
    if rss:
        out["rss_kb"] = rss
        if rss > int(out.get("peak_kb") or 0):
            out["peak_kb"] = rss
    return out


def install_memguard():
    """Start the guard thread once. Safe to call from main() only."""
    if _MEMGUARD_STATE.get("started"):
        return {"started": False, "reason": "ALREADY_STARTED"}
    soft_mb = max(128, int(os.getenv("MEMGUARD_SOFT_MB", "400")))
    hard_mb = max(soft_mb + 8, int(os.getenv("MEMGUARD_HARD_MB", "486")))
    interval = max(1.0, float(os.getenv("MEMGUARD_INTERVAL_SECONDS", "10")))
    trim_min = max(5.0, float(os.getenv("MEMGUARD_TRIM_MIN_SECONDS", "45")))
    recycle = os.getenv("MEMGUARD_RECYCLE", "true").strip().lower() in {"1", "true", "yes", "y", "on"}
    _MEMGUARD_STATE.update({"soft_mb": soft_mb, "hard_mb": hard_mb, "recycle_enabled": recycle})
    if not _MEMGUARD_STATE["rss_kb"]:
        _MEMGUARD_STATE["rss_kb"] = _memguard_rss_kb()

    def _loop():
        _MEMGUARD_STATE["started"] = True
        last_trim = 0.0
        last_log = 0.0
        print("MEMGUARD_R12_STARTED soft_mb=%d hard_mb=%d interval=%.0fs recycle=%s pid=%d rss_mb=%.1f" % (
            soft_mb, hard_mb, interval, recycle, os.getpid(), _MEMGUARD_STATE["rss_kb"] / 1024.0), flush=True)
        while not _MEMGUARD_STOP.is_set():
            try:
                rss = _memguard_rss_kb()
                if rss:
                    _MEMGUARD_STATE["rss_kb"] = rss
                    if rss > int(_MEMGUARD_STATE.get("peak_kb") or 0):
                        _MEMGUARD_STATE["peak_kb"] = rss
                    now_m = time.monotonic()
                    if rss >= soft_mb * 1024 and (now_m - last_trim) >= trim_min:
                        before = rss
                        _memguard_trim()
                        last_trim = now_m
                        after = _memguard_rss_kb() or before
                        _MEMGUARD_STATE["trims"] = int(_MEMGUARD_STATE.get("trims") or 0) + 1
                        _MEMGUARD_STATE["after_trim_kb"] = after
                        _MEMGUARD_STATE["rss_kb"] = after
                        print("MEMGUARD_TRIM rss_mb=%.1f after_mb=%.1f freed_mb=%.1f soft_mb=%d trims=%d" % (
                            before / 1024.0, after / 1024.0, (before - after) / 1024.0, soft_mb,
                            _MEMGUARD_STATE["trims"]), flush=True)
                        rss = after
                        last_log = now_m
                    if rss >= hard_mb * 1024 and recycle:
                        print("MEMGUARD_RECYCLE rss_mb=%.1f peak_mb=%.1f hard_mb=%d action=CONTROLLED_EXIT_75_RENDER_RESTARTS" % (
                            rss / 1024.0, _MEMGUARD_STATE["peak_kb"] / 1024.0, hard_mb), flush=True)
                        os._exit(75)
                    if (now_m - last_log) >= 300:
                        print("MEMGUARD_HEARTBEAT rss_mb=%.1f peak_mb=%.1f trims=%d" % (
                            rss / 1024.0, _MEMGUARD_STATE["peak_kb"] / 1024.0, _MEMGUARD_STATE["trims"]), flush=True)
                        last_log = now_m
            except Exception as exc:
                try:
                    print("MEMGUARD_ERROR %s: %s" % (type(exc).__name__, str(exc)[:160]), flush=True)
                except Exception:
                    pass
            _MEMGUARD_STOP.wait(interval)

    threading.Thread(target=_loop, name="memguard", daemon=True).start()
    return {"started": True, "soft_mb": soft_mb, "hard_mb": hard_mb, "interval": interval, "recycle": recycle}
'''

HANDLER_ANCHOR = "class Handler(BaseHTTPRequestHandler):\n"
MAIN_ANCHOR = "    OPERATIONS.start()  # independent read-only scan loop\n"
STATE_ANCHOR = '    d["ls_configured"] = bool(os.getenv("LS_APP_KEY") and os.getenv("LS_APP_SECRET"))\n'


def apply(path: str | Path) -> str:
    target = Path(path)
    source = target.read_text(encoding="utf-8")
    if MARKER in source:
        compile(source, str(target), "exec")
        return "RUNTIME_MEMGUARD_R12_ALREADY_APPLIED"
    for name, anchor in (("handler", HANDLER_ANCHOR), ("main", MAIN_ANCHOR), ("state", STATE_ANCHOR)):
        if source.count(anchor) != 1:
            raise RuntimeError(f"RUNTIME_MEMGUARD_R12_ANCHOR_MISMATCH:{name}:{source.count(anchor)}")
    source = source.replace(HANDLER_ANCHOR, BLOCK + "\n" + HANDLER_ANCHOR, 1)
    source = source.replace(MAIN_ANCHOR, MAIN_ANCHOR + "    install_memguard()\n", 1)
    source = source.replace(STATE_ANCHOR, STATE_ANCHOR + '    d["memguard"] = memguard_stats()\n', 1)
    compile(source, str(target), "exec")
    target.write_text(source, encoding="utf-8")
    return "RUNTIME_MEMGUARD_R12_APPLIED"


def selftest(path: str | Path) -> str:
    import os as _os
    import time as _time
    import threading as _threading

    source = Path(path).read_text(encoding="utf-8")
    for token in ("RUNTIME_MEMGUARD_R12", "def install_memguard", "def memguard_stats",
                  "_memguard_trim()", "os._exit(75)", "    install_memguard()", 'd["memguard"] = memguard_stats()'):
        if token not in source:
            raise RuntimeError(f"RUNTIME_MEMGUARD_SELFTEST_TOKEN_MISSING:{token}")

    ns = {"os": _os, "time": _time, "threading": _threading}
    exec(compile(BLOCK, str(path), "exec"), ns)
    rss = ns["_memguard_rss_kb"]()
    if rss <= 0:
        raise RuntimeError("RUNTIME_MEMGUARD_SELFTEST_RSS_UNAVAILABLE")
    if not isinstance(ns["memguard_stats"](), dict) or "trims" not in ns["memguard_stats"]():
        raise RuntimeError("RUNTIME_MEMGUARD_SELFTEST_STATS_SHAPE")

    # Soft-threshold path: fake a 500MB RSS with recycle disabled, expect a trim.
    os_env_backup = {k: _os.environ.get(k) for k in (
        "MEMGUARD_SOFT_MB", "MEMGUARD_HARD_MB", "MEMGUARD_INTERVAL_SECONDS",
        "MEMGUARD_TRIM_MIN_SECONDS", "MEMGUARD_RECYCLE")}
    real_rss = ns["_memguard_rss_kb"]
    try:
        _os.environ.update({"MEMGUARD_SOFT_MB": "128", "MEMGUARD_HARD_MB": "100000",
                            "MEMGUARD_INTERVAL_SECONDS": "1", "MEMGUARD_TRIM_MIN_SECONDS": "5",
                            "MEMGUARD_RECYCLE": "false"})
        ns["_memguard_rss_kb"] = lambda: 500 * 1024
        started = ns["install_memguard"]()
        if not started.get("started"):
            raise RuntimeError("RUNTIME_MEMGUARD_SELFTEST_NOT_STARTED")
        deadline = _time.time() + 6
        while ns["memguard_stats"]().get("trims", 0) < 1 and _time.time() < deadline:
            _time.sleep(0.05)
        if ns["memguard_stats"]().get("trims", 0) < 1:
            raise RuntimeError("RUNTIME_MEMGUARD_SELFTEST_TRIM_NOT_CALLED")
        ns["_MEMGUARD_STOP"].set()
    finally:
        ns["_memguard_rss_kb"] = real_rss
        for k, v in os_env_backup.items():
            if v is None:
                _os.environ.pop(k, None)
            else:
                _os.environ[k] = v
    return "RUNTIME_MEMGUARD_R12_SELFTEST_PASS"


if __name__ == "__main__":
    if len(sys.argv) < 2:
        raise SystemExit("usage: runtime_memguard_r12.py /app/오백종목_통합엔진_웹서비스_V1_0.py [--selftest]")
    print(apply(sys.argv[1]))
    if "--selftest" in sys.argv:
        print(selftest(sys.argv[1]))
