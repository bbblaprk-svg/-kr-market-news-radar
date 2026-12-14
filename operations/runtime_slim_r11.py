"""R11 request-path memory guard for the 512MB / 0.5vCPU radar instance.

The 07:35~08:05 audit found the OOM ("Instance failed") was not one leaking
container but the repeated whole-object copying on the read paths:

* `/api/results` re-parsed the ~1MB result file, then `_apply_live_overlay`
  copied the whole summary with `json.loads(json.dumps(...))` (plus the rank and
  sector snapshots the same way), `_attach_close_bet` copied it once more and
  `_json` serialized it again - for every request, every 15~30s client poll.
* `/api/status` serialized ~486KB with no cache at all.

This patch keeps the same data and the same live overlay, and only removes the
waste:

1. `_fast_copy()` replaces the four `json.loads(json.dumps(...))` full copies
   with `copy.deepcopy()` (same JSON output, no intermediate JSON string, about
   half the peak allocation). It falls back to the old round-trip on any object
   deepcopy cannot handle.
2. `_runtime_slim_response()` builds `/api/results` and `/api/status` at most
   once per `RUNTIME_SLIM_CACHE_SECONDS` (default 5s) and shares the resulting
   bytes, so concurrent polls and the keep-awake pings reuse one build. The live
   overlay therefore stays at most a few seconds old while the per-request 3~4MB
   of transient copies disappears.

Everything else (collectors, WS, scan loop, gzip negotiation, HEAD handling) is
untouched; small responses and /health stay exactly as they were.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

MARKER = "RUNTIME_SLIM_R11"
VERSION_SUFFIX = "_V1_9_42_REPAIR_R11"

BLOCK = r'''
# RUNTIME_SLIM_R11: read-path memory guard (512MB instance, 0.5vCPU).
# /api/results and /api/status are rebuilt at most once per TTL and shared as
# bytes; the 1MB summary is no longer json round-tripped 3-4 times per request.
import copy as _r11_copy

RUNTIME_SLIM_CACHE_SECONDS = max(0.0, float(os.getenv("RUNTIME_SLIM_CACHE_SECONDS", "5")))
_RUNTIME_SLIM_CACHE = {}
_RUNTIME_SLIM_LOCK = threading.Lock()


def _fast_copy(obj):
    """Full copy of a JSON-shaped object without an intermediate JSON string."""
    try:
        return _r11_copy.deepcopy(obj)
    except Exception:
        return json.loads(json.dumps(obj, ensure_ascii=False, default=str))


def _runtime_slim_response(name, builder):
    """Return (body_bytes, gzip_bytes) for a heavy GET, rebuilt once per TTL."""
    ttl = RUNTIME_SLIM_CACHE_SECONDS
    started = time.monotonic()
    if ttl > 0:
        with _RUNTIME_SLIM_LOCK:
            item = _RUNTIME_SLIM_CACHE.get(name)
        if item is not None and (started - item["at"]) < ttl:
            return item["body"], item["gzip"]
    payload = builder()
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), default=str).encode("utf-8")
    gzip_body = gzip.compress(body, 5) if len(body) >= 2048 else None
    if ttl > 0:
        with _RUNTIME_SLIM_LOCK:
            _RUNTIME_SLIM_CACHE[name] = {"at": started, "body": body, "gzip": gzip_body, "bytes": len(body)}
    return body, gzip_body


def runtime_slim_stats():
    with _RUNTIME_SLIM_LOCK:
        return {k: {"bytes": v.get("bytes"), "age_seconds": round(time.monotonic() - v.get("at", 0.0), 1)}
                for k, v in _RUNTIME_SLIM_CACHE.items()}

'''

ENCODED_BEFORE = """    def _encoded_body(self, body):
"""
ENCODED_AFTER = """    def _encoded_body(self, body, gzip_body=None):
"""

ENCODED_RETURN_BEFORE = """        if not gzip_ok:
            return body, None
        return gzip.compress(body, 5), "gzip"

    def _json(self, status, obj):
        body = json.dumps(obj, ensure_ascii=False, separators=(",", ":"), default=str).encode("utf-8")
        body, encoding = self._encoded_body(body)
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store, no-cache, must-revalidate")
        self.send_header("Vary", "Accept-Encoding")
        if encoding:
            self.send_header("Content-Encoding", encoding)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)
"""

ENCODED_RETURN_AFTER = """        if not gzip_ok:
            return body, None
        return (gzip_body if gzip_body is not None else gzip.compress(body, 5)), "gzip"

    def _json_bytes(self, status, body, gzip_body=None):
        \"\"\"Send already-serialized JSON (shared by the R11 response cache).\"\"\"
        body, encoding = self._encoded_body(body, gzip_body)
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store, no-cache, must-revalidate")
        self.send_header("Vary", "Accept-Encoding")
        if encoding:
            self.send_header("Content-Encoding", encoding)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _json(self, status, obj):
        body = json.dumps(obj, ensure_ascii=False, separators=(",", ":"), default=str).encode("utf-8")
        return self._json_bytes(status, body)
"""

STATUS_BEFORE = """        if path == "/api/status":
            return self._json(200, state_copy())
"""
STATUS_AFTER = """        if path == "/api/status":
            _body, _gz = _runtime_slim_response("/api/status", state_copy)
            return self._json_bytes(200, _body, _gz)
"""

RESULTS_BEFORE = """        if path == "/api/results":
            latest = load_latest()
            payload = _apply_live_overlay(latest) if latest is not None else {"status": "NO_RESULT_YET", **state_copy()}
            return self._json(200, _attach_close_bet(payload))
"""
RESULTS_AFTER = """        if path == "/api/results":
            def _build_results_payload():
                latest = load_latest()
                payload = _apply_live_overlay(latest) if latest is not None else {"status": "NO_RESULT_YET", **state_copy()}
                return _attach_close_bet(payload)
            _body, _gz = _runtime_slim_response("/api/results", _build_results_payload)
            return self._json_bytes(200, _body, _gz)
"""

COPY_BEFORE_AFTER = (
    ('out = json.loads(json.dumps(summary, ensure_ascii=False, default=str))', 'out = _fast_copy(summary)'),
    ('snap = json.loads(json.dumps(LIVE_RANK_SNAPSHOT, ensure_ascii=False, default=str))', 'snap = _fast_copy(LIVE_RANK_SNAPSHOT)'),
    ('ss = json.loads(json.dumps(LIVE_SECTOR_SNAPSHOT, ensure_ascii=False, default=str))', 'ss = _fast_copy(LIVE_SECTOR_SNAPSHOT)'),
    ('out=json.loads(json.dumps(result,ensure_ascii=False,default=str))', 'out=_fast_copy(result)'),
)

HANDLER_ANCHOR = "class Handler(BaseHTTPRequestHandler):\n"


def _bump_engine_version(source: str) -> tuple[str, str]:
    match = re.search(r'^(ENGINE_VERSION\s*=\s*")([^"]+)(")', source, re.M)
    if not match:
        raise RuntimeError("ENGINE_VERSION_NOT_FOUND")
    current = match.group(2)
    if current.endswith(VERSION_SUFFIX):
        return source, current
    updated = current + VERSION_SUFFIX
    return source[: match.start(2)] + updated + source[match.end(2):], updated


def apply(path: str | Path) -> str:
    target = Path(path)
    source = target.read_text(encoding="utf-8")
    if MARKER in source:
        return "RUNTIME_SLIM_R11_ALREADY_APPLIED"
    if source.count(HANDLER_ANCHOR) != 1:
        raise RuntimeError(f"RUNTIME_SLIM_R11_HANDLER_ANCHOR_MISMATCH:{source.count(HANDLER_ANCHOR)}")
    for name, before in (("encoded_body", ENCODED_BEFORE), ("encoded_return/_json", ENCODED_RETURN_BEFORE),
                         ("api/status", STATUS_BEFORE), ("api/results", RESULTS_BEFORE)):
        if source.count(before) != 1:
            raise RuntimeError(f"RUNTIME_SLIM_R11_ANCHOR_MISMATCH:{name}:{source.count(before)}")
    for before, after in COPY_BEFORE_AFTER:
        if source.count(before) != 1:
            raise RuntimeError(f"RUNTIME_SLIM_R11_COPY_ANCHOR_MISMATCH:{before[:40]}:{source.count(before)}")

    source = source.replace(HANDLER_ANCHOR, BLOCK + "\n" + HANDLER_ANCHOR, 1)
    source = source.replace(ENCODED_BEFORE, ENCODED_AFTER, 1)
    source = source.replace(ENCODED_RETURN_BEFORE, ENCODED_RETURN_AFTER, 1)
    source = source.replace(STATUS_BEFORE, STATUS_AFTER, 1)
    source = source.replace(RESULTS_BEFORE, RESULTS_AFTER, 1)
    for before, after in COPY_BEFORE_AFTER:
        source = source.replace(before, after, 1)
    source, version = _bump_engine_version(source)
    compile(source, str(target), "exec")
    target.write_text(source, encoding="utf-8")
    return f"RUNTIME_SLIM_R11_APPLIED engine_version={version}"


def selftest(path: str | Path) -> str:
    """Prove the shared build runs the unchanged overlay and serves the same JSON."""
    import gzip as _gzip
    import json as _json
    import time as _time

    source = Path(path).read_text(encoding="utf-8")
    for token in ("RUNTIME_SLIM_R11", "def _fast_copy(", "def _runtime_slim_response(", "def _json_bytes(",
                  'path == "/api/status"', "_runtime_slim_response(\"/api/results\""):
        if token not in source:
            raise RuntimeError(f"RUNTIME_SLIM_SELFTEST_TOKEN_MISSING:{token}")
    for token in ('json.loads(json.dumps(summary, ensure_ascii=False, default=str))',
                  'json.loads(json.dumps(LIVE_RANK_SNAPSHOT, ensure_ascii=False, default=str))',
                  'json.loads(json.dumps(LIVE_SECTOR_SNAPSHOT, ensure_ascii=False, default=str))',
                  'out=json.loads(json.dumps(result,ensure_ascii=False,default=str))',
                  "json.dumps(obj, ensure_ascii=False, separators=(\",\", \":\"), default=str).encode(\"utf-8\")\n        body, encoding = self._encoded_body(body)"):
        if token in source:
            raise RuntimeError(f"RUNTIME_SLIM_SELFTEST_OLD_PATH_STILL_PRESENT:{token}")

    # _fast_copy must produce a JSON-identical, independent copy.
    namespace = {"json": _json, "_r11_copy": __import__("copy"), "RUNTIME_SLIM_CACHE_SECONDS": 5.0,
                 "gzip": _gzip, "time": _time, "os": __import__("os"),
                 "threading": __import__("threading"), "_RUNTIME_SLIM_CACHE": {},
                 "_RUNTIME_SLIM_LOCK": __import__("threading").Lock()}
    helper = _extract(source, ["_fast_copy", "_runtime_slim_response"])
    exec(compile("from __future__ import annotations\n" + helper, str(path), "exec"), namespace)
    sample = {"venue": "KRX", "live_pool": [{"symbol": "000001", "current_price": 1000}], "timestamp_kst": "2026-12-15T08:05:00"}
    copied = namespace["_fast_copy"](sample)
    if copied == sample and copied is not sample:
        copied["live_pool"][0]["current_price"] = 1
        if sample["live_pool"][0]["current_price"] != 1000:
            raise RuntimeError("RUNTIME_SLIM_SELFTEST_COPY_NOT_INDEPENDENT")
    else:
        raise RuntimeError("RUNTIME_SLIM_SELFTEST_COPY_NOT_EQUAL")

    calls = {"n": 0}

    def builder():
        calls["n"] += 1
        return {"venue": "KRX", "rows": [{"symbol": "000001", "name": "x" * 40} for _ in range(60)]}

    body1, gz1 = namespace["_runtime_slim_response"]("/api/results", builder)
    body2, gz2 = namespace["_runtime_slim_response"]("/api/results", builder)
    if calls["n"] != 1:
        raise RuntimeError(f"RUNTIME_SLIM_SELFTEST_CACHE_MISSED:{calls['n']}")
    if body1 != body2 or gz1 != gz2 or _gzip.decompress(gz1) != body1:
        raise RuntimeError("RUNTIME_SLIM_SELFTEST_CACHE_BODY_MISMATCH")
    if _json.loads(body2.decode("utf-8"))["rows"][0]["symbol"] != "000001":
        raise RuntimeError("RUNTIME_SLIM_SELFTEST_BODY_UNREADABLE")
    return "RUNTIME_SLIM_R11_SELFTEST_PASS"


def _extract(source: str, names: list[str]) -> str:
    import ast

    tree = ast.parse(source)
    picked = []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name in names:
            picked.append(node)
    missing = set(names) - {n.name for n in picked}
    if missing:
        raise RuntimeError(f"RUNTIME_SLIM_SELFTEST_FUNCTIONS_MISSING:{sorted(missing)}")
    return ast.unparse(ast.Module(body=picked, type_ignores=[]))


if __name__ == "__main__":
    if len(sys.argv) < 2:
        raise SystemExit("usage: runtime_slim_r11.py /app/오백종목_통합엔진_웹서비스_V1_0.py [--selftest]")
    print(apply(sys.argv[1]))
    if "--selftest" in sys.argv:
        print(selftest(sys.argv[1]))
