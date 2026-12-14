"""LS token self-healing without a process restart.

R9 restarted the whole web process (exit 75) whenever LS answered IGW00121
("유효하지 않은 token"). That is a heavy answer to an expired token: the token
died at 07:00 KST every day because the cached access token outlived the
server-side validity, so the pre-open scan got one invalid-token reply and the
process recycled itself, which Render reports as "Server failure".

R10 keeps the same last-resort restart (R9 stays installed) but recovers the
missing step first:

1. invalidate the cached token, reissue it through the provider's own
   ``_ensure_token()``, and replay the same request once with the new token;
2. cap the cached token lifetime (``LS_TOKEN_MAX_AGE_SECONDS``, default 6h) so a
   token is rotated well before the server's 24h boundary, regardless of the
   ``expires_in`` unit the server returns;
3. optionally reissue once a day at a pre-open time
   (``LS_TOKEN_PREOPEN_KST``, default 06:55, ``off`` disables) so the 07:00
   pre-open scan never starts on a stale token.

Only the LS provider's HTTP session is wrapped; no TR body, no status handling
and no collector logic changes. When the reissue itself fails the original
IGW00121 response is returned unchanged, so R9's existing restart guard still
fires as the last resort.
"""
from __future__ import annotations

import functools
import logging
import math
import os
import sys
import threading
import time
import weakref
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Optional

LOG = logging.getLogger("ls_token_refresh_r10")

VERSION = "LS_TOKEN_REFRESH_R10_20261215"
MARKER = "_ls_token_refresh_r10_hardened"
INIT_MARKER = "_ls_token_refresh_r10_init_patched"
ENSURE_MARKER = "_ls_token_refresh_r10_ensure_patched"

_INVALID_MARKERS = ("igw00121", "유효하지 않은 token", "invalid token")
_TOKEN_PATHS = ("/oauth2/token", "/oauth2/tokenp")

_lock = threading.RLock()
_clients: "weakref.WeakSet[Any]" = weakref.WeakSet()
_preopen_threads: Dict[int, threading.Thread] = {}


def _env_float(name: str, default: float, low: float, high: float) -> float:
    try:
        value = float(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default
    if not math.isfinite(value):
        return default
    return max(low, min(high, value))


def max_token_age_seconds() -> float:
    """Largest cached-token lifetime we keep before forcing a reissue."""
    return _env_float("LS_TOKEN_MAX_AGE_SECONDS", 6 * 3600, 600.0, 24 * 3600)


def _refresh_cooldown_seconds() -> float:
    return _env_float("LS_TOKEN_REFRESH_COOLDOWN_SECONDS", 20.0, 1.0, 600.0)


def _kst() -> "timezone | Any":
    try:
        from zoneinfo import ZoneInfo

        return ZoneInfo("Asia/Seoul")
    except Exception:  # pragma: no cover - zoneinfo is present on the image
        return timezone(timedelta(hours=9))


def _preopen_seconds() -> Optional[int]:
    raw = str(os.getenv("LS_TOKEN_PREOPEN_KST", "06:55")).strip().lower()
    if raw in {"off", "false", "0", "none", "disabled"}:
        return None
    try:
        hour, minute = raw.split(":")[:2]
        hour_i, minute_i = int(hour), int(minute)
    except (ValueError, AttributeError):
        return None
    if not (0 <= hour_i < 24 and 0 <= minute_i < 60):
        return None
    return hour_i * 3600 + minute_i * 60


def _is_token_url(url: str) -> bool:
    low = str(url or "").lower()
    return any(path in low for path in _TOKEN_PATHS)


def is_invalid_token_text(text: Any) -> bool:
    low = str(text or "").lower()
    return any(marker in low for marker in _INVALID_MARKERS)


def _response_text(response: Any, limit: int = 400) -> str:
    try:
        return str(getattr(response, "text", "") or "")[:limit]
    except Exception:
        return ""


def _token_invalid_response(response: Any) -> bool:
    try:
        status = int(getattr(response, "status_code", 0) or 0)
    except (TypeError, ValueError):
        return False
    if status == 200:
        return False
    return is_invalid_token_text(_response_text(response))


def _client_of(session: Any) -> Any:
    return getattr(session, "_ls_token_refresh_owner", None)


def _invalidate_and_reissue(client: Any) -> bool:
    """Drop the cached token and ask the provider to issue a fresh one."""
    with _lock:
        now = time.monotonic()
        last = float(getattr(client, "_ls_token_refresh_last_attempt", 0.0) or 0.0)
        if last and (now - last) < _refresh_cooldown_seconds():
            LOG.warning(
                "LS_AUTH_TOKEN_REFRESH_SUPPRESSED version=%s cooldown_remaining=%.0fs",
                VERSION,
                _refresh_cooldown_seconds() - (now - last),
            )
            return False
        client._ls_token_refresh_last_attempt = now

    token_lock = getattr(client, "_token_lock", None)
    ensure = getattr(client, "_ensure_token", None)
    if not callable(ensure):
        return False
    try:
        if token_lock is not None:
            with token_lock:
                client.token = None
                client.token_expire_monotonic = 0.0
        else:
            client.token = None
            client.token_expire_monotonic = 0.0
        if token_lock is not None:
            with token_lock:
                ensure()
        else:
            ensure()
    except Exception as exc:
        LOG.error(
            "LS_AUTH_TOKEN_REFRESH_FAILED version=%s client=%s error=%s",
            VERSION,
            type(client).__name__,
            f"{type(exc).__name__}:{exc}"[:240],
        )
        return False
    if not getattr(client, "token", None):
        LOG.error("LS_AUTH_TOKEN_REFRESH_FAILED version=%s client=%s error=no_token", VERSION, type(client).__name__)
        return False
    LOG.warning(
        "LS_AUTH_TOKEN_REFRESHED version=%s client=%s action=RETRY_SAME_REQUEST",
        VERSION,
        type(client).__name__,
    )
    return True


def _with_fresh_token(kwargs: Dict[str, Any], token: str) -> Dict[str, Any]:
    """Replay the request with the reissued bearer token in the same headers."""
    replayed = dict(kwargs)
    headers = replayed.get("headers")
    if isinstance(headers, dict):
        new_headers = dict(headers)
        replaced = False
        for key in list(new_headers):
            if str(key).lower() == "authorization":
                new_headers[key] = f"Bearer {token}"
                replaced = True
        if not replaced:
            new_headers["authorization"] = f"Bearer {token}"
        replayed["headers"] = new_headers
    return replayed


def _wrapped_post(bound_post, client):
    """Wrap a session's already-bound ``post`` so a stale token is replayed."""

    @functools.wraps(bound_post)
    def post(url, *args, **kwargs):
        response = bound_post(url, *args, **kwargs)
        if _is_token_url(url) or not _token_invalid_response(response):
            return response
        LOG.error(
            "LS_AUTH_INVALID_TOKEN_DETECTED version=%s client=%s url=%s status=%s detail=%s action=REISSUE_AND_RETRY",
            VERSION,
            type(client).__name__,
            str(url)[-80:],
            getattr(response, "status_code", "?"),
            _response_text(response, 200).replace("\n", " "),
        )
        if not _invalidate_and_reissue(client):
            # Leave the invalid-token response in place: the caller raises it and
            # R9's restart guard acts as the last resort.
            return response
        replayed = _with_fresh_token(kwargs, str(getattr(client, "token", "") or ""))
        try:
            response.close()
        except Exception:
            pass
        return bound_post(url, *args, **replayed)

    return post


def _harden(client: Any) -> bool:
    """Attach the invalid-token replay to this provider's HTTP session."""
    if client is None:
        return False
    session = getattr(client, "s", None)
    if session is None or not hasattr(session, "post"):
        return False
    if getattr(session, "_ls_token_refresh_owner", None) is client:
        setattr(client, MARKER, True)
        _clients.add(client)
        return True
    try:
        bound = session.post
        session.post = _wrapped_post(bound, client)
    except Exception as exc:  # pragma: no cover - defensive
        LOG.warning("LS_TOKEN_REFRESH_R10_SESSION_WRAP_FAILED type=%s", type(exc).__name__)
        return False
    try:
        session._ls_token_refresh_owner = client
    except Exception:  # pragma: no cover - defensive
        return False
    setattr(client, MARKER, True)
    _clients.add(client)
    return True


def _patch_ensure_token(cls) -> bool:
    if getattr(cls, ENSURE_MARKER, False):
        return True
    original = getattr(cls, "_ensure_token", None)
    if not callable(original):
        return False

    @functools.wraps(original)
    def ensure(self, *args, **kwargs):
        result = original(self, *args, **kwargs)
        cap = time.monotonic() + max_token_age_seconds()
        try:
            if float(getattr(self, "token_expire_monotonic", 0.0) or 0.0) > cap:
                self.token_expire_monotonic = cap
        except (TypeError, ValueError):  # pragma: no cover - defensive
            pass
        return result

    cls._ensure_token = ensure
    setattr(cls, ENSURE_MARKER, True)
    return True


def _patch_init(cls) -> bool:
    if getattr(cls, INIT_MARKER, False):
        return True
    original = getattr(cls, "__init__", None)
    if not callable(original):
        return False

    @functools.wraps(original)
    def init(self, *args, **kwargs):
        original(self, *args, **kwargs)
        _harden(self)

    cls.__init__ = init
    setattr(cls, INIT_MARKER, True)
    return True


def _patch_class(cls) -> bool:
    """Harden existing instances and every instance created later."""
    patched = False
    try:
        if _patch_init(cls):
            patched = True
        _patch_ensure_token(cls)
    except Exception as exc:  # pragma: no cover - defensive
        LOG.warning("LS_TOKEN_REFRESH_R10_CLASS_PATCH_FAILED cls=%s type=%s", getattr(cls, "__name__", cls), type(exc).__name__)
    return patched


def _ensure_app_path() -> None:
    """install.py runs with sys.path=/app/operations; the app modules live in /app."""
    candidates = []
    env_root = os.getenv("LS_APP_ROOT") or os.getenv("APP_ROOT")
    if env_root:
        candidates.append(Path(env_root))
    candidates.extend([Path(__file__).resolve().parent.parent, Path.cwd(), Path("/app")])
    for root in candidates:
        try:
            if (root / "전체시장_알파하이킨아시_KIS_LS_스캐너_V1_0.py").exists():
                if str(root) not in sys.path:
                    sys.path.insert(0, str(root))
                return
        except OSError:  # pragma: no cover - defensive
            continue


def _provider_classes():
    _ensure_app_path()
    classes = []
    try:
        from 전체시장_알파하이킨아시_KIS_LS_스캐너_V1_0 import LSProvider  # type: ignore

        classes.append(LSProvider)
    except Exception as exc:
        LOG.warning("LS_TOKEN_REFRESH_R10_IMPORT_SKIPPED module=scanner type=%s", type(exc).__name__)
    try:
        from 오백종목_유동성군집_선정엔진_V1_0 import AdaptiveLSProvider  # type: ignore

        classes.append(AdaptiveLSProvider)
    except Exception as exc:
        LOG.warning("LS_TOKEN_REFRESH_R10_IMPORT_SKIPPED module=universe type=%s", type(exc).__name__)
    return classes


def _refresh_all_clients(reason: str) -> int:
    refreshed = 0
    for client in list(_clients):
        try:
            if getattr(client, "token", None) and float(getattr(client, "token_expire_monotonic", 0.0) or 0.0) - time.monotonic() > 3600:
                # A token issued minutes ago is not worth a second issuance.
                continue
        except (TypeError, ValueError):
            pass
        if _invalidate_and_reissue(client):
            refreshed += 1
    if refreshed:
        LOG.warning("LS_TOKEN_PREOPEN_REFRESH_DONE version=%s clients=%s reason=%s", VERSION, refreshed, reason)
    return refreshed


def _preopen_loop() -> None:
    kst = _kst()
    target = _preopen_seconds()
    if target is None:
        return
    done_for: Optional[str] = None
    while True:
        try:
            now = datetime.now(kst)
            today = now.date().isoformat()
            seconds = now.hour * 3600 + now.minute * 60
            if done_for != today and seconds >= target and (now.weekday() < 5):
                done_for = today
                _refresh_all_clients(f"preopen {now.strftime('%H:%M')}")
        except Exception as exc:  # pragma: no cover - defensive
            LOG.warning("LS_TOKEN_PREOPEN_LOOP_ERROR type=%s", type(exc).__name__)
        time.sleep(60)


def _start_preopen_thread() -> None:
    if _preopen_seconds() is None:
        return
    with _lock:
        if _preopen_threads.get(id(_clients)):
            return
        thread = threading.Thread(target=_preopen_loop, name="ls-token-preopen-r10", daemon=True)
        _preopen_threads[id(_clients)] = thread
    thread.start()


def install(app_globals: Optional[Dict[str, Any]] = None) -> str:
    """Idempotent install: patch provider classes, optional get_engine hook."""
    app_globals = app_globals if isinstance(app_globals, dict) else {}
    if app_globals.get("LS_TOKEN_REFRESH_R10_VERSION") == VERSION:
        return VERSION
    for cls in _provider_classes():
        _patch_class(cls)
    original_get_engine = app_globals.get("get_engine")
    if callable(original_get_engine):
        @functools.wraps(original_get_engine)
        def get_engine_with_token_refresh(*args, **kwargs):
            engine = original_get_engine(*args, **kwargs)
            _harden(getattr(engine, "ls", None))
            return engine

        app_globals["get_engine"] = get_engine_with_token_refresh
    app_globals["LS_TOKEN_REFRESH_R10_VERSION"] = VERSION
    _start_preopen_thread()
    LOG.warning(
        "LS_TOKEN_REFRESH_R10_INSTALLED version=%s policy=REISSUE_AND_RETRY_ON_INVALID_TOKEN max_age=%ss preopen=%s",
        VERSION,
        int(max_token_age_seconds()),
        os.getenv("LS_TOKEN_PREOPEN_KST", "06:55"),
    )
    return VERSION


class _FakeResponse:
    def __init__(self, status_code: int, text: str = "", payload: Any = None):
        self.status_code = status_code
        self.text = text
        self._payload = payload if payload is not None else {}

    def json(self):
        return self._payload

    def close(self):
        return None


class _FakeSession:
    def __init__(self, tr_status: int = 200, token_status: int = 200):
        self.tr_status = tr_status
        self.token_status = token_status
        self.token_calls = 0
        self.tr_calls = []
        self.post = self._post

    def _post(self, url, headers=None, json=None, data=None, timeout=None, **kwargs):
        headers = headers or {}
        if _is_token_url(url):
            self.token_calls += 1
            if self.token_status != 200:
                return _FakeResponse(self.token_status, '{"error":"token_rejected"}')
            return _FakeResponse(200, "", {"access_token": f"T{self.token_calls}", "expires_in": 86400})
        self.tr_calls.append(dict(headers))
        if self.tr_status == 200:
            return _FakeResponse(200, "", {"ok": True})
        return _FakeResponse(self.tr_status, '{"rsp_cd":"IGW00121","rsp_msg":"유효하지 않은 token 입니다."}')


def selftest():
    os.environ.setdefault("LS_APP_KEY", "selftest-key")
    os.environ.setdefault("LS_APP_SECRET", "selftest-secret")
    os.environ["LS_TOKEN_REFRESH_COOLDOWN_SECONDS"] = "0"
    classes = _provider_classes()
    assert classes, "LS provider classes unavailable for R10 selftest"
    patched = install({"LS_TOKEN_REFRESH_R10_SELFTEST": True})
    assert patched == VERSION
    for cls in classes:
        _patch_class(cls)
    events = []

    from 전체시장_알파하이킨아시_KIS_LS_스캐너_V1_0 import LSProvider  # type: ignore

    client = LSProvider()
    client.s = _FakeSession(tr_status=200)
    client.token = "OLD"
    client.token_expire_monotonic = time.monotonic() + 3600
    _harden(client)
    assert client._post_tr("/stock/chart", "t8412", {}).status_code == 200
    assert client.s.token_calls == 0, "fresh token must not be reissued"

    client = LSProvider()
    client.s = _FakeSession(tr_status=500)
    client.token = "OLD"
    client.token_expire_monotonic = time.monotonic() + 3600
    _harden(client)
    try:
        client._post_tr("/stock/chart", "t8412", {})
        raise AssertionError("invalid token must surface when reissue fails")
    except Exception as exc:
        assert is_invalid_token_text(exc), exc
    assert client.s.token_calls == 1, client.s.token_calls

    client = LSProvider()
    client.s = _FakeSession(tr_status=200)
    client.token = "OLD"
    client.token_expire_monotonic = time.monotonic() + 3600
    _harden(client)
    assert client.token_expire_monotonic - time.monotonic() <= max_token_age_seconds() + 5
    events.append("selftest")
    return "LS_TOKEN_REFRESH_R10_SELFTEST_PASS"
