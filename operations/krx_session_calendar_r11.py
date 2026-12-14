"""R11 in-app KRX holiday routing for `market_session_now()`.

`market_session_now()` only looked at `weekday() < 5` (plus the 2026-11-19 CSAT
exception), so an exchange holiday such as 2026-12-25 or 2027-01-01 was routed
as a normal KRX session: the scanner kept a 2-minute scan loop, opened the LS
WebSocket, subscribed and then fought an empty tick feed with STALE alerts and
reconnects, and burned a full day of scan memory on a closed market.

The repository already carries the authoritative snapshot
(`operations/krx_calendar_2025_2027.json`, XKRX sessions corrected with the two
official 2026 closures), so the router now reads it:

* weekday + holiday -> `{"session": "HOLIDAY", "scan_allowed": False}`;
* weekday that is a session -> unchanged routing below it;
* a date outside the snapshot's valid range is UNKNOWN and keeps the previous
  weekday-only routing (no guessing, no silent shutdown).

`OPERATIONS` (history repair, universe audit) already uses the same snapshot, so
the scanner and the repair calendar can no longer disagree.
"""
from __future__ import annotations

import sys
from pathlib import Path

MARKER = "KRX_SESSION_CALENDAR_R11"

BLOCK = r'''
# KRX_SESSION_CALENDAR_R11: weekday holidays (12/25, 1/1 ...) are closed, not a
# live session. The bundled XKRX snapshot is the same one the operations layer
# uses for history repair, so routing and calendar evidence agree.
import threading as _krx_threading

_KRX_SESSION_SNAPSHOT = {"stamp": None, "sessions": None, "valid_from": "", "valid_until": ""}
_KRX_SESSION_LOCK = _krx_threading.Lock()


def _krx_calendar_file():
    candidates = []
    env_path = os.getenv("KRX_SESSION_CALENDAR_FILE")
    if env_path:
        candidates.append(Path(env_path))
    candidates.append(Path("/app/operations/krx_calendar_2025_2027.json"))
    try:
        candidates.append(Path(__file__).with_name("krx_calendar_2025_2027.json"))
    except (NameError, TypeError):
        pass
    for candidate in candidates:
        try:
            if candidate.is_file():
                return candidate
        except OSError:
            continue
    return None


def _krx_session_snapshot():
    path = _krx_calendar_file()
    if path is None:
        return None
    try:
        info = path.stat()
    except OSError:
        return None
    stamp = (str(path), info.st_mtime_ns, info.st_size)
    with _KRX_SESSION_LOCK:
        if _KRX_SESSION_SNAPSHOT["stamp"] == stamp and _KRX_SESSION_SNAPSHOT["sessions"] is not None:
            return dict(_KRX_SESSION_SNAPSHOT)
    try:
        obj = json.loads(path.read_text(encoding="utf-8"))
        sessions = frozenset(str(x) for x in obj["sessions"])
        if not sessions:
            raise ValueError("empty session list")
        fresh = {"stamp": stamp, "sessions": sessions,
                 "valid_from": str(obj.get("valid_from") or ""),
                 "valid_until": str(obj.get("valid_until") or "")}
    except (OSError, ValueError, KeyError, TypeError):
        return None
    with _KRX_SESSION_LOCK:
        _KRX_SESSION_SNAPSHOT.update(fresh)
    return dict(fresh)


def krx_market_holiday(day):
    """True = exchange closed that weekday, False = a session, None = unknown."""
    snapshot = _krx_session_snapshot()
    if snapshot is None or snapshot["sessions"] is None:
        return None
    iso = day.isoformat() if hasattr(day, "isoformat") else str(day)
    if snapshot["valid_from"] and iso < snapshot["valid_from"]:
        return None
    if snapshot["valid_until"] and iso > snapshot["valid_until"]:
        return None
    return iso not in snapshot["sessions"]
'''

WEEKDAY_BEFORE = """    weekday = now.weekday() < 5
    if not weekday:
        return {"session": "CLOSED", "venue": "NXT", "exchgubun": "N", "scan_allowed": False}
"""

WEEKDAY_AFTER = """    weekday = now.weekday() < 5
    if not weekday:
        return {"session": "CLOSED", "venue": "NXT", "exchgubun": "N", "scan_allowed": False}
    if krx_market_holiday(now.date()) is True:
        return {"session": "HOLIDAY", "venue": "NXT", "exchgubun": "N", "scan_allowed": False, "holiday": True}
"""

ANCHOR = "def market_session_now(now: Optional[datetime] = None) -> Dict[str, Any]:\n"


def apply(path: str | Path) -> str:
    target = Path(path)
    source = target.read_text(encoding="utf-8")
    if MARKER in source:
        return "KRX_SESSION_CALENDAR_R11_ALREADY_APPLIED"
    for name, token in (("market_session_now", ANCHOR), ("weekday gate", WEEKDAY_BEFORE)):
        if source.count(token) != 1:
            raise RuntimeError(f"KRX_SESSION_CALENDAR_R11_ANCHOR_MISMATCH:{name}:{source.count(token)}")
    source = source.replace(ANCHOR, BLOCK + "\n\n" + ANCHOR, 1)
    source = source.replace(WEEKDAY_BEFORE, WEEKDAY_AFTER, 1)
    compile(source, str(target), "exec")
    target.write_text(source, encoding="utf-8")
    return "KRX_SESSION_CALENDAR_R11_APPLIED"


def selftest(path: str | Path, calendar: str | Path | None = None) -> str:
    """Extract the router and prove holiday/session/unknown routing by date."""
    import ast
    import os

    source = Path(path).read_text(encoding="utf-8")
    for token in ("KRX_SESSION_CALENDAR_R11", "def krx_market_holiday(", 'if krx_market_holiday(now.date()) is True:'):
        if token not in source:
            raise RuntimeError(f"KRX_SESSION_SELFTEST_TOKEN_MISSING:{token}")
    tree = ast.parse(source)
    picked = [n for n in tree.body if isinstance(n, ast.FunctionDef)
              and n.name in {"market_session_now", "krx_market_holiday", "_krx_session_snapshot", "_krx_calendar_file", "kst_now"}]
    names = {n.name for n in picked}
    if names != {"market_session_now", "krx_market_holiday", "_krx_session_snapshot", "_krx_calendar_file", "kst_now"}:
        raise RuntimeError(f"KRX_SESSION_SELFTEST_FUNCTIONS_MISSING:{sorted(names)}")
    namespace = {"__name__": "krx_session_selftest", "json": __import__("json"), "os": os,
                 "Path": Path, "_krx_threading": __import__("threading"),
                 "_KRX_SESSION_SNAPSHOT": {"stamp": None, "sessions": None, "valid_from": "", "valid_until": ""},
                 "_KRX_SESSION_LOCK": __import__("threading").Lock(),
                 "datetime": __import__("datetime").datetime,
                 "timezone": __import__("datetime").timezone,
                 "timedelta": __import__("datetime").timedelta,
                 "Dict": dict, "Any": object, "Optional": object}
    if calendar:
        os.environ["KRX_SESSION_CALENDAR_FILE"] = str(calendar)
    else:
        for candidate in (Path(path).parent / "operations" / "krx_calendar_2025_2027.json",
                          Path(path).parent / "krx_calendar_2025_2027.json"):
            if candidate.is_file():
                os.environ["KRX_SESSION_CALENDAR_FILE"] = str(candidate)
                break
    exec(compile("from __future__ import annotations\n" + ast.unparse(ast.Module(body=picked, type_ignores=[])),
                 str(path), "exec"), namespace)
    from datetime import datetime, timedelta, timezone

    kst = timezone(timedelta(hours=9))

    def at(text):
        return datetime.fromisoformat(text).replace(tzinfo=kst)

    cases = [
        ("2026-12-25T10:00:00", "HOLIDAY", False),   # Christmas (exchange closed)
        ("2027-01-01T10:00:00", "HOLIDAY", False),   # New Year
        ("2026-12-19T10:00:00", "CLOSED", False),    # Saturday
        ("2026-12-15T10:00:00", "KRX_REGULAR", True),  # ordinary Tuesday
        ("2026-12-15T08:10:00", "NXT_PRE", True),    # premarket
        ("2026-12-15T21:00:00", "WAITING_NXT", False),
        ("2026-11-19T11:00:00", "KRX_REGULAR", True),  # CSAT late open stays a session
    ]
    for iso, session, allowed in cases:
        got = namespace["market_session_now"](at(iso))
        if got.get("session") != session or bool(got.get("scan_allowed")) != allowed:
            raise RuntimeError(f"KRX_SESSION_SELFTEST_CASE_FAILED:{iso}:{got}")
    # A date outside the bundled calendar keeps the old weekday routing instead of guessing.
    if namespace["krx_market_holiday"](datetime(2031, 3, 4, tzinfo=kst).date()) is not None:
        raise RuntimeError("KRX_SESSION_SELFTEST_OUT_OF_RANGE_NOT_UNKNOWN")
    if namespace["krx_market_holiday"](datetime(2026, 12, 25, tzinfo=kst).date()) is not True:
        raise RuntimeError("KRX_SESSION_SELFTEST_CHRISTMAS_NOT_CLOSED")
    if namespace["krx_market_holiday"](datetime(2026, 12, 15, tzinfo=kst).date()) is not False:
        raise RuntimeError("KRX_SESSION_SELFTEST_TUESDAY_NOT_SESSION")
    return "KRX_SESSION_CALENDAR_R11_SELFTEST_PASS"


if __name__ == "__main__":
    if len(sys.argv) < 2:
        raise SystemExit("usage: krx_session_calendar_r11.py /app/오백종목_섹터에너지_알파하이킨아시_통합_V1_0.py [calendar.json] [--selftest]")
    print(apply(sys.argv[1]))
    if "--selftest" in sys.argv:
        print(selftest(sys.argv[1]))
