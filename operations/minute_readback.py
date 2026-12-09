"""Read the existing VD checkpoint separately from in-memory engine state.

Only aggregate data quality is returned. A checkpoint can contain REST estimates;
it is never promoted to authoritative exchange OHLCV or a live entry signal.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import math
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
MAX_BYTES = 16 * 1024 * 1024
SAMPLE_CODES = ("005930", "000660", "009150", "006400", "012330")


def pending(reason):
    return {"checkpoint_status": "PENDING", "reason": reason, "rows_read": None,
            "eligible_for_buy": False, "broker_crosscheck": "UNVERIFIED"}


def scan(path, venue, now):
    now = now.astimezone(KST)
    today = now.date().isoformat()
    bound = now.strftime("%Y-%m-%dT%H:%M")
    try:
        p = Path(path)
        with (gzip.open(p, "rb") if p.suffix == ".gz" else p.open("rb")) as handle:
            buffer = handle.read(MAX_BYTES + 1)
        if len(buffer) > MAX_BYTES:
            return pending("CHECKPOINT_SIZE_LIMIT")
        data = json.loads(buffer)
        if not isinstance(data, dict) or not isinstance(data.get("series"), list):
            return pending("CHECKPOINT_SCHEMA_INVALID")
        stamp = datetime.fromisoformat(data["saved_at_kst"])
        if stamp.utcoffset() is None or not 0 <= (now-stamp).total_seconds() or stamp.astimezone(KST).date() != now.date():
            return pending("CHECKPOINT_CLOCK_OR_DATE_MISMATCH")
    except FileNotFoundError:
        return pending("CHECKPOINT_FILE_MISSING")
    except (OSError, TypeError, ValueError, KeyError, EOFError):
        return pending("CHECKPOINT_READ_ERROR")

    result = {}
    invalid = duplicate = current_excluded = 0
    for series in data["series"]:
        if (not isinstance(series, dict) or series.get("venue") != venue or
            series.get("trade_date") != today):
            continue
        code = str(series.get("symbol", ""))
        if len(code) != 6 or not code.isalnum():
            continue
        observed = result.setdefault(code, {})
        if series.get("current") is not None:
            current_excluded += 1
        bars = series.get("bars")
        if not isinstance(bars, list):
            invalid += 1
            continue
        for bar in bars:
            try:
                if isinstance(bar, dict):
                    bar = [bar[k] for k in ("minute", "open", "high", "low", "close", "volume")]
                minute, op, hi, lo, cl, vol = bar
                date = datetime.strptime(minute, "%Y-%m-%dT%H:%M")
                if date.strftime("%Y-%m-%dT%H:%M") != minute or not today+"T" <= minute < bound:
                    raise ValueError("invalid date or not closed")
                values = tuple(map(float, (op, hi, lo, cl, vol)))
                o, h, l, c, v = values
                if not all(map(math.isfinite, values)) or not (0 < l <= min(o,c) <= max(o,c) <= h and v >= 0):
                    raise ValueError("invalid OHLCV")
            except (ValueError, TypeError, KeyError, OverflowError):
                invalid += 1
                continue
            if minute in observed:
                duplicate += 1
                observed[minute] = None
            else:
                observed[minute] = values

    result = {c:{m:v for m,v in rows.items() if v is not None} for c,rows in result.items()}
    closed = sum(map(len, result.values()))
    spread = sorted(m for rows in result.values() for m in rows)
    samples = {}
    for code in SAMPLE_CODES:
        m = sorted(result.get(code, {}))
        samples[code] = {"rows": len(m), "first_minute": m[0] if m else None, "last_minute": m[-1] if m else None}
    return {"checkpoint_status": "READ_BACK" if closed else "PENDING",
            "reason": "CHECKPOINT_ROWS_FOUND" if closed else "NO_SAME_DAY_CLOSED_ROWS",
            "venue":venue,"trade_date":today,"saved_at_kst":stamp.astimezone(KST).isoformat(),
            "checkpoint_age_seconds":int((now-stamp).total_seconds()),
            "rows_read":closed,"symbols_with_rows":sum(bool(x) for x in result.values()),
            "first_minute":spread[0] if spread else None,"last_minute":spread[-1] if spread else None,
            "invalid_rows":invalid,"duplicate_rows":duplicate,"in_progress_excluded":current_excluded,
            "checkpoint_sha256":hashlib.sha256(buffer).hexdigest(), "sample":samples,
            "origin":"RADAR_WORKING_CHECKPOINT_WS_REST_MAY_MIX",
            "broker_crosscheck":"UNVERIFIED","eligible_for_buy":False}


class Reader:
    def __init__(self, bridge):
        self.bridge = bridge
        self.lock = threading.Lock()
        self.cache = {}

    def read(self, venue):
        if venue not in ("KRX", "NXT"):
            return 400, pending("MARKET_MUST_BE_KRX_OR_NXT")
        key = "v51_state_path" if venue == "NXT" else "state_path"
        path = getattr(self.bridge, key, None)
        if path is None:
            return 200, pending("CHECKPOINT_PATH_UNAVAILABLE")
        with self.lock:
            now = datetime.now(KST)
            old = self.cache.get(venue)
            if old and old[0].date() == now.date() and time.monotonic()-old[1] < 20:
                return 200, old[2]
            value = scan(path, venue, now)
            self.cache[venue] = (now, time.monotonic(), value)
            return 200, value
