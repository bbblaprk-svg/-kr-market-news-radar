from __future__ import annotations

"""Runtime adapter for TOPDOWN_ZERO_BASE_FULLSCAN_V2.

V1.4 audited fixes
-------------------
1) Discovery starts from the KIS KRX FULL_MASTER ledger and validates normalized symbols.
2) Only actual LS requests acquire shared broker guards; read-only discovery is independent.
3) LS t8412 uses nday=0 with explicit sdate/edate, bounded retry, pacing and diagnostics.
4) Daily/4H/LIVE data outages preserve the previous good episode snapshot.
5) Verified daily rejection/NO_CHASE states are persisted so later re-entry is a
   state transition, not a false NEW_DISCOVERY caused by snapshot disappearance.
6) Empty snapshots retain a valid CSV schema, and partial rounds retry at a bounded cadence.
7) Audit counts remain correct after the read-only HistorySnapshot connection is closed.
8) JSON serialization keeps datetime/set/pandas sentinel values API-safe.
9) The 2026-11-19 KRX special session is retained and 4H bars use its 10:00 anchor.
10) LIGHT data outages are PARTIAL/PENDING, while verified light veto states remain in episode history.
11) Native scan duplicate-call semantics are preserved while it waits behind the shared broker guard.

This adapter never writes the broker-owned /data/alpha500_bars.sqlite3 cache.
"""

import functools
from contextlib import contextmanager
import json
import math
import os
import threading
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Dict, List, Mapping, Optional, Tuple
from urllib.parse import urlparse

import numpy as np
import pandas as pd

from . import engine as e
from . import topdown_zero_base_fullscan_v2 as td


VERSION = "TOPDOWN_ZERO_BASE_FULLSCAN_ADAPTER_V1_4_2_BROKER_SLOT_20261208"


def _n(v):
    if isinstance(v, bool):
        return None
    try:
        x = float(v)
        return x if math.isfinite(x) else None
    except (TypeError, ValueError):
        return None


def _code(v):
    s = str(v or "").strip().upper()
    return s.zfill(6) if s.isdigit() and 0 < len(s) <= 6 else s


def _jsonable(v):
    """Return a JSON-safe value without leaking pandas/numpy sentinels."""
    if v is pd.NA or v is pd.NaT:
        return None
    if isinstance(v, dict):
        return {str(k): _jsonable(x) for k, x in v.items()}
    if isinstance(v, set):
        return [_jsonable(x) for x in sorted(v, key=lambda x: str(x))]
    if isinstance(v, (list, tuple)):
        return [_jsonable(x) for x in v]
    if isinstance(v, (pd.Timestamp, datetime, date)):
        try:
            return None if pd.isna(v) else v.isoformat()
        except (TypeError, ValueError):
            return v.isoformat()
    if isinstance(v, np.generic):
        return _jsonable(v.item())
    if isinstance(v, float) and not math.isfinite(v):
        return None
    return v


def _frame_records(df: pd.DataFrame) -> List[Dict]:
    if df is None or df.empty:
        return []
    return [_jsonable(x) for x in df.to_dict("records")]


_NATIVE_GUARD_KEY = "_TOPDOWN_SHARED_NATIVE_SCAN_LOCK_V1"
_NATIVE_CALL_GATE_KEY = "_TOPDOWN_NATIVE_RUN_SCAN_CALL_GATE_V1"
_NATIVE_GUARD_MARK = "_TOPDOWN_NATIVE_RUN_SCAN_GUARD_V1"


def _install_native_scan_guard(app: Mapping):
    """Serialize TOPDOWN LS work with the app's native ``run_scan``.

    The native service's public ``LOCK`` protects STATE only; it is released
    while ``run_integrated`` is doing broker calls.  Operations.lock therefore
    cannot prevent direct LS overlap.  This wrapper adds a dedicated broker-work
    lock without holding the UI/state lock for minutes.
    """
    if not isinstance(app, dict):
        raise TypeError("TOPDOWN_APP_GLOBALS_MUST_BE_DICT")

    guard = app.get(_NATIVE_GUARD_KEY)
    if guard is None:
        guard = threading.Lock()
        app[_NATIVE_GUARD_KEY] = guard

    # Preserve native run_scan's original duplicate-call behavior.  A native
    # call is allowed to wait behind TOPDOWN, but another native call arriving
    # while one is already waiting/running must return False instead of being
    # queued for an immediate duplicate full scan.
    call_gate = app.get(_NATIVE_CALL_GATE_KEY)
    if call_gate is None:
        call_gate = threading.Lock()
        app[_NATIVE_CALL_GATE_KEY] = call_gate

    if app.get(_NATIVE_GUARD_MARK):
        return guard, True

    original = app.get("run_scan")
    if not callable(original):
        return guard, False

    @functools.wraps(original)
    def guarded_run_scan(*args, **kwargs):
        if not call_gate.acquire(False):
            return False
        try:
            with guard:
                return original(*args, **kwargs)
        finally:
            call_gate.release()

    app["run_scan"] = guarded_run_scan
    app[_NATIVE_GUARD_MARK] = True
    return guard, True


class TopdownRuntime:
    def __init__(self, ops, app: Mapping):
        self.ops = ops
        self.app = app

        # Prevent TOPDOWN self-overlap.
        self.lock = threading.Lock()

        # Existing Operations.scan()/refresh_candidate_states() already use this lock.
        # Serialize only actual broker calls, not independent KIS/SQLite discovery.
        self.ops_lock = getattr(ops, "lock", None)

        # Dedicated lock shared with the native ALPHA500 run_scan wrapper.
        # This is distinct from the app's STATE lock so /api/status stays live.
        self.native_scan_lock = app.get(_NATIVE_GUARD_KEY) if isinstance(app, dict) else None
        self.native_scan_guard_installed = bool(
            isinstance(app, dict) and app.get(_NATIVE_GUARD_MARK)
        )

        self.thread = None
        self.stop = getattr(ops, "stop", threading.Event())

        base = Path(os.getenv("OPERATIONS_DATA_DIR") or "/data/operations_v9")
        self.snapshot_path = Path(
            os.getenv("TOPDOWN_V2_SNAPSHOT_PATH", str(base / "topdown_v2_snapshot.csv"))
        )
        self.latest_path = Path(
            os.getenv("TOPDOWN_V2_LATEST_PATH", str(base / "topdown_v2_latest.json"))
        )

        self.interval = max(300, int(os.getenv("TOPDOWN_V2_INTERVAL_SECONDS", "900")))
        self.wait_retry_seconds = max(
            10, min(120, int(os.getenv("TOPDOWN_V2_WAIT_RETRY_SECONDS", "30")))
        )
        self.partial_retry_seconds = max(
            60,
            min(
                self.interval,
                int(os.getenv("TOPDOWN_V2_PARTIAL_RETRY_SECONDS", "300")),
            ),
        )
        self.max_recs = max(
            1, min(10, int(os.getenv("TOPDOWN_V2_MAX_RECOMMENDATIONS", "5")))
        )
        self.max_tracking = max(
            5, min(50, int(os.getenv("TOPDOWN_V2_MAX_TRACKING", "20")))
        )

        self.latest = self._load_latest()
        if isinstance(self.latest, dict):
            self.latest["version"] = VERSION
        self.last_run_monotonic = 0.0
        self.last_round_id = None
        self._minute_cache: Dict[
            Tuple[str, int, str], Tuple[float, pd.DataFrame]
        ] = {}

        # Enforce t8412 pacing even after request failures.  Without this,
        # one transient/rate-limit failure can cascade across the entire
        # FOUR_HOUR_PROVING pool.
        self._t8412_call_lock = threading.Lock()
        self._last_t8412_request_monotonic = 0.0

    # ------------------------------------------------------------------
    # Visible runtime state
    # ------------------------------------------------------------------
    def _load_latest(self):
        try:
            if self.latest_path.exists():
                x = json.loads(self.latest_path.read_text(encoding="utf-8"))
                if isinstance(x, dict):
                    return x
        except Exception:
            pass
        return {"status": "STARTING", "stage": "STARTING", "version": VERSION}

    def _save_latest(self):
        try:
            self.latest_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.latest_path.with_suffix(self.latest_path.suffix + ".tmp")
            tmp.write_text(
                json.dumps(
                    _jsonable(self.latest),
                    ensure_ascii=False,
                    separators=(",", ":"),
                ),
                encoding="utf-8",
            )
            tmp.replace(self.latest_path)
        except Exception:
            # Status persistence must never kill the parent service.
            pass

    def _stage(self, stage: str, **progress):
        cur = dict(self.latest) if isinstance(self.latest, dict) else {}
        cur.update(status="RUNNING", version=VERSION, stage=stage, stage_at=e.stamp())
        merged = dict(cur.get("progress") or {})
        merged.update({str(k): _jsonable(v) for k, v in progress.items()})
        cur["progress"] = merged
        self.latest = cur
        self._save_latest()
        return self.latest

    # ------------------------------------------------------------------
    # Zero-base authority
    # ------------------------------------------------------------------
    def _full_master(self):
        obj = self.ops.fetch(
            self.ops.kis
            + "/api/ledger/latest/rows?market=KRX&offset=0&limit=5000"
        )
        if not isinstance(obj, dict):
            raise RuntimeError("FULL_MASTER_PAYLOAD_INVALID")

        outer = obj.get("manifest") or {}
        nested = outer.get("manifest") if isinstance(outer, dict) else {}
        nested = nested if isinstance(nested, dict) else {}

        rows = obj.get("rows")
        if not isinstance(rows, list):
            raise RuntimeError("FULL_MASTER_ROWS_MISSING")
        if any(not isinstance(r, dict) for r in rows):
            raise RuntimeError("FULL_MASTER_ROW_INVALID")

        mode = nested.get("universe_mode") or outer.get("universe_mode")
        status = outer.get("status") or nested.get("status")
        total = int(obj.get("total") or len(rows))
        expected = int(
            outer.get("expected_symbols")
            or nested.get("expected_symbols")
            or total
        )
        attempted = int(
            outer.get("attempted_symbols")
            or nested.get("attempted_symbols")
            or 0
        )

        if status != "READY":
            raise RuntimeError("FULL_MASTER_NOT_READY")
        if mode != "FULL_MASTER":
            raise RuntimeError("FULL_MASTER_MODE_MISMATCH")
        if len(rows) != total or total != expected or attempted != expected:
            raise RuntimeError("FULL_MASTER_COVERAGE_INCOMPLETE")

        codes = [_code(r.get("code") or r.get("symbol")) for r in rows]
        if not codes or any(not c for c in codes) or len(set(codes)) != len(codes):
            raise RuntimeError("FULL_MASTER_DUPLICATE_OR_EMPTY_SYMBOL")
        if any(len(c) != 6 or not all(("0" <= ch <= "9") or ("A" <= ch <= "Z") for ch in c) for c in codes):
            raise RuntimeError("FULL_MASTER_SYMBOL_FORMAT_INVALID")

        return rows, {
            "round_id": outer.get("round_id") or nested.get("round_id"),
            "universe_mode": mode or "FULL_MASTER",
            "total": total,
            "expected": expected,
            "attempted": attempted,
            "valid": outer.get("valid_symbols") or nested.get("valid_symbols"),
            "zero_price": (
                outer.get("zero_price_symbols")
                or nested.get("zero_price_symbols")
            ),
            "data_timestamp": (
                outer.get("data_timestamp") or nested.get("data_timestamp")
            ),
        }

    # ------------------------------------------------------------------
    # LIGHT rejection episode / data-pending separation
    # ------------------------------------------------------------------
    @staticmethod
    def _light_rejection_states(rejected: pd.DataFrame):
        """Separate verified light vetoes from data-unavailable light rows.

        A data-unavailable row must not erase a prior episode or become a
        false verified rejection.  Deterministic light vetoes are persisted in
        the snapshot so a later ACTION/ARMED result is a state transition, not
        a fresh discovery caused only by disappearing history.
        """
        pending_reasons = {
            "NO_VALID_PRICE",
            "DATA_STALE",
            "DATA_CONFLICT",
            "DATA_UNKNOWN",
            "DATA_INVALID",
            "MARKET_CAP_UNAVAILABLE",
            "TURNOVER_UNAVAILABLE",
            "TYPE_UNCONFIRMED",
        }
        rows = []
        pending_codes = set()
        pending_reason_counts = {}
        verified_reason_counts = {}

        if rejected is None or rejected.empty:
            return pd.DataFrame(), pending_codes, {
                "light_verified_reject_state_count": 0,
                "light_data_pending_count": 0,
                "light_data_pending_reason_counts": {},
                "light_verified_reject_reason_counts": {},
            }

        for _, r in rejected.iterrows():
            c = _code(r.get("code") or r.get("symbol"))
            reason = str(r.get("light_gate") or "LIGHT_REJECT").strip().upper()
            if reason in pending_reasons:
                if c:
                    pending_codes.add(c)
                pending_reason_counts[reason] = pending_reason_counts.get(reason, 0) + 1
                continue

            verified_reason_counts[reason] = verified_reason_counts.get(reason, 0) + 1
            rows.append(
                {
                    "symbol": c,
                    "name": r.get("name"),
                    "state": "REJECT_LIGHT",
                    "step1_daily": False,
                    "no_chase": False,
                    "zone_ok": False,
                }
            )

        return pd.DataFrame(rows), pending_codes, {
            "light_verified_reject_state_count": len(rows),
            "light_data_pending_count": len(pending_codes),
            "light_data_pending_reason_counts": pending_reason_counts,
            "light_verified_reject_reason_counts": verified_reason_counts,
        }

    # ------------------------------------------------------------------
    # Daily prefilter
    # ------------------------------------------------------------------
    def _closed_daily(self, hist, symbol: str, current) -> Optional[pd.DataFrame]:
        expected = e.last_closed_session(current)
        required_days = e.recent_sessions(expected, 220)
        frame, _, _ = self._closed_daily_evidence(hist, symbol, expected, required_days)
        return frame

    def _closed_daily_evidence(self, hist, symbol, expected, required_days):
        # Report the first proven blocker for every symbol. Do not lower gates.
        if not expected or not required_days or len(required_days) != 220:
            return None, "CALENDAR_WINDOW_UNVERIFIED", []
        bars = hist.get(symbol, [])
        if not bars:
            return None, "NO_VALID_BARS_IN_READER", list(required_days)
        bars = [z for z in bars if z.get("date") and z["date"] <= expected]
        seen = {z["date"] for z in bars}
        missing = [d for d in required_days if d not in seen]
        if expected not in seen:
            return None, "EXPECTED_CLOSE_MISSING", missing
        if bars[-1]["date"] != expected:
            return None, "BARS_OUT_OF_ORDER_AT_CLOSE", missing
        if len(bars) < 220:
            return None, "FEWER_THAN_220_BARS_IN_READER", missing
        x = pd.DataFrame(bars[-260:]).copy()
        cols = ["open", "high", "low", "close", "volume"]
        if not set(cols).issubset(x.columns):
            return None, "OHLCV_COLUMNS_MISSING", missing
        for k in cols:
            x[k] = pd.to_numeric(x[k], errors="coerce")
        x = x.dropna(subset=cols).reset_index(drop=True)
        x = x[np.isfinite(x[cols]).all(axis=1)]
        x = x[(x.open > 0) & (x.high > 0) & (x.low > 0) & (x.close > 0) & (x.volume >= 0)
              & (x.low <= x.open) & (x.low <= x.close) & (x.high >= x.open) & (x.high >= x.close)
              & (x.low <= x.high)]
        x = x.drop_duplicates(subset=["date"], keep=False).sort_values("date").reset_index(drop=True)
        clean_days = set(x["date"])
        missing = [d for d in required_days if d not in clean_days]
        if len(x) < 220 or list(x["date"].tail(220)) != list(required_days):
            return None, "EXACT_WINDOW_INVALID_OR_INCOMPLETE", missing
        return x, "VERIFIED", []

    def _daily_prefilter(
        self,
        light: pd.DataFrame,
        hist,
        current,
        cfg: td.GateConfig,
    ):
        ready = []
        state_rows = []
        pending_history = 0
        pending_codes = set()
        rejected_step1 = 0
        no_chase = 0
        reason_counts = {}
        reason_samples = {}
        expected = e.last_closed_session(current)
        required_days = e.recent_sessions(expected, 220)

        def record_gap(code, reason, missing):
            reason_counts[reason] = reason_counts.get(reason, 0) + 1
            samples = reason_samples.setdefault(reason, [])
            if len(samples) < 3:
                samples.append({"code": code, "missing_session_count": len(missing),
                                "latest_missing_sessions": missing[-6:]})

        key_col = "code" if "code" in light.columns else "symbol"

        for i, (_, r) in enumerate(light.iterrows(), 1):
            # Publish completed evaluations, not planned work; every 50 symbols.
            if i > 1 and (i-1) % 50 == 0:
                self._stage("DAILY_PREFILTER", daily_target=len(light), daily_done=i-1,
                            daily_history_pending=pending_history, daily_history_ready=i-1-pending_history,
                            daily_pass=len(ready), daily_step1_rejected=rejected_step1, daily_no_chase=no_chase)
            c = _code(r.get(key_col))
            d, reason, missing = self._closed_daily_evidence(hist, c, expected, required_days)
            if d is None:
                record_gap(c, reason, missing)
                pending_history += 1
                pending_codes.add(c)
                continue

            d["ma20"] = td.sma(d.close, 20)
            d["ma200"] = td.sma(d.close, 200)
            d["atr14"] = td.atr(d)

            ichi = td.ichimoku(d)
            last = d.iloc[-1]

            cloud_ok = False
            if pd.notna(ichi.span_a.iloc[-1]) and pd.notna(ichi.span_b.iloc[-1]):
                cloud_ok = float(last.close) > float(
                    max(ichi.span_a.iloc[-1], ichi.span_b.iloc[-1])
                )

            step1 = bool(
                pd.notna(last.ma200)
                and float(last.close) > float(last.ma200)
                and td.slope_positive(d.ma200, 10)
                and cloud_ok
                and td.rising_structure(d, cfg.swing_window)
            )
            if not step1:
                rejected_step1 += 1
                state_rows.append(
                    {
                        "symbol": c,
                        "name": r.get("name"),
                        "state": "REJECT_STEP1",
                        "step1_daily": False,
                        "no_chase": False,
                        "zone_ok": False,
                    }
                )
                continue

            price = _n(r.get("price")) or float(last.close)
            ma20 = _n(last.ma20)
            atrd = _n(last.atr14)
            if not ma20 or not atrd or atrd <= 0:
                record_gap(c, "DAILY_INDICATOR_UNAVAILABLE", [])
                pending_history += 1
                pending_codes.add(c)
                continue

            dist20 = price / ma20 - 1.0
            atrdist = (price - ma20) / atrd

            if (
                dist20 > cfg.no_chase_ma20_pct
                or atrdist > cfg.no_chase_atr_mult
            ):
                no_chase += 1
                state_rows.append(
                    {
                        "symbol": c,
                        "name": r.get("name"),
                        "state": "NO_CHASE",
                        "step1_daily": True,
                        "no_chase": True,
                        "zone_ok": False,
                        "dist_ma20_pct": round(float(dist20) * 100.0, 2),
                        "atr_distance_from_ma20": round(float(atrdist), 2),
                    }
                )
                continue

            ready.append(
                {
                    "code": c,
                    "name": r.get("name"),
                    "row": r.to_dict(),
                    "daily": d,
                    "dist20": float(dist20),
                    "atrdist": float(atrdist),
                    "turnover": _n(r.get("turnover")) or 0.0,
                }
            )

        # Discovery priority only; never an entry score.
        ready.sort(
            key=lambda z: (abs(z["dist20"]), -z["turnover"], z["code"])
        )

        return ready, {
            "daily_history_ready_count": len(light) - pending_history,
            "daily_history_pending_count": pending_history,
            "daily_history_expected_close": expected,
            "daily_history_pending_reasons": reason_counts,
            "daily_history_pending_examples": reason_samples,
            "daily_step1_reject_count": rejected_step1,
            "daily_no_chase_count": no_chase,
            "daily_step1_pass_count": len(ready),
            "daily_proving_pool_count": len(ready),
            "daily_verified_state_count": len(state_rows),
        }, pending_codes, pd.DataFrame(state_rows)

    def _save_snapshot_safe(self, results: pd.DataFrame):
        # td.save_snapshot_csv selects known columns.  Give an empty round an
        # explicit schema so the next load is an empty DataFrame, not an
        # EmptyDataError/None caused by a one-byte CSV.
        if results is None or results.empty:
            results = pd.DataFrame(
                columns=[
                    "symbol",
                    "name",
                    "state",
                    "episode_class",
                    "zone_ok",
                    "no_chase",
                    "step3_trigger",
                    "structural_rr",
                    "entry",
                    "stop",
                    "next_resistance",
                ]
            )
        td.save_snapshot_csv(results, self.snapshot_path)

    # ------------------------------------------------------------------
    # LS chart provider
    # ------------------------------------------------------------------
    def _ls_provider(self):
        try:
            return self.app["get_engine"]().ls
        except Exception:
            return None

    @contextmanager
    def _broker_slot(self, wait_seconds=2.0):
        """Never retain one shared lock while waiting for the other.
        Bound contention per request; failed acquisition is missing evidence.
        """
        if not self.native_scan_guard_installed or self.native_scan_lock is None or self.ops_lock is None:
            raise RuntimeError("BROKER_GUARD_UNAVAILABLE")
        deadline = time.monotonic() + max(0.0, wait_seconds)
        while True:
            if self.native_scan_lock.acquire(False):
                got_ops = False
                try:
                    got_ops = self.ops_lock.acquire(False)
                    if got_ops:
                        yield
                        return
                finally:
                    if got_ops:
                        self.ops_lock.release()
                    self.native_scan_lock.release()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError("BROKER_SLOT_BUSY")
            time.sleep(min(0.05, remaining))

    def _t8412(
        self,
        symbol: str,
        ncnt: int,
        current,
        lookback_days: int,
    ) -> pd.DataFrame:
        key = (_code(symbol), int(ncnt), current.date().isoformat())
        mono = time.monotonic()

        hit = self._minute_cache.get(key)

        # 5m/15m proving must not reuse a 15-minute-old intraday snapshot.
        # 60m history is structurally slower-moving and can use the longer cache.
        if int(ncnt) <= 15:
            ttl = max(
                30,
                int(
                    os.getenv(
                        "TOPDOWN_V2_T8412_LIVE_CACHE_SECONDS",
                        "60",
                    )
                ),
            )
        else:
            ttl = max(
                120,
                int(
                    os.getenv(
                        "TOPDOWN_V2_T8412_HISTORY_CACHE_SECONDS",
                        os.getenv(
                            "TOPDOWN_V2_T8412_CACHE_SECONDS",
                            "900",
                        ),
                    )
                ),
            )

        if hit and mono - hit[0] <= ttl:
            return hit[1].copy()

        ls = self._ls_provider()
        if ls is None or not hasattr(ls, "_post_tr"):
            raise RuntimeError("LS_T8412_PROVIDER_UNAVAILABLE")

        start = (
            current.date() - timedelta(days=max(10, lookback_days))
        ).strftime("%Y%m%d")
        end = current.date().strftime("%Y%m%d")

        # t8412 nday:
        #   0 = 조회영업일수 미사용
        #   >=1 = 조회영업일수 사용
        #
        # We supply an explicit sdate/edate range, therefore nday must be 0.
        body = {
            "t8412InBlock": {
                "shcode": key[0],
                "ncnt": int(ncnt),
                "qrycnt": 500,
                "nday": "0",
                "sdate": start,
                "stime": "",
                "edate": end,
                "etime": "",
                "cts_date": "",
                "cts_time": "",
                "comp_yn": "N",
            }
        }

        pace_seconds = max(
            1.01,
            float(
                os.getenv(
                    "TOPDOWN_V2_T8412_PACE_SECONDS",
                    "1.05",
                )
            ),
        )
        attempts = max(
            1,
            min(
                2,
                int(
                    os.getenv(
                        "TOPDOWN_V2_T8412_ATTEMPTS",
                        "2",
                    )
                ),
            ),
        )

        raw = None
        last_exc = None

        for attempt in range(attempts):
            try:
                # Serialize this adapter's t8412 requests and pace BEFORE the
                # next request.  The timestamp is advanced in finally, so a
                # failed request cannot trigger an immediate burst on the next
                # symbol.
                with self._t8412_call_lock:
                    elapsed = (
                        time.monotonic()
                        - self._last_t8412_request_monotonic
                    )
                    wait_for = pace_seconds - elapsed
                    if wait_for > 0:
                        time.sleep(wait_for)

                    try:
                        with self._broker_slot():
                            raw = ls._post_tr(
                                getattr(ls, "chart_path", "/stock/chart"),
                                "t8412", body,
                            )
                    finally:
                        self._last_t8412_request_monotonic = (
                            time.monotonic()
                        )

                last_exc = None
                break

            except Exception as exc:
                last_exc = exc
                if attempt + 1 >= attempts:
                    raise

        if raw is None:
            raise RuntimeError(
                "LS_T8412_EMPTY_RESPONSE"
            ) from last_exc

        payload = (
            raw.json()
            if hasattr(raw, "json")
            else (
                raw[0]
                if isinstance(raw, tuple)
                else raw
            )
        )

        if not isinstance(payload, dict):
            raise RuntimeError(
                "LS_T8412_PAYLOAD_INVALID"
            )

        block = payload.get("t8412OutBlock1")
        if block is None:
            rsp_cd = str(
                payload.get("rsp_cd") or ""
            )
            rsp_msg = str(
                payload.get("rsp_msg") or ""
            )
            raise RuntimeError(
                "LS_T8412_OUTPUT_MISSING:"
                + rsp_cd
                + ":"
                + rsp_msg[:120]
            )

        out = []
        for z in block or []:
            ds = str(z.get("date") or "").strip()
            tm = "".join(
                ch for ch in str(z.get("time") or "") if ch.isdigit()
            )
            if len(ds) != 8 or len(tm) < 4:
                continue

            try:
                ts = pd.Timestamp.strptime(
                    ds + (tm + "000000")[:6],
                    "%Y%m%d%H%M%S",
                ).tz_localize(e.KST)
            except Exception:
                try:
                    from datetime import datetime

                    ts = pd.Timestamp(
                        datetime.strptime(
                            ds + (tm + "000000")[:6],
                            "%Y%m%d%H%M%S",
                        ).replace(tzinfo=e.KST)
                    )
                except Exception:
                    continue

            hm = ts.hour * 60 + ts.minute
            special_date = str(
                getattr(e, "SPECIAL_SESSION_DATE", "") or ""
            )
            row_date = f"{ds[:4]}-{ds[4:6]}-{ds[6:8]}"
            if special_date and row_date == special_date:
                session_start_min, session_end_min = 600, 990
            else:
                session_start_min, session_end_min = 540, 930
            if not session_start_min <= hm <= session_end_min:
                continue

            op, hi, lo, cl = (
                _n(z.get(k))
                for k in ("open", "high", "low", "close")
            )
            vol = _n(z.get("jdiff_vol", z.get("volume")))

            if (
                None in (op, hi, lo, cl, vol)
                or min(op, hi, lo, cl) <= 0
                or vol < 0
            ):
                continue
            if hi < max(op, cl, lo) or lo > min(op, cl):
                continue

            out.append(
                {
                    "timestamp": ts,
                    "open": op,
                    "high": hi,
                    "low": lo,
                    "close": cl,
                    "volume": vol,
                }
            )

        df = pd.DataFrame(out)
        if not df.empty:
            df = (
                df.drop_duplicates("timestamp", keep="last")
                .sort_values("timestamp")
                .reset_index(drop=True)
            )

        if len(self._minute_cache) > 256:
            self._minute_cache.clear()
        if not df.empty:
            self._minute_cache[key] = (time.monotonic(), df.copy())

        return df

    # ------------------------------------------------------------------
    # Intraday aggregation
    # ------------------------------------------------------------------
    @staticmethod
    def _resample_session(x: pd.DataFrame, rule: str) -> pd.DataFrame:
        if x is None or x.empty:
            return pd.DataFrame(
                columns=["open", "high", "low", "close", "volume"]
            )

        z = x.copy().set_index("timestamp").sort_index()
        chunks = []

        # Keep each KRX session separate; never create an overnight bar.
        # The one-day CSAT schedule starts KRX at 10:00, so its intraday
        # buckets must use a 10:00 anchor instead of the normal 09:00 anchor.
        special_date = str(
            getattr(e, "SPECIAL_SESSION_DATE", "") or ""
        )
        for session_date, g in z.groupby(z.index.date):
            offset = (
                "10h"
                if special_date and session_date.isoformat() == special_date
                else "9h"
            )
            y = (
                g.resample(rule, origin="start_day", offset=offset)
                .agg(
                    open=("open", "first"),
                    high=("high", "max"),
                    low=("low", "min"),
                    close=("close", "last"),
                    volume=("volume", "sum"),
                )
                .dropna(subset=["open", "high", "low", "close"])
            )
            chunks.append(y)

        if not chunks:
            return pd.DataFrame(
                columns=["open", "high", "low", "close", "volume"]
            )

        return pd.concat(chunks).reset_index(drop=False)

    @classmethod
    def _resample_15m(cls, x: pd.DataFrame) -> pd.DataFrame:
        return cls._resample_session(x, "15min")

    @classmethod
    def _resample_240m(cls, x: pd.DataFrame) -> pd.DataFrame:
        return cls._resample_session(x, "240min")

    # ------------------------------------------------------------------
    # 4H proving
    # ------------------------------------------------------------------
    def _four_hour_prove(self, items, current, cfg, _retry_busy=True):
        proven = []
        pending = 0
        pending_codes = set()
        ready = 0
        zone_hits = 0
        error_samples = []

        attempted_items = list(items)
        busy_items = []

        for idx, z in enumerate(attempted_items, 1):
            try:
                # Broker-native 60m bars -> local session-separated 4H.
                h60 = self._t8412(z["code"], 60, current, 180)
                h4 = self._resample_240m(h60)

                if len(h4) < 80:
                    pending += 1
                    pending_codes.add(str(z["code"]))
                    if len(error_samples) < 12:
                        error_samples.append(
                            {
                                "symbol": z["code"],
                                "name": z.get("name"),
                                "reason": "INSUFFICIENT_4H_BARS",
                                "h60_rows": int(len(h60)),
                                "h4_rows": int(len(h4)),
                                "h60_last_at": (
                                    h60["timestamp"].iloc[-1].isoformat()
                                    if (
                                        not h60.empty
                                        and "timestamp" in h60.columns
                                    )
                                    else None
                                ),
                                "required_h4_rows": 80,
                            }
                        )
                    self._stage(
                        "FOUR_HOUR_PROVING",
                        four_hour_target=len(attempted_items),
                        four_hour_done=idx,
                        four_hour_ready=ready,
                        four_hour_pending=pending,
                        four_hour_zone_hits=zone_hits,
                    )
                    continue

                zone, zone_ok = td.select_active_support_zone(h4, cfg)
                ready += 1
                if zone_ok:
                    zone_hits += 1

                proven.append(
                    {
                        **z,
                        "h4": h4,
                        "zone": zone,
                        "zone_ok": zone_ok,
                    }
                )

            except Exception as exc:
                pending += 1
                pending_codes.add(str(z.get("code") or ""))
                if str(exc) == "BROKER_SLOT_BUSY":
                    busy_items.append(z)
                if len(error_samples) < 12:
                    error_samples.append(
                        {
                            "symbol": z.get("code"),
                            "name": z.get("name"),
                            "reason": type(exc).__name__,
                            "detail": str(exc)[:180],
                        }
                    )

            self._stage(
                "FOUR_HOUR_PROVING",
                four_hour_target=len(attempted_items),
                four_hour_done=idx,
                four_hour_ready=ready,
                four_hour_pending=pending,
                four_hour_zone_hits=zone_hits,
            )

        retried = recovered = 0
        # A bounded second pass only for transient lock contention. No retry
        # for rejected/insufficient history and no lock retained between calls.
        if _retry_busy and busy_items:
            retry_items = busy_items[:6]
            retried = len(retry_items)
            more, _, audit2, still_pending = self._four_hour_prove(
                retry_items, current, cfg, _retry_busy=False)
            recovered_codes = {str(z["code"]) for z in more}
            recovered = len(recovered_codes)
            proven.extend(more)
            ready += recovered
            pending -= recovered
            zone_hits += sum(bool(z.get("zone_ok")) for z in more)
            pending_codes -= recovered_codes
            error_samples = [x for x in error_samples if str(x.get("symbol")) not in recovered_codes]
            self._stage("FOUR_HOUR_PROVING",four_hour_target=len(attempted_items),
                        four_hour_done=len(attempted_items),four_hour_ready=ready,
                        four_hour_pending=pending,four_hour_zone_hits=zone_hits,
                        broker_busy_retried=retried,broker_busy_recovered=recovered)
        hits = [z for z in proven if z.get("zone_ok")]
        hits.sort(
            key=lambda z: (
                abs(
                    float(z["h4"].close.iloc[-1])
                    - float(z["zone"]["level"])
                ),
                abs(z["dist20"]),
                -z["turnover"],
            )
        )

        return proven, hits, {
            "candidate_pool_4h_count": len(attempted_items),
            "four_hour_ready_count": ready,
            "four_hour_pending_count": pending,
            "four_hour_zone_hit_count": zone_hits,
            "four_hour_min_required_bars": 80,
            "four_hour_error_samples": error_samples,
            "four_hour_broker_busy_retried": retried,
            "four_hour_broker_busy_recovered": recovered,
            "live_proving_pool_count": len(hits),
        }, pending_codes

    # ------------------------------------------------------------------
    # 5m / 15m proving
    # ------------------------------------------------------------------
    def _live_prove(self, items, current, cfg):
        rows = []
        errors = 0
        error_codes = set()
        error_samples = []

        for idx, z in enumerate(items, 1):
            try:
                m5 = self._t8412(z["code"], 5, current, 12)
                if len(m5) < 30:
                    errors += 1
                    error_codes.add(str(z["code"]))
                    if len(error_samples) < 12:
                        error_samples.append(
                            {
                                "symbol": z["code"],
                                "name": z.get("name"),
                                "reason": "INSUFFICIENT_5M_BARS",
                                "m5_rows": int(len(m5)),
                                "m5_last_at": (
                                    m5["timestamp"].iloc[-1].isoformat()
                                    if (
                                        not m5.empty
                                        and "timestamp" in m5.columns
                                    )
                                    else None
                                ),
                            }
                        )
                    self._stage(
                        "LIVE_PROVING",
                        live_target=len(items),
                        live_done=idx,
                        live_result_count=len(rows),
                        live_data_errors=errors,
                    )
                    continue

                m15 = self._resample_15m(m5)
                if len(m15) < 21:
                    errors += 1
                    error_codes.add(str(z["code"]))
                    if len(error_samples) < 12:
                        error_samples.append(
                            {
                                "symbol": z["code"],
                                "name": z.get("name"),
                                "reason": "INSUFFICIENT_15M_BARS",
                                "m5_rows": int(len(m5)),
                                "m15_rows": int(len(m15)),
                                "m5_last_at": (
                                    m5["timestamp"].iloc[-1].isoformat()
                                    if (
                                        not m5.empty
                                        and "timestamp" in m5.columns
                                    )
                                    else None
                                ),
                            }
                        )
                    self._stage(
                        "LIVE_PROVING",
                        live_target=len(items),
                        live_done=idx,
                        live_result_count=len(rows),
                        live_data_errors=errors,
                    )
                    continue

                result = td.evaluate(
                    z["code"],
                    z["daily"],
                    z["h4"],
                    m15,
                    m5,
                    cfg,
                )
                result.update(
                    name=z.get("name"),
                    market_cap_100m=_n(
                        z["row"].get("market_cap_100m")
                    ),
                    turnover=_n(z["row"].get("turnover")),
                    day_change_pct=_n(
                        z["row"].get("change_rate")
                    ),
                )
                rows.append(result)

            except Exception as exc:
                errors += 1
                error_codes.add(str(z.get("code") or ""))
                rows.append(
                    {
                        "symbol": z["code"],
                        "name": z.get("name"),
                        "state": "DATA_ERROR",
                        "error": type(exc).__name__,
                    }
                )
                if len(error_samples) < 12:
                    error_samples.append(
                        {
                            "symbol": z.get("code"),
                            "name": z.get("name"),
                            "reason": type(exc).__name__,
                            "detail": str(exc)[:180],
                        }
                    )

            self._stage(
                "LIVE_PROVING",
                live_target=len(items),
                live_done=idx,
                live_result_count=len(rows),
                live_data_errors=errors,
            )

        return pd.DataFrame(rows), {
            "live_proving_attempted_count": len(items),
            "live_proving_result_count": len(rows),
            "live_proving_verified_count": max(0, len(items) - errors),
            "live_proving_data_error_count": errors,
            "live_proving_error_samples": error_samples,
        }, error_codes

    # ------------------------------------------------------------------
    # Serialized ZERO-BASE round
    # ------------------------------------------------------------------
    def run(self, current=None):
        if not self.lock.acquire(False):
            return self.latest

        current = current or e.now()
        hist = None

        prior_ready = None
        if isinstance(self.latest, dict):
            if self.latest.get("status") == "READY":
                prior_ready = self.latest
            else:
                prior_ready = self.latest.get("last_good")

        try:
            # KIS authority GET and SQLite read-only phases do not touch shared
            # LS broker state or the Operations registry. Only _t8412 needs a
            # shared broker slot. Keep the independent TOPDOWN self-lock.
            if not self.native_scan_guard_installed or self.native_scan_lock is None or self.ops_lock is None:
                raise RuntimeError("BROKER_GUARD_UNAVAILABLE")

            self.latest = {
                "status": "RUNNING",
                "version": VERSION,
                "stage": "FULL_MASTER",
                "started_at": e.stamp(current),
                "stage_at": e.stamp(current),
                "progress": {},
                "serialization_scope": "LS_T8412_REQUEST_ONLY",
                "last_good": prior_ready,
            }
            self._save_latest()

            # 1) FULL_MASTER
            rows, authority = self._full_master()
            self._stage(
                "FULL_MASTER",
                full_master_count=len(rows),
                full_master_expected=authority.get("expected"),
                full_master_attempted=authority.get("attempted"),
                full_master_round_id=authority.get("round_id"),
            )

            master = pd.DataFrame(rows)
            master["code"] = [_code(r.get("code") or r.get("symbol")) for r in rows]
            cfg = td.GateConfig(
                max_recommendations=self.max_recs,
                max_tracking=self.max_tracking,
            )

            # 2) LIGHT_SCAN: every authority row is evaluated.
            self._stage(
                "LIGHT_SCAN",
                light_target=len(master),
                light_done=0,
            )
            light, rejected, audit = td.light_scan_full_master(
                master, cfg
            )
            self._stage(
                "LIGHT_SCAN",
                light_target=len(master),
                light_done=len(master),
                light_pass=len(light),
                light_rejected=len(rejected),
            )
            (
                light_state_df,
                light_pending_codes,
                light_state_audit,
            ) = self._light_rejection_states(rejected)
            audit.update(light_state_audit)

            # If the entire authority universe is unusable already at the
            # LIGHT data gate, do not manufacture a valid no-candidate round.
            if (
                len(master) > 0
                and len(light) == 0
                and len(light_pending_codes) >= len(master)
            ):
                fail_audit = dict(audit)
                fail_audit.update(authority)
                fail_audit.update(
                    {
                        "full_master_verified": True,
                        "serialized_with_operations": bool(self.ops_lock is not None),
                        "serialized_with_native_scan": bool(self.native_scan_guard_installed),
                    }
                )
                self.latest = {
                    "status": "PENDING",
                    "version": VERSION,
                    "stage": "LIGHT_SCAN",
                    "failed_stage": "LIGHT_SCAN",
                    "error": "ALL_LIGHT_DATA_PENDING",
                    "error_at": e.stamp(),
                    "progress": dict(self.latest.get("progress") or {}),
                    "audit": _jsonable(fail_audit),
                    "last_good": prior_ready,
                    "snapshot_preserved": True,
                }
                self._save_latest()
                return self.latest

            # 3) DAILY_PREFILTER
            self._stage(
                "DAILY_PREFILTER",
                daily_target=len(light),
                daily_done=0,
            )
            hist, dates, hstate = self.ops.history.read_all()
            history_symbol_count = len(hist)
            (
                daily,
                daily_audit,
                daily_pending_codes,
                daily_state_df,
            ) = self._daily_prefilter(light, hist, current, cfg)
            if hist is not None and hasattr(hist, "close"):
                hist.close()
                hist = None
            self._stage(
                "DAILY_PREFILTER",
                daily_target=len(light),
                daily_done=len(light),
                daily_pass=len(daily),
                daily_history_ready=daily_audit.get(
                    "daily_history_ready_count"
                ),
                daily_history_pending=daily_audit.get(
                    "daily_history_pending_count"
                ),
                daily_step1_rejected=daily_audit.get(
                    "daily_step1_reject_count"
                ),
                daily_no_chase=daily_audit.get(
                    "daily_no_chase_count"
                ),
            )

            # If every LIGHT-pass symbol lacks usable daily history, that is a
            # data outage, not a valid market conclusion. Preserve the previous
            # episode snapshot and report the failed stage explicitly.
            daily_ready_count = int(
                daily_audit.get("daily_history_ready_count") or 0
            )
            daily_pending_count = int(
                daily_audit.get("daily_history_pending_count") or 0
            )
            if (
                len(light) > 0
                and daily_ready_count == 0
                and daily_pending_count >= len(light)
            ):
                fail_audit = dict(audit)
                fail_audit.update(authority)
                fail_audit.update(daily_audit)
                fail_audit.update(
                    {
                        "history_state": hstate,
                        "history_symbol_count": (
                            history_symbol_count
                        ),
                        "history_latest": dates[-1] if dates else None,
                        "full_master_verified": bool(
                            authority.get("universe_mode") == "FULL_MASTER"
                            and authority.get("total")
                            == authority.get("attempted")
                        ),
                        "serialized_with_operations": bool(
                            self.ops_lock is not None
                        ),
                        "serialized_with_native_scan": bool(
                            self.native_scan_guard_installed
                        ),
                    }
                )
                self.latest = {
                    "status": "PENDING",
                    "version": VERSION,
                    "stage": "DAILY_PREFILTER",
                    "failed_stage": "DAILY_PREFILTER",
                    "error": "ALL_DAILY_HISTORY_PENDING",
                    "error_at": e.stamp(),
                    "progress": dict(self.latest.get("progress") or {}),
                    "audit": _jsonable(fail_audit),
                    "last_good": prior_ready,
                    "snapshot_preserved": True,
                }
                self._save_latest()
                return self.latest

            # 4) FOUR_HOUR_PROVING
            four_target = len(daily)
            self._stage(
                "FOUR_HOUR_PROVING",
                four_hour_target=four_target,
                four_hour_done=0,
            )
            four_all, live_pool, h4_audit, h4_pending_codes = self._four_hour_prove(
                daily, current, cfg
            )
            self._stage(
                "FOUR_HOUR_PROVING",
                four_hour_target=four_target,
                four_hour_done=four_target,
                four_hour_ready=h4_audit.get(
                    "four_hour_ready_count"
                ),
                four_hour_pending=h4_audit.get(
                    "four_hour_pending_count"
                ),
                four_hour_zone_hits=h4_audit.get(
                    "four_hour_zone_hit_count"
                ),
                live_pool=len(live_pool),
            )

            # A completed LIGHT/DAILY pass is not a valid READY round when
            # every selected 4H candidate failed data proving.  Returning here
            # also preserves the prior episode snapshot instead of replacing it
            # with an outage-driven empty file.
            if (
                four_target > 0
                and int(
                    h4_audit.get(
                        "four_hour_ready_count"
                    )
                    or 0
                )
                == 0
                and int(
                    h4_audit.get(
                        "four_hour_pending_count"
                    )
                    or 0
                )
                >= four_target
            ):
                fail_audit = dict(audit)
                fail_audit.update(authority)
                fail_audit.update(daily_audit)
                fail_audit.update(h4_audit)
                fail_audit.update(
                    {
                        "history_state": hstate,
                        "history_symbol_count": history_symbol_count,
                        "history_latest": (
                            dates[-1]
                            if dates
                            else None
                        ),
                        "full_master_verified": bool(
                            authority.get(
                                "universe_mode"
                            )
                            == "FULL_MASTER"
                            and authority.get(
                                "total"
                            )
                            == authority.get(
                                "attempted"
                            )
                        ),
                        "serialized_with_operations": bool(
                            self.ops_lock
                            is not None
                        ),
                        "serialized_with_native_scan": bool(
                            self.native_scan_guard_installed
                        ),
                    }
                )
                self.latest = {
                    "status": "PENDING",
                    "version": VERSION,
                    "stage": "FOUR_HOUR_PROVING",
                    "failed_stage": "FOUR_HOUR_PROVING",
                    "error": "ALL_4H_DATA_PENDING",
                    "error_at": e.stamp(),
                    "progress": dict(
                        self.latest.get(
                            "progress"
                        )
                        or {}
                    ),
                    "audit": _jsonable(
                        fail_audit
                    ),
                    "last_good": prior_ready,
                    "snapshot_preserved": True,
                }
                self._save_latest()
                return self.latest

            # 5) LIVE_PROVING
            self._stage(
                "LIVE_PROVING",
                live_target=len(live_pool),
                live_done=0,
            )
            live_df, live_audit, live_error_codes = self._live_prove(
                live_pool, current, cfg
            )
            self._stage(
                "LIVE_PROVING",
                live_target=len(live_pool),
                live_done=len(live_pool),
                live_result_count=len(live_df),
                live_data_errors=live_audit.get(
                    "live_proving_data_error_count"
                ),
            )

            # If a genuine live-proving pool exists but every symbol lacks
            # usable 5m/15m data, this is a data outage, not a valid
            # "no-candidate" market conclusion.  Keep the previous snapshot.
            if (
                len(live_pool) > 0
                and int(
                    live_audit.get(
                        "live_proving_data_error_count"
                    )
                    or 0
                )
                >= len(live_pool)
                and (
                    live_df.empty
                    or (
                        "state" in live_df.columns
                        and bool(
                            (
                                live_df["state"]
                                == "DATA_ERROR"
                            ).all()
                        )
                    )
                )
            ):
                fail_audit = dict(audit)
                fail_audit.update(authority)
                fail_audit.update(daily_audit)
                fail_audit.update(h4_audit)
                fail_audit.update(live_audit)
                fail_audit.update(
                    {
                        "history_state": hstate,
                        "history_symbol_count": history_symbol_count,
                        "history_latest": (
                            dates[-1]
                            if dates
                            else None
                        ),
                        "full_master_verified": bool(
                            authority.get(
                                "universe_mode"
                            )
                            == "FULL_MASTER"
                            and authority.get(
                                "total"
                            )
                            == authority.get(
                                "attempted"
                            )
                        ),
                        "serialized_with_operations": bool(
                            self.ops_lock
                            is not None
                        ),
                        "serialized_with_native_scan": bool(
                            self.native_scan_guard_installed
                        ),
                    }
                )
                self.latest = {
                    "status": "PENDING",
                    "version": VERSION,
                    "stage": "LIVE_PROVING",
                    "failed_stage": "LIVE_PROVING",
                    "error": "ALL_LIVE_DATA_PENDING",
                    "error_at": e.stamp(),
                    "progress": dict(
                        self.latest.get(
                            "progress"
                        )
                        or {}
                    ),
                    "audit": _jsonable(
                        fail_audit
                    ),
                    "last_good": prior_ready,
                    "snapshot_preserved": True,
                }
                self._save_latest()
                return self.latest

            # 6) Episode separation / snapshot integrity
            #
            # Snapshot semantics:
            # - current verified LIVE states are stored;
            # - current verified WATCH_ZONE states are stored;
            # - deterministic LIGHT and DAILY rejection states are stored;
            # - prior states whose current evaluation is data-pending are
            #   preserved instead of disappearing and later reappearing as
            #   false NEW_DISCOVERY episodes.
            prior = td.load_snapshot_csv(self.snapshot_path)

            live_errors = (
                live_df[
                    live_df["state"].astype(str) == "DATA_ERROR"
                ].copy()
                if (
                    not live_df.empty
                    and "state" in live_df.columns
                )
                else pd.DataFrame()
            )
            live_verified = (
                live_df[
                    live_df["state"].astype(str) != "DATA_ERROR"
                ].copy()
                if (
                    not live_df.empty
                    and "state" in live_df.columns
                )
                else live_df.copy()
            )

            watch_rows = []
            for z in four_all:
                if z.get("zone_ok"):
                    continue
                zone = z.get("zone")
                watch_rows.append(
                    {
                        "symbol": str(z["code"]),
                        "name": z.get("name"),
                        "state": "WATCH_ZONE",
                        "zone_ok": False,
                        "no_chase": False,
                        "zone_level": (
                            round(float(zone["level"]), 2)
                            if zone
                            else None
                        ),
                        "zone_low": (
                            round(float(zone["low"]), 2)
                            if zone
                            else None
                        ),
                        "zone_high": (
                            round(float(zone["high"]), 2)
                            if zone
                            else None
                        ),
                        "dist_ma20_pct": round(
                            float(z["dist20"]) * 100.0,
                            2,
                        ),
                    }
                )
            watch_df = pd.DataFrame(watch_rows)

            pieces = []
            if not live_verified.empty:
                x = live_verified.copy()
                x["_snapshot_source"] = "LIVE"
                pieces.append(x)
            if not watch_df.empty:
                x = watch_df.copy()
                x["_snapshot_source"] = "WATCH"
                pieces.append(x)
            if light_state_df is not None and not light_state_df.empty:
                x = light_state_df.copy()
                x["_snapshot_source"] = "LIGHT"
                pieces.append(x)
            if daily_state_df is not None and not daily_state_df.empty:
                x = daily_state_df.copy()
                x["_snapshot_source"] = "DAILY"
                pieces.append(x)

            pending_codes = {
                str(c)
                for c in (
                    set(light_pending_codes)
                    | set(daily_pending_codes)
                    | set(h4_pending_codes)
                    | set(live_error_codes)
                )
                if str(c)
            }

            current_symbols = set()
            for x in pieces:
                if "symbol" in x.columns:
                    current_symbols.update(
                        str(v)
                        for v in x["symbol"].dropna().tolist()
                    )

            if (
                prior is not None
                and not prior.empty
                and "symbol" in prior.columns
                and pending_codes
            ):
                keep_prior = prior[
                    prior["symbol"].astype(str).isin(pending_codes)
                    & ~prior["symbol"].astype(str).isin(current_symbols)
                ].copy()
                if not keep_prior.empty:
                    keep_prior["_snapshot_source"] = "PRESERVED_PENDING"
                    pieces.append(keep_prior)

            if pieces:
                episode_df = pd.concat(
                    pieces,
                    ignore_index=True,
                    sort=False,
                )
                # One row per symbol, favor current verified states over
                # preserved pending rows if an unexpected duplicate appears.
                source_rank = {
                    "LIVE": 0,
                    "WATCH": 1,
                    "DAILY": 2,
                    "LIGHT": 3,
                    "PRESERVED_PENDING": 4,
                }
                episode_df["_snapshot_rank"] = (
                    episode_df["_snapshot_source"]
                    .map(source_rank)
                    .fillna(9)
                )
                episode_df = (
                    episode_df.sort_values(
                        ["_snapshot_rank", "symbol"]
                    )
                    .drop_duplicates(
                        "symbol",
                        keep="first",
                    )
                    .drop(columns=["_snapshot_rank"])
                    .reset_index(drop=True)
                )
                episode_df = td.apply_episode_labels(
                    episode_df,
                    prior,
                )
            else:
                episode_df = pd.DataFrame()

            if not episode_df.empty:
                live_labeled = episode_df[
                    episode_df["_snapshot_source"] == "LIVE"
                ].drop(
                    columns=["_snapshot_source"],
                    errors="ignore",
                )
                watch_labeled = episode_df[
                    episode_df["_snapshot_source"] == "WATCH"
                ].drop(
                    columns=["_snapshot_source"],
                    errors="ignore",
                )
            else:
                live_labeled = pd.DataFrame()
                watch_labeled = pd.DataFrame()

            if not live_errors.empty:
                live_df = pd.concat(
                    [live_labeled, live_errors],
                    ignore_index=True,
                    sort=False,
                )
            else:
                live_df = live_labeled.reset_index(drop=True)

            if not live_df.empty:
                state_rank = {
                    "ACTION": 0,
                    "ARMED": 1,
                    "WATCH_ZONE": 2,
                    "NO_CHASE": 3,
                    "REJECT_RISK": 4,
                    "REJECT_STEP1": 5,
                    "DATA_ERROR": 9,
                }
                ep_rank = {
                    "RE_ARMED": 0,
                    "NEW_STATE_TRANSITION": 1,
                    "NEW_EPISODE": 2,
                    "NEW_DISCOVERY": 3,
                    "PERSISTENT": 9,
                }

                live_df["_s"] = live_df.state.map(state_rank).fillna(8)
                live_df["_e"] = (
                    live_df.get(
                        "episode_class",
                        pd.Series(index=live_df.index, dtype=str),
                    )
                    .map(ep_rank)
                    .fillna(8)
                )
                live_df = live_df.sort_values(
                    ["_s", "_e", "symbol"]
                ).drop(columns=["_s", "_e"])

                is_new = live_df.get(
                    "is_new_recommendation",
                    pd.Series(index=live_df.index, dtype=bool),
                ).fillna(False)

                rec = live_df[
                    live_df.state.isin(cfg.recommend_states)
                    & is_new
                ].head(self.max_recs)

                tracking = live_df[
                    live_df.state.isin(cfg.recommend_states)
                    & ~is_new
                ].head(self.max_tracking)
            else:
                rec = live_df.copy()
                tracking = live_df.copy()

            snapshot_out = (
                episode_df.drop(
                    columns=["_snapshot_source"],
                    errors="ignore",
                )
                if not episode_df.empty
                else episode_df
            )
            self._save_snapshot_safe(snapshot_out)

            # 7) Audit
            audit.update(authority)
            audit.update(daily_audit)
            audit.update(h4_audit)
            audit.update(live_audit)
            audit.update(
                {
                    "history_state": hstate,
                    "history_symbol_count": (
                        history_symbol_count
                    ),
                    "history_latest": dates[-1] if dates else None,
                    "full_master_verified": bool(
                        authority.get("universe_mode") == "FULL_MASTER"
                        and authority.get("total")
                        == authority.get("attempted")
                    ),
                    "serialized_with_operations": bool(
                        self.ops_lock is not None
                    ),
                    "serialized_with_native_scan": bool(
                        self.native_scan_guard_installed
                    ),
                    "action_count": (
                        int((live_df.state == "ACTION").sum())
                        if not live_df.empty
                        else 0
                    ),
                    "armed_count": (
                        int((live_df.state == "ARMED").sum())
                        if not live_df.empty
                        else 0
                    ),
                    "new_count": (
                        int(
                            live_df.get(
                                "is_new_recommendation",
                                pd.Series(dtype=bool),
                            )
                            .fillna(False)
                            .sum()
                        )
                        if not live_df.empty
                        else 0
                    ),
                    "persistent_count": (
                        int(
                            (
                                live_df.get(
                                    "episode_class",
                                    pd.Series(dtype=str),
                                )
                                == "PERSISTENT"
                            ).sum()
                        )
                        if not live_df.empty
                        else 0
                    ),
                    "rearmed_count": (
                        int(
                            (
                                live_df.get(
                                    "episode_class",
                                    pd.Series(dtype=str),
                                )
                                == "RE_ARMED"
                            ).sum()
                        )
                        if not live_df.empty
                        else 0
                    ),
                    "completed_at": e.stamp(e.now()),
                }
            )

            watch = (
                _frame_records(watch_labeled)
                if not watch_labeled.empty
                else []
            )

            # 8) Explicitly distinguish partial data coverage from a complete round.
            incomplete = bool(pending_codes)
            audit["pending_symbol_count"] = len(pending_codes)
            audit["pending_symbols"] = sorted(pending_codes)
            audit["full_evaluation_complete"] = not incomplete
            self.latest = {
                "status": "PARTIAL" if incomplete else "READY",
                "version": VERSION,
                "stage": "PARTIAL" if incomplete else "READY",
                "last_good": prior_ready if incomplete else None,
                "scan_at": e.stamp(current),
                "completed_at": e.stamp(e.now()),
                "progress": {
                    "full_master_count": int(
                        audit.get("full_master_count")
                        or authority.get("total")
                        or 0
                    ),
                    "light_evaluated": int(
                        audit.get("light_evaluated_count")
                        or len(master)
                    ),
                    "light_pass": int(
                        audit.get("light_pass_count")
                        or len(light)
                    ),
                    "daily_pass": int(
                        audit.get("daily_step1_pass_count")
                        or len(daily)
                    ),
                    "four_hour_ready": int(
                        audit.get("four_hour_ready_count") or 0
                    ),
                    "four_hour_pending": int(
                        audit.get("four_hour_pending_count") or 0
                    ),
                    "live_attempted": int(
                        audit.get("live_proving_attempted_count")
                        or 0
                    ),
                    "live_results": int(
                        audit.get("live_proving_result_count") or 0
                    ),
                },
                "audit": _jsonable(audit),
                "recommendations": _frame_records(rec),
                "tracking": _frame_records(tracking),
                "live_proving": _frame_records(live_df),
                "watch_zone": watch[:50],
            }

            self.last_round_id = authority.get("round_id")
            self.last_run_monotonic = time.monotonic()
            self._save_latest()
            return self.latest

        except Exception as exc:
            old = self.latest if isinstance(self.latest, dict) else {}
            failed_stage = old.get("stage")

            self.latest = {
                "status": "PENDING",
                "version": VERSION,
                "stage": failed_stage or "ERROR",
                "failed_stage": failed_stage,
                "error": type(exc).__name__,
                "error_detail": str(exc)[:300],
                "error_at": e.stamp(),
                "progress": old.get("progress") or {},
                "last_good": prior_ready,
            }
            self._save_latest()
            return self.latest

        finally:
            if hist is not None and hasattr(hist, "close"):
                try:
                    hist.close()
                except Exception:
                    pass

            self.lock.release()

    # ------------------------------------------------------------------
    # Background scheduler
    # ------------------------------------------------------------------
    def start(self):
        if self.thread and self.thread.is_alive():
            return

        def loop():
            self.stop.wait(25)

            while not self.stop.is_set():
                state = None
                try:
                    result = self.run()
                    state = (
                        result.get("status")
                        if isinstance(result, dict)
                        else None
                    )
                except Exception:
                    state = "PENDING"

                if state == "WAITING":
                    delay = self.wait_retry_seconds
                elif state == "PENDING":
                    delay = min(60, self.interval)
                elif state == "PARTIAL":
                    delay = self.partial_retry_seconds
                else:
                    delay = self.interval

                self.stop.wait(delay)

        self.thread = threading.Thread(
            target=loop,
            name="topdown-zero-base-fullscan-v2",
            daemon=True,
        )
        self.thread.start()

    # ------------------------------------------------------------------
    # Read-only API
    # ------------------------------------------------------------------
    def api(self, raw_path):
        path = urlparse(raw_path).path
        if path in (
            "/api/operations/topdown",
            "/api/operations/topdown/status",
        ):
            return 200, _jsonable(self.latest)
        return None


def install(ops, app):
    """Attach the independent read-only TOPDOWN scanner and API route."""
    if getattr(ops, "_topdown_v2_runtime", None) is not None:
        return ops._topdown_v2_runtime

    _, native_guard_ok = _install_native_scan_guard(app)
    if not native_guard_ok:
        raise RuntimeError("TOPDOWN_NATIVE_RUN_SCAN_UNAVAILABLE")

    runtime = TopdownRuntime(ops, app)
    original_api = ops.api

    def api_with_topdown(raw_path):
        hit = runtime.api(raw_path)
        if hit is not None:
            return hit
        return original_api(raw_path)

    ops.api = api_with_topdown
    ops._topdown_v2_runtime = runtime
    runtime.start()
    return runtime
