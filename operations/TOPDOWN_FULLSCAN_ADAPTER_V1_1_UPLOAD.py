from __future__ import annotations

"""Runtime adapter for TOPDOWN_ZERO_BASE_FULLSCAN_V2.

Design goals
------------
* Root discovery at the KIS KRX FULL_MASTER READY ledger (all 2,380 rows when that is
  the current authority snapshot), never from a previous candidate/watch list.
* Cheap light gate for every master row.
* Closed LS daily history pre-filter before any minute-chart broker calls.
* 4H proving only for the bounded candidate pool; 5m/15m proving only for the bounded
  live-proving pool. This preserves broker rate limits while keeping discovery zero-base.
* Persist NEW/PERSISTENT/RE_ARMED episode state on the Render persistent disk.
* Add a read-only API surface without mutating the existing collector or source caches.

The adapter intentionally does not write the broker-owned /data/alpha500_bars.sqlite3.
"""

import json
import math
import os
import threading
import time
from datetime import timedelta
from pathlib import Path
from typing import Dict, List, Mapping, Optional, Tuple
from urllib.parse import urlparse

import numpy as np
import pandas as pd

from . import engine as e
from . import topdown_zero_base_fullscan_v2 as td

VERSION = "TOPDOWN_ZERO_BASE_FULLSCAN_ADAPTER_V1_1_20261201"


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
    if isinstance(v, dict):
        return {str(k): _jsonable(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [_jsonable(x) for x in v]
    if isinstance(v, pd.Timestamp):
        return v.isoformat()
    if isinstance(v, np.generic):
        return v.item()
    if isinstance(v, float) and not math.isfinite(v):
        return None
    return v


def _frame_records(df: pd.DataFrame) -> List[Dict]:
    if df is None or df.empty:
        return []
    return [_jsonable(x) for x in df.to_dict("records")]


class TopdownRuntime:
    def __init__(self, ops, app: Mapping):
        self.ops = ops
        self.app = app
        self.lock = threading.Lock()
        self.thread = None
        self.stop = getattr(ops, "stop", threading.Event())
        base = Path(os.getenv("OPERATIONS_DATA_DIR") or "/data/operations_v9")
        self.snapshot_path = Path(os.getenv("TOPDOWN_V2_SNAPSHOT_PATH", str(base / "topdown_v2_snapshot.csv")))
        self.latest_path = Path(os.getenv("TOPDOWN_V2_LATEST_PATH", str(base / "topdown_v2_latest.json")))
        self.interval = max(300, int(os.getenv("TOPDOWN_V2_INTERVAL_SECONDS", "900")))
        self.max_4h = max(8, min(80, int(os.getenv("TOPDOWN_V2_MAX_4H_PROVING", "60"))))
        self.max_live = max(4, min(20, int(os.getenv("TOPDOWN_V2_MAX_LIVE_PROVING", "12"))))
        self.max_recs = max(1, min(10, int(os.getenv("TOPDOWN_V2_MAX_RECOMMENDATIONS", "5"))))
        self.max_tracking = max(5, min(50, int(os.getenv("TOPDOWN_V2_MAX_TRACKING", "20"))))
        self.latest = self._load_latest()
        self.last_run_monotonic = 0.0
        self.last_round_id = None
        self._minute_cache: Dict[Tuple[str, int, str], Tuple[float, pd.DataFrame]] = {}

    def _load_latest(self):
        try:
            if self.latest_path.exists():
                x = json.loads(self.latest_path.read_text(encoding="utf-8"))
                if isinstance(x, dict):
                    return x
        except Exception:
            pass
        return {"status": "STARTING", "version": VERSION}

    def _save_latest(self):
        try:
            self.latest_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.latest_path.with_suffix(self.latest_path.suffix + ".tmp")
            tmp.write_text(json.dumps(_jsonable(self.latest), ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
            tmp.replace(self.latest_path)
        except Exception:
            pass

    def _publish_progress(self, stage: str, **extra):
        base = {
            "status": "RUNNING",
            "version": VERSION,
            "stage": stage,
            "updated_at": e.stamp(),
        }
        if isinstance(self.latest, dict):
            for k in ("started_at", "audit", "authority", "prior"):
                if k in self.latest:
                    base[k] = self.latest[k]
        base.update(_jsonable(extra))
        self.latest = base
        return self.latest

    def _parent_busy(self):
        lock = getattr(self.ops, "lock", None)
        try:
            return bool(lock is not None and lock.locked())
        except Exception:
            return False

    def _full_master(self):
        obj = self.ops.fetch(self.ops.kis + "/api/ledger/latest/rows?market=KRX&offset=0&limit=5000")
        if not isinstance(obj, dict):
            raise RuntimeError("FULL_MASTER_PAYLOAD_INVALID")
        outer = obj.get("manifest") or {}
        nested = outer.get("manifest") if isinstance(outer, dict) else {}
        nested = nested if isinstance(nested, dict) else {}
        rows = obj.get("rows")
        if not isinstance(rows, list):
            raise RuntimeError("FULL_MASTER_ROWS_MISSING")
        mode = nested.get("universe_mode") or outer.get("universe_mode")
        status = outer.get("status") or nested.get("status")
        total = int(obj.get("total") or len(rows))
        expected = int(outer.get("expected_symbols") or nested.get("expected_symbols") or total)
        attempted = int(outer.get("attempted_symbols") or nested.get("attempted_symbols") or 0)
        if status != "READY":
            raise RuntimeError("FULL_MASTER_NOT_READY")
        if mode not in (None, "FULL_MASTER"):
            raise RuntimeError("FULL_MASTER_MODE_MISMATCH")
        if len(rows) != total or total != expected or attempted != expected:
            raise RuntimeError("FULL_MASTER_COVERAGE_INCOMPLETE")
        return rows, {
            "round_id": outer.get("round_id") or nested.get("round_id"),
            "universe_mode": mode or "FULL_MASTER",
            "total": total,
            "expected": expected,
            "attempted": attempted,
            "valid": outer.get("valid_symbols") or nested.get("valid_symbols"),
            "zero_price": outer.get("zero_price_symbols") or nested.get("zero_price_symbols"),
            "data_timestamp": outer.get("data_timestamp") or nested.get("data_timestamp"),
        }

    def _closed_daily(self, hist, symbol: str, current) -> Optional[pd.DataFrame]:
        bars = hist.get(symbol, [])
        expected = e.last_closed_session(current)
        if not bars or not expected:
            return None
        bars = [z for z in bars if z.get("date") and z["date"] <= expected]
        if len(bars) < 220 or bars[-1].get("date") != expected:
            return None
        x = pd.DataFrame(bars[-260:]).copy()
        if not {"open", "high", "low", "close", "volume"}.issubset(x.columns):
            return None
        for k in ("open", "high", "low", "close", "volume"):
            x[k] = pd.to_numeric(x[k], errors="coerce")
        x = x.dropna(subset=["open", "high", "low", "close", "volume"]).reset_index(drop=True)
        return x if len(x) >= 220 else None

    def _daily_prefilter(self, light: pd.DataFrame, hist, current, cfg: td.GateConfig):
        ready = []
        pending_history = 0
        rejected_step1 = 0
        no_chase = 0
        key_col = "code" if "code" in light.columns else "symbol"
        for _, r in light.iterrows():
            c = _code(r.get(key_col))
            d = self._closed_daily(hist, c, current)
            if d is None:
                pending_history += 1
                continue
            d["ma20"] = td.sma(d.close, 20)
            d["ma200"] = td.sma(d.close, 200)
            d["atr14"] = td.atr(d)
            ichi = td.ichimoku(d)
            last = d.iloc[-1]
            cloud_ok = False
            if pd.notna(ichi.span_a.iloc[-1]) and pd.notna(ichi.span_b.iloc[-1]):
                cloud_ok = float(last.close) > float(max(ichi.span_a.iloc[-1], ichi.span_b.iloc[-1]))
            step1 = bool(
                pd.notna(last.ma200)
                and float(last.close) > float(last.ma200)
                and td.slope_positive(d.ma200, 10)
                and cloud_ok
                and td.rising_structure(d, cfg.swing_window)
            )
            if not step1:
                rejected_step1 += 1
                continue
            price = _n(r.get("price")) or float(last.close)
            ma20 = _n(last.ma20)
            atrd = _n(last.atr14)
            if not ma20 or not atrd or atrd <= 0:
                pending_history += 1
                continue
            dist20 = price / ma20 - 1.0
            atrdist = (price - ma20) / atrd
            if dist20 > cfg.no_chase_ma20_pct or atrdist > cfg.no_chase_atr_mult:
                no_chase += 1
                continue
            ready.append({
                "code": c,
                "name": r.get("name"),
                "row": r.to_dict(),
                "daily": d,
                "dist20": float(dist20),
                "atrdist": float(atrdist),
                "turnover": _n(r.get("turnover")) or 0.0,
            })
        # Discovery priority only; this is not an entry score.
        ready.sort(key=lambda z: (abs(z["dist20"]), -z["turnover"], z["code"]))
        return ready, {
            "daily_history_ready_count": len(light) - pending_history,
            "daily_history_pending_count": pending_history,
            "daily_step1_reject_count": rejected_step1,
            "daily_no_chase_count": no_chase,
            "daily_step1_pass_count": len(ready),
        }

    def _ls_provider(self):
        try:
            return self.app["get_engine"]().ls
        except Exception:
            return None

    def _t8412(self, symbol: str, ncnt: int, current, lookback_days: int) -> pd.DataFrame:
        key = (_code(symbol), int(ncnt), current.date().isoformat())
        mono = time.monotonic()
        hit = self._minute_cache.get(key)
        ttl = max(120, int(os.getenv("TOPDOWN_V2_T8412_CACHE_SECONDS", "900")))
        if hit and mono - hit[0] <= ttl:
            return hit[1].copy()
        ls = self._ls_provider()
        if ls is None or not hasattr(ls, "_post_tr"):
            raise RuntimeError("LS_T8412_PROVIDER_UNAVAILABLE")
        start = (current.date() - timedelta(days=max(10, lookback_days))).strftime("%Y%m%d")
        end = current.date().strftime("%Y%m%d")
        body = {
            "t8412InBlock": {
                "shcode": key[0], "ncnt": int(ncnt), "qrycnt": 500, "nday": "1",
                "sdate": start, "stime": "", "edate": end, "etime": "",
                "cts_date": "", "cts_time": "", "comp_yn": "N",
            }
        }
        raw = ls._post_tr(getattr(ls, "chart_path", "/stock/chart"), "t8412", body)
        payload = raw.json() if hasattr(raw, "json") else (raw[0] if isinstance(raw, tuple) else raw)
        out = []
        for z in (payload or {}).get("t8412OutBlock1") or []:
            ds = str(z.get("date") or "").strip()
            tm = "".join(ch for ch in str(z.get("time") or "") if ch.isdigit())
            if len(ds) != 8 or len(tm) < 4:
                continue
            try:
                ts = pd.Timestamp.strptime(ds + (tm + "000000")[:6], "%Y%m%d%H%M%S").tz_localize(e.KST)
            except Exception:
                try:
                    from datetime import datetime
                    ts = pd.Timestamp(datetime.strptime(ds + (tm + "000000")[:6], "%Y%m%d%H%M%S").replace(tzinfo=e.KST))
                except Exception:
                    continue
            hm = ts.hour * 60 + ts.minute
            if not 540 <= hm <= 930:
                continue
            op, hi, lo, cl = (_n(z.get(k)) for k in ("open", "high", "low", "close"))
            vol = _n(z.get("jdiff_vol", z.get("volume")))
            if None in (op, hi, lo, cl, vol) or min(op, hi, lo, cl) <= 0 or vol < 0:
                continue
            if hi < max(op, cl, lo) or lo > min(op, cl):
                continue
            out.append({"timestamp": ts, "open": op, "high": hi, "low": lo, "close": cl, "volume": vol})
        df = pd.DataFrame(out)
        if not df.empty:
            df = df.drop_duplicates("timestamp", keep="last").sort_values("timestamp").reset_index(drop=True)
        if len(self._minute_cache) > 256:
            self._minute_cache.clear()
        self._minute_cache[key] = (mono, df.copy())
        # t8412 has a one-request-per-second public limit; leave margin for the shared provider.
        time.sleep(float(os.getenv("TOPDOWN_V2_T8412_PACE_SECONDS", "1.05")))
        return df

    @staticmethod
    def _resample_session(x: pd.DataFrame, rule: str) -> pd.DataFrame:
        if x is None or x.empty:
            return pd.DataFrame(columns=["open", "high", "low", "close", "volume"])
        z = x.copy().set_index("timestamp").sort_index()
        # Keep exchange sessions separate; never create overnight bars.
        chunks = []
        for _, g in z.groupby(z.index.date):
            y = g.resample(rule, origin="start_day", offset="9h").agg(
                open=("open", "first"), high=("high", "max"), low=("low", "min"),
                close=("close", "last"), volume=("volume", "sum")
            ).dropna(subset=["open", "high", "low", "close"])
            chunks.append(y)
        if not chunks:
            return pd.DataFrame(columns=["open", "high", "low", "close", "volume"])
        return pd.concat(chunks).reset_index(drop=False)

    @classmethod
    def _resample_15m(cls, x: pd.DataFrame) -> pd.DataFrame:
        return cls._resample_session(x, "15min")

    @classmethod
    def _resample_240m(cls, x: pd.DataFrame) -> pd.DataFrame:
        return cls._resample_session(x, "240min")

    def _four_hour_prove(self, items, current, cfg):
        proven = []
        errors = 0
        ready = 0
        zone_hits = 0
        scope = items[: self.max_4h]
        total = len(scope)
        for idx, z in enumerate(scope, 1):
            if idx == 1 or idx % 5 == 0 or idx == total:
                self._publish_progress("FOUR_HOUR_PROVING", four_hour_done=idx-1, four_hour_total=total, four_hour_ready=ready, four_hour_errors=errors, zone_hits=zone_hits)
            try:
                # Use broker-native 60-minute bars and aggregate to 4H locally.
                # This avoids depending on whether t8412 accepts ncnt=240.
                h60 = self._t8412(z["code"], 60, current, 180)
                h4 = self._resample_240m(h60)
                if len(h4) < 80:
                    errors += 1
                    continue
                ready += 1
                zone, zone_ok = td.select_active_support_zone(h4, cfg)
                if zone_ok:
                    zone_hits += 1
                proven.append({**z, "h4": h4, "zone": zone, "zone_ok": zone_ok})
            except Exception:
                errors += 1
        # Zone-hit names are proving candidates; nearest below support remains WATCH only.
        hits = [z for z in proven if z.get("zone_ok")]
        hits.sort(key=lambda z: (abs(float(z["h4"].close.iloc[-1]) - float(z["zone"]["level"])), abs(z["dist20"]), -z["turnover"]))
        self._publish_progress("FOUR_HOUR_PROVING_DONE", four_hour_done=total, four_hour_total=total, four_hour_ready=ready, four_hour_errors=errors, zone_hits=zone_hits, live_proving_pool_count=min(len(hits), self.max_live))
        return proven, hits[: self.max_live], {
            "candidate_pool_4h_count": min(len(items), self.max_4h),
            "four_hour_ready_count": ready,
            "four_hour_pending_count": errors,
            "four_hour_zone_hit_count": zone_hits,
            "live_proving_pool_count": min(len(hits), self.max_live),
        }

    def _live_prove(self, items, current, cfg):
        rows = []
        errors = 0
        total = len(items)
        for idx, z in enumerate(items, 1):
            self._publish_progress("LIVE_PROVING", live_done=idx-1, live_total=total, live_errors=errors)
            try:
                m5 = self._t8412(z["code"], 5, current, 12)
                if len(m5) < 30:
                    errors += 1
                    continue
                m15 = self._resample_15m(m5)
                if len(m15) < 21:
                    errors += 1
                    continue
                result = td.evaluate(z["code"], z["daily"], z["h4"], m15, m5, cfg)
                result.update(name=z.get("name"), market_cap_100m=_n(z["row"].get("market_cap_100m")),
                              turnover=_n(z["row"].get("turnover")), day_change_pct=_n(z["row"].get("change_rate")))
                rows.append(result)
            except Exception as exc:
                errors += 1
                rows.append({"symbol": z["code"], "name": z.get("name"), "state": "DATA_ERROR", "error": type(exc).__name__})
        self._publish_progress("LIVE_PROVING_DONE", live_done=total, live_total=total, live_errors=errors)
        return pd.DataFrame(rows), {"live_proving_attempted_count": len(items), "live_proving_data_error_count": errors}

    def run(self, current=None):
        current = current or e.now()
        if self._parent_busy():
            self.latest = {
                "status": "DEFERRED_PARENT_SCAN", "version": VERSION,
                "stage": "PARENT_OPERATIONS_LOCK", "checked_at": e.stamp(current),
                "reason": "NON_OVERLAP_GUARD",
            }
            return self.latest
        if not self.lock.acquire(False):
            return self.latest
        hist = None
        started_mono = time.monotonic()
        try:
            prior_audit = self.latest.get("audit") if isinstance(self.latest, dict) else None
            self.latest = {"status": "RUNNING", "version": VERSION, "stage": "FULL_MASTER", "started_at": e.stamp(current), "prior": prior_audit}
            rows, authority = self._full_master()
            self._publish_progress("LIGHT_SCAN", authority=authority, full_master_count=len(rows))
            master = pd.DataFrame(rows)
            cfg = td.GateConfig(max_recommendations=self.max_recs, max_tracking=self.max_tracking)
            light, rejected, audit = td.light_scan_full_master(master, cfg)
            self.latest["audit"] = _jsonable(dict(audit))
            self._publish_progress("DAILY_PREFILTER", audit=audit, authority=authority, light_pass_count=len(light))
            hist, dates, hstate = self.ops.history.read_all()
            daily, daily_audit = self._daily_prefilter(light, hist, current, cfg)
            partial = dict(audit); partial.update(daily_audit); partial.update(authority)
            partial.update({"history_state": hstate, "history_symbol_count": len(hist) if hasattr(hist, "__len__") else 0, "history_latest": dates[-1] if dates else None})
            self._publish_progress("FOUR_HOUR_PROVING", audit=partial, authority=authority, candidate_pool_4h_count=min(len(daily), self.max_4h), four_hour_done=0)
            four_all, live_pool, h4_audit = self._four_hour_prove(daily, current, cfg)
            partial.update(h4_audit)
            self._publish_progress("LIVE_PROVING", audit=partial, authority=authority, live_proving_pool_count=len(live_pool), live_done=0)
            live_df, live_audit = self._live_prove(live_pool, current, cfg)

            prior = td.load_snapshot_csv(self.snapshot_path)
            live_df = td.apply_episode_labels(live_df, prior)
            if not live_df.empty:
                state_rank = {"ACTION": 0, "ARMED": 1, "WATCH_ZONE": 2, "NO_CHASE": 3, "REJECT_RISK": 4, "REJECT_STEP1": 5, "DATA_ERROR": 9}
                ep_rank = {"RE_ARMED": 0, "NEW_STATE_TRANSITION": 1, "NEW_EPISODE": 2, "NEW_DISCOVERY": 3, "PERSISTENT": 9}
                live_df["_s"] = live_df.state.map(state_rank).fillna(8)
                live_df["_e"] = live_df.episode_class.map(ep_rank).fillna(8)
                live_df = live_df.sort_values(["_s", "_e", "symbol"]).drop(columns=["_s", "_e"])
                rec = live_df[live_df.state.isin(cfg.recommend_states) & live_df.is_new_recommendation.fillna(False)].head(self.max_recs)
                tracking = live_df[live_df.state.isin(cfg.recommend_states) & ~live_df.is_new_recommendation.fillna(False)].head(self.max_tracking)
            else:
                rec = live_df.copy(); tracking = live_df.copy()
            td.save_snapshot_csv(live_df, self.snapshot_path)

            audit.update(authority)
            audit.update(daily_audit)
            audit.update(h4_audit)
            audit.update(live_audit)
            audit.update({
                "history_state": hstate,
                "history_symbol_count": len(hist) if hasattr(hist, "__len__") else 0,
                "history_latest": dates[-1] if dates else None,
                "full_master_verified": authority.get("universe_mode") == "FULL_MASTER" and authority.get("total") == authority.get("attempted"),
                "action_count": int((live_df.state == "ACTION").sum()) if not live_df.empty else 0,
                "armed_count": int((live_df.state == "ARMED").sum()) if not live_df.empty else 0,
                "new_count": int(live_df.get("is_new_recommendation", pd.Series(dtype=bool)).fillna(False).sum()) if not live_df.empty else 0,
                "persistent_count": int((live_df.get("episode_class", pd.Series(dtype=str)) == "PERSISTENT").sum()) if not live_df.empty else 0,
                "rearmed_count": int((live_df.get("episode_class", pd.Series(dtype=str)) == "RE_ARMED").sum()) if not live_df.empty else 0,
                "completed_at": e.stamp(e.now()),
                "scan_duration_seconds": round(time.monotonic() - started_mono, 2),
            })
            watch = []
            for z in four_all:
                if z.get("zone_ok"):
                    continue
                zone = z.get("zone")
                watch.append({"symbol": z["code"], "name": z.get("name"), "state": "WATCH_ZONE",
                              "zone_level": round(float(zone["level"]), 2) if zone else None,
                              "zone_low": round(float(zone["low"]), 2) if zone else None,
                              "zone_high": round(float(zone["high"]), 2) if zone else None,
                              "dist_ma20_pct": round(z["dist20"] * 100, 2)})
            self.latest = {
                "status": "READY",
                "version": VERSION,
                "scan_at": e.stamp(current),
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
            self.latest = {"status": "PENDING", "version": VERSION, "error": type(exc).__name__, "error_detail": str(exc)[:300],
                           "error_at": e.stamp(), "last_good": old if old.get("status") == "READY" else old.get("last_good")}
            self._save_latest()
            return self.latest
        finally:
            if hist is not None and hasattr(hist, "close"):
                try: hist.close()
                except Exception: pass
            self.lock.release()

    def start(self):
        if self.thread and self.thread.is_alive():
            return
        def loop():
            # Do not launch a second market-wide scan on top of Operations startup.
            self.stop.wait(10)
            while not self.stop.is_set():
                if self._parent_busy():
                    self.latest = {
                        "status": "DEFERRED_PARENT_SCAN", "version": VERSION,
                        "stage": "PARENT_OPERATIONS_LOCK", "checked_at": e.stamp(),
                        "reason": "NON_OVERLAP_GUARD",
                    }
                    self.stop.wait(10)
                    continue
                try:
                    self.run()
                except Exception as exc:
                    self.latest = {"status":"PENDING", "version":VERSION, "error":type(exc).__name__, "error_at":e.stamp()}
                self.stop.wait(self.interval)
        self.thread = threading.Thread(target=loop, name="topdown-zero-base-fullscan-v2", daemon=True)
        self.thread.start()

    def api(self, raw_path):
        path = urlparse(raw_path).path
        if path in ("/api/operations/topdown", "/api/operations/topdown/status"):
            return 200, _jsonable(self.latest)
        return None


def install(ops, app):
    """Attach the independent read-only top-down scanner and API route to Operations."""
    if getattr(ops, "_topdown_v2_runtime", None) is not None:
        return ops._topdown_v2_runtime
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
