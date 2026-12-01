from __future__ import annotations

"""
TOPDOWN ZERO-BASE FULLSCAN V2.0

Purpose
-------
1) Start every discovery round from the FULL KRX master, not from a prior eligible/watch pool.
2) Apply cheap truth/instrument/liquidity gates to every master row.
3) Load OHLCV only after the light gate, then apply the PDF top-down sequence:
   Daily -> 4H -> 15m/5m -> risk.
4) Separate discovery from tracking so persistent names cannot occupy NEW recommendation slots.
5) Keep RE-ARMED as a distinct episode class.

Expected OHLCV keys per symbol: '1d', '4h', '15m', '5m'.
Each frame requires: open, high, low, close, volume.

The module is data-source agnostic.  frame_loader(code) may read KIS/LS cache, SQLite,
parquet, etc.  It MUST return the four venue-consistent frames for that code.
"""

import math
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple, Union

import numpy as np
import pandas as pd

OHLCV = {"open", "high", "low", "close", "volume"}


@dataclass(frozen=True)
class GateConfig:
    # Full-master light gate
    min_market_cap_100m: float = 700.0       # 700억원 hard gate; set 0 to disable
    min_turnover_krw: float = 0.0            # operational; 0 means do not hard-filter by turnover
    max_abs_day_change_pct: float = 29.5     # cheap over-release guard; detailed NO_CHASE is later
    require_turnover: bool = True
    require_market_cap: bool = True
    require_common_stock: bool = True
    use_name_type_fallback: bool = True

    # STEP 1 / STEP 2
    swing_window: int = 3
    zone_atr: float = 0.75
    zone_pct: float = 0.018
    support_above_tolerance_atr: float = 0.15
    require_4h_ma_alignment_for_ma_zone: bool = True

    # STEP 3
    micro_lookback: int = 10
    min_pivot_highs: int = 2
    vol_mult: float = 1.30                   # operational codification
    breakout_body_atr: float = 0.05

    # NO_CHASE (operational parameters, not fixed values from the PDF)
    no_chase_ma20_pct: float = 0.08
    no_chase_atr_mult: float = 2.50

    # Risk
    rr_min: float = 2.0
    stop_atr_buffer: float = 0.20
    resistance_lookback_4h: int = 80
    resistance_lookback_daily: int = 120

    # Discovery output
    recommend_states: Tuple[str, ...] = ("ACTION", "ARMED")
    max_recommendations: int = 5
    max_tracking: int = 20


# -----------------------------
# Basic indicators
# -----------------------------
def _num(x) -> Optional[float]:
    try:
        v = float(x)
        return v if np.isfinite(v) else None
    except Exception:
        return None


def sma(s: pd.Series, n: int) -> pd.Series:
    return s.rolling(n, min_periods=n).mean()


def atr(df: pd.DataFrame, n: int = 14) -> pd.Series:
    prev = df["close"].shift(1)
    tr = pd.concat(
        [
            df["high"] - df["low"],
            (df["high"] - prev).abs(),
            (df["low"] - prev).abs(),
        ],
        axis=1,
    ).max(axis=1)
    return tr.rolling(n, min_periods=n).mean()


def ichimoku(df: pd.DataFrame) -> pd.DataFrame:
    high9, low9 = df.high.rolling(9).max(), df.low.rolling(9).min()
    high26, low26 = df.high.rolling(26).max(), df.low.rolling(26).min()
    high52, low52 = df.high.rolling(52).max(), df.low.rolling(52).min()
    tenkan = (high9 + low9) / 2.0
    kijun = (high26 + low26) / 2.0
    # Display-aligned cloud, consistent with a chart's current visible cloud values.
    span_a = ((tenkan + kijun) / 2.0).shift(26)
    span_b = ((high52 + low52) / 2.0).shift(26)
    return pd.DataFrame({"tenkan": tenkan, "kijun": kijun, "span_a": span_a, "span_b": span_b})


def local_swings(df: pd.DataFrame, w: int = 3) -> Tuple[pd.Series, pd.Series]:
    if len(df) < 2 * w + 1:
        return pd.Series(False, index=df.index), pd.Series(False, index=df.index)
    hi = df.high.eq(df.high.rolling(2 * w + 1, center=True).max())
    lo = df.low.eq(df.low.rolling(2 * w + 1, center=True).min())
    return hi.fillna(False), lo.fillna(False)


def rising_structure(df: pd.DataFrame, w: int = 3) -> bool:
    hi, lo = local_swings(df, w)
    highs = df.loc[hi, "high"].dropna().tail(2).to_numpy()
    lows = df.loc[lo, "low"].dropna().tail(2).to_numpy()
    return bool(len(highs) >= 2 and len(lows) >= 2 and highs[-1] > highs[-2] and lows[-1] > lows[-2])


def slope_positive(s: pd.Series, lookback: int = 10) -> bool:
    x = s.dropna().tail(lookback)
    if len(x) < max(5, lookback // 2):
        return False
    return bool(np.polyfit(np.arange(len(x), dtype=float), x.to_numpy(dtype=float), 1)[0] > 0)


# -----------------------------
# Instrument / light full-master gate
# -----------------------------
_EXCLUDED_NAME_PATTERNS = (
    r"ETN$", r"스팩", r"SPAC", r"리츠$", r"REIT", r"인버스", r"레버리지",
    r"^KODEX", r"^TIGER", r"^RISE", r"^ACE ", r"^ACE$", r"^SOL ",
    r"^PLUS ", r"^HANARO", r"^KOSEF", r"^TIMEFOLIO", r"^KBSTAR",
)
_PREFERRED_PATTERNS = (r"우$", r"우B$", r"우C$", r"우선주$")


def _explicit_common_stock(row: Mapping) -> Optional[bool]:
    # Prefer authoritative master flags/types when available.
    for key in ("common_stock_confirmed", "is_common_stock"):
        if key in row and pd.notna(row[key]):
            return bool(row[key])
    for key in ("security_type", "instrument_type", "product_type", "asset_type"):
        val = str(row.get(key) or "").strip().upper()
        if not val:
            continue
        if val in {"COMMON", "COMMON_STOCK", "STOCK_COMMON", "보통주"}:
            return True
        if any(t in val for t in ("ETF", "ETN", "SPAC", "REIT", "PREFERRED", "우선")):
            return False
    return None


def _name_common_stock_fallback(name: str) -> bool:
    n = str(name or "").strip()
    if not n:
        return False
    if any(re.search(p, n, flags=re.IGNORECASE) for p in _EXCLUDED_NAME_PATTERNS):
        return False
    if any(re.search(p, n, flags=re.IGNORECASE) for p in _PREFERRED_PATTERNS):
        return False
    return True


def light_gate_row(row: Mapping, cfg: GateConfig) -> Tuple[bool, str]:
    code = str(row.get("code") or row.get("symbol") or "").strip()
    name = str(row.get("name") or "").strip()
    price = _num(row.get("price"))
    cap = _num(row.get("market_cap_100m"))
    turnover = _num(row.get("turnover"))
    change = _num(row.get("change_rate"))
    if change is None:
        change = _num(row.get("change_pct"))

    if not re.fullmatch(r"[0-9A-Za-z]{6}", code):
        return False, "INVALID_CODE"
    if price is None or price <= 0:
        return False, "NO_VALID_PRICE"

    # Honor authoritative data/supply veto fields when the master provides them.
    data_state = str(row.get("data_state") or row.get("truth_state") or "").strip().upper()
    if data_state in {"STALE", "CONFLICT", "UNKNOWN", "INVALID"}:
        return False, f"DATA_{data_state}"
    supply_risk = str(row.get("supply_risk") or "").strip().upper()
    if supply_risk == "RISK":
        return False, "SUPPLY_RISK"

    if cfg.require_common_stock:
        explicit = _explicit_common_stock(row)
        if explicit is False:
            return False, "NON_COMMON_STOCK"
        if explicit is None:
            if not cfg.use_name_type_fallback:
                return False, "TYPE_UNCONFIRMED"
            if not _name_common_stock_fallback(name):
                return False, "NON_COMMON_STOCK_FALLBACK"

    if cfg.require_market_cap and cap is None:
        return False, "MARKET_CAP_UNAVAILABLE"
    if cap is not None and cap < cfg.min_market_cap_100m:
        return False, "BELOW_MARKET_CAP_GATE"

    if cfg.require_turnover and turnover is None:
        return False, "TURNOVER_UNAVAILABLE"
    if turnover is not None and turnover < cfg.min_turnover_krw:
        return False, "BELOW_TURNOVER_GATE"

    # This is only a cheap guard. The heavy stage calculates ATR-based NO_CHASE.
    if change is not None and abs(change) > cfg.max_abs_day_change_pct:
        return False, "OVER_RELEASE_LIGHT"

    return True, "PASS"


def light_scan_full_master(master: pd.DataFrame, cfg: GateConfig = GateConfig()) -> Tuple[pd.DataFrame, pd.DataFrame, Dict]:
    """Evaluate EVERY master row with the cheap gate. No prior candidate list is accepted here."""
    required_any = {"code", "symbol"}
    if not any(c in master.columns for c in required_any):
        raise ValueError("master must contain code or symbol")

    passed, rejected = [], []
    reason_counts: Dict[str, int] = {}
    for _, r in master.iterrows():
        d = r.to_dict()
        ok, reason = light_gate_row(d, cfg)
        reason_counts[reason] = reason_counts.get(reason, 0) + 1
        item = dict(d)
        item["light_gate"] = reason
        (passed if ok else rejected).append(item)

    p = pd.DataFrame(passed)
    q = pd.DataFrame(rejected)
    audit = {
        "full_master_count": int(len(master)),
        "light_evaluated_count": int(len(master)),
        "light_pass_count": int(len(p)),
        "light_reject_count": int(len(q)),
        "light_coverage_pct": round(100.0 * len(master) / max(len(master), 1), 2),
        "reason_counts": reason_counts,
        "zero_base": True,
    }
    return p, q, audit


# -----------------------------
# STEP 2: valid 4H support areas
# -----------------------------
def _two_touch_support(x: pd.DataFrame, atrv: float, w: int) -> Optional[float]:
    _, lo = local_swings(x, w)
    lows = [float(v) for v in x.loc[lo, "low"].dropna().tail(12).tolist()]
    best = None
    for v in lows:
        tol = max(atrv * 0.60, v * 0.008)
        hits = [z for z in lows if abs(z - v) <= tol]
        if len(hits) >= 2:
            level = float(np.mean(hits))
            # choose the most recently relevant/highest clustered support later
            best = level if best is None else max(best, level)
    return best


def support_zones_4h(df: pd.DataFrame, cfg: GateConfig) -> List[Dict]:
    x = df.copy()
    x["ma20"] = sma(x.close, 20)
    x["ma50"] = sma(x.close, 50)
    x["atr14"] = atr(x)
    ichi = ichimoku(x)
    last = x.iloc[-1]
    px = float(last.close)
    atrv = float(last.atr14) if pd.notna(last.atr14) and last.atr14 > 0 else px * 0.02
    max_above = px + cfg.support_above_tolerance_atr * atrv

    candidates: List[Tuple[float, str]] = []

    # MA support is valid only when 20/50 are aligned if configured.
    ma_aligned = bool(pd.notna(last.ma20) and pd.notna(last.ma50) and last.ma20 > last.ma50)
    if (not cfg.require_4h_ma_alignment_for_ma_zone) or ma_aligned:
        if pd.notna(last.ma20):
            candidates.append((float(last.ma20), "4H_MA20_ALIGNED" if ma_aligned else "4H_MA20"))
        if pd.notna(last.ma50):
            candidates.append((float(last.ma50), "4H_MA50_ALIGNED" if ma_aligned else "4H_MA50"))

    if pd.notna(ichi.kijun.iloc[-1]):
        candidates.append((float(ichi.kijun.iloc[-1]), "4H_KIJUN"))
    if pd.notna(ichi.span_a.iloc[-1]) and pd.notna(ichi.span_b.iloc[-1]):
        candidates.append((float(max(ichi.span_a.iloc[-1], ichi.span_b.iloc[-1])), "4H_CLOUD_TOP"))

    touch = _two_touch_support(x, atrv, cfg.swing_window)
    if touch is not None:
        candidates.append((touch, "4H_2TOUCH_ZONE"))

    # Only bullish large-body candles can create long-side body support.
    body = (x.close - x.open).abs()
    med_body = body.rolling(20).median()
    avg_vol = x.volume.rolling(20).mean()
    impulse_mask = (
        (x.close > x.open)
        & (body > med_body * 2.0)
        & (x.volume > avg_vol * 1.5)
    )
    impulse_idx = x.index[impulse_mask.fillna(False)]
    if len(impulse_idx):
        c = x.loc[impulse_idx[-1]]
        candidates.append((float(c.open), "BULL_IMPULSE_OPEN"))
        candidates.append((float(c.close), "BULL_IMPULSE_CLOSE"))

    zones: List[Dict] = []
    for level, tag in candidates:
        if not np.isfinite(level) or level > max_above:
            continue
        half = max(atrv * cfg.zone_atr, level * cfg.zone_pct) / 2.0
        zones.append({
            "level": level,
            "low": level - half,
            "high": level + half,
            "tag": tag,
            "distance": abs(px - level),
        })

    # De-duplicate nearby levels while retaining evidence tags.
    zones.sort(key=lambda z: z["distance"])
    merged: List[Dict] = []
    for z in zones:
        found = None
        for m in merged:
            if abs(m["level"] - z["level"]) <= max(atrv * 0.25, px * 0.004):
                found = m
                break
        if found:
            found["tags"].append(z["tag"])
            found["low"] = min(found["low"], z["low"])
            found["high"] = max(found["high"], z["high"])
        else:
            merged.append({**z, "tags": [z["tag"]]})
    return merged


def select_active_support_zone(df: pd.DataFrame, cfg: GateConfig) -> Tuple[Optional[Dict], bool]:
    zones = support_zones_4h(df, cfg)
    if not zones:
        return None, False
    px = float(df.close.iloc[-1])
    reached = [z for z in zones if z["low"] <= px <= z["high"]]
    if reached:
        reached.sort(key=lambda z: z["distance"])
        return reached[0], True
    # Keep nearest below-price support for WATCH_ZONE; never pick a materially above-price level.
    below = [z for z in zones if z["level"] <= px]
    if below:
        below.sort(key=lambda z: z["distance"])
        return below[0], False
    return None, False


# -----------------------------
# STEP 3: counter-trend line + PA
# -----------------------------
def bullish_engulfing(df: pd.DataFrame) -> bool:
    if len(df) < 2:
        return False
    a, b = df.iloc[-2], df.iloc[-1]
    return bool(a.close < a.open and b.close > b.open and b.open <= a.close and b.close >= a.open)


def long_lower_wick(df: pd.DataFrame) -> bool:
    if len(df) < 1:
        return False
    b = df.iloc[-1]
    body = abs(float(b.close - b.open))
    lower = float(min(b.open, b.close) - b.low)
    upper = float(b.high - max(b.open, b.close))
    return bool(lower >= max(body * 1.5, upper * 1.2) and lower > 0)


def consecutive_shrinking_bear_bodies(df: pd.DataFrame, n: int = 3) -> bool:
    if len(df) < n:
        return False
    x = df.tail(n)
    if not bool((x.close < x.open).all()):
        return False
    bodies = (x.open - x.close).to_numpy(dtype=float)
    return bool(all(bodies[i] < bodies[i - 1] for i in range(1, len(bodies))))


def price_action_confirm(df: pd.DataFrame) -> Tuple[bool, str]:
    engulf = bullish_engulfing(df)
    wick = long_lower_wick(df)
    shrink = consecutive_shrinking_bear_bodies(df.iloc[:-1], 3) if len(df) >= 4 else False
    # PDF logic: shrinking bearish bodies followed by a long lower wick, OR bullish engulfing.
    if engulf:
        return True, "BULL_ENGULFING"
    if shrink and wick:
        return True, "SELL_BODY_SHRINK_THEN_LOWER_WICK"
    return False, "NO_PA_CONFIRM"


def volume_confirm(df: pd.DataFrame, mult: float) -> bool:
    if len(df) < 21:
        return False
    avg = float(df.volume.iloc[-21:-1].mean())
    return bool(avg > 0 and float(df.volume.iloc[-1]) >= avg * mult)


def descending_countertrend_break(df: pd.DataFrame, cfg: GateConfig) -> Tuple[bool, Dict]:
    """Regression on recent pivot highs; require a descending line and a body close across it."""
    if len(df) < max(cfg.micro_lookback + 3, 12):
        return False, {"reason": "TOO_SHORT"}

    x = df.tail(cfg.micro_lookback + 3).copy().reset_index(drop=True)
    prior = x.iloc[:-1].copy()
    hi_mask, _ = local_swings(prior, 1)
    idx = np.flatnonzero(hi_mask.to_numpy())
    vals = prior.loc[hi_mask, "high"].to_numpy(dtype=float)

    if len(idx) < cfg.min_pivot_highs:
        # Fallback: upper-envelope regression on all highs; still must be descending.
        idx = np.arange(len(prior), dtype=float)
        vals = prior.high.to_numpy(dtype=float)
        fallback = True
    else:
        idx = idx.astype(float)
        fallback = False

    if len(idx) < 2:
        return False, {"reason": "NO_TRENDLINE"}

    slope, intercept = np.polyfit(idx, vals, 1)
    if slope >= 0:
        return False, {"reason": "COUNTERTREND_NOT_DESCENDING", "slope": float(slope)}

    current_x = float(len(prior))
    prev_x = float(len(prior) - 1)
    line_now = float(intercept + slope * current_x)
    line_prev = float(intercept + slope * prev_x)
    cur = x.iloc[-1]
    prv = x.iloc[-2]

    atrv = atr(x).iloc[-1]
    atrv = float(atrv) if pd.notna(atrv) and atrv > 0 else float(cur.close) * 0.005
    body_buffer = cfg.breakout_body_atr * atrv

    crossed = bool(float(prv.close) <= line_prev + body_buffer and float(cur.close) > line_now + body_buffer)
    body_close = bool(float(cur.close) > float(cur.open))
    ok = crossed and body_close
    return ok, {
        "reason": "BREAK" if ok else "NO_BODY_CLOSE_BREAK",
        "slope": round(float(slope), 6),
        "line_now": round(line_now, 4),
        "close": float(cur.close),
        "fallback_all_highs": fallback,
    }


def trigger_on_frame(df: pd.DataFrame, cfg: GateConfig) -> Tuple[bool, Dict]:
    trend_ok, trend_meta = descending_countertrend_break(df, cfg)
    vol_ok = volume_confirm(df, cfg.vol_mult)
    pa_ok, pa_tag = price_action_confirm(df)
    return bool(trend_ok and vol_ok and pa_ok), {
        "trendline_break": trend_ok,
        "volume_confirm": vol_ok,
        "pa_confirm": pa_ok,
        "pa_tag": pa_tag,
        **{f"trend_{k}": v for k, v in trend_meta.items()},
    }


# -----------------------------
# Risk / structural resistance
# -----------------------------
def _resistances(df: pd.DataFrame, lookback: int, w: int) -> List[float]:
    x = df.tail(lookback)
    hi, _ = local_swings(x, w)
    return sorted({float(v) for v in x.loc[hi, "high"].dropna().tolist()})


def next_structural_resistance(entry: float, h4: pd.DataFrame, daily: pd.DataFrame, cfg: GateConfig) -> Optional[float]:
    candidates = _resistances(h4, cfg.resistance_lookback_4h, cfg.swing_window)
    candidates += _resistances(daily, cfg.resistance_lookback_daily, cfg.swing_window)
    above = sorted({v for v in candidates if v > entry * 1.001})
    return above[0] if above else None


# -----------------------------
# Heavy top-down evaluation
# -----------------------------
def _validate_frame(symbol: str, tf: str, d: pd.DataFrame) -> None:
    if not isinstance(d, pd.DataFrame):
        raise TypeError(f"{symbol}:{tf} must be DataFrame")
    if not OHLCV.issubset(d.columns):
        raise ValueError(f"{symbol}:{tf} requires columns {sorted(OHLCV)}")
    if len(d) == 0:
        raise ValueError(f"{symbol}:{tf} empty")


def evaluate(symbol: str, daily: pd.DataFrame, h4: pd.DataFrame, m15: pd.DataFrame, m5: pd.DataFrame,
             cfg: GateConfig = GateConfig()) -> Dict:
    for tf, d in (("1d", daily), ("4h", h4), ("15m", m15), ("5m", m5)):
        _validate_frame(symbol, tf, d)

    D = daily.copy()
    D["ma20"] = sma(D.close, 20)
    D["ma50"] = sma(D.close, 50)
    D["ma100"] = sma(D.close, 100)
    D["ma200"] = sma(D.close, 200)
    D["atr14"] = atr(D)
    ichiD = ichimoku(D)
    last = D.iloc[-1]

    if pd.notna(ichiD.span_a.iloc[-1]) and pd.notna(ichiD.span_b.iloc[-1]):
        cloud_top = float(max(ichiD.span_a.iloc[-1], ichiD.span_b.iloc[-1]))
    else:
        cloud_top = math.nan

    above_200 = bool(pd.notna(last.ma200) and last.close > last.ma200)
    ma200_up = slope_positive(D.ma200, 10)
    cloud_ok = bool(np.isfinite(cloud_top) and last.close > cloud_top)
    structure_ok = rising_structure(D, cfg.swing_window)
    step1 = bool(above_200 and ma200_up and cloud_ok and structure_ok)

    dist20 = (float(last.close) / float(last.ma20) - 1.0) if pd.notna(last.ma20) and last.ma20 > 0 else math.inf
    atrd = float(last.atr14) if pd.notna(last.atr14) and last.atr14 > 0 else math.nan
    atr_dist = ((float(last.close) - float(last.ma20)) / atrd) if pd.notna(last.ma20) and np.isfinite(atrd) else math.inf
    no_chase = bool(dist20 > cfg.no_chase_ma20_pct or atr_dist > cfg.no_chase_atr_mult)

    zone, zone_ok = select_active_support_zone(h4, cfg)

    trig15, meta15 = trigger_on_frame(m15, cfg)
    trig5, meta5 = trigger_on_frame(m5, cfg)
    step3 = bool(trig15 or trig5)

    entry = float(m5.close.iloc[-1])
    atr5s = atr(m5)
    atr5 = float(atr5s.iloc[-1]) if pd.notna(atr5s.iloc[-1]) and atr5s.iloc[-1] > 0 else entry * 0.005
    if zone is not None:
        stop_base = float(zone["low"])
    else:
        stop_base = float(m5.low.tail(min(10, len(m5))).min())
    stop = stop_base - cfg.stop_atr_buffer * atr5
    risk = entry - stop

    resistance = next_structural_resistance(entry, h4, daily, cfg)
    if risk > 0 and resistance is not None:
        rr = (resistance - entry) / risk
    else:
        rr = math.nan
    rr_ok = bool(risk > 0 and np.isfinite(rr) and rr >= cfg.rr_min)

    if not step1:
        state = "REJECT_STEP1"
    elif no_chase:
        state = "NO_CHASE"
    elif zone is None or not zone_ok:
        state = "WATCH_ZONE"
    elif not step3:
        state = "ARMED"
    elif not rr_ok:
        state = "REJECT_RISK"
    else:
        state = "ACTION"

    return {
        "symbol": symbol,
        "state": state,
        "step1_daily": step1,
        "above_200": above_200,
        "ma200_up": ma200_up,
        "cloud_ok": cloud_ok,
        "rising_structure": structure_ok,
        "no_chase": no_chase,
        "dist_ma20_pct": round(dist20 * 100.0, 2) if np.isfinite(dist20) else None,
        "atr_distance_from_ma20": round(atr_dist, 2) if np.isfinite(atr_dist) else None,
        "zone_ok": zone_ok,
        "zone_low": round(float(zone["low"]), 2) if zone else None,
        "zone_high": round(float(zone["high"]), 2) if zone else None,
        "zone_level": round(float(zone["level"]), 2) if zone else None,
        "zone_tags": ",".join(zone.get("tags", [])) if zone else "",
        "step3_trigger": step3,
        "trigger_15m": trig15,
        "trigger_5m": trig5,
        "pa_15m": meta15.get("pa_tag"),
        "pa_5m": meta5.get("pa_tag"),
        "vol_15m": meta15.get("volume_confirm"),
        "vol_5m": meta5.get("volume_confirm"),
        "trendline_15m": meta15.get("trendline_break"),
        "trendline_5m": meta5.get("trendline_break"),
        "entry": round(entry, 2),
        "stop": round(stop, 2),
        "next_resistance": round(resistance, 2) if resistance is not None else None,
        "structural_rr": round(rr, 2) if np.isfinite(rr) else None,
        "rr_ok": rr_ok,
        "target_2r_price": round(entry + cfg.rr_min * risk, 2) if risk > 0 else None,
    }


# -----------------------------
# Episode / novelty separation
# -----------------------------
_STATE_LEVEL = {
    "DATA_ERROR": -5,
    "REJECT_STEP1": 0,
    "NO_CHASE": 0,
    "REJECT_RISK": 0,
    "WATCH_ZONE": 1,
    "ARMED": 2,
    "ACTION": 3,
}


def classify_episode(current: Mapping, prior: Optional[Mapping]) -> str:
    state = str(current.get("state") or "")
    if prior is None:
        return "NEW_DISCOVERY"
    old = str(prior.get("state") or "")
    if old == "ACTION" and state == "ARMED" and current.get("zone_ok") and not current.get("no_chase"):
        return "RE_ARMED"
    if _STATE_LEVEL.get(state, -9) > _STATE_LEVEL.get(old, -9):
        return "NEW_STATE_TRANSITION"
    if state != old and state in {"ACTION", "ARMED"}:
        return "NEW_EPISODE"
    return "PERSISTENT"


def _prior_map(prior_snapshot: Optional[Union[pd.DataFrame, Mapping[str, Mapping]]]) -> Dict[str, Mapping]:
    if prior_snapshot is None:
        return {}
    if isinstance(prior_snapshot, pd.DataFrame):
        if prior_snapshot.empty:
            return {}
        key = "symbol" if "symbol" in prior_snapshot.columns else "code"
        return {str(r[key]): r.to_dict() for _, r in prior_snapshot.iterrows() if pd.notna(r.get(key))}
    return {str(k): v for k, v in prior_snapshot.items()}


def apply_episode_labels(results: pd.DataFrame, prior_snapshot=None) -> pd.DataFrame:
    if results.empty:
        return results.copy()
    prev = _prior_map(prior_snapshot)
    out = results.copy()
    out["episode_class"] = [classify_episode(r.to_dict(), prev.get(str(r["symbol"]))) for _, r in out.iterrows()]
    out["is_new_recommendation"] = out["episode_class"].isin({"NEW_DISCOVERY", "NEW_STATE_TRANSITION", "NEW_EPISODE", "RE_ARMED"})
    return out


# -----------------------------
# Full-master orchestration
# -----------------------------
FrameLoader = Callable[[str], Mapping[str, pd.DataFrame]]




def load_snapshot_csv(path: Union[str, Path]) -> Optional[pd.DataFrame]:
    p = Path(path)
    if not p.exists():
        return None
    try:
        return pd.read_csv(p, dtype={"symbol": str, "code": str})
    except Exception:
        return None


def save_snapshot_csv(results: pd.DataFrame, path: Union[str, Path]) -> None:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    keep = [c for c in (
        "symbol", "name", "state", "episode_class", "zone_ok", "no_chase",
        "step3_trigger", "structural_rr", "entry", "stop", "next_resistance"
    ) if c in results.columns]
    tmp = p.with_suffix(p.suffix + ".tmp")
    results[keep].to_csv(tmp, index=False)
    tmp.replace(p)


def scan_full_master(
    master: pd.DataFrame,
    frame_loader: FrameLoader,
    cfg: GateConfig = GateConfig(),
    prior_snapshot: Optional[Union[pd.DataFrame, Mapping[str, Mapping]]] = None,
    snapshot_path: Optional[Union[str, Path]] = None,
) -> Dict[str, object]:
    """
    ZERO-BASE round.

    Important: this function starts ONLY from `master`. It does not accept an eligible/watch pool.
    Every master row is light-evaluated. Every light-pass row is then heavy-evaluated via frame_loader.
    """
    if prior_snapshot is None and snapshot_path is not None:
        prior_snapshot = load_snapshot_csv(snapshot_path)

    light, rejected, audit = light_scan_full_master(master, cfg)

    heavy_rows: List[Dict] = []
    loader_errors = 0
    key_col = "code" if "code" in light.columns else "symbol"

    for _, r in light.iterrows():
        code = str(r[key_col])
        try:
            frames = frame_loader(code)
            missing = [k for k in ("1d", "4h", "15m", "5m") if k not in frames]
            if missing:
                raise KeyError(f"missing frames: {missing}")
            z = evaluate(code, frames["1d"], frames["4h"], frames["15m"], frames["5m"], cfg)
            z["name"] = r.get("name")
            z["market_cap_100m"] = _num(r.get("market_cap_100m"))
            z["turnover"] = _num(r.get("turnover"))
            z["day_change_pct"] = _num(r.get("change_rate")) if _num(r.get("change_rate")) is not None else _num(r.get("change_pct"))
            heavy_rows.append(z)
        except Exception as exc:
            loader_errors += 1
            heavy_rows.append({
                "symbol": code,
                "name": r.get("name"),
                "state": "DATA_ERROR",
                "error": f"{type(exc).__name__}: {exc}",
            })

    results = pd.DataFrame(heavy_rows)
    results = apply_episode_labels(results, prior_snapshot)

    state_rank = {"ACTION": 0, "ARMED": 1, "WATCH_ZONE": 2, "NO_CHASE": 3, "REJECT_RISK": 4, "REJECT_STEP1": 5, "DATA_ERROR": 9}
    episode_rank = {"RE_ARMED": 0, "NEW_STATE_TRANSITION": 1, "NEW_EPISODE": 2, "NEW_DISCOVERY": 3, "PERSISTENT": 9}
    if not results.empty:
        results["_state_rank"] = results.state.map(state_rank).fillna(8)
        results["_episode_rank"] = results.episode_class.map(episode_rank).fillna(8)
        results = results.sort_values(["_state_rank", "_episode_rank", "symbol"]).drop(columns=["_state_rank", "_episode_rank"])

    if results.empty:
        recommendations = results.copy()
        tracking = results.copy()
    else:
        rec = results[
            results.state.isin(cfg.recommend_states)
            & results.is_new_recommendation.fillna(False)
        ].copy()
        recommendations = rec.head(cfg.max_recommendations)
        tracking = results[
            results.state.isin(cfg.recommend_states)
            & ~results.is_new_recommendation.fillna(False)
        ].head(cfg.max_tracking).copy()

    new_pool_count = int((
        results.state.isin(cfg.recommend_states)
        & results.is_new_recommendation.fillna(False)
    ).sum()) if not results.empty else 0

    audit.update({
        "heavy_attempted_count": int(len(light)),
        "heavy_result_count": int(len(results)),
        "heavy_data_error_count": int(loader_errors),
        "full_round_complete": bool(len(light) == len(results)),
        "new_recommendation_pool_count": new_pool_count,
        "new_recommendation_display_count": int(len(recommendations)),
        "persistent_tracking_count": int(len(tracking)),
        "action_count": int((results.state == "ACTION").sum()) if not results.empty else 0,
        "armed_count": int((results.state == "ARMED").sum()) if not results.empty else 0,
        "watch_count": int((results.state == "WATCH_ZONE").sum()) if not results.empty else 0,
        "data_error_count": int((results.state == "DATA_ERROR").sum()) if not results.empty else 0,
    })

    if snapshot_path is not None:
        save_snapshot_csv(results, snapshot_path)

    return {
        "audit": audit,
        "recommendations": recommendations.reset_index(drop=True),
        "tracking": tracking.reset_index(drop=True),
        "all_results": results.reset_index(drop=True),
        "light_pass": light.reset_index(drop=True),
        "light_rejected": rejected.reset_index(drop=True),
    }


def scan_preloaded_universe(
    master: pd.DataFrame,
    universe: Mapping[str, Mapping[str, pd.DataFrame]],
    cfg: GateConfig = GateConfig(),
    prior_snapshot=None,
    snapshot_path: Optional[Union[str, Path]] = None,
) -> Dict[str, object]:
    def loader(code: str) -> Mapping[str, pd.DataFrame]:
        if code not in universe:
            raise KeyError("OHLCV_NOT_LOADED")
        return universe[code]
    return scan_full_master(master, loader, cfg, prior_snapshot, snapshot_path)


if __name__ == "__main__":
    print("TOPDOWN_ZERO_BASE_FULLSCAN_V2 loaded")
    print("Discovery root: FULL MASTER -> light gate on every row -> heavy top-down evaluation")
    print("Persistent names are tracking-only unless a new episode/state transition or RE-ARM occurs.")
