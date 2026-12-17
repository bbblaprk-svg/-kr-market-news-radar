"""R12 memory cap for the price/volume independent radar bridge (512MB instance).

`거래량가속_완만상승_LS브리지_V2.py` keeps one `_Series` per (venue, symbol) for
every symbol in the 500-595 code sector live pool (both venues, ~1,095 series)
and appends one `MinuteBar` dataclass per minute per symbol. Measured locally
(595 symbols x 240 minutes): +38MB RSS with plain dataclasses and max_bars=480.

Changes (no scoring/decision formula is touched -- `_steady_features` already
only reads `bars[-240:]`, `_volume_features` reads the last 9 bars and
`_price_features` the last 8):

1. `MinuteBar` and `Signal` become slotted dataclasses (`@dataclass(slots=True)`):
   each instance drops its per-object __dict__. `dataclasses.asdict()` and
   `__dataclass_fields__` are unchanged under slots.
2. Default `max_bars` 480 -> 240 (max window any feature reads is 240).
3. `ingest_many()` prunes series whose trade_date is not today once the series
   count exceeds VOLUME_DIRECTION_MAX_SERIES (default 1200), so series from a
   previous day cannot pile up across days.
"""
from __future__ import annotations

import sys
from pathlib import Path

MARKER = "VOLUME_BRIDGE_MEMCAP_R12"

MINUTEBAR_BEFORE = "@dataclass\nclass MinuteBar:\n"
MINUTEBAR_AFTER = "# VOLUME_BRIDGE_MEMCAP_R12\n@dataclass(slots=True)\nclass MinuteBar:\n"
SIGNAL_BEFORE = "@dataclass\nclass Signal:\n"
SIGNAL_AFTER = "@dataclass(slots=True)\nclass Signal:\n"

SERIES_INIT_BEFORE = "    def __init__(self, max_bars: int = 480):\n        self.trade_date: Optional[str] = None\n"
SERIES_INIT_AFTER = "    def __init__(self, max_bars: int = 240):\n        self.trade_date: Optional[str] = None\n"
BRIDGE_INIT_BEFORE = "    def __init__(self, max_bars: int = 480):\n        self._lock = threading.RLock()\n"
BRIDGE_INIT_AFTER = "    def __init__(self, max_bars: int = 240):\n        self._lock = threading.RLock()\n"

INGEST_BEFORE = """    def ingest_many(self, qmap: Dict[str, Dict[str, Any]], source: str, venue: str, now: Optional[datetime] = None) -> int:
        n = 0
        for code, q in (qmap or {}).items():
            if self.on_quote(code, q, source, venue, now=now) is not None:
                n += 1
        return n
"""

INGEST_AFTER = """    def ingest_many(self, qmap: Dict[str, Dict[str, Any]], source: str, venue: str, now: Optional[datetime] = None) -> int:
        n = 0
        for code, q in (qmap or {}).items():
            if self.on_quote(code, q, source, venue, now=now) is not None:
                n += 1
        self._prune_series(now)
        return n

    def _prune_series(self, now: Optional[datetime] = None) -> int:
        \"\"\"VOLUME_BRIDGE_MEMCAP_R12: bound series kept in memory on the 512MB instance.\"\"\"
        cap = max(200, int(os.getenv("VOLUME_DIRECTION_MAX_SERIES", "1200")))
        if len(self._series) <= cap:
            return 0
        today = (now or datetime.now(KST)).strftime("%Y-%m-%d")
        removed = 0
        with self._lock:
            for key in [k for k, s in self._series.items() if str(s.trade_date or "") != today]:
                if len(self._series) <= cap:
                    break
                self._series.pop(key, None)
                self._signals.pop(key, None)
                removed += 1
        return removed
"""


def apply(path: str | Path) -> str:
    target = Path(path)
    source = target.read_text(encoding="utf-8")
    if MARKER in source:
        compile(source, str(target), "exec")
        return "VOLUME_BRIDGE_MEMCAP_R12_ALREADY_APPLIED"
    for name, before, after in (
        ("minutebar", MINUTEBAR_BEFORE, MINUTEBAR_AFTER),
        ("signal", SIGNAL_BEFORE, SIGNAL_AFTER),
        ("series_init", SERIES_INIT_BEFORE, SERIES_INIT_AFTER),
        ("bridge_init", BRIDGE_INIT_BEFORE, BRIDGE_INIT_AFTER),
        ("ingest_many", INGEST_BEFORE, INGEST_AFTER),
    ):
        if source.count(before) != 1:
            raise RuntimeError(f"VOLUME_BRIDGE_MEMCAP_R12_ANCHOR_MISMATCH:{name}:{source.count(before)}")
        source = source.replace(before, after, 1)
    compile(source, str(target), "exec")
    target.write_text(source, encoding="utf-8")
    return "VOLUME_BRIDGE_MEMCAP_R12_APPLIED"


def selftest(path: str | Path) -> str:
    source = Path(path).read_text(encoding="utf-8")
    for token in (MARKER, "@dataclass(slots=True)\nclass MinuteBar:", "@dataclass(slots=True)\nclass Signal:",
                  "def __init__(self, max_bars: int = 240):", "def _prune_series(", "self._prune_series(now)"):
        if token not in source:
            raise RuntimeError(f"VOLUME_BRIDGE_MEMCAP_SELFTEST_TOKEN_MISSING:{token}")
    if "@dataclass\nclass MinuteBar:" in source or "max_bars: int = 480" in source:
        raise RuntimeError("VOLUME_BRIDGE_MEMCAP_SELFTEST_OLD_DEFAULT_STILL_PRESENT")
    return "VOLUME_BRIDGE_MEMCAP_R12_SELFTEST_PASS"


if __name__ == "__main__":
    if len(sys.argv) < 2:
        raise SystemExit("usage: volume_bridge_memcap_r12.py /app/거래량가속_완만상승_LS브리지_V2.py [--selftest]")
    print(apply(sys.argv[1]))
    if "--selftest" in sys.argv:
        print(selftest(sys.argv[1]))
