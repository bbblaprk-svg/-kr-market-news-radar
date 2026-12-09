"""Persist completed broker minute rows; no snapshot-to-true-bar conversion."""
from __future__ import annotations
import csv
import json
import re
import sqlite3
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
SCHEMA = """
CREATE TABLE IF NOT EXISTS broker_close1m (
 provider TEXT NOT NULL, venue TEXT NOT NULL, code TEXT NOT NULL,
 broker_minute TEXT NOT NULL, open INTEGER NOT NULL, high INTEGER NOT NULL,
 low INTEGER NOT NULL, close INTEGER NOT NULL, volume INTEGER NOT NULL,
 provider_time_label TEXT NOT NULL, inserted_at TEXT NOT NULL,
 PRIMARY KEY(provider,venue,code,broker_minute)
)
"""
SIGNATURE = ("open", "high", "low", "close", "volume")


def normalize_krx_pilot(rows):
    """Trusted input: KIS t-dailychartprice export with KRX query division J."""
    out = []
    for r in rows:
        day, hm, code = r["trade_date"], r["minute_kst"], r["code"]
        if not re.fullmatch(r"\d{8}", day) or not re.fullmatch(r"\d{4}00", hm) or not re.fullmatch(r"[A-Z0-9]{6}", code):
            raise ValueError("INVALID_KIS_ROW_KEY")
        minute = datetime.strptime(day+hm, "%Y%m%d%H%M%S").replace(tzinfo=KST)
        o,h,l,c,v = (int(r[k]) for k in SIGNATURE)
        if not (0 < l <= min(o,c) <= max(o,c) <= h and v >= 0):
            raise ValueError("INVALID_KIS_OHLCV")
        out.append(("KIS","KRX",code,minute.isoformat(),o,h,l,c,v,"KIS_REPORTED_MINUTE_BOUNDARY_UNVERIFIED"))
    return out


def insert(db, rows, now):
    if now.tzinfo is None:
        raise ValueError("UTC_OFFSET_REQUIRED")
    seen = set()
    for r in rows:
        key = tuple(r[:4])
        if key in seen:
            raise ValueError("DUPLICATE_INPUT_BAR")
        seen.add(key)
        if datetime.fromisoformat(r[3]) + timedelta(minutes=1) > now:
            raise ValueError("BAR_STILL_OPEN")
    with sqlite3.connect(db) as c:
        c.execute(SCHEMA)
        for r in rows:
            old = c.execute("SELECT provider,venue,code,broker_minute,open,high,low,close,volume,provider_time_label FROM broker_close1m WHERE provider=? AND venue=? AND code=? AND broker_minute=?",r[:4]).fetchone()
            if old is not None and old != tuple(r):
                raise ValueError("BROKER_REVISION_CONFLICT_NO_OVERWRITE")
            c.execute("INSERT OR IGNORE INTO broker_close1m VALUES(?,?,?,?,?,?,?,?,?,?,?)",(*r,now.isoformat()))


def read_back(db, expected):
    from pathlib import Path
    with sqlite3.connect(Path(db).resolve().as_uri()+"?mode=ro", uri=True) as c:
        rows = {key:c.execute("SELECT provider,venue,code,broker_minute,open,high,low,close,volume,provider_time_label FROM broker_close1m WHERE provider=? AND venue=? AND code=? AND broker_minute=?",key).fetchone()
                for key in {tuple(r[:4]) for r in expected}}
    if len(rows) != len(expected) or any(rows[tuple(r[:4])] != tuple(r) for r in expected):
        raise ValueError("PERSISTED_RECHECK_MISMATCH")
    return rows


def main():
    import argparse
    p=argparse.ArgumentParser()
    p.add_argument("kis_krx_export")
    p.add_argument("db")
    args=p.parse_args()
    with open(args.kis_krx_export, newline="", encoding="utf-8-sig") as f:
        rows=normalize_krx_pilot(csv.DictReader(f))
    insert(args.db,rows,datetime.now(KST))
    saved=read_back(args.db,rows)
    counts={}
    for r in saved.values():
        key=(r[2],r[3][:10])
        n, v=counts.get(key,(0,0))
        counts[key]=(n+1,v+r[8])
    print(json.dumps({"exact_ohlcv_readback":len(saved),"breakdown":[[k[0],k[1],*x] for k,x in sorted(counts.items())],"venue":"KRX","label":"BROKER_REPORTED_BOUNDARY_UNVERIFIED"},ensure_ascii=False))


if __name__=="__main__":
    main()
