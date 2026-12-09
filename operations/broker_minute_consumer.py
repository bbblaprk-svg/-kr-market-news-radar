"""Isolated consumer for KIS completed bars stored under a verified venue.
Do not splice snapshot-derived bars into this stream or use shadow outputs to trade.
"""
from __future__ import annotations
from dataclasses import dataclass
from datetime import datetime,timedelta
from pathlib import Path
import re,sqlite3
from zoneinfo import ZoneInfo
KST=ZoneInfo("Asia/Seoul")
KIS_VENUE={'KRX':'J','NXT':'NX'}
SESSION_RANGES={'NXT_AFTER':('NXT',(15,30),(20,0)), 'KRX_MAIN':('KRX',(9,0),(15,20))}

@dataclass(frozen=True)
class MinuteBatch:
    status:str
    venue:str
    code:str
    bars:tuple
    expected:int
    missing:tuple=()

def read_batch(db,venue,session,code,asof,*,length=10):
    if session not in SESSION_RANGES or SESSION_RANGES[session][0]!=venue:
        raise ValueError('VENUE_SESSION_MISMATCH')
    if not re.fullmatch(r'[A-Z0-9]{6}',code) or not 5<=length<=60 or asof.utcoffset() is None:
        raise ValueError('BAD_INPUT')
    now=asof.astimezone(KST)
    _,a,b=SESSION_RANGES[session]
    opened=now.replace(hour=a[0],minute=a[1],second=0,microsecond=0)
    ended=now.replace(hour=b[0],minute=b[1],second=0,microsecond=0)
    # Conservative: exclude current minute and the exact session boundary.
    boundary=min(now.replace(second=0,microsecond=0),ended)
    minutes=tuple(boundary-timedelta(minutes=i) for i in range(length,0,-1))
    if now<opened or minutes[0]<opened or now.weekday()>=5:
        return MinuteBatch('SESSION_WARMUP_OR_CLOSED',venue,code,(),length)
    labels=tuple(t.strftime('%H%M%S') for t in minutes)
    try:
        with sqlite3.connect(Path(db).resolve().as_uri()+'?mode=ro',uri=True,timeout=2) as c:
            data=c.execute('SELECT minute,open,high,low,close,volume FROM validation_bars WHERE provider=? AND venue=? AND day=? AND code=? AND minute BETWEEN ? AND ? ORDER BY minute',('KIS',KIS_VENUE[venue],now.strftime('%Y%m%d'),code,labels[0],labels[-1])).fetchall()
    except (sqlite3.Error,OSError):
        return MinuteBatch('ARCHIVE_UNAVAILABLE',venue,code,(),length)
    seen={}
    for label,o,h,l,cl,v in data:
        if label not in labels or label in seen or not all(type(x) is int for x in (o,h,l,cl,v)) or not 0<l<=min(o,cl)<=max(o,cl)<=h or v<=0:
            return MinuteBatch('BAD_OR_DUPLICATE_ROW',venue,code,(),length)
        seen[label]=(o,h,l,cl,v)
    missing=tuple(k for k in labels if k not in seen)
    if missing:
        return MinuteBatch('MISSING_COMPLETED_MINUTES',venue,code,(),length,missing)
    return MinuteBatch('READY_SHADOW',venue,code,tuple((t,*seen[key]) for key,t in zip(labels,minutes)),length)

def shadow_evaluate(batch,engine,series_type,bar_type):
    if batch.status!='READY_SHADOW':
        return {'status':batch.status,'evaluated':False,'input_rows':0,'entry_eligible':False}
    series=series_type()
    series.trade_date=batch.bars[0][0].date().isoformat()
    if series.bars.maxlen is not None and len(batch.bars)>series.bars.maxlen:
        raise ValueError('SERIES_TRUNCATION')
    for row in batch.bars:
        series.bars.append(bar_type(*row))
    signal=engine._evaluate(batch.code,batch.venue,series)
    return {'status':'SHADOW_EVALUATED' if signal is not None else 'ENGINE_WARMUP',
            'evaluated':signal is not None,'input_rows':len(batch.bars),
            'entry_eligible':False,'source':'KIS_COMPLETED_LABELS_NO_SNAPSHOT_FILL'}
