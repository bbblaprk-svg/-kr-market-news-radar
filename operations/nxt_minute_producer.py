"""Bounded restart-aware backfill runner; no automatic startup and no trade access."""
from __future__ import annotations
import asyncio, json, os, sqlite3, time
from datetime import datetime
from pathlib import Path
from .nxt_minute_bridge import KST, SCHEMA, check_rows, universe, window

CHECKPOINT = """CREATE TABLE IF NOT EXISTS source_attempt (
 day TEXT NOT NULL, first TEXT NOT NULL, last TEXT NOT NULL, code TEXT NOT NULL,
 status TEXT NOT NULL, rows INTEGER NOT NULL, at TEXT NOT NULL,
 PRIMARY KEY(day,first,last,code))
"""
TR = 'FHKST03010230'
PATH = '/uapi/domestic-stock/v1/quotations/inquire-time-dailychartprice'

async def collect(request, db_path, codes, day, first, last, *, budget=20, pause=2.8, deadline=180, clock=lambda:datetime.now(KST), sleep=asyncio.sleep):
    """Persist per symbol, then resume the same window after process restarts.
    Empty success is recorded separately. Failures and changed rows are not silently retried/overwritten.
    """
    if not 1 <= budget <= 600 or not 2.8 <= pause <= 60 or not 1 <= deadline <= 1800:
        raise ValueError('INVALID_BUDGET')
    scope=universe(codes)
    valid=window(day,first,last,clock())
    p=Path(db_path)
    if not p.parent.is_dir():
        raise ValueError('ARCHIVE_DIR_NOT_CONFIGURED')
    # db_path must be an explicitly managed dedicated archive, never the market-price database.
    conn=sqlite3.connect(p,timeout=2)
    result={'universe':len(scope),'requests':0,'stopped':None}
    try:
        conn.execute(SCHEMA.replace('CREATE TABLE ','CREATE TABLE IF NOT EXISTS ',1))
        conn.execute(CHECKPOINT)
        complete={r[0] for r in conn.execute("SELECT code FROM source_attempt WHERE day=? AND first=? AND last=? AND status IN ('COMPLETE','PARTIAL','EMPTY')",(day,first,last))}
        pending=[x for x in codes if x not in complete]
        until=time.monotonic()+deadline
        errors=0
        for code in pending:
            if result['requests']>=budget or time.monotonic()>=until or errors>=4:
                result['stopped']='CONSECUTIVE_ERRORS' if errors>=4 else 'BOUNDED_BATCH';break
            turn=time.monotonic()
            result['requests']+=1
            try:
                x=await asyncio.wait_for(request('GET',PATH,tr_id=TR,params={'FID_COND_MRKT_DIV_CODE':'NX','FID_INPUT_ISCD':code,'FID_INPUT_DATE_1':day,'FID_INPUT_HOUR_1':last,'FID_PW_DATA_INCU_YN':'N','FID_FAKE_TICK_INCU_YN':''}), timeout=min(10,max(.1,until-turn)))
                if not isinstance(x,dict) or str(x.get('rt_cd',''))!='0' or not isinstance(x.get('output2'),list):
                    raise ValueError('UNVERIFIED_KIS_RESPONSE')
                rows=[[code,r['stck_cntg_hour'],*(int(r[k]) for k in ('stck_oprc','stck_hgpr','stck_lwpr','stck_prpr','cntg_vol'))]
                      for r in x['output2'] if r.get('stck_bsop_date')==day and r.get('stck_cntg_hour') in valid]
                check_rows(rows,[code],valid)
                with conn:
                    for code,t,*o in rows:
                        key=('KIS','NX',day,code,t)
                        old=conn.execute('SELECT open,high,low,close,volume FROM validation_bars WHERE provider=? AND venue=? AND day=? AND code=? AND minute=?',key).fetchone()
                        if old is not None and tuple(o)!=old: raise ValueError('BROKER_REVISION_REQUIRES_REVIEW')
                        conn.execute('INSERT OR IGNORE INTO validation_bars VALUES(?,?,?,?,?,?,?,?,?,?)',(*key,*o))
                    status='COMPLETE' if len(rows)==len(valid) else ('PARTIAL' if rows else 'EMPTY')
                    conn.execute('INSERT OR REPLACE INTO source_attempt VALUES(?,?,?,?,?,?,?)',(day,first,last,code,status,len(rows),clock().isoformat()))
                errors=0
            except (ValueError,KeyError,TypeError,TimeoutError,OSError) as e:
                errors+=1
                with conn: conn.execute('INSERT OR REPLACE INTO source_attempt VALUES(?,?,?,?,?,?,?)',(day,first,last,code,'UNVERIFIED',0,clock().isoformat()))
            remaining=max(0,pause-(time.monotonic()-turn))
            if remaining and time.monotonic()+remaining<until:
                await sleep(remaining)
            elif remaining:
                break
        states={}
        for code,status in conn.execute('SELECT code,status FROM source_attempt WHERE day=? AND first=? AND last=?',(day,first,last)):
            if code in scope: states[status]=states.get(status,0)+1
        result['states']=states;result['not_attempted']=len(scope)-sum(states.values())
        return result
    finally:
        conn.close()
