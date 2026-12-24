"""Single fail-closed NXT display projection. Snapshots are discovery evidence, not BUY authority."""
from __future__ import annotations
from datetime import date
from pathlib import Path
import json, os

PROMOTION={"PRIME","ARMED","PRE_EXPLOSION_ARMED","ACTION","BUY"}
BAD={"STALE","REST_STALE","EXPIRED"}
REQUIRED={"MARKET_STATE","NEWS","NO_CHASE","SECURITY_COMMON","CAP_700","RR_GE_2","DATA_FRESH","SIGNAL_FRESH","SESSION","LS_CROSSCHECK","ENTRY_CONFIRM","LANE_SETUP","NXT_INDEPENDENT_SESSION","NXT_IMPULSE_SEEN","NXT_RECOMPRESSION_SEEN","NXT_REACCEL_SEEN","NXT_HIGH_HOLD60_CONFIRMED"}

def snapshot_rows_valid(snap):
    try:
        date.fromisoformat(snap["trade_date"])
        lanes=snap["lanes"]
        if not isinstance(lanes,dict):return False
        for lane,rows in lanes.items():
            if not isinstance(rows,list):return False
            seen=set()
            for r in rows:
                if not isinstance(r,dict) or r.get("market")!="NXT" or r.get("venue")!="NXT":return False
                c=r.get("code")
                if not isinstance(c,str) or len(c)!=6 or not c.isascii() or not c.isalnum() or c in seen:return False
                seen.add(c)
        return True
    except (TypeError,ValueError,KeyError):
        return False

def _approved(row,registry,e,current,active):
    if not active or row.get("proxy_only") is True or row.get("lane")!="NXT_POST_ACCEL_LANE":return False
    if row.get("native_entry_gate_status")!="PASS" or not registry:return False
    if registry.get("market")!="NXT" or registry.get("lane")!=row.get("lane") or registry.get("code")!=row.get("code"):return False
    if registry.get("candidate_lifecycle")!="CONFIRMED_THIS_CYCLE" or registry.get("candidate_stale") is True:return False
    if registry.get("classification")!="PRIME" or registry.get("decision")!="PRIME" or registry.get("data_status")!="READY":return False
    if not e.fresh(registry.get("candidate_seen_at"),current,780) or not e.fresh(registry.get("signal_asof"),current,600):return False
    if not e.fresh(registry.get("price_asof"),current) or registry.get("quote_quality") in BAD or registry.get("timestamp_quality")!="EXCHANGE_TIMESTAMP":return False
    if row.get("classification")=="REJECT" or row.get("no_chase") is True or registry.get("runtime_no_chase") is True or registry.get("runtime_quote_grade")=="STALE":return False
    p=e.number(registry.get("price")); ch=e.number(registry.get("change_pct"))
    if p is None or p<=0 or ch is None or ch>=10:return False
    # A newer observation must not be overwritten by the older approved price.
    src_at=e.dt(row.get("price_asof")); reg_at=e.dt(registry.get("price_asof"))
    if src_at and reg_at and src_at>reg_at:return False
    if registry.get("ls_venue")!="NXT" or registry.get("ls_crosscheck") is not True or not e.fresh(registry.get("ls_asof"),current):return False
    lp=e.number(registry.get("ls_price"))
    if lp is None or lp<=0 or abs(lp/p-1)>.005:return False
    stop=e.number(registry.get("stop_price"));target=e.number(registry.get("target_price"))
    if stop is None or target is None or not 0<stop<p<target or (p-stop)/p>.06 or (target-p)/(p-stop)<2:return False
    g=registry.get("gates") or {}
    return REQUIRED.issubset(g) and all(v=="PASS" for v in g.values())

def project_row(src,registry,e,current,active):
    z=dict(src)
    z["discovery_classification"]=src.get("classification")
    # Snapshot promotion authority and actual trading hours are independent.
    # A partial live snapshot may still have a valid current observation.
    session_open=bool(e.is_snapshot_session(current.date().isoformat()) is True and e.operational_trade_session("NXT",current))
    if registry and registry.get("market")=="NXT" and registry.get("code")==z.get("code") and registry.get("lane")==z.get("lane"):
        rp=e.dt(registry.get("price_asof"));sp=e.dt(z.get("price_asof"))
        if session_open and rp and (not sp or rp>=sp) and e.fresh(registry.get("price_asof"),current) and registry.get("quote_quality") not in BAD and e.number(registry.get("price")) is not None and e.number(registry.get("price"))>0:
            for k in ("price","price_asof","timestamp_quality","quote_quality","price_source","change_pct","volume","turnover","runtime_quote_grade"):
                z[k]=registry.get(k)
            z["price_origin"]="LIVE_QUOTE"
        for k in ("candidate_lifecycle","candidate_seen_at","candidate_miss_count","signal_id","occurrences","first_seen_at"):
            if k in registry:z[k]=registry[k]
    if e.number(z.get("price")) is None or e.number(z.get("price"))<=0:z["price"]=None
    fresh=session_open and e.number(z.get("price")) is not None and e.number(z.get("price"))>0 and e.fresh(z.get("price_asof"),current) and z.get("quote_quality") not in BAD and z.get("price_origin")!="EOD_RETAINED"
    observed_at=e.dt(z.get("price_asof"))
    prior_day=bool(observed_at and observed_at.date()<current.date())
    if not fresh:
        z["quote_quality"]="REST_STALE" if e.number(z.get("price")) is not None else "UNAVAILABLE"
        z["price_origin"]="EOD_RETAINED" if prior_day or not session_open else "STALE_REFERENCE"
    if _approved(src,registry,e,current,active) and fresh:
        z.update(registry)
        z.update(venue="NXT",candidate_pool_group="FOCUS",entry_eligible=True,display_state="ACTION",price_origin="LIVE_QUOTE")
        return z
    explicit_reject=src.get("classification")=="REJECT" or bool(registry and registry.get("classification")=="REJECT" and active and e.fresh(registry.get("candidate_seen_at"),current,780))
    z.update(classification="REJECT" if explicit_reject else "WATCH",decision="PENDING",data_status="PENDING",
             entry_eligible=False,candidate_pool_group="MONITOR",
             display_state="NEXTDAY_WATCH" if prior_day else "DATA_HOLD" if not active or not fresh else "WAIT",
             live_board_state="EOD_RETAINED" if prior_day else "DATA_HOLD" if not active or not fresh else "WATCH",
             candidate_lifecycle="DATA_HOLD" if not active or not fresh else z.get("candidate_lifecycle") or "OBSERVED_UNVERIFIED")
    if registry and active:
        for k in ("news_gate","news_source","news_published_at","foreign_net","institution_net","program_net","ls_crosscheck","ls_asof","ls_venue"):
            if k in registry:z[k]=registry[k]
    z["gate_pending"]=sorted(set(z.get("gate_pending") or [])|{"ENTRY_AUTHORITY_RECONFIRM"})
    gates=dict(z.get("gates") or {})
    gates["ENTRY_AUTHORITY_RECONFIRM"]="PENDING"
    if not fresh:gates["DATA_FRESH"]="PENDING"
    if not active:gates["SESSION"]="PENDING"
    z["gates"]=gates
    return z

def project_board(ops,e,snap,lane,q,lane_rows,session_active):
    now=e.now()
    active=snapshot_active(snap,e,now,session_active)
    registry=read_registry(ops,"NXT")
    discovery=list(lane_rows(snap,lane)) if lane else [r for v in (snap.get("lanes") or {}).values() for r in v]
    keys={(r.get("lane"),r.get("code")) for r in discovery}
    for k,r in registry.items():
        if k not in keys and (lane is None or k[0]==lane or lane=="RS_HANDOFF" and k[0] in ("ASYMMETRIC_RS","CAPITAL_HANDOFF")):
            discovery.append(dict(r,venue="NXT",native_entry_gate_status="PENDING",proxy_only=True))
    rows=[project_row(r,registry.get((r.get("lane"),r.get("code"))),e,now,active) for r in discovery]
    alias_source={"RS_DAILY_DISCOVERY":"ASYMMETRIC_RS","ROTATION_DAILY_PROXY":"CAPITAL_HANDOFF"}.get(lane)
    if alias_source:
        rows=[dict(r,producer_lane=alias_source,reference_alias=True,classification="WATCH" if r.get("classification")!="REJECT" else "REJECT",
                   decision="PENDING",entry_eligible=False) for r in rows]
    focus=[r for r in rows if r["entry_eligible"]]
    monitor=[r for r in rows if not r["entry_eligible"]]
    try:
        limit=max(20,min(300,int((q.get("limit") or ["80"])[0])))
        offset=max(0,int((q.get("offset") or ["0"])[0]))
    except (TypeError,ValueError):limit,offset=80,0
    native=snap.get("native_minute_series") or {}
    evaluated=native.get("evaluated_count")
    # Coverage is never inferred from a non-empty snapshot; unimplemented lane proof remains pending.
    lane_complete=bool(lane=="NXT_POST_ACCEL_LANE" and snapshot_ready(snap,e,now,session_active))
    status="READY" if lane_complete else "PENDING"
    page=(focus+monitor)[offset:offset+limit]
    monitor_page=monitor[offset:offset+limit]
    # BANDWIDTH_GUARD_V1: with no focus rows the page already is the monitor page,
    # so monitor_rows only repeated every row (about 40% of the NXT response).
    duplicate_page=bool(page) and len(page)==len(monitor_page) and [r.get("code") for r in page]==[r.get("code") for r in monitor_page]
    import hashlib
    revision=hashlib.sha256(json.dumps(
        [snap.get("captured_at"),[(r.get("lane"),r.get("code"),r.get("entry_eligible")) for r in focus+monitor]],
        separators=(",",":"),default=str).encode("utf-8")).hexdigest()
    return {"market":"NXT","status":status,"rows":page,"total":len(rows),"offset":offset,
            "limit":limit,"next_offset":offset+len(page) if offset+len(page)<len(rows) else None,
            "page_row_count":len(page),"pool_revision":revision,
            "producer_lane":alias_source or lane,"independent_producer":False if alias_source else None,
            "result_origin":"REFERENCE_ALIAS" if alias_source else "NXT_LANE_PROJECTION",
            "focus_total":len(focus),"monitor_total":len(monitor),"registry_total":len(rows),"monitor_rows":[] if duplicate_page else monitor_page,
            "research_rows":[],"research_total":0,"pool_status":"CURRENT_FOCUS" if focus else "DATA_PENDING" if not lane_complete else "NO_CURRENT_FOCUS",
            "nxt_eod_retained":not active,"nxt_eod_trade_date":snap.get("trade_date"),"nxt_authority_total":snap.get("authority_total"),
            "candidate_refresh_at":snap.get("captured_at"),"state_refresh_at":ops.runtime.get("state_refresh_at"),
            "scan":{"status":status,"complete":lane_complete,"nxt_independent":True,"scan_at":snap.get("captured_at"),
                    "rows_scanned":snap.get("authority_total"),"source_errors":snap.get("source_errors"),"nxt_r8_mode":"LIVE_NXT" if active else "EOD_RETAINED",
                    "authority_membership_complete":snap.get("authority_membership_complete"),"live_quote_complete":snap.get("live_quote_complete"),
                    "live_quote_count":snap.get("live_quote_count"),"native_minute_series":native,
                    "lanes":{lane:{"status":status,"observed":len(rows),"prime":len(focus),"evaluated_scope":evaluated if lane=="NXT_POST_ACCEL_LANE" else None,"universe_complete":lane_complete}}}}


def read_registry(ops,market):
    """Read the persistent registry, not the state-refresh lease subset."""
    try:
        with ops.store.connect() as c:
            rows=c.execute("SELECT lane,code,payload FROM candidates WHERE market=? AND active=1",(market,)).fetchall()
        out={}
        for r in rows:
            z=json.loads(r["payload"])
            if z.get("market")==market and z.get("lane")==r["lane"] and z.get("code")==r["code"]:
                out[(r["lane"],r["code"])]=z
        return out
    except Exception:
        return {}

def snapshot_active(snap,e,current,session_active):
    return bool(isinstance(snap,dict) and session_active(e,current) and snap.get("trade_date")==current.date().isoformat() and snap.get("mode")=="LIVE_NXT" and e.fresh(snap.get("captured_at"),current,780))

def snapshot_ready(snap,e,current,session_active):
    if not snapshot_active(snap,e,current,session_active):return False
    native=snap.get("native_minute_series") or {}
    return bool(snap.get("authority_membership_complete") is True and snap.get("live_quote_complete") is True and native.get("universe_complete") is True and native.get("evaluated_count")==snap.get("authority_total"))

def retain_daily_watch(ops,snap):
    """Persist the last actual daily NXT watch cohort, without claiming final BUY selection."""
    if snap.get("mode")!="LIVE_NXT" or not snapshot_rows_valid(snap):return
    day=snap["trade_date"]
    root=Path(ops.store.path).parent/"nxt_daily_watch"
    root.mkdir(parents=True,exist_ok=True)
    rows=[]
    for r in (snap.get("lanes") or {}).get("NXT_POST_ACCEL_LANE",[]):
        if r.get("classification")=="REJECT":continue
        rows.append({"candidate_id":"NXT:"+day+":"+r["code"],"origin_trade_date":day,"code":r["code"],"name":r.get("name"),
                     "origin_market":"NXT","origin_price":r.get("price"),"origin_price_asof":r.get("price_asof"),
                     "origin_classification":r.get("classification"),"origin_signal_asof":r.get("signal_asof")})
    p=root/(day+".json")
    # A failed/empty partial scan must not replace previously observed candidates.
    if not rows and p.exists() and (snap.get("native_minute_series") or {}).get("universe_complete") is not True:return
    tmp=p.with_suffix(".tmp")
    tmp.write_text(json.dumps({"trade_date":day,"captured_at":snap.get("captured_at"),"selection_status":"WATCH_COHORT_NOT_FINAL_BUY_SELECTION","rows":rows},ensure_ascii=False),encoding="utf-8")
    os.replace(tmp,p)

def nextday_origin(e,current):
    """After NXT close select today's cohort for the NEXT trading session.
    Before close use the previous closed exchange day, never KRX close alone."""
    current=current.astimezone(e.KST)
    today=current.date().isoformat()
    if e.is_snapshot_session(today) is None:return None
    if e.is_snapshot_session(today) is True and current.hour>=20:
        return today
    return e.last_closed_session(current.replace(hour=0,minute=0,second=0,microsecond=0))

def nextday_watch(ops,e,current,retained=None):
    """No cross-venue price replacement; prior cohort fixed, current evidence separate."""
    day=nextday_origin(e,current)
    if not day:
        return {"status":"PENDING","reason":"PREVIOUS_TRADING_DAY_UNVERIFIED","rows":[]}
    try:
        p=Path(ops.store.path).parent/"nxt_daily_watch"/(day+".json")
        cohort=json.loads(p.read_text(encoding="utf-8"))
        if cohort.get("trade_date")!=day:raise ValueError("WRONG_DATE")
    except Exception:
        # Recovery is discovery-only, from same-date validated retained evidence.
        # Never synthesize a final selection, or replace a persisted cohort.
        if not isinstance(retained,dict) or retained.get("trade_date")!=day or not snapshot_rows_valid(retained):
            return {"status":"PENDING","reason":"PREVIOUS_NXT_COHORT_UNAVAILABLE","origin_trade_date":day,"rows":[]}
        at=e.dt(retained.get("captured_at"))
        if not at or at.date().isoformat()!=day or at>current:
            return {"status":"PENDING","reason":"RETAINED_COHORT_CLOCK_UNVERIFIED","origin_trade_date":day,"rows":[]}
        old_rows=[]
        for r in retained.get("lanes",{}).get("NXT_POST_ACCEL_LANE",[]):
            p_at=e.dt(r.get("price_asof"))
            if r.get("classification")=="REJECT" or not p_at or p_at.date().isoformat()!=day or not (15*60+30<=p_at.hour*60+p_at.minute<20*60):continue
            old_rows.append({"candidate_id":"NXT:"+day+":"+r["code"],"origin_trade_date":day,
                "code":r["code"],"name":r.get("name"),"origin_market":"NXT","origin_price":r.get("price"),
                "origin_price_asof":r.get("price_asof"),"origin_classification":r.get("classification"),
                "origin_signal_asof":r.get("signal_asof")})
        if not old_rows:return {"status":"PENDING","reason":"PREVIOUS_NXT_COHORT_UNAVAILABLE","origin_trade_date":day,"rows":[]}
        cohort={"trade_date":day,"captured_at":retained.get("captured_at"),
                "selection_status":"RETAINED_WATCH_NOT_FINAL_BUY_SELECTION","rows":old_rows}
    rows=[]
    registry=read_registry(ops,"KRX")
    for old in cohort.get("rows") or []:
        z=dict(old,decision="WAIT",data_status="PENDING",current_market="KRX",current_price=None,current_price_asof=None)
        matches=[r for (_,c),r in registry.items() if day<current.date().isoformat() and c==old.get("code") and e.fresh(r.get("price_asof"),current) and r.get("timestamp_quality")=="EXCHANGE_TIMESTAMP" and r.get("quote_quality") not in BAD]
        if matches:
            r=max(matches,key=lambda r:e.dt(r.get("price_asof")))
            z.update(current_price=r.get("price"),current_price_asof=r.get("price_asof"))
        # A separately verified final selection and next-day strategy gate are required for BUY.
        rows.append(z)
    return {"status":"PENDING","reason":"EOD_FINAL_SELECTION_AND_NEXTDAY_ENTRY_GATE_REQUIRED",
            "origin_trade_date":day,"captured_at":cohort.get("captured_at"),"selection_status":cohort.get("selection_status"),"rows":rows}
