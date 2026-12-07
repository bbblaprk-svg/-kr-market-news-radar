"""Single fail-closed NXT display projection. Snapshots are discovery evidence, not BUY authority."""
from __future__ import annotations
from datetime import date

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
    if registry.get("runtime_no_chase") is True or registry.get("runtime_quote_grade")=="STALE":return False
    p=e.number(registry.get("price")); ch=e.number(registry.get("change_pct"))
    if p is None or p<=0 or ch is None or ch>=10:return False
    g=registry.get("gates") or {}
    return REQUIRED.issubset(g) and all(v=="PASS" for v in g.values())

def project_row(src,registry,e,current,active):
    z=dict(src)
    z["discovery_classification"]=src.get("classification")
    if registry and registry.get("market")=="NXT" and registry.get("code")==z.get("code"):
        rp=e.dt(registry.get("price_asof"));sp=e.dt(z.get("price_asof"))
        if rp and (not sp or rp>=sp) and e.fresh(registry.get("price_asof"),current) and active:
            for k in ("price","price_asof","timestamp_quality","quote_quality","price_source","change_pct","volume","turnover","runtime_quote_grade"):
                z[k]=registry.get(k)
            z["price_origin"]="LIVE_QUOTE"
        for k in ("candidate_lifecycle","candidate_seen_at","candidate_miss_count","signal_id","occurrences","first_seen_at"):
            if k in registry:z[k]=registry[k]
    fresh=e.fresh(z.get("price_asof"),current) and z.get("quote_quality") not in BAD and z.get("price_origin")!="EOD_RETAINED"
    if not active or not fresh:
        z["quote_quality"]="REST_STALE" if e.number(z.get("price")) is not None else "UNAVAILABLE"
        z["price_origin"]="EOD_RETAINED" if not active else "STALE_REFERENCE"
    if _approved(src,registry,e,current,active) and fresh:
        z.update(registry)
        z.update(venue="NXT",candidate_pool_group="FOCUS",entry_eligible=True,display_state="ACTION",price_origin="LIVE_QUOTE")
        return z
    explicit_reject=src.get("classification")=="REJECT" or bool(registry and registry.get("classification")=="REJECT")
    z.update(classification="REJECT" if explicit_reject else "WATCH",decision="PENDING",data_status="PENDING",
             entry_eligible=False,candidate_pool_group="MONITOR",
             display_state="NEXTDAY_WATCH" if not active else "DATA_HOLD" if not fresh else "WAIT",
             live_board_state="EOD_RETAINED" if not active else "DATA_HOLD" if not fresh else "WATCH",
             candidate_lifecycle="DATA_HOLD" if not active or not fresh else z.get("candidate_lifecycle") or "OBSERVED_UNVERIFIED")
    z["gate_pending"]=sorted(set(z.get("gate_pending") or [])|{"ENTRY_AUTHORITY_RECONFIRM"})
    gates=dict(z.get("gates") or {})
    gates["ENTRY_AUTHORITY_RECONFIRM"]="PENDING"
    if not active or not fresh:gates["DATA_FRESH"]="PENDING"
    if not active:gates["SESSION"]="PENDING"
    z["gates"]=gates
    return z

def project_board(ops,e,snap,lane,q,lane_rows,session_active):
    now=e.now()
    active=bool(session_active(e,now) and snap.get("trade_date")==now.date().isoformat() and snap.get("mode")=="LIVE_NXT" and e.fresh(snap.get("captured_at"),now,780))
    try:
        registry={(r.get("lane"),r.get("code")):r for _,r in ops.store.active_payloads("NXT",None,10000) if isinstance(r,dict) and r.get("market")=="NXT"}
    except Exception:
        registry={}
    rows=[project_row(r,registry.get((r.get("lane"),r.get("code"))),e,now,active) for r in lane_rows(snap,lane)]
    focus=[r for r in rows if r["entry_eligible"]]
    monitor=[r for r in rows if not r["entry_eligible"]]
    try:
        limit=max(20,min(10000,int((q.get("limit") or ["80"])[0])))
        offset=max(0,int((q.get("offset") or ["0"])[0]))
    except (TypeError,ValueError):limit,offset=80,0
    native=snap.get("native_minute_series") or {}
    evaluated=native.get("evaluated_count")
    # Coverage is never inferred from a non-empty snapshot; unimplemented lane proof remains pending.
    lane_complete=bool(lane=="NXT_POST_ACCEL_LANE" and active and snap.get("live_quote_complete") is True and native.get("universe_complete") is True and evaluated==snap.get("authority_total"))
    status="READY" if lane_complete else "PENDING"
    return {"market":"NXT","status":status,"rows":(focus+monitor)[offset:offset+limit],"total":len(rows),"offset":offset,
            "focus_total":len(focus),"monitor_total":len(monitor),"registry_total":len(rows),"monitor_rows":monitor[offset:offset+limit],
            "research_rows":[],"research_total":0,"pool_status":"CURRENT_FOCUS" if focus else "DATA_PENDING" if not lane_complete else "NO_CURRENT_FOCUS",
            "nxt_eod_retained":not active,"nxt_eod_trade_date":snap.get("trade_date"),"nxt_authority_total":snap.get("authority_total"),
            "candidate_refresh_at":snap.get("captured_at"),"state_refresh_at":ops.runtime.get("state_refresh_at"),
            "scan":{"status":status,"complete":lane_complete,"nxt_independent":True,"scan_at":snap.get("captured_at"),
                    "rows_scanned":snap.get("authority_total"),"source_errors":snap.get("source_errors"),"nxt_r8_mode":"LIVE_NXT" if active else "EOD_RETAINED",
                    "authority_membership_complete":snap.get("authority_membership_complete"),"live_quote_complete":snap.get("live_quote_complete"),
                    "live_quote_count":snap.get("live_quote_count"),"native_minute_series":native,
                    "lanes":{lane:{"status":status,"observed":len(rows),"prime":len(focus),"evaluated_scope":evaluated if lane=="NXT_POST_ACCEL_LANE" else None,"universe_complete":lane_complete}}}}
