"""Small read-only index of independent producer results; never invokes a scan."""
from urllib.parse import urlparse,parse_qs
from .engine import clean,now,stamp,venue,dt,operational_trade_session,is_snapshot_session
from .result_recovery import recovered_cycle

KRX_LANES=("V17_ACTION_PRE","ASYMMETRIC_RS","CAPITAL_HANDOFF","HVTB_V1_6","RE_EXPLOSION_25","RS_DAILY_DISCOVERY","ROTATION_DAILY_PROXY","LIMIT_ATTACK")
NXT_LANES=("NXT_POST_ACCEL_LANE","LIMIT_ATTACK","HVTB_V1_6","ASYMMETRIC_RS","CAPITAL_HANDOFF")

def manifest(ops,app,market,current):
    runtime=getattr(ops,"runtime",{}) or {}
    meta=(runtime.get("markets") or {}).get(market) or {}
    # Runtime is a pointer snapshot, not a claim that all producers share a cycle.
    status=meta.get("status","PENDING")
    recovered=recovered_cycle(ops,market,current) if not dt(meta.get("scan_at")) else None
    historical=(recovered or {}).get("metadata",{})
    active=bool(is_snapshot_session(current.date().isoformat()) is True and operational_trade_session(market,current))
    try:alpha=app["load_latest_for_venue"](market) or {}
    except Exception:alpha={}
    alpha=alpha if isinstance(alpha,dict) and venue(alpha)==market else {}
    at=alpha.get("timestamp_kst") or alpha.get("generated_at") or alpha.get("updated_at")
    if not dt(at) or dt(at)>current:alpha={}
    lanes=KRX_LANES if market=="KRX" else NXT_LANES
    sources={l:{"path":"/api/operations/board?market="+market+"&lane="+l+"&limit=100&offset=0",
                "producer_meta":(meta.get("lanes") or {}).get(l),
                "historical_producer_meta":(historical.get("lanes") or {}).get(l),
                "coverage":"CHECK_SOURCE_TOTAL_AND_PAGE_ALL_ROWS"} for l in lanes}
    if market=="KRX":
        sources.update(V17_NATIVE={"path":"/api/operations/v17-native"},
                       V17_DAILY_REFERENCE={"path":"/api/operations/v17-daily-reference?limit=100&offset=0"},
                       TOPDOWN={"path":"/api/operations/topdown/status","read":"CURRENT_PARTIAL_AND_LAST_GOOD_SEPARATE"})
    else:sources["NXT_NEXTDAY"]={"path":"/api/operations/nxt-nextday"}
    return {"version":"INDEPENDENT_ENGINE_RESULT_HUB_V1","market":market,"status":"INDEX_READY",
            "engine_status":status,"generated_at":stamp(current),"session_active":active,
            "engine_scan_at":meta.get("scan_at") or runtime.get("scan_at"),
            "state_refresh_at":runtime.get("state_refresh_at"),
            "last_recorded_cycle":recovered,
            "runtime_recovery_status":"REFERENCE_ONLY" if recovered else "CURRENT_RUNTIME_PRESENT" if dt(meta.get("scan_at")) else "NO_VERIFIED_CYCLE",
            "data_quality":{k:meta.get(k) for k in ("rows_scanned","source_errors","history_ready_symbols","history_stale_symbols","history_expected_date")},
            "sector_reference":{"asof":at if alpha else None,"source":"LS_ALPHA500_VENUE_SNAPSHOT",
                 "status":"REFERENCE_ONLY" if alpha else "PENDING","rows":alpha.get("sector_energy") or []},
            "sources":sources,"flow_path":"/api/operations/flow-evidence?market="+market,
            "price_ledger":ops.kis+"/api/ledger/live/rows?market="+market+"&limit=300&offset=0",
            "coverage_policy":"INDEPENDENT_SOURCE_TIMES_NO_AGGREGATE_RANK_NO_RECALCULATION_NO_TRUNCATION_AT_SOURCE",
            "unsupported_lanes":"PIVOT_ORB_NOT_ASSERTED_WITHOUT_VERIFIED_RESULT_ROUTE",
            "entry_eligible":False}

def install_hub(ops,app):
    previous=ops.api
    def api(raw):
        u=urlparse(raw)
        if u.path!="/api/operations/engine-results":return previous(raw)
        market=(parse_qs(u.query).get("market") or ["KRX"])[0]
        if market not in ("KRX","NXT"):return 400,{"error":"INVALID_MARKET"}
        return 200,clean(manifest(ops,app,market,now()))
    ops.api=api
