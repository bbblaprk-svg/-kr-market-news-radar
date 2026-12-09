"""Read-only projection of the existing LS program ledger; no broker calls."""
from pathlib import Path
import sqlite3
from contextlib import closing
from urllib.parse import urlparse,parse_qs
from .engine import dt,fresh,operational_trade_session,is_snapshot_session,number,stamp,KST
import threading,time

def read_program(ledger,market,current):
    out={"market":market,"status":"PENDING","foreign_net":None,"institution_net":None,
         "personal_net":None,"investor_flow_status":"UNAVAILABLE_UNVERIFIED_SOURCE",
         "program_status":"UNAVAILABLE","program_rows":[],"program_stock_rank":[]}
    if market not in ("KRX","NXT") or ledger is None:return out
    try:
        path=Path(ledger.db_path).resolve()
        out["storage_mode"]="PERSISTENT_PATH" if path.is_relative_to(Path("/data")) else "EPHEMERAL_OR_UNVERIFIED_PATH"
        with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=2)) as con:
            con.row_factory=sqlite3.Row
            latest=con.execute("SELECT * FROM ls_program_runs WHERE market=? ORDER BY completed_at DESC LIMIT 1",(market,)).fetchone()
            run=con.execute("SELECT * FROM ls_program_runs WHERE market=? AND status='READY' AND market_rows>0 ORDER BY completed_at DESC LIMIT 1",(market,)).fetchone()
            out["latest_attempt"]=dict(latest) if latest else None
            if not run:return out
            out["last_ready"]=dict(run)
            out["program_rows"]=[dict(r) for r in con.execute(
                "SELECT segment,unit,date,time,total_net,total_buy,total_sell,arb_net,nonarb_net FROM ls_program_market WHERE market=? AND run_id=? ORDER BY id LIMIT 1000",(market,run["run_id"]))]
            out["program_stock_rank"]=[dict(r) for r in con.execute(
                "SELECT segment,rank_no,code,name,price,change_pct,net_qty,net_amt FROM ls_program_ranking WHERE market=? AND run_id=? ORDER BY id LIMIT 1000",(market,run["run_id"]))]
        at=dt(run["completed_at"])
        active=bool(at and at.date()==current.date() and is_snapshot_session(current.date().isoformat()) is True and operational_trade_session(market,current) and fresh(run["completed_at"],current,780))
        out.update(status="READY" if active else "REFERENCE_ONLY",program_status="SESSION_RUN_REFERENCE" if active else "EOD_OR_STALE_REFERENCE",
                   source="LS_PROGRAM_T1632_T1636_T1637",authority="AUXILIARY_ONLY",asof=run["completed_at"],
                   policy="NO_FOREIGN_INSTITUTION_INFERENCE__NO_KIS_OVERWRITE__KEEP_LATEST_ATTEMPT_SEPARATE")
    except (OSError,sqlite3.Error,AttributeError,TypeError,ValueError) as exc:
        out["error"]=type(exc).__name__
    return out

def _clock_label(at,market,current):
    """KIS flow source_time is collection time, never an exchange execution clock."""
    t=dt(at)
    if not t or t>current:return "UNVERIFIED_CLOCK"
    if t.date()!=current.date():return "PRIOR_DAY_REFERENCE"
    if is_snapshot_session(current.date().isoformat()) is not True or not operational_trade_session(market,current):
        return "SESSION_CLOSED_REFERENCE"
    return "COLLECTED_REFERENCE" if fresh(at,current,180) else "STALE_REFERENCE"

def project_kis_flow(raw,market,current):
    out={"market":market,"status":"PENDING","market_rows":[],"stock_flow_rank":{},
         "program_investor":{},"personal_net":None,"personal_status":"UNAVAILABLE_TOTAL_MARKET",
         "amount_unit":"SOURCE_NATIVE_UNIT_NOT_RESCALED","quantity_unit":"SOURCE_NATIVE_UNIT_NOT_RESCALED",
         "authority":"KIS_FLOW_LEDGER_SEPARATE_FROM_PRICE_LEDGER",
         "entry_eligible":False,"flow_acceleration":"NOT_COMPUTED_FROM_REQUEST_CLOCK"}
    if not isinstance(raw,dict) or market not in ("KRX","NXT"):return out
    out["producer_status"]=raw.get("status")
    out["last_cycle_at"]=raw.get("last_cycle_at")
    latest=raw.get("latest")
    if not isinstance(latest,dict):return out
    for segment in ("KOSPI","KOSDAQ"):
        r=latest.get(market+":"+segment)
        if not isinstance(r,dict) or r.get("venue")!=market or r.get("market")!=segment:continue
        at=r.get("source_time") or r.get("ts")
        clock=_clock_label(at,market,current)
        if clock=="UNVERIFIED_CLOCK":continue
        investor=market=="KRX" and r.get("source_investor")=="KIS_FHPTJ04030000"
        program=r.get("source_program")=="KIS_FHPPG04600101_"+market
        row={"venue":market,"segment":segment,"collection_asof":at,"clock_quality":clock,
             "investor_source":r.get("source_investor"),"program_source":r.get("source_program"),
             "program_reported_hour":r.get("program_hour"),"personal_net_amt":None,
             "program_status":"REFERENCE_ONLY" if program else "UNAVAILABLE",
             "investor_status":"REFERENCE_ONLY" if investor else "UNAVAILABLE"}
        for prefix,ok in (("foreign",investor),("institution",investor),("program",program)):
            for field in ("sell_qty","buy_qty","net_qty","sell_amt","buy_amt","net_amt"):
                row[prefix+"_"+field]=number(r.get(prefix+"_"+field)) if ok else None
        for field in ("arbitrage_net_amt","nonarb_net_amt"):
            row["program_"+field]=number(r.get("program_"+field)) if program else None
        out["market_rows"].append(row)
    # Ranking endpoint has no venue selector. KRX only; never treat it as full universe.
    rank=raw.get("rankings") or {}
    if market=="KRX" and isinstance(rank,dict) and _clock_label(rank.get("ts"),market,current)!="UNVERIFIED_CLOCK":
        data=rank.get("data") or {}
        if isinstance(data,dict):
            out["stock_flow_rank"]={s:data[s] for s in ("KOSPI","KOSDAQ") if isinstance(data.get(s),dict)}
            out["stock_flow_rank_asof"]=rank.get("ts")
            out["stock_flow_rank_scope"]="BOUNDED_KIS_FHPTJ04400000_RANK_NOT_TOTAL_MARKET"
    prog=raw.get("program_investor") or {}
    if isinstance(prog,dict) and _clock_label(prog.get("ts"),market,current)!="UNVERIFIED_CLOCK":
        data=prog.get("data") or {}
        for segment in ("KOSPI","KOSDAQ"):
            r=data.get(market+":"+segment) if isinstance(data,dict) else None
            if isinstance(r,dict) and r.get("venue")==market and r.get("market")==segment:
                out["program_investor"][segment]=r.get("rows") or []
        out["program_investor_asof"]=prog.get("ts")
        out["program_investor_scope"]="PROGRAM_ONLY_NOT_TOTAL_INVESTOR_FLOW"
    if any(any(r.get(k) is not None for k in ("foreign_net_amt","institution_net_amt","program_net_amt")) for r in out["market_rows"]):
        out["status"]="REFERENCE_ONLY"
    return out

class FlowCache:
    """One bounded shared read of the existing ledger per 60s; no new broker TR."""
    def __init__(self,ops,ttl=60,clock=time.monotonic):
        self.ops=ops;self.ttl=ttl;self.clock=clock;self.lock=threading.Lock()
        self.last_attempt=None;self.raw=None;self.error=None
    def get(self):
        now=self.clock()
        if self.last_attempt is not None and now-self.last_attempt<self.ttl:return self.raw,self.error
        if not self.lock.acquire(False):return self.raw,"FETCH_IN_PROGRESS"
        try:
            now=self.clock()
            if self.last_attempt is not None and now-self.last_attempt<self.ttl:return self.raw,self.error
            self.last_attempt=now
            try:
                data=self.ops.fetch(self.ops.kis+"/api/ledger/flow/latest")
                if not isinstance(data,dict) or not isinstance(data.get("latest"),dict) or not data["latest"]:raise ValueError("INVALID_FLOW_PAYLOAD")
                self.raw=data;self.error=None
            except Exception as exc:self.error=type(exc).__name__
            return self.raw,self.error
        finally:self.lock.release()

def install_flow_readout(ops,app):
    from .engine import now,clean
    old=ops.api
    cache=FlowCache(ops)
    def market_context(market,current):
        # Reuse the API cache: no new broker TR, no venue switching.
        data,error=cache.get()
        kis=project_kis_flow(data,market,current)
        ls=read_program(app.get("LS_PROGRAM_LEDGER"),market,current)
        return {
            "status": "REFERENCE_ONLY" if not error and kis.get("status")=="REFERENCE_ONLY" else "PENDING",
            "market": market, "asof": stamp(current),
            "kis_last_cycle_at": kis.get("last_cycle_at"),
            "kis_market_rows": kis.get("market_rows",[]),
            "kis_rank_asof": kis.get("stock_flow_rank_asof"),
            "kis_fetch_error": error,
            "ls_program_status": ls.get("program_status"),
            "ls_program_asof": ls.get("asof"),
            "ls_program_rows": ls.get("program_rows",[]),
            "personal_status": kis.get("personal_status"),
            "entry_eligible": False,
            "policy": "MARKET_REFERENCE_ONLY_NO_STOCK_FLOW_INFERENCE_NO_BUY_PROMOTION"
        }
    ops.providers["flow_context"]=market_context
    def api(path):
        u=urlparse(path)
        if u.path!="/api/operations/flow-evidence":return old(path)
        market=(parse_qs(u.query).get("market") or ["KRX"])[0]
        if market not in ("KRX","NXT"):return 400,{"error":"INVALID_MARKET"}
        current=now()
        out=read_program(app.get("LS_PROGRAM_LEDGER"),market,current)
        data,error=cache.get()
        out["kis_market_flow"]=project_kis_flow(data,market,current)
        out["kis_market_flow"]["fetch_error"]=error
        if error:out["kis_market_flow"]["cache_reference_only"]=True
        out["response_asof"]=stamp(current)
        return 200,clean(out)
    ops.api=api
