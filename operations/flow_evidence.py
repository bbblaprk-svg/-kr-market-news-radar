"""Read-only projection of the existing LS program ledger; no broker calls."""
from pathlib import Path
import sqlite3
from contextlib import closing
from urllib.parse import urlparse,parse_qs
from .engine import dt,fresh,operational_trade_session

def read_program(ledger,market,current):
    out={"market":market,"status":"PENDING","foreign_net":None,"institution_net":None,
         "personal_net":None,"investor_flow_status":"UNAVAILABLE_UNVERIFIED_SOURCE",
         "program_status":"UNAVAILABLE","program_rows":[],"program_stock_rank":[]}
    if market not in ("KRX","NXT") or ledger is None:return out
    try:
        path=Path(ledger.db_path).resolve()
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
        active=bool(at and at.date()==current.date() and operational_trade_session(market,current) and fresh(run["completed_at"],current,780))
        out.update(status="READY" if active else "REFERENCE_ONLY",program_status="SESSION_RUN_REFERENCE" if active else "EOD_OR_STALE_REFERENCE",
                   source="LS_PROGRAM_T1632_T1636_T1637",authority="AUXILIARY_ONLY",asof=run["completed_at"],
                   policy="NO_FOREIGN_INSTITUTION_INFERENCE__NO_KIS_OVERWRITE__KEEP_LATEST_ATTEMPT_SEPARATE")
    except (OSError,sqlite3.Error,AttributeError,TypeError,ValueError) as exc:
        out["error"]=type(exc).__name__
    return out

def install_flow_readout(ops,app):
    from .engine import now,clean
    old=ops.api
    def api(path):
        u=urlparse(path)
        if u.path!="/api/operations/flow-evidence":return old(path)
        market=(parse_qs(u.query).get("market") or ["KRX"])[0]
        if market not in ("KRX","NXT"):return 400,{"error":"INVALID_MARKET"}
        return 200,clean(read_program(app.get("LS_PROGRAM_LEDGER"),market,now()))
    ops.api=api
