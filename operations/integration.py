"""Adapters use only existing local objects; never start a broker client or collect bars."""
from .engine import Operations, number, code, dt, stamp, fresh, tri, valid_code, venue
from .candidate_integrity import native_nxt_minute_proven, native_nxt_timestamp
from .trading_calendar import recent_sessions
from pathlib import Path
import json, hashlib, threading, os, sqlite3
from .storage_maintenance import bootstrap_storage, start_periodic_storage_maintenance

class _OperationsUnavailable:
    """Last-resort shell: keep the parent web service alive if Operations cannot start."""
    def __init__(self, errors):
        self.errors=list(errors)
        self.runtime={'status':'PENDING','error':'OPERATIONS_STARTUP_UNAVAILABLE','startup_storage_errors':self.errors}
        self.thread=None
        self.stop=threading.Event()
    def attach(self, **providers):
        return self
    def start(self):
        return None
    def api(self, raw_path):
        return 503, {'status':'PENDING','error':'OPERATIONS_STARTUP_UNAVAILABLE','startup_storage_errors':self.errors}

def _new_operations():
    """Create Operations without allowing SQLite/storage failure to kill the parent web process."""
    preferred=(os.getenv('OPERATIONS_DATA_DIR') or '/data/operations_v9').strip()
    fallback=(os.getenv('OPERATIONS_FALLBACK_DIR') or '/tmp/operations_v9').strip()
    errors=[]
    attempted=set()
    mount=Path(os.getenv('STORAGE_MOUNT_PATH','/data')).resolve()
    def mode_for(raw):
        try:
            Path(raw).resolve().relative_to(mount)
            return 'PERSISTENT'
        except ValueError:
            return 'EPHEMERAL_FALLBACK'
    choices=((preferred, mode_for(preferred)), (fallback, mode_for(fallback)))
    for data_dir, mode in choices:
        if not data_dir or data_dir in attempted:
            continue
        attempted.add(data_dir)
        try:
            ops=Operations(data_dir=data_dir)
            ops.storage_mode=mode
            ops.startup_storage_errors=list(errors)
            return ops
        except (sqlite3.Error,OSError) as exc:
            errors.append(f'{mode}:{type(exc).__name__}:{exc}')
        except Exception as exc:
            errors.append(f'{mode}:{type(exc).__name__}')
    return _OperationsUnavailable(errors)

def attach(app):
    # Run guarded storage recovery before creating the new persistent projection.
    # Exact retired directories are removed only when no configured active path uses them.
    try:
        storage_bootstrap=bootstrap_storage()
    except Exception as exc:
        storage_bootstrap={'status':'PENDING','error':type(exc).__name__}
    ops=_new_operations()
    if isinstance(ops,_OperationsUnavailable):
        ops.runtime['startup_storage_cleanup']=storage_bootstrap
        return ops
    ops.startup_storage_cleanup=storage_bootstrap
    try:
        ops.storage_maintenance_thread=start_periodic_storage_maintenance()
    except Exception:
        ops.storage_maintenance_thread=None
    def alpha(market):
        # Read the venue's native snapshot. No switching of the collector's current venue.
        return app['load_latest_for_venue'](market) or {}
    def native(name):
        obj=app.get(name)
        return obj.latest() if obj else {}
    v17_daily_cache = {}  # symbol => full-bar digest and unchanged native V1.7 result.
    def v17_all(rows,hist,current):
        try:
            import pandas as pd
            from v17_original_ls_bridge import V17
        except ImportError:
            return {'status':'PENDING','error':'V17_MODULE_UNAVAILABLE'}
        if V17 is None:return {'status':'PENDING','error':'V17_ENGINE_UNAVAILABLE'}
        from . import engine as e
        cfg=V17.Config(); result=[]; missing=[]; rejected=[]
        from collections import Counter
        reasons=Counter()
        cutoff=e.last_closed_session(current)
        required=recent_sessions(cutoff,cfg.min_rows) if cutoff else None
        excluded_cap=0
        for r in rows:
            c=code(r); bars=hist.get(c,[])
            if number(r.get('market_cap_100m')) is not None and number(r['market_cap_100m'])<700:
                excluded_cap+=1;continue
            bars=[b for b in bars if cutoff and b['date']<=cutoff]
            reason=('CALENDAR_UNVERIFIED' if not required else
                    'INSUFFICIENT_DEPTH' if len(bars)<cfg.min_rows else
                    'MISSING_REQUIRED_SESSION' if not set(required)<={z['date'] for z in bars} else None)
            if reason:
                missing.append(c);reasons[reason]+=1;continue
            # Hash all of the evaluated bars, not only the last five; historic
            # corrections to older candles must invalidate native V1.7 cache.
            digest=hashlib.blake2b(digest_size=16)
            for bar in bars[-260:]:
                digest.update(repr(tuple(bar.get(k) for k in ('date','open','high','low','close','volume','turnover'))).encode('utf-8'))
            signature=(len(bars), digest.hexdigest())
            prior=v17_daily_cache.get(c)
            if prior and prior[0]==signature:
                z=dict(prior[1])
            else:
                try:
                    # Native V17._read_history emits exactly these six columns.
                    # Its add_indicators uses dropna() on all input columns.
                    # Optional missing turnover must never delete real OHLCV rows.
                    x=pd.DataFrame(bars[-260:],columns=['date','open','high','low','close','volume'])
                    # Cached actual trade dates only. Never append weekend/holiday synthetic bars.
                    x['date']=pd.to_datetime(x['date']).dt.strftime('%Y%m%d')
                    z=dict(V17.analyze_one(x,cfg,c,r.get('name',c)))
                    z['venue']='KRX';z['signal_history_date']=bars[-1]['date']
                    z['signal_reference_date']=bars[-1]['date']
                    z.pop('signal_asof',None)
                    v17_daily_cache[c]=(signature,dict(z))
                except Exception as exc:
                    missing.append(c);reasons['ANALYSIS_'+type(exc).__name__]+=1;continue
            if z.get('status') in (None,'HISTORY_FAIL'):
                missing.append(c);reasons['NATIVE_HISTORY_FAIL']+=1
            elif z.get('status')=='REJECT':rejected.append(c)
            else:
                z['discovery_basis']='COMPLETED_DAILY_REFERENCE_ONLY'
                result.append(z)
        payload={'status':'READY','candidates':result,'generated_at':stamp(current),'universe_complete':bool(rows) and not missing,'history_pending':len(missing),'history_pending_codes':missing,'coverage_status':'PARTIAL_VERIFIED' if missing else 'READY' if rows else 'PENDING','evaluated_codes':[code(r) for r in result]+rejected,'rejected_count':len(rejected),'scope':'ZERO_BASE_ALL_KIS_ROWS_READONLY_V17','input_count':len(rows),'excluded_cap_count':excluded_cap,'history_pending_reasons':dict(reasons),'reference_date':cutoff,'min_rows':cfg.min_rows,'entry_eligible':False}
        ops.v17_daily_reference=payload
        from .result_recovery import save_daily
        ops.v17_daily_reference_storage=save_daily(ops,payload,current)
        return payload
    def nxt(rows,current):
        fn=app.get('_nxt_session_features'); out=[]; pending=0; evaluated=[]
        if not fn:return {'status':'PENDING','rows':[]}
        for r in rows:
            c=code(r)
            # This native function only reads VOLUME_DIRECTION._series; no provider calls.
            if venue(r)!='NXT':pending+=1;continue
            try:
                raw=fn(c,dict(r))
            except Exception:
                pending+=1;continue
            if not isinstance(raw,dict) or not raw.get('nxt_bar_count') or venue(raw) not in (None,'NXT'):
                pending+=1;continue
            f=dict(raw)
            f.update(code=c,venue='NXT',name=r.get('name'),signal_asof=native_nxt_timestamp(f.get('nxt_last_at')))
            span=number(f.get('nxt_span_minutes'));count=number(f.get('nxt_bar_count'))
            enough=native_nxt_minute_proven(f,current)
            reclaim=number(f.get('nxt_reclaim_ratio'));accel=number(f.get('nxt_volume_accel15'));hh=number(f.get('nxt_high_hold60'))
            turn=number(f.get('nxt_turnover_accel15'));positive=number(f.get('nxt_price15_pct'))
            f['reaccel_seen']=bool(reclaim>=.98 and accel>=1.5 and turn>=1.4 and positive>0) if all(x is not None for x in (reclaim,accel,turn,positive)) and enough else None
            f['high_hold60_confirmed']=hh>=.985 if hh is not None and enough else None
            f['price_hold']=f['high_hold60_confirmed']
            axes=[tri(f.get('nxt_impulse_seen')),tri(f.get('nxt_recompression_seen')),f['reaccel_seen'],f['high_hold60_confirmed']]
            verified=enough and all(x is not None for x in axes)
            if verified:evaluated.append(c)
            else:pending+=1
            f['gate_status']='PASS' if verified and all(axes) else 'FAIL' if verified else 'PENDING'
            p=number(r.get('price'));stop=number(f.get('nxt_local_low60'));target=number(f.get('nxt_session_high'))
            f.update(entry_price=p,stop_price=stop,stop_source='NXT_OBSERVED_LOCAL_LOW60' if stop else None,target_price=target if p and target and target>p else None,target_source='NXT_OBSERVED_SESSION_HIGH' if p and target and target>p else None)
            out.append(f)
        return {'status':'READY' if rows and pending==0 else 'PENDING','rows':out,'source_asof':None,'universe_complete':bool(rows) and pending==0,'pending_series':pending,'evaluated_codes':evaluated}
    def news(market,current):
        obj=app.get('NEWS_IMPACT_SIDECAR');out={}
        if obj is None:return {'__meta__':{'status':'PENDING','reason':'SIDECAR_UNAVAILABLE'}}
        try:
            health=obj.health() if hasattr(obj,'health') else {}
            items=obj.history(200).get('rows',[])
            healthy=(health.get('ok') is True) and health.get('bound') is not False
            out['__meta__']={'status':'READY' if healthy else 'PENDING','version':health.get('version'),'checked_at':stamp(current)}
        except Exception as exc:
            return {'__meta__':{'status':'PENDING','reason':type(exc).__name__,'checked_at':stamp(current)}}
        for z in reversed(items):
            c=str(z.get('ticker') or z.get('code') or '')
            # Preserve exact company mapping and original news classification.
            if not valid_code(c):continue
            at=z.get('published_at') or z.get('published_at_kst')
            if not fresh(at,current,86400):continue
            state=z.get('state');meta=z.get('metadata') or {}
            supported=('NEGATIVE_CONFIRMED','OVERHANG','POSITIVE_NEWS_FAILED','PRICED_IN','SELL_THE_NEWS','NEGATIVE_ABSORBED','PASS','CLEAR','POSITIVE_CONFIRMED')
            gate=state if state in supported else meta.get('news_gate')
            if gate not in supported:continue
            out[c]={'news_gate':gate,'news_published_at':at,'news_source':z.get('url') or z.get('source')}
        return out
    from .history_repair import KRXHistoryRepair
    def native_busy():
        state=app.get('STATE') or {}
        lock=app.get('LOCK')
        if lock is None:return bool(state.get('running'))
        with lock:return bool(state.get('running'))
    # A dedicated cache writer, NOT the shared lazy-history engine. Changing its
    # lookback/min-bars would otherwise mutate the native scanner's behavior.
    repair_worker=[None]
    repair_worker_lock=threading.RLock()
    def history_engine(venue):
        if venue!='KRX':raise ValueError('KRX_ONLY_REPAIR')
        with repair_worker_lock:
            if repair_worker[0] is None:
                from 오백종목_섹터에너지_알파하이킨아시_통합_V1_0 import FastHistory500
                ls=app['get_engine']().ls  # share broker session and OAuth, no extra credentials
                worker=FastHistory500(ls,db_path=str(ops.history.path),min_bars=220,lookback_days=520)
                worker.set_venue('KRX','K')
                repair_worker[0]=worker
            return repair_worker[0]
    repair_state=os.getenv('KRX_DAILY_REPAIR_STATE_PATH') or str(ops.store.path.parent/'krx_history_repair_state.json')
    repair=KRXHistoryRepair(ops,history_engine,native_busy,state_path=repair_state)
    ops.attach(alpha=alpha,news=news,v17=lambda:native('V17_ORIGINAL_BRIDGE'),v17_all=v17_all,fullmarket=lambda:native('FULLMARKET_V3_BRIDGE'),nxt=nxt,history_repair_state=repair.snapshot)
    from .v17_native_readout import install_native_readout
    install_native_readout(ops, app)
    from .flow_evidence import install_flow_readout
    install_flow_readout(ops,app)
    # Independent raw completed-daily readout: never rescans on API access.
    from urllib.parse import urlparse, parse_qs
    from .engine import clean
    prior_api=ops.api
    def api_daily_reference(raw_path):
        u=urlparse(raw_path)
        if u.path!='/api/operations/v17-daily-reference':return prior_api(raw_path)
        from .result_recovery import load_daily
        from .engine import now
        raw=getattr(ops,'v17_daily_reference',None)
        retained=load_daily(ops,now())
        restored=not isinstance(raw,dict)
        if restored:raw=retained
        if not isinstance(raw,dict):return 200,{'status':'PENDING','rows':[],'entry_eligible':False,'reference_storage':getattr(ops,'v17_daily_reference_storage','NO_VERIFIED_REFERENCE')}
        q=parse_qs(u.query)
        try:
            offset=max(0,int((q.get('offset') or ['0'])[0]))
            limit=max(1,min(500,int((q.get('limit') or ['100'])[0])))
        except (TypeError,ValueError):return 400,{'error':'INVALID_PAGINATION'}
        rows=raw.get('candidates') or []
        import hashlib, json
        revision=hashlib.sha256(json.dumps([raw.get('generated_at'),raw.get('reference_date'),
            [r.get('code') for r in rows]],separators=(',',':'),default=str).encode('utf-8')).hexdigest()
        expected=(q.get('pool_revision') or [None])[0]
        if expected and expected!=revision:
            return 409,{'error':'BOARD_CHANGED_RESTART_AT_ZERO','market':'KRX'}
        out={k:v for k,v in raw.items() if k not in ('candidates','history_pending_codes','evaluated_codes')}
        out.update(status='REFERENCE_ONLY' if restored else raw['coverage_status'],original_coverage_status=raw['coverage_status'],
                   result_origin='RESTORED_LOCAL_REFERENCE' if restored else 'CURRENT_PROCESS_DAILY_REFERENCE',
                   reference_storage=getattr(ops,'v17_daily_reference_storage','LOCAL_REFERENCE_READ' if retained else 'NO_VERIFIED_REFERENCE'),
                   last_retained_reference=({'generated_at':retained.get('generated_at'),'reference_date':retained.get('reference_date'),'coverage_status':retained.get('coverage_status'),'total':len(retained.get('candidates') or [])} if retained else None),
                   total=len(rows),evaluated_count=len(raw.get('evaluated_codes') or []),
                   rows=[dict(z,decision='PENDING',entry_eligible=False,price_origin='COMPLETED_DAILY_REFERENCE_ONLY') for z in rows[offset:offset+limit]],offset=offset,limit=limit,
                   pool_revision=revision,next_offset=offset+limit if offset+limit<len(rows) else None)
        return 200,clean(out)
    ops.api=api_daily_reference
    from .independent_result_hub import install_hub
    install_hub(ops,app)
    repair.start()  # isolated, session-aware, rate-limited EOD repair; native collectors untouched.
    return ops
