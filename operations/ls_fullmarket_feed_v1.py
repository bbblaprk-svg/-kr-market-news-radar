"""Read-only, bounded LS full-market quote feed. No trading or new broker client.
Default active venue follows the deployed session router. REST observations are
request-clock evidence, never exchange ticks. KIS remains the membership authority.
"""
from __future__ import annotations
import ast
import functools
import logging
import math
import os
import re
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlparse
from urllib.request import Request, urlopen
import json

LOG = logging.getLogger('ls_fullmarket_feed')
VERSION = 'LS_FULLMARKET_FEED_V1'
CODE = re.compile(r'[0-9A-Z]{6}', re.ASCII)
NUM = re.compile(r'[0-9]{6}', re.ASCII)
MARKETS = ('KRX', 'NXT')
FIELDS = ('price','diff','drate','change','volume','value','open','high','low','cpower','chetime','shcode','ex_shcode','exchname','exchgubun')


def finite_positive(v):
    try:
        return math.isfinite(float(v)) and float(v)>0
    except (ValueError, TypeError, OverflowError):
        return False


def iso():
    return datetime.now(timezone.utc).isoformat()


def code_of(v):
    s = str(v or '').strip().upper()
    return s if CODE.fullmatch(s) and s != '000000' else None


def market_tag(env, now=None):
    info = env['market_session_now']() if now is None else env['market_session_now'](now)
    if not info.get('scan_allowed') or info.get('venue') not in MARKETS:
        return None
    if now is None:
        # The app's clock is KST. Derive trading date from its actual clock.
        now = datetime.fromisoformat(env['now_kst_iso']())
    return (now.date().isoformat(), info['venue'], str(info['session']))


def membership(payload, venue):
    if payload.get('market') not in (None, venue):
        raise ValueError('KIS_MARKET_MISMATCH')
    rows = payload.get('rows')
    total = payload.get('total')
    if not isinstance(rows,list) or not isinstance(total,int) or total <= 0 or len(rows)!=total:
        raise ValueError('KIS_UNIVERSE_INCOMPLETE')
    result = {}
    for r in rows:
        c = code_of(r.get('code'))
        if not c or c in result or r.get('market')!=venue or r.get('market_division')!={'KRX':'J','NXT':'NX'}[venue]:
            raise ValueError('KIS_UNIVERSE_IDENTITY_INVALID')
        result[c] = str(r.get('name') or c)
    return result


def load_members(venue):
    # Public, read-only, non-broker request. No secrets. Exactly one page.
    base=os.getenv('LS_FULLMARKET_KIS_BASE','https://quant-signal-v3-7-51-clean2.onrender.com').rstrip('/')
    url=base+'/api/ledger/live/rows?'+urlencode({'market':venue,'offset':0,'limit':5000})
    with urlopen(Request(url,headers={'Accept':'application/json','User-Agent':VERSION}),timeout=12) as r:
        return membership(json.loads(r.read(16_000_000)),venue)


def parse_quotes(data, venue, codes):
    """Explicit request market, exact KRX codes; single-symbol NXT request binding.
    Do not use the position of an output row to identify a KRX response.
    """
    if not codes or len(codes)!=len(set(codes)) or not all(NUM.fullmatch(c) for c in codes):
        raise ValueError('INVALID_REQUEST_CODES')
    if str(data.get('rsp_cd') or '') not in ('','0','0000','00000'):
        raise ValueError('LS_TR_RESPONSE_'+str(data['rsp_cd'])[:12])
    if venue=='KRX':
        if len(codes)>50: raise ValueError('KRX_BATCH_LIMIT')
        rows=data.get('t8407OutBlock1') or []
    elif venue=='NXT':
        if len(codes)!=1: raise ValueError('NXT_SINGLE_ONLY')
        rows=[data.get('t8450OutBlock') or {}]
    else: raise ValueError('INVALID_VENUE')
    out={}; seen=set(); duplicate=set()
    expected=set(codes)
    for r in rows:
        if not isinstance(r,dict): continue
        raw=r.get('shcode') or r.get('ex_shcode')
        c=code_of(raw)
        if venue=='NXT' and raw is not None and str(raw).strip().startswith('N'):
            c=code_of(str(raw).strip()[1:])
        if venue=='NXT' and not raw: c=codes[0]
        if c not in expected: continue
        if c in seen: duplicate.add(c)
        seen.add(c)
        ev=str(r.get('exchname') or r.get('exchgubun') or '').strip().upper()
        allowed={'KRX':{'K','KRX','한국거래소'},'NXT':{'N','NXT','넥스트레이드'}}[venue]
        if ev and ev not in allowed: continue
        if not finite_positive(r.get('price')): continue
        out[c]={**r,'shcode':c}
    for c in duplicate: out.pop(c,None)
    return out


class Feed:
    def __init__(self, env, members=load_members):
        self.env=env; self.members=members
        self.lock=threading.RLock(); self.io=threading.Lock()
        self.waiting=0; self.cache={}; self.universes={}; self.status={}
        self.started=False; self.fg_calls=0; self.reused=0; self.bg_calls=0
        self.fg_ttl=2.0; self.bg_ttl=8.0
        self.bg_wait_since=None; self.bg_requested=0; self.bg_returned=0
        self.refresh_seconds=300; self.cooldown_until=0.0
        self.cycle_target={'KRX':45,'NXT':120} # target, not promised freshness

    def get(self, tag, code, ttl):
        row=self.cache.get((tag,code))
        if row and 0<=time.monotonic()-row['mono']<=ttl: return row
        return None

    def put(self, tag, code, q, stamp, received, source):
        if tag!=market_tag(self.env) or not finite_positive(q.get('price')): return
        key=(tag,code)
        prev=self.cache.get(key)
        if prev and prev['request_at']>stamp: return
        # Age is measured from request start, not the later response or cache read.
        elapsed=(datetime.now(timezone.utc)-datetime.fromisoformat(stamp)).total_seconds()
        if not 0<=elapsed<=300: return
        self.cache[key]={'q':dict(q),'request_at':stamp,'received_at':received,'mono':time.monotonic()-elapsed,'source':source}

    def fetch(self, ls, venue, codes):
        if venue=='KRX':
            tr='t8407'; body={'t8407InBlock':{'nrec':len(codes),'shcode':''.join(codes)}}
        else:
            tr='t8450'; body={'t8450InBlock':{'shcode':codes[0],'exchgubun':'N'}}
        at=iso(); r=ls._post_tr('/stock/market-data',tr,body)
        return parse_quotes(r.json(),venue,codes),at,iso(),tr

    def background_batch(self, ls, tag, codes):
        # Yield to legacy calls, but allow one background batch after waiting
        # so a continuous foreground scan does not permanently starve the feed.
        with self.lock:
            now=time.monotonic()
            if self.bg_wait_since is None: self.bg_wait_since=now
            due=now-self.bg_wait_since>=3
            if self.waiting and not due: return False
        acquired=self.io.acquire(timeout=.25) if due else self.io.acquire(blocking=False)
        if not acquired: return False
        try:
            with self.lock:
                if self.waiting and not due: return False
                self.bg_wait_since=None
                missing=[c for c in codes if not self.get(tag,c,self.bg_ttl)]
            if not missing: return True
            if tag!=market_tag(self.env): return False
            with self.lock:
                self.bg_calls+=1; self.bg_requested+=len(missing)
            q,at,received,tr=self.fetch(ls,tag[1],missing)
            with self.lock:
                self.bg_returned+=len(q)
                for c,v in q.items(): self.put(tag,c,v,at,received,'LS_REST:'+tr)
            return True
        finally: self.io.release()

    def foreground(self, original, obj, codes):
        # Preserve legacy method outside the current active session or on another client.
        tag=market_tag(self.env); engine=self.env.get('ENGINE')
        venue=str(getattr(obj,'venue',''))
        if not tag or tag[1]!=venue or getattr(obj,'ls',None) is not getattr(engine,'ls',None):
            return original(obj,codes)
        requested=list(dict.fromkeys(str(c).zfill(6) for c in codes))
        if not all(NUM.fullmatch(c) for c in requested): return original(obj,codes)
        out={}; width=50 if venue=='KRX' else 1
        for i in range(0,len(requested),width):
            batch=requested[i:i+width]
            with self.lock: self.waiting+=1
            try:
                with self.io:
                    if tag!=market_tag(self.env) or obj.venue!=venue or obj.exchgubun!={'KRX':'K','NXT':'N'}[venue]:
                        raise RuntimeError('LS_FULLMARKET_SESSION_CHANGED')
                    with self.lock:
                        missing=[]
                        for c in batch:
                            r=self.get(tag,c,self.fg_ttl)
                            if r and r['source'].startswith(('LS_REST:','LS_REST_LEGACY:')):
                                out[c]=dict(r['q']); self.reused+=1
                            else: missing.append(c)
                    if missing:
                        # Existing original parser/exception behavior remains in the foreground.
                        at=iso(); result=original(obj,missing); received=iso()
                        if tag!=market_tag(self.env) or obj.venue!=venue or obj.exchgubun!={'KRX':'K','NXT':'N'}[venue]:
                            raise RuntimeError('LS_FULLMARKET_SESSION_CHANGED')
                        with self.lock:
                            self.fg_calls+=1
                            for c,q in result.items():
                                if c in missing and isinstance(q,dict):
                                    out[c]=dict(q)
                                    # Foreground results are request-bound. In particular legacy
                                    # t8450 sets shcode itself; do not mark them response-verified.
                                    ev=str(q.get('exchname') or q.get('exchgubun') or '').strip().upper()
                                    allowed={'KRX':{'K','KRX','한국거래소'},'NXT':{'N','NXT','넥스트레이드'}}[venue]
                                    if not ev or ev in allowed:
                                        self.put(tag,c,q,at,received,'LS_REST_LEGACY:'+('t8407' if venue=='KRX' else 't8450'))
            finally:
                with self.lock: self.waiting-=1
        return out

    def refresh(self,tag):
        now=time.monotonic()
        with self.lock: prior=self.universes.get(tag)
        if prior and now-prior['mono']<self.refresh_seconds: return prior
        try:
            universe=self.members(tag[1])
            if tag!=market_tag(self.env): return None
            new={'names':universe,'at':iso(),'mono':now,'source':'KIS_LIVE_MEMBERSHIP'}
            with self.lock:
                self.universes[tag]=new
                # Retain only the current session, plus last one for each other venue.
                keep={tag}
                for m in MARKETS:
                    ts=[t for t in self.universes if t[1]==m]
                    if ts: keep.add(max(ts))
                self.universes={t:r for t,r in self.universes.items() if t in keep}
                self.cache={k:r for k,r in self.cache.items() if k[0] in keep}
                self.status={t:r for t,r in self.status.items() if t in keep}
            return new
        except Exception as e:
            with self.lock:
                self.status[tag]={'state':'PENDING_MEMBERSHIP','error':type(e).__name__}
            return None # never silently use an old membership as authoritative

    def run(self):
        # Give existing transport threads priority at process startup.
        time.sleep(5)
        while True:
            start=time.monotonic(); cpu_start=time.process_time(); tag=None
            try:
                tag=market_tag(self.env)
                if not tag: time.sleep(2); continue
                if time.monotonic()<self.cooldown_until: time.sleep(2); continue
                universe=self.refresh(tag)
                if not universe: time.sleep(10); continue
                engine=self.env['get_engine'](); ls=engine.ls
                codes=sorted(c for c in universe['names'] if NUM.fullmatch(c))
                width=50 if tag[1]=='KRX' else 1
                attempted=0; failed=0; stop_reason=None
                with self.lock: self.status[tag]={'state':'COLLECTING','attempted':0,'failed_batches':0,'started_at':iso()}
                for i in range(0,len(codes),width):
                    if tag!=market_tag(self.env): break
                    batch=codes[i:i+width]
                    try:
                        while not self.background_batch(ls,tag,batch):
                            if tag!=market_tag(self.env): break
                            time.sleep(.10)
                    except Exception as exc:
                        failed+=1
                        detail=str(exc).upper()
                        if any(k in detail for k in ('IGW00201','429','IGW00121','401','403','TOKEN','RATE_LIMIT','호출 거래건수를 초과')):
                            stop_reason='PENDING_BROKER_COOLDOWN'; self.cooldown_until=time.monotonic()+60; break
                        # One failed batch cannot prevent the remainder of the universe.
                        LOG.warning('%s batch error venue=%s type=%s',VERSION,tag[1],type(exc).__name__)
                    if tag!=market_tag(self.env): break
                    attempted+=len(batch)
                    with self.lock: self.status[tag].update(attempted=attempted,failed_batches=failed)
                    # Yield between calls: no new provider, no increased TR quotas.
                    time.sleep(.05)
                with self.lock:
                    self.status[tag].update(state=stop_reason or ('CYCLE_ATTEMPTED' if attempted==len(codes) else 'PENDING_SESSION_CHANGE'),failed_batches=failed,finished_at=iso(),duration_seconds=round(time.monotonic()-start,2),process_cpu_seconds=round(time.process_time()-cpu_start,2))
                LOG.info('%s venue=%s attempted=%d total=%d duration=%.2fs',VERSION,tag[1],attempted,len(universe['names']),time.monotonic()-start)
                time.sleep(max(2,self.cycle_target[tag[1]]-(time.monotonic()-start)))
            except Exception as e:
                self.cooldown_until=time.monotonic()+15
                if tag:
                    with self.lock: self.status[tag]={'state':'PENDING_ERROR','error':type(e).__name__,'at':iso()}
                LOG.warning('%s collector error=%s',VERSION,type(e).__name__)
                time.sleep(2)

    def api(self,market,offset=0,limit=0):
        active=market_tag(self.env)
        with self.lock:
            tags=[t for t in self.universes if t[1]==market]
            tag=active if active and active[1]==market else (max(tags) if tags else None)
            u=self.universes.get(tag) or {}; names=u.get('names') or {}
            fresh_limit=self.cycle_target[market]
            rows=[]; fresh=0; direct_fresh=0; seen=0; ages=[]; unsupported=[]
            membership_fresh=bool(u and time.monotonic()-u['mono']<self.refresh_seconds and tag==active)
            for i,c in enumerate(sorted(names)):
                r=self.cache.get((tag,c)); age=round(time.monotonic()-r['mono'],3) if r else None
                valid=bool(r and membership_fresh and 0<=age<=fresh_limit)
                if r: seen+=1; ages.append(age)
                if valid:
                    fresh+=1
                    if r['source'].startswith('LS_REST:'): direct_fresh+=1
                if not NUM.fullmatch(c): unsupported.append(c)
                if limit and offset<=i<offset+limit:
                    q=r['q'] if r else {}
                    rows.append({'code':c,'name':names[c],'market':market,'quote':{k:q[k] for k in FIELDS if k in q},
                        'source':r['source'] if r else None,'source_timestamp_quality':'REQUEST_TIMESTAMP' if r else None,
                        'request_timestamp':r['request_at'] if r else None,'received_at':r['received_at'] if r else None,
                        'age_seconds':age,'quality':('REST_CURRENT' if r['source'].startswith('LS_REST:') else 'REST_CURRENT_LEGACY_REFERENCE') if valid else ('REFERENCE_ONLY' if r else 'UNAVAILABLE')})
            state=self.status.get(tag,{})
            return {'version':VERSION,'market':market,'session':tag,'active_session':active,'status':('PENDING_MEMBERSHIP' if not membership_fresh and tag==active else 'REFERENCE_ONLY' if tag!=active else 'PARTIAL' if fresh<len(names) else 'REST_COVERAGE_COMPLETE_REQUEST_CLOCK'),
                'collector':dict(state),'membership_at':u.get('at'),'total':len(names),'covered':seen,'rest_current':fresh,'stale_or_missing':len(names)-fresh,
                'direct_parser_rest_current':direct_fresh,'legacy_request_bound_rest_current':fresh-direct_fresh,'rest_fresh_target_seconds':fresh_limit,'max_age_seconds':max(ages) if ages else None,
                'unsupported_codes':unsupported,'uncovered':len(names)-seen,'bg_calls':self.bg_calls,'bg_requested':self.bg_requested,'bg_returned':self.bg_returned,'foreground_calls':self.fg_calls,'reused':self.reused,
                'clock_policy':'REQUEST_TIMESTAMP_ONLY_NOT_EXCHANGE_TICKS','authority':'KIS_MEMBERSHIP_LS_REFERENCE','rows':rows,'offset':offset,'limit':limit}

    def start(self):
        with self.lock:
            if self.started:return
            self.started=True
        threading.Thread(target=self.run,name='ls-fullmarket-feed',daemon=True).start()


def install(env):
    if os.getenv('LS_FULLMARKET_ENABLED','true').lower() not in ('1','true','yes','on'):return
    if env.get('_LS_FULLMARKET_FEED'):return
    import importlib
    cls=importlib.import_module('오백종목_섹터에너지_알파하이킨아시_통합_V1_0').FastHistory500
    required=('Handler','LIVE_LOCK','LIVE_QUOTE_META','WS_STALE_SECONDS','_quote_is_fresh','_quote_source','get_engine','market_session_now','now_kst_iso')
    if any(k not in env for k in required):raise RuntimeError('LS_FULLMARKET_RUNTIME_ANCHOR_MISSING')
    feed=Feed(env); original=cls.multi_quotes
    @functools.wraps(original)
    def multi(obj,codes): return feed.foreground(original,obj,codes)
    handler=env['Handler']; old_get=handler.do_GET
    @functools.wraps(old_get)
    def get(self):
        u=urlparse(self.path)
        if u.path not in ('/api/ls-fullmarket/status','/api/ls-fullmarket/rows'):return old_get(self)
        q=parse_qs(u.query); market=q.get('market',['KRX'])[0].upper()
        if market not in MARKETS:return self._json(400,{'error':'INVALID_MARKET'})
        try:
            offset=max(0,int(q.get('offset',['0'])[0])); limit=min(500,max(1,int(q.get('limit',['100'])[0]))) if u.path.endswith('/rows') else 0
        except ValueError:return self._json(400,{'error':'INVALID_PAGINATION'})
        return self._json(200,feed.api(market,offset,limit))
    # Correct legacy fallback's source/freshness check without changing the WS stream.
    def same_session(code):
        with env['LIVE_LOCK']: meta=dict(env['LIVE_QUOTE_META'].get(code) or {})
        try:
            tag=market_tag(env); stamp=datetime.fromisoformat(meta['updated_kst'])
            return meta if tag and meta.get('venue')==tag[1] and market_tag(env,stamp)==tag else {}
        except (ValueError,TypeError,KeyError):return {}
    def fresh(code,max_age=None):
        meta=same_session(code); stamp=float(meta.get('recv_monotonic') or 0)
        return bool(stamp and 0<=time.monotonic()-stamp<=(env['WS_STALE_SECONDS'] if max_age is None else max_age))
    def source(code):return str(same_session(code).get('source') or '')
    old_fresh=env['_quote_is_fresh']; old_source=env['_quote_source']
    try:
        cls.multi_quotes=multi; handler.do_GET=get
        env['_quote_is_fresh']=fresh; env['_quote_source']=source
        env['_LS_FULLMARKET_FEED']=feed
        feed.start()
    except Exception:
        cls.multi_quotes=original; handler.do_GET=old_get
        env['_quote_is_fresh']=old_fresh; env['_quote_source']=old_source
        env.pop('_LS_FULLMARKET_FEED',None)
        raise
    LOG.info('%s started; no new LS token/client; existing TR limits retained',VERSION)


def inject_main(path):
    """Build-time composition: retain the existing main guard and all earlier patches."""
    p=Path(path); source=p.read_text(encoding='utf-8')
    marker='# LS_FULLMARKET_FEED_V1_HOOK'
    tree=ast.parse(source)
    mains=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='main']
    if len(mains)!=1: raise RuntimeError('LS_FULLMARKET_MAIN_ANCHOR_MISMATCH')
    if marker in source:
        if source.count(marker)!=1 or source.count('from operations.ls_fullmarket_feed_v1 import install as _ls_feed_install')!=1:
            raise RuntimeError('LS_FULLMARKET_DUPLICATE_HOOK')
        return 'ALREADY_PATCHED'
    fn=mains[0]; body=fn.body
    first=body[1] if len(body)>1 and isinstance(body[0],ast.Expr) and isinstance(body[0].value,ast.Constant) and isinstance(body[0].value.value,str) else body[0]
    if first.col_offset!=4: raise RuntimeError('LS_FULLMARKET_MAIN_INDENT')
    lines=source.splitlines(keepends=True)
    block=(
        '    '+marker+'\n'
        '    try:\n'
        '        from operations.ls_fullmarket_feed_v1 import install as _ls_feed_install\n'
        '        _ls_feed_install(globals())\n'
        '    except Exception as _ls_feed_error:\n'
        '        print("LS_FULLMARKET_FEED_INSTALL_PENDING", type(_ls_feed_error).__name__, flush=True)\n'
    )
    lines.insert(first.lineno-1,block); out=''.join(lines)
    compile(out,str(p),'exec'); p.write_text(out,encoding='utf-8')
    return 'PATCHED'
