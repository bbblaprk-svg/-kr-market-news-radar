"""Read-only recovery of producer evidence; never restore live trading state."""
import json
import os
import tempfile
from pathlib import Path
from datetime import datetime


def _clock(value):
    try:
        t=datetime.fromisoformat(str(value).replace('Z','+00:00'))
        return t if t.tzinfo is not None else None
    except (TypeError,ValueError):
        return None


def recovered_cycle(ops, market, current):
    if market not in ('KRX','NXT'):
        return None
    try:
        rows=ops.store.records('cycles',market,1,0)['rows']
        row=rows[0] if rows else {}
        meta=row.get('payload')
        t=_clock(row.get('at'))
        if (row.get('market')!=market or not isinstance(meta,dict) or not t
            or t>current or _clock(meta.get('scan_at'))!=t
            or row.get('status')!=meta.get('status')):
            return None
        return {'status':'REFERENCE_ONLY','source':'SQLITE_CYCLES',
                'market':market,'asof':row['at'],'original_status':row['status'],
                'metadata':meta,'entry_eligible':False}
    except (AttributeError,KeyError,TypeError,ValueError,OSError):
        return None
    except Exception:
        return None


def _path(ops):
    return Path(ops.store.path).parent/'v17_completed_daily_reference_v1.json'


def _valid(payload,current):
    if not isinstance(payload,dict):return False
    t=_clock(payload.get('generated_at'))
    day=payload.get('reference_date')
    try:day=datetime.strptime(day,'%Y-%m-%d').date()
    except (TypeError,ValueError):return False
    if not t or t>current or day>t.date():return False
    if payload.get('scope')!='ZERO_BASE_ALL_KIS_ROWS_READONLY_V17' or payload.get('entry_eligible') is not False:return False
    if payload.get('coverage_status') not in ('READY','PARTIAL_VERIFIED'):return False
    codes=payload.get('evaluated_codes'); candidates=payload.get('candidates')
    if not isinstance(codes,list) or not codes or not isinstance(candidates,list):return False
    if not all(isinstance(c,str) and c for c in codes) or len(set(codes))!=len(codes):return False
    if any(not isinstance(r,dict) or r.get('venue')!='KRX' or r.get('signal_reference_date')!=payload.get('reference_date') for r in candidates):return False
    return True


def load_daily(ops,current):
    try:
        p=_path(ops)
        if p.stat().st_size>32_000_000:return None
        z=json.loads(p.read_text(encoding='utf-8'))
        return z if _valid(z,current) else None
    except (AttributeError,OSError,ValueError,TypeError):return None


def save_daily(ops,payload,current):
    """Atomic replacement, retain old reference on incomplete/no-evaluation input."""
    if not _valid(payload,current):return 'NOT_SAVED_UNVERIFIED'
    try:
        p=_path(ops); old=load_daily(ops,current)
        if old and (old['reference_date']>payload['reference_date'] or
                    (old['reference_date']==payload['reference_date'] and
                     (old['coverage_status']=='READY' and payload['coverage_status']!='READY' or
                      _clock(old['generated_at'])>_clock(payload['generated_at'])))):
            return 'RETAINED_PRIOR_REFERENCE'
        b=json.dumps(payload,ensure_ascii=False,allow_nan=False).encode('utf-8')
        if len(b)>32_000_000:return 'NOT_SAVED_SIZE_LIMIT'
        temp=None
        try:
            with tempfile.NamedTemporaryFile(dir=p.parent,prefix='.v17-reference-',delete=False) as f:
                temp=f.name; f.write(b); f.flush();os.fsync(f.fileno())
            os.replace(temp,p);temp=None
            return 'SAVED_LOCAL_REFERENCE'
        finally:
            if temp:
                try:os.unlink(temp)
                except OSError:pass
    except (AttributeError,OSError,ValueError,TypeError):return 'PENDING_REFERENCE_STORAGE'
