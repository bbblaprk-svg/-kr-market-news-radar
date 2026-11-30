"""LS authentication self-healing guard."""
from __future__ import annotations
import functools, json, logging, os, threading, time
from pathlib import Path

VERSION="LS_AUTH_RECOVERY_R9_20261130"
MARKER="_ls_auth_recovery_r9_patched"
DEFAULT_GUARD_PATH="/data/ls_auth_recovery_r9_guard.json"
_lock=threading.RLock()
_restart_scheduled=False

def _invalid_token_error(exc)->bool:
    text=str(exc or ""); low=text.lower()
    return "igw00121" in low or "유효하지 않은 token" in text or ("invalid" in low and "token" in low)

def _cooldown_seconds()->int:
    try:return max(300,int(os.getenv("LS_AUTH_RECOVERY_COOLDOWN_SECONDS","900")))
    except (TypeError,ValueError):return 900

def _guard_path()->Path:
    return Path(os.getenv("LS_AUTH_RECOVERY_GUARD_PATH",DEFAULT_GUARD_PATH))

def _read_last_restart(path:Path)->float:
    try:return float(json.loads(path.read_text(encoding="utf-8")).get("last_restart_epoch") or 0.0)
    except (OSError,ValueError,TypeError,json.JSONDecodeError):return 0.0

def _claim_restart(now_epoch=None):
    now_epoch=float(time.time() if now_epoch is None else now_epoch)
    cooldown=_cooldown_seconds(); path=_guard_path(); last=_read_last_restart(path)
    remaining=max(0.0,cooldown-(now_epoch-last))
    if last>0 and remaining>0:return False,int(remaining)
    payload={"version":VERSION,"last_restart_epoch":now_epoch,"reason":"IGW00121_INVALID_TOKEN"}
    try:
        path.parent.mkdir(parents=True,exist_ok=True)
        tmp=path.with_suffix(path.suffix+".tmp")
        tmp.write_text(json.dumps(payload,ensure_ascii=False),encoding="utf-8")
        os.replace(tmp,path)
    except OSError as exc:
        logging.warning("LS_AUTH_RECOVERY_GUARD_WRITE_UNAVAILABLE type=%s",type(exc).__name__)
    return True,0

def _exit_after_delay():
    try:delay=max(0.2,min(5.0,float(os.getenv("LS_AUTH_RECOVERY_EXIT_DELAY_SECONDS","1.2"))))
    except (TypeError,ValueError):delay=1.2
    time.sleep(delay); os._exit(75)

def _schedule_restart(reason:str)->bool:
    global _restart_scheduled
    with _lock:
        if _restart_scheduled:return False
        allowed,remaining=_claim_restart()
        if not allowed:
            logging.error("LS_AUTH_RECOVERY_SUPPRESSED version=%s cooldown_remaining=%ss reason=%s",VERSION,remaining,reason[:240])
            return False
        _restart_scheduled=True
        logging.error("LS_AUTH_RECOVERY_RESTART_SCHEDULED version=%s exit_code=75 reason=%s",VERSION,reason[:240])
        threading.Thread(target=_exit_after_delay,daemon=True,name="ls-auth-recovery-r9").start()
        return True

def _patch_ls_client(ls,schedule=None):
    if ls is None:return False
    cls=type(ls)
    if getattr(cls,MARKER,False):return True
    original=getattr(cls,"_post_tr",None)
    if not callable(original):return False
    schedule=schedule or _schedule_restart
    @functools.wraps(original)
    def guarded(self,*args,**kwargs):
        try:return original(self,*args,**kwargs)
        except Exception as exc:
            if _invalid_token_error(exc):
                logging.error("LS_AUTH_INVALID_TOKEN_DETECTED version=%s client=%s error=%s",VERSION,type(self).__name__,str(exc)[:240])
                schedule(f"{type(exc).__name__}:{str(exc)[:240]}")
            raise
    setattr(cls,"_post_tr",guarded); setattr(cls,MARKER,True)
    return True

def install(app_globals):
    if not isinstance(app_globals,dict):raise TypeError("app_globals must be dict")
    if app_globals.get("LS_AUTH_RECOVERY_R9_VERSION")==VERSION:return VERSION
    original_get_engine=app_globals.get("get_engine")
    if not callable(original_get_engine):raise RuntimeError("LS_AUTH_RECOVERY_R9 get_engine unavailable")
    @functools.wraps(original_get_engine)
    def get_engine_with_auth_recovery(*args,**kwargs):
        engine=original_get_engine(*args,**kwargs)
        _patch_ls_client(getattr(engine,"ls",None))
        return engine
    app_globals["get_engine"]=get_engine_with_auth_recovery
    app_globals["LS_AUTH_RECOVERY_R9_VERSION"]=VERSION
    logging.info("LS_AUTH_RECOVERY_R9_INSTALLED version=%s cooldown=%ss policy=CONTROLLED_PROCESS_RECYCLE_ON_IGW00121",VERSION,_cooldown_seconds())
    return VERSION

def selftest():
    assert _invalid_token_error(RuntimeError('IGW00121 유효하지 않은 token 입니다.'))
    assert not _invalid_token_error(RuntimeError('IGW00201 호출 거래건수를 초과하였습니다.'))
    events=[]
    class FakeLS:
        def _post_tr(self,*a,**k):raise RuntimeError("IGW00121 invalid token")
    fake=FakeLS(); assert _patch_ls_client(fake,schedule=lambda reason:events.append(reason))
    try:fake._post_tr("t9945")
    except RuntimeError:pass
    assert len(events)==1 and "IGW00121" in events[0]
    return "LS_AUTH_RECOVERY_R9_SELFTEST_PASS"
