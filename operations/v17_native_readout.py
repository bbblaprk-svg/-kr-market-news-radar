"""Independent native V17 result reader; discovery only, never entry authority."""
from urllib.parse import urlparse
from . import engine as e

def read_native(app,current=None):
    current=current or e.now()
    base=dict(market="KRX", source="V17_ORIGINAL_BRIDGE", status="PENDING",
              universe_complete=False, entry_eligible=False, rows=[], total=0)
    obj=app.get("V17_ORIGINAL_BRIDGE")
    if obj is None:
        return dict(base,reason="NATIVE_PROVIDER_UNAVAILABLE")
    try:
        z=obj.latest()
    except Exception as exc:
        return dict(base,reason="NATIVE_READ_FAILED",error=type(exc).__name__)
    if not isinstance(z,dict):
        return dict(base,reason="NATIVE_PAYLOAD_UNAVAILABLE")
    at=z.get("generated_at") or z.get("source_asof") or z.get("scan_at")
    rid=str(z.get("round_id") or z.get("source_round_id") or "")
    # Explicit KRX producer tag or a verified KRX-shaped round ID permits
    # inheritance for otherwise untagged rows. Conflicting tags never pass.
    import re
    scope=e.venue(z)=="KRX" or bool(re.fullmatch(r"\d{8}_\d{6}_KRX",rid))
    top_tags={str(z.get(k) or "").upper() for k in ("market","venue","exchange")}
    if "NXT" in top_tags or rid.endswith("_NXT"):
        return dict(base,reason="NATIVE_VENUE_MISMATCH",source_status=z.get("status"),generated_at=at)
    seen=set();rows=[];unverified=0
    for key in ("candidates","watch"):
        source=z.get(key)
        if not isinstance(source,list):continue
        for row in source:
            if not isinstance(row,dict):continue
            c=e.code(row)
            tags={str(row.get(k) or "").upper() for k in ("market","venue","exchange")}
            if not e.valid_code(c) or "NXT" in tags or (e.venue(row)!="KRX" and not scope):
                unverified+=1
                continue
            if c in seen:continue
            seen.add(c)
            # Do not forward a producer's price as a current exchange quote or
            # forward native BUY/ACTION as a final integrated decision.
            rows.append(dict(code=c,name=row.get("name") or "UNAVAILABLE",market="KRX",
                native_status=row.get("status") or row.get("pre_status") or "UNAVAILABLE",
                pre_status=row.get("pre_status"),native_source_list=key,
                native_price=e.pick(row,"price","current_price","close"),
                price_origin="NATIVE_REFERENCE_ONLY",native_score=e.pick(row,"score","pre_score"),
                signal_asof=row.get("signal_asof"),generated_at=at,
                classification="WATCH",decision="PENDING",entry_eligible=False))
    fresh=e.fresh(at,current,1200)
    status="READY" if z.get("status")=="READY" and fresh and unverified==0 and rows else "PENDING"
    return dict(base,status=status,source_status=z.get("status"),generated_at=at,round_id=rid or None,
                native_result_fresh=fresh,unverified_row_count=unverified,
                total=len(rows),rows=rows,reason="NATIVE_DISCOVERY_ONLY" if status=="READY" else "NATIVE_RESULT_UNVERIFIED",
                integrated_decision="PENDING")

def install_native_readout(ops,app):
    original=ops.api
    def api(path):
        if urlparse(path).path=="/api/operations/v17-native":
            return 200,e.clean(read_native(app))
        return original(path)
    ops.api=api
