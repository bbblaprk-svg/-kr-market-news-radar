"""Private, read-only transfer of KIS NXT bars. Standalone, never starts on import."""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import sqlite3
from datetime import datetime, time, timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener
from zoneinfo import ZoneInfo

KST = ZoneInfo('Asia/Seoul')
ROUTE = '/internal/nxt-closed-minutes/v1'
MAX_BODY = 4 * 1024 * 1024
SCHEMA = 'CREATE TABLE validation_bars(provider TEXT,venue TEXT,day TEXT,code TEXT,minute TEXT,open INT,high INT,low INT,close INT,volume INT,PRIMARY KEY(provider,venue,day,code,minute))'
SELECT = "SELECT code,minute,open,high,low,close,volume FROM validation_bars WHERE provider='KIS' AND venue='NX' AND day=? AND minute BETWEEN ? AND ? ORDER BY code,minute"


def canonical(obj):
    return json.dumps(obj, ensure_ascii=True, separators=(',', ':'), sort_keys=True).encode()


def token_bytes(token):
    if not isinstance(token, str) or not re.fullmatch(r'[a-fA-F0-9]{64}', token):
        raise ValueError('PRIVATE_TOKEN_MUST_BE_32_RANDOM_BYTES_HEX')
    return token.encode('ascii')


def window(day, first, last, now):
    if now.utcoffset() is None:
        raise ValueError('TIMEZONE_REQUIRED')
    if not all(isinstance(s, str) and re.fullmatch(p,s) for s,p in zip((day,first,last),(r'[0-9]{8}',r'[0-9]{4}00',r'[0-9]{4}00'))):
        raise ValueError('INVALID_WINDOW')
    start, end = (datetime.strptime(day+s, '%Y%m%d%H%M%S').replace(tzinfo=KST) for s in (first,last))
    n = (end-start)//timedelta(minutes=1)+1
    if not (1 <= n <= 60 and start.weekday() < 5 and time(15,30) <= start.time() <= end.time() < time(20) and end+timedelta(minutes=1) <= now):
        raise ValueError('WINDOW_NOT_NXT_AFTER_OR_NOT_CLOSED')
    return { (start+timedelta(minutes=i)).strftime('%H%M%S') for i in range(n) }


def universe(codes):
    if not isinstance(codes,list) or not 1 <= len(codes) <= 1000 or not all(isinstance(c,str) and re.fullmatch(r'[0-9A-Z]{6}',c) for c in codes) or len(set(codes)) != len(codes):
        raise ValueError('INVALID_UNIVERSE')
    return set(codes)


def check_rows(rows, codes, valid_minutes):
    known = universe(codes)
    seen = set()
    if len(rows) > len(known)*len(valid_minutes):
        raise ValueError('TOO_MANY_ROWS')
    for code, minute, o, h, l, c, v in rows:
        key=(code,minute)
        if code not in known or minute not in valid_minutes or key in seen or not all(type(x) is int for x in (o,h,l,c,v)) or not (0<l<=min(o,c)<=max(o,c)<=h and v>0):
            raise ValueError('INVALID_OR_DUPLICATE_ROW')
        seen.add(key)


def read_archive(db, manifest, day, first, last, now):
    labels=window(day,first,last,now)
    if manifest['venue']!='NX' or datetime.fromisoformat(manifest['asof']).astimezone(KST).strftime('%Y%m%d')!=day:
        raise ValueError('MANIFEST_DATE_OR_VENUE_MISMATCH')
    codes=manifest['codes']
    with sqlite3.connect(Path(db).resolve().as_uri()+'?mode=ro',uri=True,timeout=2) as c:
        rows=[list(r) for r in c.execute(SELECT,(day,first,last))]
    check_rows(rows,codes,labels)
    return {'version':1,'source':'KIS_NX','venue':'NXT','day':day,'first':first,'last':last,'codes':codes,'rows':rows}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        return None


def fetch(private_host_port, token, day, first, last, now, *, test_loopback=False):
    """Use the exact trusted Render internal address, no public-DNS or proxy fallback."""
    key=token_bytes(token)
    labels=window(day,first,last,now)
    m=re.fullmatch(r'([a-z0-9][a-z0-9-]{1,62}):([1-9][0-9]{1,4})',private_host_port)
    if not m and not (test_loopback and re.fullmatch(r'127\.0\.0\.1:[0-9]{2,5}',private_host_port)):
        raise ValueError('EXPECTED_INTERNAL_HOSTNAME_AND_PORT')
    port=int(private_host_port.split(':')[1])
    if port > 65535 or port in (80,443,10000,18012,18013,19099):
        raise ValueError('DEDICATED_PRIVATE_PORT_REQUIRED')
    op=build_opener(ProxyHandler({}), NoRedirect())
    q=urlencode({'day':day,'first':first,'last':last})
    request=Request(f'http://{private_host_port}{ROUTE}?{q}',headers={'Authorization':f'Bearer {token}'})
    with op.open(request,timeout=5) as response:
        body=response.read(MAX_BODY+1)
        signature=response.headers.get('X-Minute-HMAC','')
    if len(body)>MAX_BODY or not hmac.compare_digest(signature,hmac.new(key,body,hashlib.sha256).hexdigest()):
        raise ValueError('UNVERIFIED_PAYLOAD')
    packet=json.loads(body)
    if tuple(packet.get(k) for k in ('version','source','venue','day','first','last')) != (1,'KIS_NX','NXT',day,first,last):
        raise ValueError('WRONG_PAYLOAD_WINDOW')
    check_rows(packet['rows'],packet['codes'],labels)
    return packet


def shadow_batch(packet, shadow_db, engine, series_type, bar_type, asof, *, length):
    from .broker_minute_consumer import read_batch, shadow_evaluate
    d,f,l=tuple(packet[k] for k in ('day','first','last'))
    kst=asof.astimezone(KST)
    if (packet.get('source'),packet.get('venue'),kst.strftime('%Y%m%d'),(kst-timedelta(minutes=length)).strftime('%H%M00'),(kst-timedelta(minutes=1)).strftime('%H%M00'))!=('KIS_NX','NXT',d,f,l):
        raise ValueError('REPLAY_WINDOW_MISMATCH')
    check_rows(packet['rows'],packet['codes'],window(d,f,l,kst))
    p=Path(shadow_db)
    # No overwrite, no merge with existing quote candles.
    with p.open('xb'):
        pass
    with sqlite3.connect(p) as c:
        c.execute(SCHEMA)
        c.executemany('INSERT INTO validation_bars VALUES(?,?,?,?,?,?,?,?,?,?)',
                      (('KIS','NX',d,*row) for row in packet['rows']))
    with sqlite3.connect(p.resolve().as_uri()+'?mode=ro',uri=True) as c:
        saved=[list(row) for row in c.execute(SELECT,(d,f,l))]
    if canonical(sorted(saved))!=canonical(sorted(packet['rows'])):
        raise ValueError('SHADOW_DISK_RECHECK_MISMATCH')
    states={}
    for code in packet['codes']:
        batch=read_batch(p,'NXT','NXT_AFTER',code,kst,length=length)
        result=shadow_evaluate(batch,engine,series_type,bar_type)
        s=result['status']; states[s]=states.get(s,0)+1
    return {'universe':len(packet['codes']),'source_rows':len(packet['rows']),'disk_rows':len(saved),
            'source':'KIS_NX','venue':'NXT','window':[d,f,l],'states':states,'entry_eligible':False}


class ReadOnlyServer(HTTPServer):
    def get_request(self):
        connection, address=super().get_request()
        connection.settimeout(5)
        return connection,address


def make_server(bind, db, manifest, token, clock=lambda: datetime.now(KST)):
    key=token_bytes(token)
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):
            pass
        def reply(self, status, body, sign=False):
            self.send_response(status)
            self.send_header('Cache-Control','no-store')
            self.send_header('Content-Type','application/json')
            if sign:
                self.send_header('X-Minute-HMAC', hmac.new(key,body,hashlib.sha256).hexdigest())
            self.send_header('Content-Length',str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        def do_GET(self):
            # Before touching archive storage or query data.
            auth=(self.headers.get('Authorization') or '').encode('utf-8')
            if not hmac.compare_digest(auth, b'Bearer '+key):
                return self.reply(401,b'{}')
            path=urlsplit(self.path)
            if path.path!=ROUTE:
                return self.reply(404,b'{}')
            try:
                query=parse_qs(path.query,strict_parsing=True,max_num_fields=3)
                if set(query)!= {'day','first','last'} or any(len(x)!=1 for x in query.values()):
                    raise ValueError
                day, first, last=(query[x][0] for x in ('day','first','last'))
                window(day,first,last,clock())
            except ValueError:
                return self.reply(400,b'{}')
            try:
                meta=json.loads(Path(manifest).read_bytes())
                body=canonical(read_archive(db,meta,day,first,last,clock()))
                if len(body)>MAX_BODY: raise ValueError
            except (ValueError, TypeError, KeyError, OSError, sqlite3.Error):
                return self.reply(503,b'{}')
            return self.reply(200,body,True)
    return ReadOnlyServer(bind,Handler)


def main():
    port=int(os.environ['KIS_MINUTE_INTERNAL_PORT'])
    if port in (80,443,10000,18012,18013,19099,int(os.environ.get('PORT','10000'))) or not 1024<=port<=65535:
        raise ValueError('DEDICATED_PRIVATE_PORT_REQUIRED')
    with make_server(('0.0.0.0',port),os.environ['KIS_MINUTE_ARCHIVE'],os.environ['KIS_MINUTE_MANIFEST'],os.environ['KIS_MINUTE_BRIDGE_TOKEN']) as s:
        s.serve_forever(poll_interval=.25)


if __name__=='__main__':
    main()
