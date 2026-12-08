"""Read-only completed KRX daily coverage; never constructs NXT candles."""
from contextlib import nullcontext


def _window_query(store, sessions, symbol=None, counts=False):
    """Read only valid real LS KRX OHLCV in an exact calendar window."""
    conn = getattr(store, 'conn', None)
    if conn is None or not sessions or len(set(sessions)) != len(sessions):
        return None
    dates = list(sessions)
    marks = ','.join('?' for _ in dates)
    args = dates + ([symbol] if symbol is not None else [])
    restriction = ' AND symbol=?' if symbol is not None else ''
    projection = 'symbol,COUNT(DISTINCT timestamp)' if counts else 'DISTINCT symbol,timestamp'
    grouping = ' GROUP BY symbol' if counts else ''
    with (getattr(store, '_lock', None) or nullcontext()):
        rows = conn.execute(f'''SELECT {projection} FROM bars
            WHERE provider='LS' AND venue='KRX' AND timestamp IN ({marks})
              AND open>0 AND high>0 AND low>0 AND close>0 AND volume>=0
              AND low<=open AND low<=close AND high>=open AND high>=close
              AND open<1e308 AND high<1e308 AND low<1e308 AND close<1e308 AND volume<1e308
              {restriction}{grouping}''', args).fetchall()
    if counts:
        return {str(c): int(n) for c,n in rows}
    out = {}
    for c, day in rows:
        out.setdefault(str(c), set()).add(str(day))
    return out


def exact_window_counts(store, sessions, symbol=None):
    return _window_query(store, sessions, symbol, counts=True)


def exact_window_dates(store, sessions, symbol):
    # Per-symbol only, avoid materialising the entire 220-day market in memory.
    return _window_query(store, sessions, symbol)


def history_scope(market, ready, stale, reference_ready=None, reference_pending=None, reference_date=None):
    if market == 'KRX':
        return dict(history_scope='KRX_COMPLETED_DAILY',history_ready_symbols=ready,history_stale_symbols=stale)
    return dict(history_scope='NXT_SESSION_SERIES_SEPARATE',history_ready_symbols=None,history_stale_symbols=None,
                history_reference_venue='KRX',history_reference_date=reference_date,
                history_reference_ready_symbols=reference_ready,history_reference_pending_symbols=reference_pending,
                nxt_daily_status='NOT_APPLICABLE_TO_NXT_POST_ACCEL')


def history_view(market, metadata):
    """Old persisted NXT cycles used a KRX-only predicate: never treat their
    counts as actual NXT history coverage. Preserve original cycle separately.
    """
    m = metadata or {}
    if market == 'NXT':
        return history_scope(market,None,None,m.get('history_reference_ready_symbols'),
                             m.get('history_reference_pending_symbols'),m.get('history_reference_date'))
    return history_scope(market,m.get('history_ready_symbols'),m.get('history_stale_symbols'))
