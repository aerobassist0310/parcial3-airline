# Fast path: in-memory counters fed by the Kinesis consumer, counted by event_ts.
import threading
import time
from collections import deque
from datetime import datetime, timezone

KEEP = 3600
_lock = threading.Lock()
_items = deque()
_seen = set()


def _epoch(ts):
    return datetime.strptime(ts, '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=timezone.utc).timestamp()


def _prune(now):
    while _items and _items[0][0] < now - KEEP:
        _, _, eid = _items.popleft()
        _seen.discard(eid)


def add(event):
    try:
        ts, kind, eid = _epoch(event['event_ts']), event['event_type'], event['event_id']
    except (KeyError, TypeError, ValueError):
        return
    now = time.time()
    if ts < now - KEEP or ts > now + 300:
        return
    with _lock:
        if eid in _seen:
            return
        _seen.add(eid)
        _items.append((ts, kind, eid))
        _prune(now)


def counts(window):
    now = time.time()
    cutoff = now - window * 60
    s = r = x = 0
    with _lock:
        _prune(now)
        for ts, kind, _ in _items:
            if ts < cutoff:
                continue
            if kind == 'search_performed':
                s += 1
            elif kind == 'reservation_created':
                r += 1
            elif kind == 'reservation_cancelled':
                x += 1
    return {'window_minutes': window, 'searches': s, 'reservations': r, 'cancellations': x,
            'conversion': (r / s) if s else 0.0}
