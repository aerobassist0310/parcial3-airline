# Publisher (async, batched) + single consumer that feeds the live view and the S3 landing zone.
import gzip
import json
import logging
import os
import queue
import threading
import time
import uuid
from datetime import datetime, timezone
from urllib.parse import urlparse

from . import live

log = logging.getLogger('airline.events')
MODE = os.getenv('EVENTS_MODE', 'aws')
REGION = os.getenv('AWS_REGION', 'us-east-1')
STREAM = os.getenv('KINESIS_STREAM', 'airline-events')
RAW_URI = os.getenv('RAW_EVENTS_URI', '')
CHECKPOINT = os.getenv('CHECKPOINT_FILE', 'consumer-checkpoint.json')
FLUSH_SECONDS = float(os.getenv('LANDING_FLUSH_SECONDS', '20'))
FLUSH_RECORDS = 2000

_queue = queue.Queue(maxsize=100000)
_lock = threading.Lock()
_buf = []
_buf_seq = None
_last_seq = None
_created = None
_s3 = None


def publish(event_type, **fields):
    event = {'event_id': str(uuid.uuid4()), 'event_type': event_type,
             'event_ts': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'), 'schema_version': 1}
    event.update(fields)
    if MODE == 'local':
        live.add(event)
        return
    key = event['session_id'] if event_type == 'search_performed' else event['flight_id']
    try:
        _queue.put_nowait((key, json.dumps(event, separators=(',', ':')).encode()))
    except queue.Full:
        log.error('queue full, event dropped: %s', event['event_id'])


def _publisher():
    import boto3
    k = boto3.client('kinesis', region_name=REGION)
    while True:
        batch = [_queue.get()]
        end = time.monotonic() + 0.1
        while len(batch) < 500:
            try:
                batch.append(_queue.get(timeout=max(0.0, end - time.monotonic())))
            except queue.Empty:
                break
        pending = batch
        for attempt in range(8):
            try:
                r = k.put_records(StreamName=STREAM, Records=[{'Data': d, 'PartitionKey': p} for p, d in pending])
                if not r['FailedRecordCount']:
                    pending = []
                    break
                pending = [pending[i] for i, x in enumerate(r['Records']) if 'ErrorCode' in x]
            except Exception as ex:
                log.warning('put_records failed: %s', ex)
            time.sleep(min(0.2 * 2 ** attempt, 5))
        if pending:
            log.error('dropping %d events after retries', len(pending))


def _client(name):
    import boto3
    return boto3.client(name, region_name=REGION)


def _read_checkpoint():
    try:
        with open(CHECKPOINT) as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def _write_checkpoint(seq):
    try:
        with open(CHECKPOINT, 'w') as f:
            json.dump({'created': _created, 'seq': seq}, f)
    except OSError as ex:
        log.warning('cannot write checkpoint: %s', ex)


def flush():
    # Writes the buffered events to the landing zone as one gzip JSON-lines object.
    global _buf, _buf_seq
    if MODE == 'local' or not RAW_URI:
        return
    with _lock:
        if not _buf:
            return
        u = urlparse(RAW_URI)
        prefix = u.path.strip('/')
        name = 'part-%s-%s.json.gz' % (datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S'), uuid.uuid4().hex[:8])
        body = gzip.compress((chr(10).join(_buf) + chr(10)).encode())
        _client('s3').put_object(Bucket=u.netloc, Key=(prefix + '/' if prefix else '') + name, Body=body)
        seq = _buf_seq
        _buf, _buf_seq = [], None
    _write_checkpoint(seq)


def _open_iterator(k):
    global _created
    s = k.describe_stream_summary(StreamName=STREAM)['StreamDescriptionSummary']
    _created = s['StreamCreationTimestamp'].isoformat()
    shard = k.list_shards(StreamName=STREAM)['Shards'][0]['ShardId']
    seq = _last_seq
    if not seq:
        cp = _read_checkpoint()
        if cp.get('created') == _created:
            seq = cp.get('seq')
    if seq:
        try:
            return k.get_shard_iterator(StreamName=STREAM, ShardId=shard, ShardIteratorType='AFTER_SEQUENCE_NUMBER',
                                        StartingSequenceNumber=seq)['ShardIterator']
        except Exception as ex:
            log.warning('checkpoint unusable (%s), starting at LATEST', ex)
    return k.get_shard_iterator(StreamName=STREAM, ShardId=shard, ShardIteratorType='LATEST')['ShardIterator']


def _consumer():
    global _buf_seq, _last_seq
    k = _client('kinesis')
    it, last_flush = None, time.monotonic()
    while True:
        try:
            if it is None:
                it = _open_iterator(k)
            r = k.get_records(ShardIterator=it, Limit=2000)
            it = r.get('NextShardIterator')
            with _lock:
                for rec in r['Records']:
                    try:
                        e = json.loads(rec['Data'])
                    except ValueError:
                        continue
                    if not isinstance(e, dict):
                        continue
                    live.add(e)
                    _buf.append(json.dumps(e, separators=(',', ':'), ensure_ascii=False))
                    _buf_seq = _last_seq = rec['SequenceNumber']
                n = len(_buf)
            if n and (n >= FLUSH_RECORDS or time.monotonic() - last_flush >= FLUSH_SECONDS):
                flush()
                last_flush = time.monotonic()
            time.sleep(0.2 if r['Records'] else 0.5)
        except Exception as ex:
            log.warning('consumer error: %s', ex)
            it = None
            time.sleep(3)


def start():
    if MODE == 'local':
        log.info('EVENTS_MODE=local: Kinesis disabled, live view fed in-process')
        return
    for fn in (_publisher, _consumer):
        threading.Thread(target=fn, daemon=True, name=fn.__name__).start()
