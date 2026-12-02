# Analytical path: full, idempotent rebuild of the star schema with Athena CTAS (drop + recreate).
import csv
import io
import logging
import os
import threading
import time
import uuid
from datetime import date, timedelta
from urllib.parse import urlparse

from . import events

log = logging.getLogger('airline.star')
REGION = os.getenv('AWS_REGION', 'us-east-1')
DATABASE = os.getenv('ATHENA_DATABASE', 'airline_star')
WORKGROUP = os.getenv('ATHENA_WORKGROUP', 'airline-wg')
RAW_URI = os.getenv('RAW_EVENTS_URI', '')
STAR_URI = os.getenv('STAR_URI', '').rstrip('/')
REF_DIR = os.getenv('REF_DIR', 'ref')
DAYS = ['Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday']

_state = {'state': 'NONE', 'job_id': None, 'error': None}
_lock = threading.Lock()
_clients = {}


def start():
    with _lock:
        if _state['state'] == 'RUNNING':
            return _state['job_id']
        job = uuid.uuid4().hex[:12]
        _state.update(state='RUNNING', job_id=job, error=None)
    threading.Thread(target=_run, daemon=True).start()
    return job


def status():
    with _lock:
        out = {'state': _state['state'], 'job_id': _state['job_id']}
        if _state['error']:
            out['error'] = _state['error']
        return out


def _run():
    t0 = time.time()
    try:
        events.flush()
        _rebuild()
        state, err = 'SUCCEEDED', None
    except Exception as ex:
        log.exception('refresh failed')
        state, err = 'FAILED', str(ex)[:300]
    log.info('refresh %s in %.0fs', state, time.time() - t0)
    with _lock:
        _state.update(state=state, error=err)


def _aws(name):
    if name not in _clients:
        import boto3
        _clients[name] = boto3.client(name, region_name=REGION)
    return _clients[name]


def run(sql, with_db=True):
    a = _aws('athena')
    kw = {'QueryString': sql, 'WorkGroup': WORKGROUP}
    if with_db:
        kw['QueryExecutionContext'] = {'Database': DATABASE}
    qid = a.start_query_execution(**kw)['QueryExecutionId']
    t0 = time.time()
    while True:
        st = a.get_query_execution(QueryExecutionId=qid)['QueryExecution']['Status']
        if st['State'] in ('SUCCEEDED', 'FAILED', 'CANCELLED'):
            break
        if time.time() - t0 > 600:
            raise TimeoutError('Athena query too slow: ' + sql[:100])
        time.sleep(1)
    if st['State'] != 'SUCCEEDED':
        raise RuntimeError('%s: %s | %s' % (st['State'], st.get('StateChangeReason'), sql[:150]))


def _split(uri):
    u = urlparse(uri)
    return u.netloc, u.path.strip('/')


def _clear(uri):
    bucket, prefix = _split(uri)
    if not prefix:
        raise ValueError('refusing to clear a bucket root: ' + uri)
    s3 = _aws('s3')
    for page in s3.get_paginator('list_objects_v2').paginate(Bucket=bucket, Prefix=prefix + '/'):
        keys = [{'Key': o['Key']} for o in page.get('Contents', [])]
        if keys:
            s3.delete_objects(Bucket=bucket, Delete={'Objects': keys})


def _put(uri, data):
    bucket, key = _split(uri)
    _aws('s3').put_object(Bucket=bucket, Key=key, Body=data)


def _ref(name):
    with open(os.path.join(REF_DIR, name), 'rb') as f:
        return f.read()


def _dim_date_csv():
    hol = {}
    with open(os.path.join(REF_DIR, 'holidays_ref.csv'), newline='', encoding='utf-8-sig') as f:
        for row in csv.DictReader(f):
            hol[row['date']] = row['holiday_name']

    def is_h(d):
        return d.isoformat() in hol

    out = io.StringIO()
    w = csv.writer(out, lineterminator=chr(10))
    w.writerow(['date_key', 'full_date', 'yr', 'mo', 'qtr', 'wd', 'weekday_name', 'is_weekend', 'is_holiday',
                'holiday_name', 'is_long_weekend'])
    one = timedelta(days=1)
    d = date(2023, 1, 1)
    while d <= date(2027, 12, 31):
        wd = d.weekday()
        if wd in (0, 4):
            long_we = is_h(d)
        elif wd == 5:
            long_we = is_h(d - one) or is_h(d + 2 * one)
        elif wd == 6:
            long_we = is_h(d - 2 * one) or is_h(d + one)
        else:
            long_we = False
        w.writerow([d.strftime('%Y%m%d'), d.isoformat(), d.year, d.month, (d.month - 1) // 3 + 1, wd + 1, DAYS[wd],
                    str(wd >= 5).lower(), str(is_h(d)).lower(), hol.get(d.isoformat(), ''), str(long_we).lower()])
        d += one
    return out.getvalue().encode('utf-8')


def _csv_table(name, cols, folder):
    run('CREATE EXTERNAL TABLE IF NOT EXISTS %s (%s) ROW FORMAT SERDE %s LOCATION %s TBLPROPERTIES (%s)' % (
        name, ', '.join(c + ' string' for c in cols), "'org.apache.hadoop.hive.serde2.OpenCSVSerde'",
        "'%s/stage/%s/'" % (STAR_URI, folder), "'skip.header.line.count'='1'"))


def _ctas(name, select, partitioned_by=None):
    run('DROP TABLE IF EXISTS ' + name)
    _clear('%s/%s/' % (STAR_URI, name))
    props = "format='PARQUET', external_location='%s/%s/'" % (STAR_URI, name)
    if partitioned_by:
        props += ", partitioned_by=ARRAY['%s']" % partitioned_by
    run('CREATE TABLE %s WITH (%s) AS %s' % (name, props, select))


EVENTS = '''WITH e AS (
 SELECT event_id, event_type, event_ts, results_count, reservation_id, fare_class, price_cents,
  CASE WHEN event_type = 'search_performed' THEN origin || '-' || destination ELSE route END AS rt,
  TRY_CAST(substr(event_ts, 1, 10) AS date) AS day,
  ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_ts) AS rn
 FROM raw_events WHERE event_id IS NOT NULL AND event_ts IS NOT NULL) '''

JOINS = ('JOIN dim_route r ON r.route = e.rt AND e.day >= r.valid_from AND e.day < r.valid_to '
         'JOIN dim_date d ON d.full_date = e.day ')


def _rebuild():
    if not STAR_URI or not RAW_URI:
        raise RuntimeError('STAR_URI and RAW_EVENTS_URI must be set')
    run('CREATE DATABASE IF NOT EXISTS ' + DATABASE, with_db=False)
    _put(STAR_URI + '/stage/routes/routes.csv', _ref('routes_ref.csv'))
    _put(STAR_URI + '/stage/hist/hist.csv', _ref('route_category_history.csv'))
    _put(STAR_URI + '/stage/dates/dates.csv', _dim_date_csv())
    run('CREATE EXTERNAL TABLE IF NOT EXISTS raw_events (event_id string, event_type string, event_ts string, '
        'schema_version int, session_id string, origin string, destination string, travel_date string, '
        'results_count int, reservation_id string, flight_id string, route string, flight_date string, '
        "fare_class string, price_cents bigint) ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe' "
        "WITH SERDEPROPERTIES ('ignore.malformed.json'='true') LOCATION '%s'" % RAW_URI)
    _csv_table('stg_routes', ['route', 'origin', 'destination', 'region'], 'routes')
    _csv_table('stg_hist', ['route', 'route_category', 'effective_date'], 'hist')
    _csv_table('stg_dates', ['date_key', 'full_date', 'yr', 'mo', 'qtr', 'wd', 'weekday_name', 'is_weekend',
                             'is_holiday', 'holiday_name', 'is_long_weekend'], 'dates')
    _ctas('dim_date',
          'SELECT CAST(date_key AS integer) AS date_key, CAST(full_date AS date) AS full_date, '
          'CAST(yr AS integer) AS year, CAST(mo AS integer) AS month, CAST(qtr AS integer) AS quarter, '
          'CAST(wd AS integer) AS weekday, weekday_name, CAST(is_weekend AS boolean) AS is_weekend, '
          'CAST(is_holiday AS boolean) AS is_holiday, holiday_name, CAST(is_long_weekend AS boolean) AS is_long_weekend '
          'FROM stg_dates')
    _ctas('dim_route',
          'WITH h AS (SELECT route, route_category, CAST(effective_date AS date) AS valid_from, '
          'LEAD(CAST(effective_date AS date)) OVER (PARTITION BY route ORDER BY effective_date) AS next_from '
          'FROM stg_hist) '
          'SELECT CAST(ROW_NUMBER() OVER (ORDER BY h.route, h.valid_from) AS integer) AS route_key, h.route, '
          'r.origin, r.destination, r.region, h.route_category, h.valid_from, '
          "COALESCE(h.next_from, DATE '9999-12-31') AS valid_to, h.next_from IS NULL AS is_current "
          'FROM h JOIN stg_routes r ON r.route = h.route')
    _ctas('dim_fare_class',
          "SELECT * FROM (VALUES (1, 'ECONOMY'), (2, 'BUSINESS')) AS t(fare_class_key, fare_class)")
    _ctas('fact_search',
          EVENTS + 'SELECT e.event_id, d.date_key, r.route_key, e.results_count, 1 AS searches, '
          'substr(e.event_ts, 1, 7) AS month FROM e ' + JOINS +
          "WHERE e.rn = 1 AND e.event_type = 'search_performed'", partitioned_by='month')
    _ctas('fact_booking_event',
          EVENTS + 'SELECT e.event_id, d.date_key, r.route_key, f.fare_class_key, e.reservation_id, e.event_type, '
          "CASE WHEN e.event_type = 'reservation_created' THEN 1 ELSE 0 END AS bookings, "
          "CASE WHEN e.event_type = 'reservation_cancelled' THEN 1 ELSE 0 END AS cancellations, "
          "CASE WHEN e.event_type = 'reservation_created' THEN e.price_cents ELSE -e.price_cents END AS revenue_cents "
          'FROM e ' + JOINS + 'JOIN dim_fare_class f ON f.fare_class = upper(e.fare_class) '
          "WHERE e.rn = 1 AND e.event_type IN ('reservation_created', 'reservation_cancelled')")
