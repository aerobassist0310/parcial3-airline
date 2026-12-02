import json
import logging
import os
import re
import uuid
from datetime import date
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse, unquote

from . import db, events, live, star

WEB = Path(__file__).resolve().parents[1] / 'frontend'
log = logging.getLogger('airline')
CANCEL = re.compile(r'/reservations/([^/]+)/cancel')


class BadRequest(Exception):
    pass


def clean_route(value):
    value = ''.join(str(value).split()).upper()
    if not re.fullmatch(r'[A-Z]{3}-[A-Z]{3}', value):
        raise BadRequest('Ruta esperada AAA-BBB')
    return value


def text(body, name, limit=200):
    value = body.get(name)
    if not isinstance(value, str) or not value.strip() or len(value) > limit:
        raise BadRequest('Campo invalido: ' + name)
    return value.strip()


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, fmt, *args):
        log.info(fmt, *args)

    def send(self, code, value, mime='application/json; charset=utf-8'):
        payload = json.dumps(value, ensure_ascii=False).encode() if mime.startswith('application/json') else value
        self.send_response(code)
        self.send_header('Content-Type', mime)
        self.send_header('Content-Length', str(len(payload)))
        self.send_header('X-Content-Type-Options', 'nosniff')
        self.end_headers()
        self.wfile.write(payload)

    def page(self, name, mime):
        f = WEB / name
        if not f.is_file():
            return self.send(404, {'detail': 'frontend no disponible'})
        return self.send(200, f.read_bytes(), mime)

    def do_GET(self):
        self.dispatch('GET')

    def do_POST(self):
        self.dispatch('POST')

    def cancel(self, rid):
        event = None
        with db.connection() as c:
            row = c.execute('SELECT * FROM reservations WHERE reservation_id=?', (rid,)).fetchone()
            if not row:
                code, response = 404, {'detail': 'Reserva inexistente'}
            elif row['status'] == 'CANCELLED' or c.execute(
                    'UPDATE reservations SET status=? WHERE reservation_id=? AND status=?',
                    ('CANCELLED', rid, 'CONFIRMED')).rowcount == 0:
                code, response = 409, {'detail': 'La reserva ya esta cancelada'}
            else:
                c.execute('UPDATE flights SET seats_available=seats_available+1 WHERE flight_id=?', (row['flight_id'],))
                code = 200
                response = {'reservation_id': rid, 'flight_id': row['flight_id'], 'status': 'CANCELLED',
                            'passenger_name': row['passenger_name']}
                event = dict(reservation_id=rid, flight_id=row['flight_id'], route=row['route'],
                             flight_date=row['flight_date'], fare_class=row['fare_class'],
                             price_cents=row['price_cents'])
        if event:
            events.publish('reservation_cancelled', **event)
        return self.send(code, response)

    def dispatch(self, method):
        try:
            u = urlparse(self.path)
            query = parse_qs(u.query)
            path = u.path
            if method == 'GET':
                if path == '/':
                    return self.page('index.html', 'text/html; charset=utf-8')
                if path == '/manager':
                    return self.page('manager.html', 'text/html; charset=utf-8')
                if path in ('/app.js', '/style.css'):
                    mime = 'text/javascript; charset=utf-8' if path.endswith('.js') else 'text/css; charset=utf-8'
                    return self.page(path[1:], mime)
                if path == '/health':
                    return self.send(200, {'status': 'ok'})
                if path == '/flights/search':
                    route = clean_route(query.get('origin', [''])[0] + '-' + query.get('destination', [''])[0])
                    origin, destination = route.split('-')
                    day = date.fromisoformat(query.get('date', [''])[0]).isoformat()
                    with db.connection() as c:
                        rows = c.execute('SELECT flight_id, route, flight_date, seats_available, price_cents '
                                         'FROM flights WHERE route=? AND flight_date=? AND seats_available>0 '
                                         'ORDER BY flight_id', (route, day)).fetchall()
                    sid = (self.headers.get('X-Session-Id') or '').strip()[:100] or 's-' + uuid.uuid4().hex
                    events.publish('search_performed', session_id=sid, origin=origin, destination=destination,
                                   travel_date=day, results_count=len(rows))
                    return self.send(200, [dict(r) for r in rows])
                if path.startswith('/reservations/'):
                    rid = unquote(path[len('/reservations/'):])
                    with db.connection() as c:
                        row = c.execute('SELECT reservation_id, flight_id, status, passenger_name '
                                        'FROM reservations WHERE reservation_id=?', (rid,)).fetchone()
                    return self.send(200 if row else 404, dict(row) if row else {'detail': 'Reserva inexistente'})
                if path == '/analytics/live':
                    window = int(query.get('window', ['5'])[0])
                    if not 1 <= window <= 60:
                        raise BadRequest('window debe estar entre 1 y 60')
                    return self.send(200, live.counts(window))
                if path == '/admin/refresh-status':
                    return self.send(200, star.status())
            else:
                length = int(self.headers.get('Content-Length', '0'))
                if length < 0 or length > 16384:
                    raise BadRequest('Tamano JSON invalido')
                raw = self.rfile.read(length) if length else b''
                m = CANCEL.fullmatch(path)
                if m:
                    return self.cancel(unquote(m.group(1)))
                if path == '/admin/refresh-star':
                    return self.send(202, {'job_id': star.start()})
                body = json.loads(raw) if raw else None
                if not isinstance(body, dict):
                    raise BadRequest('Se espera un objeto JSON')
                if path == '/admin/flights':
                    fid = text(body, 'flight_id')
                    route = clean_route(body.get('route', ''))
                    day = date.fromisoformat(text(body, 'flight_date')).isoformat()
                    capacity, price = body.get('capacity'), body.get('price_cents')
                    if type(capacity) is not int or capacity <= 0 or type(price) is not int or price <= 0:
                        raise BadRequest('Capacidad y precio deben ser enteros positivos')
                    try:
                        with db.connection() as c:
                            c.execute('INSERT INTO flights VALUES (?,?,?,?,?,?)',
                                      (fid, route, day, capacity, capacity, price))
                    except db.IntegrityError:
                        return self.send(409, {'detail': 'El vuelo ya existe'})
                    return self.send(201, {'flight_id': fid, 'route': route, 'flight_date': day,
                                           'capacity': capacity, 'price_cents': price})
                if path == '/reservations':
                    fid = text(body, 'flight_id')
                    name = text(body, 'passenger_name')
                    fare = text(body, 'fare_class').upper()
                    if fare not in ('ECONOMY', 'BUSINESS'):
                        raise BadRequest('Clase invalida')
                    rid = uuid.uuid4().hex
                    event = None
                    with db.connection() as c:
                        fl = c.execute('SELECT route, flight_date, price_cents FROM flights WHERE flight_id=?',
                                       (fid,)).fetchone()
                        if not fl:
                            code, response = 404, {'detail': 'Vuelo inexistente'}
                        elif c.execute('UPDATE flights SET seats_available=seats_available-1 '
                                       'WHERE flight_id=? AND seats_available>0', (fid,)).rowcount == 0:
                            code, response = 409, {'detail': 'Sin cupos'}
                        else:
                            c.execute('INSERT INTO reservations VALUES (?,?,?,?,?,?,?,?)',
                                      (rid, fid, 'CONFIRMED', name, fare, fl['price_cents'], fl['route'], fl['flight_date']))
                            code = 201
                            response = {'reservation_id': rid, 'flight_id': fid, 'status': 'CONFIRMED',
                                        'passenger_name': name}
                            event = dict(reservation_id=rid, flight_id=fid, route=fl['route'],
                                         flight_date=fl['flight_date'], fare_class=fare, price_cents=fl['price_cents'])
                    if event:
                        events.publish('reservation_created', **event)
                    return self.send(code, response)
            return self.send(404, {'detail': 'Ruta inexistente'})
        except (ValueError, BadRequest, KeyError) as e:
            return self.send(422, {'detail': str(e)})
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception:
            log.exception('request failed')
            return self.send(500, {'detail': 'Error interno; revisar los registros'})


class Server(ThreadingHTTPServer):
    request_queue_size = 256
    daemon_threads = True


def main():
    logging.basicConfig(level=logging.INFO)
    db.start()
    events.start()
    Server((os.getenv('APP_HOST', '127.0.0.1'), int(os.getenv('APP_PORT', '8000'))), Handler).serve_forever()


if __name__ == '__main__':
    main()
