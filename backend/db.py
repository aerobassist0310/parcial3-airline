import os
import sqlite3
from contextlib import contextmanager

PATH = os.getenv('SQLITE_PATH', 'airline.db')
IntegrityError = sqlite3.IntegrityError

SCHEMA = [
    '''CREATE TABLE IF NOT EXISTS flights (
        flight_id TEXT PRIMARY KEY, route TEXT NOT NULL, flight_date TEXT NOT NULL,
        capacity INTEGER NOT NULL CHECK(capacity > 0),
        seats_available INTEGER NOT NULL CHECK(seats_available >= 0),
        price_cents INTEGER NOT NULL CHECK(price_cents > 0),
        CHECK(seats_available <= capacity))''',
    'CREATE INDEX IF NOT EXISTS flights_search ON flights(route, flight_date)',
    '''CREATE TABLE IF NOT EXISTS reservations (
        reservation_id TEXT PRIMARY KEY,
        flight_id TEXT NOT NULL REFERENCES flights(flight_id),
        status TEXT NOT NULL CHECK(status IN ('CONFIRMED', 'CANCELLED')),
        passenger_name TEXT NOT NULL, fare_class TEXT NOT NULL,
        price_cents INTEGER NOT NULL, route TEXT NOT NULL, flight_date TEXT NOT NULL)''',
]


def start():
    c = sqlite3.connect(PATH, timeout=30)
    try:
        c.execute('PRAGMA journal_mode=WAL')
        for sql in SCHEMA:
            c.execute(sql)
        c.commit()
    finally:
        c.close()


@contextmanager
def connection():
    c = sqlite3.connect(PATH, timeout=30)
    c.row_factory = sqlite3.Row
    c.execute('PRAGMA foreign_keys=ON')
    try:
        yield c
        c.commit()
    except BaseException:
        c.rollback()
        raise
    finally:
        c.close()
