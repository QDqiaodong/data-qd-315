"""Coordinate explicitly compensatable reservations across local HTTP pools."""
import re
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler


TICKET = re.compile(r'[a-z][a-z0-9-]{0,63}')


class Pool:
    def __init__(self, path, capacity):
        if type(capacity) is not int or not 0 <= capacity < 2**63:
            raise ValueError('invalid capacity')
        self.path = path
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            db.execute('CREATE TABLE IF NOT EXISTS capacity (id INTEGER PRIMARY KEY CHECK(id=1), slots INTEGER)')
            db.execute('INSERT OR IGNORE INTO capacity VALUES (1,?)', (capacity,))
            if db.execute('SELECT slots FROM capacity').fetchone() != (capacity,):
                raise ValueError('capacity differs from existing pool')
            db.execute('CREATE TABLE IF NOT EXISTS holds (ticket TEXT PRIMARY KEY)')

    def _db(self):
        return closing(sqlite3.connect(self.path, timeout=2))

    def reserve(self, ticket):
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            if db.execute('SELECT 1 FROM holds WHERE ticket=?', (ticket,)).fetchone():
                return True
            capacity = db.execute('SELECT slots FROM capacity').fetchone()[0]
            used = db.execute('SELECT COUNT(*) FROM holds').fetchone()[0]
            if used >= capacity:
                return False
            db.execute('INSERT INTO holds VALUES (?)', (ticket,))
            return True

    def release(self, ticket):
        with self._db() as db, db:
            db.execute('DELETE FROM holds WHERE ticket=?', (ticket,))

    def tickets(self):
        with self._db() as db:
            return tuple(row[0] for row in db.execute('SELECT ticket FROM holds ORDER BY ticket'))


def handler(pool):
    class Participant(BaseHTTPRequestHandler):
        def _ticket(self):
            return re.fullmatch(r'/holds/([a-z][a-z0-9-]{0,63})', self.path)

        def _reply(self, status):
            self.send_response(status)
            self.send_header('Content-Length', '0')
            self.end_headers()

        def do_PUT(self):
            ticket = self._ticket()
            if ticket is None:
                self._reply(404)
            else:
                self._reply(204 if pool.reserve(ticket[1]) else 409)

        def do_DELETE(self):
            ticket = self._ticket()
            if ticket is None:
                self._reply(404)
            else:
                pool.release(ticket[1])
                self._reply(204)

        def log_message(self, fmt, *args):
            pass

    return Participant


@dataclass(frozen=True)
class Outcome:
    state: str
    actions: tuple


def _call(endpoint, method, ticket):
    conn = HTTPConnection(*endpoint, timeout=2)
    try:
        conn.request(method, '/holds/' + ticket)
        response = conn.getresponse()
        with response:
            return response.status
    except (OSError, HTTPException):
        return None
    finally:
        conn.close()


def acquire(ticket, participants):
    if not isinstance(ticket, str) or not TICKET.fullmatch(ticket):
        raise ValueError('invalid ticket')
    participants = tuple(participants)
    if not participants or len({name for name, _ in participants}) != len(participants):
        raise ValueError('expected a nonempty list of unique participants')
    actions, confirmed = [], []
    for name, endpoint in participants:
        status = _call(endpoint, 'PUT', ticket)
        actions.append((name, 'reserve', status))
        if status == 204:
            confirmed.append((name, endpoint))
            continue
        if status != 409:
            return Outcome('unknown', tuple(actions))
        complete = True
        for applied, remote in reversed(confirmed):
            status = _call(remote, 'DELETE', ticket)
            actions.append((applied, 'release', status))
            complete = complete and status == 204
        return Outcome('compensated' if complete else 'unknown', tuple(actions))
    return Outcome('committed', tuple(actions))
