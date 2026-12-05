"""Coordinate explicitly compensatable reservations across local HTTP pools."""

import re
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler

TICKET = re.compile(r'[a-z][a-z0-9-]{0,63}')
HOST = '127.0.0.1'
OLD_PATH = re.compile(r'/holds/([a-z][a-z0-9-]{0,63})')
WORKFLOW_PATH = re.compile(r'/workflow-holds/([a-z][a-z0-9-]{0,63})')

_DECISION_ADMITTED = 'admitted'
_DECISION_REJECTED = 'rejected'
_DECISION_WITHDRAWN = 'withdrawn'


class Pool:
    def __init__(self, path, capacity):
        if type(capacity) is not int or not 0 <= capacity < 2**63:
            raise ValueError('invalid capacity')
        self.path = path
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            db.execute('CREATE TABLE IF NOT EXISTS capacity '
                       '(id INTEGER PRIMARY KEY CHECK(id=1), slots INTEGER)')
            db.execute('INSERT OR IGNORE INTO capacity VALUES (1,?)', (capacity,))
            if db.execute('SELECT slots FROM capacity').fetchone() != (capacity,):
                raise ValueError('capacity differs from existing pool')
            db.execute('CREATE TABLE IF NOT EXISTS holds (ticket TEXT PRIMARY KEY)')
            # Managed reservations use a separate ticket namespace from /holds.
            # A decision is durable: admitted holds one slot until withdrawal,
            # rejected never holds a slot, withdrawn can never hold one again.
            db.execute('CREATE TABLE IF NOT EXISTS workflow_holds ('
                       'ticket TEXT PRIMARY KEY, '
                       "decision TEXT NOT NULL CHECK(decision IN "
                       "('admitted','rejected','withdrawn')))")

    def _db(self):
        return closing(sqlite3.connect(self.path, timeout=2))

    def _used(self, db):
        return db.execute(
            'SELECT (SELECT COUNT(*) FROM holds) + '
            "(SELECT COUNT(*) FROM workflow_holds WHERE decision='admitted')"
        ).fetchone()[0]

    def reserve(self, ticket):
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            if db.execute('SELECT 1 FROM holds WHERE ticket=?', (ticket,)).fetchone():
                return True
            capacity = db.execute('SELECT slots FROM capacity').fetchone()[0]
            if self._used(db) >= capacity:
                return False
            db.execute('INSERT INTO holds VALUES (?)', (ticket,))
            return True

    def release(self, ticket):
        with self._db() as db, db:
            db.execute('DELETE FROM holds WHERE ticket=?', (ticket,))

    def tickets(self):
        with self._db() as db:
            return tuple(row[0] for row in db.execute('SELECT ticket FROM holds ORDER BY ticket'))

    def workflow_put(self, ticket):
        """Return the durable decision for this managed application."""
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT decision FROM workflow_holds WHERE ticket=?',
                             (ticket,)).fetchone()
            if row is not None:
                decision = row[0]
                if decision == _DECISION_ADMITTED:
                    return 204
                if decision == _DECISION_REJECTED:
                    return 409
                return 410
            capacity = db.execute('SELECT slots FROM capacity').fetchone()[0]
            if self._used(db) >= capacity:
                db.execute("INSERT INTO workflow_holds VALUES (?, 'rejected')", (ticket,))
                return 409
            db.execute("INSERT INTO workflow_holds VALUES (?, 'admitted')", (ticket,))
            return 204

    def workflow_delete(self, ticket):
        """Release any slot and durably prevent this ticket from taking one."""
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT decision FROM workflow_holds WHERE ticket=?',
                             (ticket,)).fetchone()
            if row is None:
                db.execute("INSERT INTO workflow_holds VALUES (?, 'withdrawn')", (ticket,))
            elif row[0] != _DECISION_WITHDRAWN:
                db.execute("UPDATE workflow_holds SET decision='withdrawn' WHERE ticket=?",
                           (ticket,))
            return 204


def handler(pool):
    class Participant(BaseHTTPRequestHandler):
        def _reply(self, status):
            self.send_response(status)
            self.send_header('Content-Length', '0')
            self.end_headers()

        def do_PUT(self):
            old = OLD_PATH.fullmatch(self.path)
            managed = WORKFLOW_PATH.fullmatch(self.path)
            if old is not None:
                self._reply(204 if pool.reserve(old.group(1)) else 409)
            elif managed is not None:
                self._reply(pool.workflow_put(managed.group(1)))
            else:
                self._reply(404)

        def do_DELETE(self):
            old = OLD_PATH.fullmatch(self.path)
            managed = WORKFLOW_PATH.fullmatch(self.path)
            if old is not None:
                pool.release(old.group(1))
                self._reply(204)
            elif managed is not None:
                self._reply(pool.workflow_delete(managed.group(1)))
            else:
                self._reply(404)

        def log_message(self, fmt, *args):
            pass

    return Participant


@dataclass(frozen=True)
class Outcome:
    state: str
    actions: tuple


def _request(endpoint, method, path):
    conn = HTTPConnection(*endpoint, timeout=2)
    try:
        conn.request(method, path)
        response = conn.getresponse()
        with response:
            return response.status
    except (OSError, HTTPException):
        return None
    finally:
        conn.close()


def _call(endpoint, method, ticket):
    return _request(endpoint, method, '/holds/' + ticket)


def _managed_call(endpoint, method, ticket):
    return _request(endpoint, method, '/workflow-holds/' + ticket)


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


def _validate_ticket(ticket):
    if not isinstance(ticket, str) or not TICKET.fullmatch(ticket):
        raise ValueError('invalid ticket')
    return ticket


def _validate_participants(participants):
    try:
        items = list(participants)
    except TypeError:
        raise ValueError('expected 1-8 ordered participants') from None
    if not 1 <= len(items) <= 8:
        raise ValueError('expected 1-8 ordered participants')
    parsed, names, endpoints = [], set(), set()
    for item in items:
        try:
            name, endpoint = item
            host, port = endpoint
        except (TypeError, ValueError):
            raise ValueError('invalid participant') from None
        if not isinstance(name, str) or not TICKET.fullmatch(name):
            raise ValueError('invalid participant name')
        if host != HOST:
            raise ValueError('invalid participant host')
        if type(port) is not int or not 1 <= port <= 65535:
            raise ValueError('invalid participant port')
        if name in names or (host, port) in endpoints:
            raise ValueError('duplicate participant')
        names.add(name)
        endpoints.add((host, port))
        parsed.append((name, host, port))
    return tuple(parsed)


class DurableCoordinator:
    """Durable, resumable coordination for managed workflow reservations."""

    MAX_TICKETS = 1024
    MAX_PARTICIPANTS = 8

    def __init__(self, path):
        self.path = path
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            db.execute('CREATE TABLE IF NOT EXISTS workflows ('
                       'ticket TEXT PRIMARY KEY, state TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS workflow_steps ('
                       'ticket TEXT NOT NULL, position INTEGER NOT NULL, '
                       'name TEXT NOT NULL, host TEXT NOT NULL, port INTEGER NOT NULL, '
                       'phase TEXT NOT NULL, PRIMARY KEY (ticket, position))')

    def _db(self):
        return closing(sqlite3.connect(self.path, timeout=2))

    def _read(self, ticket):
        with self._db() as db:
            row = db.execute('SELECT state FROM workflows WHERE ticket=?',
                             (ticket,)).fetchone()
            if row is None:
                return None, ()
            rows = db.execute(
                'SELECT position,name,host,port,phase FROM workflow_steps '
                'WHERE ticket=? ORDER BY position', (ticket,)).fetchall()
        return row[0], [{'position': r[0], 'name': r[1], 'host': r[2],
                         'port': r[3], 'phase': r[4]} for r in rows]

    def _reload(self, ticket):
        return self._read(ticket)[1]

    def snapshot(self, ticket):
        """Return the durable state and per-participant phases, or None."""
        state, steps = self._read(ticket)
        if state is None:
            return None
        return state, tuple((step['name'], step['phase']) for step in steps)

    def _set_state(self, ticket, state):
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            db.execute('UPDATE workflows SET state=? WHERE ticket=?', (state, ticket))

    def _set_phase(self, ticket, position, phase):
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            db.execute('UPDATE workflow_steps SET phase=? WHERE ticket=? AND position=?',
                       (phase, ticket, position))

    def _register(self, ticket, participants):
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT state FROM workflows WHERE ticket=?',
                             (ticket,)).fetchone()
            rows = db.execute(
                'SELECT name,host,port FROM workflow_steps '
                'WHERE ticket=? ORDER BY position', (ticket,)).fetchall()
            if row is None:
                count = db.execute('SELECT COUNT(*) FROM workflows').fetchone()[0]
                if count >= self.MAX_TICKETS:
                    raise ValueError('too many managed tickets')
                db.execute("INSERT INTO workflows VALUES (?, 'open')", (ticket,))
                for position, (name, host, port) in enumerate(participants):
                    db.execute('INSERT INTO workflow_steps '
                               "VALUES (?, ?, ?, ?, ?, 'pending')",
                               (ticket, position, name, host, port))
                state = 'open'
            else:
                stored = tuple(tuple(r) for r in rows)
                if stored != tuple(participants):
                    raise ValueError('participants differ from the registered workflow')
                state = row[0]
        return state, self._reload(ticket)

    def acquire(self, ticket, participants):
        ticket = _validate_ticket(ticket)
        participants = _validate_participants(participants)
        state, steps = self._register(ticket, participants)
        if state == 'committed':
            return 'committed'
        if state == 'compensated':
            return 'compensated'
        if state == 'withdrawing':
            return self._withdraw(ticket, steps)
        return self._acquire(ticket, steps)

    def cancel(self, ticket):
        ticket = _validate_ticket(ticket)
        state, steps = self._read(ticket)
        if state is None:
            raise ValueError('ticket is not registered')
        if state == 'committed':
            raise ValueError('workflow is already committed')
        if state == 'compensated':
            return 'compensated'
        if state == 'withdrawing':
            return self._withdraw(ticket, steps)
        # Persist the withdrawal intent before contacting any pool.  Once this
        # is durable, acquire() can only continue withdrawing as well.
        self._set_state(ticket, 'withdrawing')
        return self._withdraw(ticket, steps)

    def _acquire(self, ticket, steps):
        for step in steps:
            if step['phase'] == 'admitted':
                continue
            if step['phase'] == 'rejected':
                self._set_state(ticket, 'withdrawing')
                return self._withdraw(ticket, self._reload(ticket))
            if step['phase'] == 'pending':
                # Record the send intent before the request can reach a pool.
                self._set_phase(ticket, step['position'], 'sending')
                step['phase'] = 'sending'
            status = _managed_call((step['host'], step['port']), 'PUT', ticket)
            if status == 204:
                self._set_phase(ticket, step['position'], 'admitted')
                step['phase'] = 'admitted'
                continue
            if status == 409:
                self._set_phase(ticket, step['position'], 'rejected')
                step['phase'] = 'rejected'
                self._set_state(ticket, 'withdrawing')
                return self._withdraw(ticket, self._reload(ticket))
            if status == 410:
                # The pool has already confirmed a withdrawal for this ticket;
                # it can never admit it again, so the prefix must be withdrawn.
                self._set_phase(ticket, step['position'], 'rejected')
                step['phase'] = 'rejected'
                self._set_state(ticket, 'withdrawing')
                return self._withdraw(ticket, self._reload(ticket))
            # No confirmation: keep the confirmed prefix and do not contact
            # any later pool.  A later call resumes this same request.
            return 'unknown'
        self._set_state(ticket, 'committed')
        return 'committed'

    def _withdraw(self, ticket, steps):
        for step in reversed(steps):
            # Never-sent pools need no operation.  A confirmed rejection never
            # took capacity either.  Released pools are already satisfied.
            if step['phase'] in ('pending', 'rejected', 'released'):
                continue
            status = _managed_call((step['host'], step['port']), 'DELETE', ticket)
            if status != 204:
                # Only 204 proves that this pool released and can no longer take
                # the old request.  Earlier pools must remain untouched.
                return 'unknown'
            self._set_phase(ticket, step['position'], 'released')
            step['phase'] = 'released'
        self._set_state(ticket, 'compensated')
        return 'compensated'
