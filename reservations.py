"""Coordinate explicitly compensatable reservations across local HTTP pools."""

import fcntl
import json
import multiprocessing
import os
import re
import select
import socket
import sqlite3
import threading
import time
import uuid
from contextlib import closing
from dataclasses import dataclass
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TICKET = re.compile(r'[a-z][a-z0-9-]{0,63}')
HOST = '127.0.0.1'
OLD_PATH = re.compile(r'/holds/([a-z][a-z0-9-]{0,63})')
WORKFLOW_PATH = re.compile(r'/workflow-holds/([a-z][a-z0-9-]{0,63})')
RUN_PATH = re.compile(r'/workflow-runs/([a-z][a-z0-9-]{0,63})/'
                      r'([a-z][a-z0-9-]{0,63})')

_DECISION_ADMITTED = 'admitted'
_DECISION_REJECTED = 'rejected'
_DECISION_WITHDRAWN = 'withdrawn'

# Process-liveness witnesses.  A worker holds an exclusive flock on its witness
# file for its whole lifetime; the kernel releases the lock when the process
# exits, even after SIGKILL.  Pools never trust heartbeats or fixed delays: a
# non-blocking lock attempt failing means the worker is alive, succeeding means
# its exit is confirmed, and any other outcome means liveness is unknown and
# the slot must stay occupied.  PID and process start time additionally pin the
# identity so a reused PID can never inherit a protected reservation.
_WITNESS_GUARD = threading.Lock()
_PROCESS_WITNESSES = {}
_ACTIVE_RUNS = set()
_ACTIVE_RUN_GUARD = threading.Lock()


def _starttime(pid):
    """Return the kernel start-time tick of pid, or None if it cannot be read."""
    try:
        with open('/proc/%d/stat' % pid, 'rb') as handle:
            data = handle.read()
    except OSError:
        return None
    try:
        # Field 2 comm may contain spaces; everything after ')' is fixed width.
        rest = data[data.rfind(b')') + 2:].split()
        return int(rest[19])  # field 22, starttime, relative to boot
    except (IndexError, ValueError):
        return None


def _worker_state(witness):
    """Classify the holder of a witness file: True alive, False exited, None unknown."""
    try:
        descriptor = os.open(witness, os.O_RDWR)
    except OSError:
        # A witness that cannot be opened proves nothing; keep the slot.
        return None
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        except OSError:
            return None
        fcntl.flock(descriptor, fcntl.LOCK_UN)
        return False
    finally:
        os.close(descriptor)


def _process_witness(db_path):
    """Return (path, fd) for this process's durable witness, locking it once."""
    key = os.path.abspath(os.fspath(db_path))
    with _WITNESS_GUARD:
        found = _PROCESS_WITNESSES.get(key)
        if found is not None:
            return found
        directory = key + '.witnesses'
        os.makedirs(directory, mode=0o700, exist_ok=True)
        path = os.path.join(directory,
                            'witness-%d-%s' % (os.getpid(), uuid.uuid4().hex))
        descriptor = os.open(path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(descriptor)
            raise
        # The fd is deliberately never closed: protection must outlast the work
        # callback and end only when this worker process itself exits.
        _PROCESS_WITNESSES[key] = (path, descriptor)
        return path, descriptor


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
            # A protected managed reservation is bound to one actual worker
            # process.  The flock witness decides liveness; pid/starttime pin
            # the identity against PID reuse.
            db.execute('CREATE TABLE IF NOT EXISTS workflow_runs ('
                       'ticket TEXT PRIMARY KEY, run_id TEXT NOT NULL, '
                       'pid INTEGER NOT NULL, starttime INTEGER, '
                       'witness TEXT NOT NULL)')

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
                # Both entry points hand over slots of protected reservations
                # whose worker is confirmed gone before rejecting new work.
                self._reclaim_dead(db)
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

    def _reclaim_dead(self, db):
        """Reclaim protected reservations whose worker exit is confirmed.

        Called while holding the write transaction and only after the real
        capacity has run out.  Alive workers, unknown liveness, unprotected
        managed holds and old /holds all keep counting as occupied.
        """
        rows = db.execute('SELECT ticket, witness FROM workflow_runs').fetchall()
        for ticket, witness in rows:
            if _worker_state(witness) is not False:
                continue
            db.execute('DELETE FROM workflow_runs WHERE ticket=?', (ticket,))
            db.execute("UPDATE workflow_holds SET decision='withdrawn' "
                       'WHERE ticket=?', (ticket,))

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
                    # A durable rejection is replayed even if later capacity
                    # reclamation made room; only a fresh ticket can take it.
                    return 409
                return 410
            capacity = db.execute('SELECT slots FROM capacity').fetchone()[0]
            if self._used(db) >= capacity:
                # Before rejecting the new application, hand over the slots of
                # protected reservations whose worker is confirmed gone.
                self._reclaim_dead(db)
            if self._used(db) >= capacity:
                db.execute("INSERT INTO workflow_holds VALUES (?, 'rejected')", (ticket,))
                return 409
            db.execute("INSERT INTO workflow_holds VALUES (?, 'admitted')", (ticket,))
            return 204

    def workflow_run_put(self, ticket, run_id, witness, claim_pid, claim_start):
        """Protect an admitted managed reservation for one real worker process.

        Never borrows an old /holds slot and never takes new capacity: only an
        existing, still-slot-holding managed reservation can be protected.
        The caller is a trusted same-user local process; the exclusive flock on
        its unique witness file is the authoritative liveness proof, while pid
        plus kernel start time pin identity against PID reuse.  204 confirms
        protection, 409 means the ticket or worker ownership does not match,
        anything else is a temporary inability to confirm.
        """
        if not isinstance(witness, str) or not os.path.isabs(witness):
            return 503
        if type(claim_pid) is not int or not isinstance(claim_start, int):
            return 503
        state = _worker_state(witness)
        if state is None:
            return 503
        # Independently confirm the claimed identity still names one process.
        live_start = _starttime(claim_pid)
        if live_start is not None and live_start != claim_start:
            # The PID was reused by a process that started later.
            return 409
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT decision FROM workflow_holds WHERE ticket=?',
                             (ticket,)).fetchone()
            if row is None or row[0] != _DECISION_ADMITTED:
                # Rejected decisions stay 409, withdrawn/reclaimed stay 410:
                # no slot exists that this run could protect.
                return 409 if row is not None and row[0] == _DECISION_REJECTED else 410
            bound = db.execute(
                'SELECT run_id,pid,starttime,witness FROM workflow_runs '
                'WHERE ticket=?', (ticket,)).fetchone()
            if bound is None:
                if state is False:
                    # A late protection attempt after the worker already
                    # exited, or a witness nobody holds, cannot protect a slot.
                    return 409
                db.execute('INSERT INTO workflow_runs VALUES (?,?,?,?,?)',
                           (ticket, run_id, claim_pid, claim_start, witness))
                return 204
            stored_run, stored_pid, stored_start, stored_witness = bound
            if stored_witness != witness or stored_run != run_id:
                return 409
            if stored_pid != claim_pid or stored_start != claim_start:
                return 409
            if state is True:
                # Idempotent re-confirmation by the same living worker.
                return 204
            return 409

    def workflow_delete(self, ticket):
        """Release any slot and durably prevent this ticket from taking one."""
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT decision FROM workflow_holds WHERE ticket=?',
                             (ticket,)).fetchone()
            bound = db.execute('SELECT witness FROM workflow_runs WHERE ticket=?',
                               (ticket,)).fetchone()
            if bound is not None:
                state = _worker_state(bound[0])
                if state is not False:
                    # Alive, or liveness unprovable: the slot stays protected.
                    return 409
                db.execute('DELETE FROM workflow_runs WHERE ticket=?', (ticket,))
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
            run = RUN_PATH.fullmatch(self.path)
            if old is not None:
                self._reply(204 if pool.reserve(old.group(1)) else 409)
            elif managed is not None:
                self._reply(pool.workflow_put(managed.group(1)))
            elif run is not None:
                try:
                    length = int(self.headers.get('Content-Length') or 0)
                    payload = json.loads(self.rfile.read(length).decode('utf-8'))
                    witness = payload['witness']
                    claim_pid = payload['pid']
                    claim_start = payload['starttime']
                except (ValueError, UnicodeDecodeError, KeyError, TypeError):
                    self._reply(503)
                    return
                self._reply(pool.workflow_run_put(
                    run.group(1), run.group(2), witness,
                    claim_pid, claim_start))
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


def make_server(endpoint, pool):
    """Build a loopback HTTP server for a pool with daemon handler threads.

    Daemon threads ensure that a client parked in a long work callback never
    keeps a handler thread (and therefore the listening socket) alive once the
    pool service is restarted, while every request still closes its connection.
    """
    from http.server import ThreadingHTTPServer

    class LocalServer(ThreadingHTTPServer):
        allow_reuse_address = True
        daemon_threads = True

    return LocalServer(endpoint, handler(pool))


@dataclass(frozen=True)
class Outcome:
    state: str
    actions: tuple


def _request(endpoint, method, path):
    conn = HTTPConnection(*endpoint, timeout=2)
    try:
        conn.request(method, path, headers={'Connection': 'close'})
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


def _run_call(endpoint, ticket, run_id, witness, pid, start):
    conn = HTTPConnection(*endpoint, timeout=2)
    try:
        conn.request('PUT', '/workflow-runs/%s/%s' % (ticket, run_id),
                     body=json.dumps({'witness': witness, 'pid': pid,
                                      'starttime': start}),
                     headers={'Content-Type': 'application/json',
                              'Connection': 'close'})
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
            # Each committed ticket binds at most one run/worker.  The row is
            # inserted before any pool learns about the run, so the binding
            # survives coordinator restarts and crashes mid-confirmation.
            db.execute('CREATE TABLE IF NOT EXISTS workflow_runs ('
                       'ticket TEXT PRIMARY KEY, run_id TEXT NOT NULL, '
                       'pid INTEGER NOT NULL, starttime INTEGER, '
                       'witness TEXT NOT NULL, state TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS workflow_run_steps ('
                       'ticket TEXT NOT NULL, position INTEGER NOT NULL, '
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

    def _read_run(self, ticket):
        with self._db() as db:
            row = db.execute(
                'SELECT run_id,pid,starttime,witness,state FROM workflow_runs '
                'WHERE ticket=?', (ticket,)).fetchone()
            phases = {r[0]: r[1] for r in db.execute(
                'SELECT position,phase FROM workflow_run_steps WHERE ticket=?',
                (ticket,)).fetchall()}
        if row is None:
            return None, phases
        return {'run_id': row[0], 'pid': row[1], 'starttime': row[2],
                'witness': row[3], 'state': row[4]}, phases

    def _set_run_state(self, ticket, state):
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            db.execute('UPDATE workflow_runs SET state=? WHERE ticket=?',
                       (state, ticket))

    def _set_run_phase(self, ticket, position, phase):
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            db.execute('UPDATE workflow_run_steps SET phase=? WHERE ticket=? AND position=?',
                       (phase, ticket, position))

    def run(self, ticket, run_id, work):
        """Bind a committed ticket to this worker and execute work once.

        Returns 'ran' after the callback (including idempotent retries by the
        same worker), 'conflict' when another process or run_id owns the
        ticket or the callback already failed, and 'unknown' while protection
        cannot yet be confirmed by every registered pool.
        """
        ticket = _validate_ticket(ticket)
        if not isinstance(run_id, str) or not TICKET.fullmatch(run_id):
            raise ValueError('invalid run_id')
        if not callable(work):
            raise ValueError('work must be callable')
        pid = os.getpid()
        start = _starttime(pid)
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT state FROM workflows WHERE ticket=?',
                             (ticket,)).fetchone()
            if row is None:
                raise ValueError('ticket is not registered')
            if row[0] != 'committed':
                raise ValueError('workflow is not committed')
            bound = db.execute(
                'SELECT run_id,pid,starttime,witness,state FROM workflow_runs '
                'WHERE ticket=?', (ticket,)).fetchone()
            if bound is None:
                # Establish the durable binding before any pool is contacted.
                witness, _fd = _process_witness(self.path)
                db.execute('INSERT INTO workflow_runs VALUES (?,?,?,?,?,?)',
                           (ticket, run_id, pid, start, witness, 'confirming'))
                positions = db.execute(
                    'SELECT position FROM workflow_steps WHERE ticket=? ORDER BY position',
                    (ticket,)).fetchall()
                for (position,) in positions:
                    db.execute('INSERT INTO workflow_run_steps VALUES (?, ?, ?)',
                               (ticket, position, 'pending'))
            else:
                stored_run, stored_pid, stored_start, witness, run_state = bound
                current_witness, _fd = _process_witness(self.path)
                mismatch = (stored_run != run_id or stored_pid != pid
                            or witness != current_witness)
                if not mismatch and stored_start is not None and start is not None:
                    mismatch = stored_start != start
                if mismatch:
                    # Another process or run_id, or a reused PID, never takes over.
                    return 'conflict'
                if run_state == 'ran':
                    return 'ran'
                if run_state in ('failed', 'released', 'running'):
                    return 'conflict'
        # One in-process execution per ticket: re-entering while work (or the
        # confirmation loop) is already active is a conflict.
        with _ACTIVE_RUN_GUARD:
            if ticket in _ACTIVE_RUNS:
                return 'conflict'
            _ACTIVE_RUNS.add(ticket)
        try:
            bound, phases = self._read_run(ticket)
            for step in self._reload(ticket):
                if phases.get(step['position']) == 'confirmed':
                    continue
                status = _run_call((step['host'], step['port']), ticket,
                                   run_id, bound['witness'],
                                   bound['pid'], bound['starttime'])
                if status == 204:
                    self._set_run_phase(ticket, step['position'], 'confirmed')
                    phases[step['position']] = 'confirmed'
                    continue
                if status == 409:
                    # Explicit ownership mismatch: retrying cannot fix it.
                    return 'conflict'
                # Disconnect, unknown status code or temporary failure leave
                # the confirmed prefix protected for a same-worker retry.
                return 'unknown'
            self._set_run_state(ticket, 'running')
            try:
                work()
            except BaseException:
                self._set_run_state(ticket, 'failed')
                raise
            self._set_run_state(ticket, 'ran')
            return 'ran'
        finally:
            with _ACTIVE_RUN_GUARD:
                _ACTIVE_RUNS.discard(ticket)

    def retire(self, ticket):
        """Release a bound ticket's pools once its worker process has exited."""
        ticket = _validate_ticket(ticket)
        bound, phases = self._read_run(ticket)
        if bound is None:
            raise ValueError('ticket is not bound to a run')
        if bound['state'] == 'released':
            return 'released'
        state = _worker_state(bound['witness'])
        if state is True:
            return 'busy'
        if state is None:
            return 'unknown'
        for step in reversed(self._reload(ticket)):
            if phases.get(step['position']) == 'released':
                continue
            status = _managed_call((step['host'], step['port']), 'DELETE', ticket)
            if status != 204:
                # The pool could not confirm the release; already-released
                # pools stay released and this ticket can be retired again.
                return 'unknown'
            self._set_run_phase(ticket, step['position'], 'released')
            phases[step['position']] = 'released'
        self._set_run_state(ticket, 'released')
        return 'released'


# ---------------------------------------------------------------------------
# Same-address rolling replacement
# ---------------------------------------------------------------------------

ROLLING_MAX_IDS = 32
# At most this many client connections may be accepted by the front listener
# and held undispached while a reload is being prepared.  Further connections
# stay in the kernel listen queue, which is deliberately not counted in
# RollingPool.peak_parked.
ROLLING_MAX_PARKED = 4
ROLLING_READY_TIMEOUT = 30.0
ROLLING_STOP_JOIN = 10.0


def _rolling_validate_id(ticket):
    if not isinstance(ticket, str) or not TICKET.fullmatch(ticket):
        raise ValueError('invalid rolling generation id')
    return ticket


def _rolling_generation_main(path, capacity, make, pipe):
    """Entry point of one rolling generation process.

    Runs in a forked child: opens the shared pool file, asks ``make`` for the
    HTTP handler class and serves it on an ephemeral loopback port.  The
    readiness message carries the real PID and the internal endpoint so the
    manager can route connections to this generation.
    """
    server = None
    serve_thread = None
    try:
        pool = Pool(path, capacity)
        handler_cls = make(pool)
        if not (isinstance(handler_cls, type)
                and issubclass(handler_cls, BaseHTTPRequestHandler)):
            raise TypeError('make(pool) must return an HTTP handler class')

        class GenerationServer(ThreadingHTTPServer):
            allow_reuse_address = True
            daemon_threads = True

        server = GenerationServer((HOST, 0), handler_cls)
        serve_thread = threading.Thread(
            target=server.serve_forever, kwargs={'poll_interval': 0.01},
            name='rolling-generation-serve', daemon=True)
        serve_thread.start()
        pipe.send(('ready', server.server_address, os.getpid()))
        # The process lives until the manager terminates or reaps it.
        while True:
            time.sleep(3600)
    except BaseException as exc:  # construction/start failure: report it
        try:
            pipe.send(('error', '%s: %s' % (type(exc).__name__, exc)))
        except Exception:
            pass
        return
    finally:
        if server is not None:
            try:
                server.shutdown()
                server.server_close()
            except Exception:
                pass


class _Generation:
    """One independent generation process and its relay accounting."""

    def __init__(self, process, pipe, endpoint, pid):
        self.process = process
        self.pipe = pipe
        self.endpoint = endpoint
        self.pid = pid
        self.dispatches = 0
        self._cond = threading.Condition()
        self._connections = 0
        self._stop_lock = threading.Lock()
        self._stopped = False

    def add_connection(self):
        with self._cond:
            self._connections += 1
            self.dispatches += 1

    def remove_connection(self):
        with self._cond:
            if self._connections > 0:
                self._connections -= 1
            self._cond.notify_all()

    @property
    def connection_count(self):
        with self._cond:
            return self._connections

    def wait_drained(self, closing=None):
        with self._cond:
            while self._connections > 0:
                self._cond.wait(timeout=0.2)
                if closing is not None and closing.is_set():
                    return

    def stop(self):
        """Terminate and reap the generation exactly once."""
        with self._stop_lock:
            if self._stopped:
                return
            self._stopped = True
            process = self.process
            try:
                if process.is_alive():
                    process.terminate()
                    process.join(ROLLING_STOP_JOIN)
                    if process.is_alive():
                        process.kill()
                        process.join(5)
            finally:
                try:
                    self.pipe.close()
                except Exception:
                    pass
                try:
                    process.close()
                except Exception:
                    pass


class _RegisteredId:
    __slots__ = ('make', 'outcome')

    def __init__(self, make, outcome):
        self.make = make
        self.outcome = outcome


class RollingPool:
    """HTTP resource pool with same-address rolling generation replacement.

    The fixed loopback address is owned by a front listener in the manager
    process.  Every generation is an independent process that opens the same
    pool file and runs the handler class returned by its top-level ``make``
    callable.  Client connections are transparently relayed to the active
    generation; during a reload new connections are parked at the front until
    the candidate is ready (then forwarded to the new generation) or the
    candidate fails (then forwarded to the previous generation).

    Use as a context manager::

        with RollingPool(path, capacity, make_first) as pool:
            pool.reload('gen-two', make_second)
            ...
    """

    def __init__(self, path, capacity, make):
        if type(capacity) is not int or not 0 <= capacity < 2**63:
            raise ValueError('invalid capacity')
        if not callable(make):
            raise ValueError('make must be callable')
        try:
            path_text = os.fspath(path)
        except TypeError:
            raise ValueError('invalid pool path') from None
        if not isinstance(path_text, str):
            raise ValueError('invalid pool path')
        parent = os.path.dirname(os.path.abspath(path_text))
        if not os.path.isdir(parent):
            raise ValueError('pool path directory does not exist')
        self.path = path
        self.capacity = capacity
        self._initial_make = make
        # Linux deployment: fork keeps the importable top-level make and the
        # inherited synchronization objects working without pickling.
        self._context = multiprocessing.get_context('fork')

        self._listen = None
        self._accept_thread = None
        self._closing = threading.Event()
        self._closed = False

        # Routing state guard (paused flag, parked sockets, peak, active and
        # retired generations).
        self._route_cond = threading.Condition()
        self._paused = False
        self._parked = []
        self._peak_parked = 0
        self._active = None
        self._retired = None

        # Serializes new-id reloads; terminal id replays bypass it.
        self._reload_lock = threading.Lock()
        self._ids = {}

        self._sockets_lock = threading.Lock()
        self._live_sockets = set()
        self._relay_threads = set()
        self._reaper_threads = set()
        self._processes_lock = threading.Lock()
        self._tracked_processes = set()

    # -- public API ---------------------------------------------------------

    @property
    def address(self):
        """The fixed ``(host, port)`` loopback address served for life."""
        if self._listen is None:
            raise RuntimeError('RollingPool is not entered')
        return self._listen.getsockname()

    @property
    def server_address(self):
        """Alias for :attr:`address`."""
        return self.address

    @property
    def peak_parked(self):
        """Lifetime peak of accepted-but-undispatched client connections."""
        with self._route_cond:
            return self._peak_parked

    @property
    def active_pid(self):
        """Real PID of the currently serving generation process."""
        with self._route_cond:
            return self._active.pid if self._active is not None else None

    def __enter__(self):
        self._listen = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listen.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listen.bind((HOST, 0))
        self._listen.listen(128)
        self._listen.settimeout(0.2)
        self._accept_thread = threading.Thread(
            target=self._accept_loop, name='rolling-accept', daemon=True)
        self._accept_thread.start()

        first = self._start_generation(self._initial_make)
        if first is None:
            self.close()
            raise RuntimeError('first rolling generation failed to start')
        with self._route_cond:
            self._active = first
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
        return False

    def close(self):
        """Stop the front listener and reap every generation process."""
        if self._closed:
            return
        self._closed = True
        self._closing.set()
        with self._route_cond:
            self._route_cond.notify_all()

        listen = self._listen
        if listen is not None:
            try:
                listen.close()
            except OSError:
                pass
        if self._accept_thread is not None:
            self._accept_thread.join(2)

        # Unblock every relay/pump by closing all tracked TCP sockets.
        with self._sockets_lock:
            sockets = list(self._live_sockets)
        for sock in sockets:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

        with self._route_cond:
            generations = [g for g in (self._active, self._retired)
                           if g is not None]
        for generation in generations:
            generation.stop()

        # Candidates still inside _start_generation when close() runs.
        with self._processes_lock:
            pending = list(self._tracked_processes)
        for process in pending:
            try:
                if process.is_alive():
                    process.terminate()
                    process.join(5)
                    if process.is_alive():
                        process.kill()
                        process.join(5)
                process.close()
            except Exception:
                pass

        for thread in list(self._reaper_threads):
            thread.join(2)
        for thread in list(self._relay_threads):
            thread.join(1)

    def reload(self, generation_id, make):
        """Roll to ``make``'s handler under the same address.

        Returns ``'switched'`` after the candidate is ready and all parked
        connections are routed to it, ``'rejected'`` when the candidate
        failed before readiness (parked connections return to the previous
        generation), or ``'busy'`` for a new id while the previous generation
        is still draining.  A registered terminal id replays its original
        result without starting a process; reusing an id with a different
        function object raises ValueError.
        """
        generation_id = _rolling_validate_id(generation_id)
        if not callable(make):
            raise ValueError('make must be callable')

        with self._route_cond:
            registered = self._ids.get(generation_id)
        if registered is not None:
            if registered.make is not make:
                raise ValueError(
                    'generation id %r was already used with a different '
                    'make function' % generation_id)
            # Terminal retry: the stored outcome is returned verbatim and no
            # process is started; this precedes the busy check.
            return registered.outcome

        with self._reload_lock:
            with self._route_cond:
                registered = self._ids.get(generation_id)
                if registered is not None:
                    if registered.make is not make:
                        raise ValueError(
                            'generation id %r was already used with a '
                            'different make function' % generation_id)
                    return registered.outcome
                if len(self._ids) >= ROLLING_MAX_IDS:
                    raise ValueError('at most %d rolling generation ids'
                                     % ROLLING_MAX_IDS)
                retiring = self._retired
                if retiring is not None:
                    if retiring.connection_count > 0:
                        # The previous generation still owns live connections:
                        # this id is not registered and the call is retryable.
                        return 'busy'
                    # Drain accounting is zero; reap the not-yet-stopped
                    # generation inline so at most two processes ever exist.
                    self._retired = None
            if retiring is not None:
                retiring.stop()

            # Stop dispatching new connections BEFORE the candidate's make is
            # invoked (the child only reaches make after fork/bootstrap).
            with self._route_cond:
                self._paused = True
                self._route_cond.notify_all()

            parked = []
            try:
                candidate = self._start_generation(make)
                with self._route_cond:
                    parked = self._parked
                    self._parked = []
                    if candidate is None:
                        outcome = 'rejected'
                        target = self._active
                    else:
                        outcome = 'switched'
                        previous = self._active
                        self._active = candidate
                        self._retired = previous
                        target = candidate
                        if previous is not None:
                            reaper = threading.Thread(
                                target=self._reap_when_drained,
                                args=(previous,),
                                name='rolling-reaper', daemon=True)
                            with self._sockets_lock:
                                self._reaper_threads.add(reaper)
                            reaper.start()
                    # Resume admission under the new routing target before the
                    # condition is released; queued connections then dispatch
                    # straight to the winning generation.
                    self._paused = False
                    self._route_cond.notify_all()
            except BaseException:
                with self._route_cond:
                    self._paused = False
                    self._route_cond.notify_all()
                raise

            # Every parked connection is forwarded exactly once, to the
            # winner: new generation on success, previous on failure.
            for client in parked:
                self._dispatch(client, target)

            with self._route_cond:
                self._ids[generation_id] = _RegisteredId(make, outcome)
            return outcome

    # -- front listener and connection relay -------------------------------

    def _accept_loop(self):
        while not self._closing.is_set():
            with self._route_cond:
                while (self._paused
                       and len(self._parked) >= ROLLING_MAX_PARKED
                       and not self._closing.is_set()):
                    # Do not accept beyond the parked cap: excess clients
                    # remain in the kernel listen queue, uncounted.
                    self._route_cond.wait(timeout=0.2)
                if self._closing.is_set() or self._listen is None:
                    return
            try:
                client, _address = self._listen.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            self._track_socket(client)
            try:
                client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
            self._admit(client)

    def _admit(self, client):
        with self._route_cond:
            if self._closing.is_set():
                self._untrack_socket(client)
                self._close_quietly(client)
                return
            if self._paused:
                self._parked.append(client)
                if len(self._parked) > self._peak_parked:
                    self._peak_parked = len(self._parked)
                return
            target = self._active
        if target is None:
            self._untrack_socket(client)
            self._close_quietly(client)
            return
        self._dispatch(client, target)

    def _dispatch(self, client, generation):
        generation.add_connection()
        thread = threading.Thread(
            target=self._relay, args=(client, generation),
            name='rolling-relay', daemon=True)
        with self._sockets_lock:
            self._relay_threads.add(thread)
        thread.start()

    def _relay(self, client, generation):
        upstream = None
        try:
            upstream = socket.create_connection(generation.endpoint, timeout=10)
            self._track_socket(upstream)
            try:
                upstream.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
            self._pump(client, upstream)
        except OSError:
            pass
        finally:
            for sock in (client, upstream):
                if sock is None:
                    continue
                self._close_quietly(sock)
                self._untrack_socket(sock)
            generation.remove_connection()
            with self._sockets_lock:
                self._relay_threads.discard(threading.current_thread())

    @staticmethod
    def _pump(client, upstream):
        """Transparent byte relay; the request stream is forwarded once."""
        readers = [client, upstream]
        while True:
            try:
                ready, _writable, _exceptional = select.select(
                    readers, (), (), 1.0)
            except OSError:
                return
            if not ready:
                continue
            for sock in ready:
                try:
                    data = sock.recv(65536)
                except OSError:
                    return
                if not data:
                    return
                other = upstream if sock is client else client
                try:
                    other.sendall(data)
                except OSError:
                    return

    def _reap_when_drained(self, generation):
        try:
            generation.wait_drained(self._closing)
            if self._closing.is_set():
                return
            generation.stop()
            with self._route_cond:
                if self._retired is generation:
                    self._retired = None
        finally:
            with self._sockets_lock:
                self._reaper_threads.discard(threading.current_thread())

    def _start_generation(self, make):
        parent_pipe, child_pipe = self._context.Pipe(duplex=False)
        process = self._context.Process(
            target=_rolling_generation_main,
            args=(self.path, self.capacity, make, child_pipe))
        process.start()
        with self._processes_lock:
            self._tracked_processes.add(process)
        # The parent only needs the read end; the child inherited its write
        # end through the fork.
        child_pipe.close()

        message = None
        deadline = time.monotonic() + ROLLING_READY_TIMEOUT
        while time.monotonic() < deadline:
            if parent_pipe.poll(0.1):
                try:
                    message = parent_pipe.recv()
                except EOFError:
                    message = None
                break
            if not process.is_alive():
                if parent_pipe.poll():
                    try:
                        message = parent_pipe.recv()
                    except EOFError:
                        message = None
                break

        if message is not None and message[0] == 'ready':
            _ready, endpoint, pid = message
            with self._processes_lock:
                self._tracked_processes.discard(process)
            return _Generation(process, parent_pipe, endpoint, pid)

        # Candidate failed construction or exited before readiness: reap it
        # and let the caller fall back to the current generation.
        try:
            if process.is_alive():
                process.terminate()
            process.join(5)
            if process.is_alive():
                process.kill()
                process.join(5)
        finally:
            with self._processes_lock:
                self._tracked_processes.discard(process)
            try:
                parent_pipe.close()
            except Exception:
                pass
            try:
                process.close()
            except Exception:
                pass
        return None

    # -- small socket helpers ----------------------------------------------

    def _track_socket(self, sock):
        with self._sockets_lock:
            self._live_sockets.add(sock)

    def _untrack_socket(self, sock):
        with self._sockets_lock:
            self._live_sockets.discard(sock)

    @staticmethod
    def _close_quietly(sock):
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            sock.close()
        except OSError:
            pass
