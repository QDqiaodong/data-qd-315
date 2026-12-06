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
from contextlib import closing, contextmanager
from dataclasses import dataclass
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TICKET = re.compile(r'[a-z][a-z0-9-]{0,63}')
HOST = '127.0.0.1'
OLD_PATH = re.compile(r'/holds/([a-z][a-z0-9-]{0,63})')
WORKFLOW_PATH = re.compile(r'/workflow-holds/([a-z][a-z0-9-]{0,63})')
ELASTIC_PATH = re.compile(r'/elastic-holds/([a-z][a-z0-9-]{0,63})')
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
    MAX_ELASTIC_TICKETS = 1024

    def __init__(self, path, capacity, *, entitlement=None):
        if type(capacity) is not int or not 0 <= capacity < 2**63:
            raise ValueError('invalid capacity')
        self.path = path
        if entitlement is not None:
            if (type(entitlement) is not int
                    or not 0 <= entitlement <= min(capacity, 4096)):
                raise ValueError('invalid entitlement')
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
            # Elastic reservations have their own durable ticket namespace.
            db.execute('CREATE TABLE IF NOT EXISTS elastic_holds ('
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
            db.execute('CREATE TABLE IF NOT EXISTS pool_config ('
                       'id INTEGER PRIMARY KEY CHECK(id=1), '
                       'entitlement INTEGER NOT NULL, explicit INTEGER NOT NULL)')
            # Lending ledger.  direction='out' rows are units this pool has
            # lent away; progress records how many have been returned.  An
            # 'in' row is borrowed capacity; available is the part still
            # usable for new jobs, while progress records units already
            # handed back to the source.
            db.execute('CREATE TABLE IF NOT EXISTS capacity_ledger ('
                       'op TEXT PRIMARY KEY, direction TEXT NOT NULL, '
                       'partner TEXT NOT NULL, units INTEGER NOT NULL, '
                       'progress INTEGER NOT NULL, available INTEGER, '
                       'state TEXT NOT NULL)')
            # Gang-queue occupancy lives in the pool file itself so that the
            # ordinary HTTP entry points keep enforcing queue grants and the
            # head-of-queue floor even when no GangQueue process is running.
            # One row per queue ticket granted in this pool; slots may be > 1
            # because a gang combination can request several slots per pool.
            db.execute('CREATE TABLE IF NOT EXISTS gang_holds ('
                       'ticket TEXT PRIMARY KEY, slots INTEGER NOT NULL, '
                       'queue_path TEXT NOT NULL)')
            # At most one active head floor per pool file: the preferred
            # combination of the earliest still-waiting queue ticket.
            db.execute('CREATE TABLE IF NOT EXISTS gang_floor ('
                       'id INTEGER PRIMARY KEY CHECK(id=1), '
                       'head_ticket TEXT NOT NULL, need INTEGER NOT NULL)')
            # Binds this pool file to exactly one gang queue state file.
            db.execute('CREATE TABLE IF NOT EXISTS gang_registry ('
                       'id INTEGER PRIMARY KEY CHECK(id=1), '
                       'queue_path TEXT NOT NULL)')
            row = db.execute(
                'SELECT entitlement,explicit FROM pool_config').fetchone()
            if row is None:
                value = capacity if entitlement is None else entitlement
                if entitlement is not None and self._normal_used(db) > value:
                    raise ValueError(
                        'entitlement does not fit existing normal holds')
                was_explicit = 0 if entitlement is None else 1
                db.execute('INSERT INTO pool_config VALUES (1,?,?)',
                           (value, was_explicit))
            else:
                value, was_explicit = row
                if entitlement is None:
                    pass
                elif was_explicit:
                    if entitlement != value:
                        raise ValueError('entitlement differs from existing pool')
                else:
                    # A pool that was opened with the implicit capacity
                    # entitlement may be configured explicitly once, provided
                    # the value still covers its existing normal holds.
                    if self._normal_used(db) > entitlement:
                        raise ValueError(
                            'entitlement does not fit existing normal holds')
                    db.execute('UPDATE pool_config SET entitlement=?, explicit=1 '
                               'WHERE id=1', (entitlement,))
                    value, was_explicit = entitlement, 1
            self.entitlement = value
            self.explicit_entitlement = bool(was_explicit)

    def _db(self, timeout=2):
        return closing(sqlite3.connect(self.path, timeout=timeout))

    def _normal_used(self, db):
        # Gang slots count as ordinary (own-entitlement) occupancy as well as
        # total occupancy: every granted gang slot is one normal slot too.
        return db.execute(
            'SELECT (SELECT COUNT(*) FROM holds) + '
            "(SELECT COUNT(*) FROM workflow_holds WHERE decision='admitted') + "
            'COALESCE((SELECT SUM(slots) FROM gang_holds), 0)'
        ).fetchone()[0]

    def _elastic_used(self, db):
        return db.execute(
            "SELECT COUNT(*) FROM elastic_holds WHERE decision='admitted'"
        ).fetchone()[0]

    def _used(self, db):
        return self._normal_used(db) + self._elastic_used(db)

    def _ledger_totals(self, db):
        entitlement = db.execute(
            'SELECT entitlement FROM pool_config').fetchone()[0]
        lent = db.execute(
            "SELECT COALESCE(SUM(units - progress),0) FROM capacity_ledger "
            "WHERE direction='out' AND state IN ('active','draining')"
        ).fetchone()[0]
        borrowed = db.execute(
            "SELECT COALESCE(SUM(units - progress),0) FROM capacity_ledger "
            "WHERE direction='in'").fetchone()[0]
        active = db.execute(
            "SELECT COALESCE(SUM(available),0) FROM capacity_ledger "
            "WHERE direction='in'").fetchone()[0]
        return entitlement - lent, borrowed, active, lent

    def _ledger_margins(self, db, capacity):
        """Real old-rule margins: own normal quota and admissible total."""
        own, borrowed, active, _lent = self._ledger_totals(db)
        allowed = min(capacity, own + active)
        normal_used = self._normal_used(db)
        used = normal_used + self._elastic_used(db)
        return own, allowed, normal_used, used

    def _floor_amounts(self, db, capacity):
        """Live head-floor protection in the normal and total margins.

        The protected part is recomputed from the current margins on every
        decision, so releases, worker reclamation, lending and recalls move
        the floor as the available margins change.  Negative margins clamp
        to zero.
        """
        row = db.execute('SELECT need FROM gang_floor WHERE id=1').fetchone()
        if row is None:
            return 0, 0
        need = int(row[0])
        own, allowed, normal_used, used = self._ledger_margins(db, capacity)
        normal_free = own - normal_used
        total_free = allowed - used
        return (min(need, max(0, normal_free)),
                min(need, max(0, total_free)))

    def _has_room(self, db, normal, capacity, slots=1, floor=True):
        own, allowed, normal_used, used = self._ledger_margins(db, capacity)
        if used + slots > allowed:
            return False
        if normal and normal_used + slots > own:
            return False
        if floor:
            # A new normal application (and every later queue job) takes its
            # slots outside BOTH protected margins; elastic work only crosses
            # the total-margin floor.  The head's own grant passes floor=False
            # because the floor exists for that very combination.
            floor_normal, floor_total = self._floor_amounts(db, capacity)
            if normal and normal_used + slots > own - floor_normal:
                return False
            if used + slots > allowed - floor_total:
                return False
        return True

    # -- gang-queue durable primitives -------------------------------------
    #
    # These run in their own SQLite write transactions on the pool file, so
    # queue grants occupy exactly the same real capacity that every old entry
    # sees.  The queue additionally takes an advisory flock on the involved
    # pool files while scheduling; an external holder of that flock makes the
    # facet unconfirmable and dispatch returns unknown without writing any
    # rejection.

    def gang_register_queue(self, queue_path):
        """Bind this pool file to exactly one gang queue state file."""
        try:
            with self._db() as db, db:
                db.execute('BEGIN IMMEDIATE')
                row = db.execute(
                    'SELECT queue_path FROM gang_registry WHERE id=1'
                ).fetchone()
                if row is None:
                    db.execute(
                        'INSERT INTO gang_registry(id, queue_path) '
                        'VALUES (1, ?)', (queue_path,))
                elif row[0] != queue_path:
                    raise ValueError(
                        'pool file already belongs to another gang queue')
            return 'ok'
        except sqlite3.Error:
            return 'unknown'

    def gang_snapshot(self, timeout=2):
        """Read-only decision facet of this pool (real margins + floor)."""
        with self._db(timeout) as db:
            capacity = db.execute(
                'SELECT slots FROM capacity').fetchone()[0]
            own, allowed, normal_used, used = self._ledger_margins(
                db, capacity)
            elastic_used = self._elastic_used(db)
            floor_row = db.execute(
                'SELECT head_ticket, need FROM gang_floor WHERE id=1'
            ).fetchone()
            floor_normal, floor_total = self._floor_amounts(db, capacity)
        return {
            'capacity': capacity,
            'own': own,
            'allowed_total': allowed,
            'normal_used': normal_used,
            'elastic_used': elastic_used,
            'total_used': normal_used + elastic_used,
            'normal_free': own - normal_used,
            'total_free': allowed - used,
            'floor_head': floor_row[0] if floor_row is not None else None,
            'floor_need': int(floor_row[1]) if floor_row is not None else 0,
            'floor_normal': floor_normal,
            'floor_total': floor_total,
        }

    def gang_can_take(self, slots, floor_aware, timeout=2):
        """Apply the old capacity rules (plus optional head floor) to slots."""
        if type(slots) is not int or not 1 <= slots <= 4096:
            raise ValueError('invalid gang slot count')
        with self._db(timeout) as db:
            capacity = db.execute(
                'SELECT slots FROM capacity').fetchone()[0]
            return self._has_room(db, True, capacity, slots=slots,
                                  floor=floor_aware)

    def gang_grant(self, ticket, slots, queue_path, *, floor):
        """Durably deduct ``slots`` for a queue ticket in this pool.

        Returns ``ok`` on a new deduction, ``exists`` when a previous publish
        already recorded the identical row (idempotent retry), ``full`` when
        the real/floor-aware rules reject the slots, ``conflict`` when the
        ticket is bound to different slot counts, or ``unknown`` on a
        persistent SQLite failure.
        """
        if (not isinstance(ticket, str) or not TICKET.fullmatch(ticket)
                or type(slots) is not int or not 1 <= slots <= 4096):
            raise ValueError('invalid gang grant arguments')
        try:
            with self._db(1.8) as db, db:
                db.execute('BEGIN IMMEDIATE')
                row = db.execute(
                    'SELECT slots FROM gang_holds WHERE ticket=?',
                    (ticket,)).fetchone()
                if row is not None:
                    return 'exists' if row[0] == slots else 'conflict'
                capacity = db.execute(
                    'SELECT slots FROM capacity').fetchone()[0]
                if not self._has_room(db, True, capacity, slots=slots,
                                      floor=floor):
                    return 'full'
                db.execute('INSERT INTO gang_holds '
                           '(ticket, slots, queue_path) VALUES (?, ?, ?)',
                           (ticket, slots, queue_path))
                return 'ok'
        except sqlite3.Error:
            return 'unknown'

    def gang_release(self, ticket):
        """Delete a queue ticket's slot row in this pool; idempotent."""
        try:
            with self._db(2) as db, db:
                db.execute('BEGIN IMMEDIATE')
                db.execute('DELETE FROM gang_holds WHERE ticket=?', (ticket,))
            return 'ok'
        except sqlite3.Error:
            return 'unknown'

    def gang_set_floor(self, head_ticket, need):
        """Install/replace the head's preferred-combo floor in this pool."""
        if type(need) is not int or not 1 <= need <= 4096:
            raise ValueError('invalid floor need')
        try:
            with self._db(2) as db, db:
                db.execute('BEGIN IMMEDIATE')
                db.execute('INSERT OR REPLACE INTO gang_floor '
                           '(id, head_ticket, need) VALUES (1, ?, ?)',
                           (head_ticket, need))
            return 'ok'
        except sqlite3.Error:
            return 'unknown'

    def gang_clear_floor(self):
        """Remove the active head floor from this pool."""
        try:
            with self._db(2) as db, db:
                db.execute('BEGIN IMMEDIATE')
                db.execute('DELETE FROM gang_floor WHERE id=1')
            return 'ok'
        except sqlite3.Error:
            return 'unknown'

    def reserve(self, ticket):
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            if db.execute('SELECT 1 FROM holds WHERE ticket=?', (ticket,)).fetchone():
                return True
            capacity = db.execute('SELECT slots FROM capacity').fetchone()[0]
            if not self._has_room(db, True, capacity):
                # Both entry points hand over slots of protected reservations
                # whose worker is confirmed gone before rejecting new work.
                self._reclaim_dead(db)
            if not self._has_room(db, True, capacity):
                return False
            db.execute('INSERT INTO holds VALUES (?)', (ticket,))
            return True

    def release(self, ticket):
        with self._db() as db, db:
            db.execute('DELETE FROM holds WHERE ticket=?', (ticket,))

    def tickets(self):
        with self._db() as db:
            return tuple(row[0] for row in db.execute('SELECT ticket FROM holds ORDER BY ticket'))

    # -- lending ledger primitives used by CapacityExchange -----------------
    #
    # These run in their own SQLite write transaction.  The exchange layer
    # additionally holds an advisory flock on each participating pool file,
    # so only one exchange operation at a time can move capacity between the
    # same two files.  Ordinary HTTP jobs never take that flock; they
    # interleave through SQLite's own transaction locks.

    def ledger_status(self, op, timeout=2):
        """Return this operation's ledger row, None if absent, or 'unknown'."""
        try:
            with self._db(timeout) as db:
                row = db.execute(
                    'SELECT direction,partner,units,progress,available,state '
                    'FROM capacity_ledger WHERE op=?', (op,)).fetchone()
        except sqlite3.Error:
            return 'unknown'
        if row is None:
            return None
        return {'direction': row[0], 'partner': row[1], 'units': row[2],
                'progress': row[3], 'available': row[4], 'state': row[5]}

    def ledger_can_borrow(self, units, timeout=2):
        """Check the receiving side's total borrowed entitlement limit."""
        try:
            with self._db(timeout) as db:
                capacity = db.execute(
                    'SELECT slots FROM capacity').fetchone()[0]
                entitlement = db.execute(
                    'SELECT entitlement FROM pool_config').fetchone()[0]
                _own, borrowed, _active, _lent = self._ledger_totals(db)
        except sqlite3.Error:
            return 'unknown'
        if entitlement + borrowed + units > capacity:
            return 'blocked'
        return 'ok'

    def ledger_lend_out(self, op, target, units, timeout=2):
        """Deduct the lent units from this pool's own entitlement."""
        try:
            with self._db(timeout) as db, db:
                db.execute('BEGIN IMMEDIATE')
                row = db.execute(
                    'SELECT direction,partner,units,progress,state '
                    'FROM capacity_ledger WHERE op=?', (op,)).fetchone()
                if row is not None:
                    if (row[0], row[1], row[2]) == ('out', target, units):
                        return 'blocked' if row[3] > 0 else 'exists'
                    return 'conflict'
                capacity = db.execute(
                    'SELECT slots FROM capacity').fetchone()[0]
                own, _borrowed, active, lent = self._ledger_totals(db)
                normal = self._normal_used(db)
                used = self._used(db)
                own_after = own - units
                allowed_after = min(capacity, own_after + active)
                if normal > own_after or used > allowed_after:
                    return 'blocked'
                db.execute('INSERT INTO capacity_ledger '
                           "VALUES (?, 'out', ?, ?, 0, NULL, 'active')",
                           (op, target, units))
                return 'ok'
        except sqlite3.Error:
            return 'unknown'

    def ledger_lend_in(self, op, source, units, timeout=2):
        """Credit borrowed units to this receiving pool."""
        try:
            with self._db(timeout) as db, db:
                db.execute('BEGIN IMMEDIATE')
                row = db.execute(
                    'SELECT direction,partner,units,progress,state '
                    'FROM capacity_ledger WHERE op=?', (op,)).fetchone()
                if row is not None:
                    if (row[0], row[1], row[2]) == ('in', source, units):
                        return 'exists'
                    return 'conflict'
                capacity = db.execute(
                    'SELECT slots FROM capacity').fetchone()[0]
                entitlement = db.execute(
                    'SELECT entitlement FROM pool_config').fetchone()[0]
                _own, borrowed, _active, _lent = self._ledger_totals(db)
                if entitlement + borrowed + units > capacity:
                    return 'blocked'
                db.execute('INSERT INTO capacity_ledger '
                           "VALUES (?, 'in', ?, ?, 0, ?, 'active')",
                           (op, source, units, units))
                return 'ok'
        except sqlite3.Error:
            return 'unknown'

    def ledger_rollback_out(self, op, timeout=2):
        """Undo a not-yet-returned outgoing deduction."""
        try:
            with self._db(timeout) as db, db:
                db.execute('BEGIN IMMEDIATE')
                row = db.execute(
                    "SELECT units,progress FROM capacity_ledger "
                    "WHERE op=? AND direction='out'", (op,)).fetchone()
                if row is None:
                    return 'gone'
                if row[1] != 0:
                    return 'partial'
                db.execute("DELETE FROM capacity_ledger "
                           "WHERE op=? AND direction='out'", (op,))
                return 'ok'
        except sqlite3.Error:
            return 'unknown'

    def ledger_recall_mask(self, op, timeout=2):
        """Exclude all remaining borrowed units of op from new admissions."""
        try:
            with self._db(timeout) as db, db:
                db.execute('BEGIN IMMEDIATE')
                row = db.execute(
                    "SELECT 1 FROM capacity_ledger "
                    "WHERE op=? AND direction='in'", (op,)).fetchone()
                if row is None:
                    return 'missing'
                db.execute("UPDATE capacity_ledger SET available=0, "
                           "state='draining' WHERE op=? AND direction='in'",
                           (op,))
                return 'ok'
        except sqlite3.Error:
            return 'unknown'

    def ledger_recall_return(self, op, timeout=2):
        """Return the free portion of this pool's borrowed units.

        The returned units are deducted from the borrowed side first: they
        are no longer outstanding even before the source pool records the
        matching credit.  Until that credit lands the units are usable on
        neither side.
        """
        try:
            with self._db(timeout) as db, db:
                db.execute('BEGIN IMMEDIATE')
                row = db.execute(
                    "SELECT units,progress FROM capacity_ledger "
                    "WHERE op=? AND direction='in'", (op,)).fetchone()
                if row is None:
                    return 'missing'
                units, progress = row
                remaining = units - progress
                capacity = db.execute(
                    'SELECT slots FROM capacity').fetchone()[0]
                _own, borrowed, _active, _lent = self._ledger_totals(db)
                entitlement = db.execute(
                    'SELECT entitlement FROM pool_config').fetchone()[0]
                own = entitlement - _lent
                used = self._used(db)
                free = own + borrowed - used
                give = min(remaining, max(0, free))
                if give > 0:
                    db.execute("UPDATE capacity_ledger SET progress=progress+?, "
                               "available=0, state='draining' "
                               "WHERE op=? AND direction='in'", (give, op))
                return {'units': units, 'progress': progress + give,
                        'remaining': remaining - give, 'returned': give}
        except sqlite3.Error:
            return 'unknown'

    def ledger_recall_credit(self, op, up_to, timeout=2):
        """Record on the source side units already returned by the receiver."""
        try:
            with self._db(timeout) as db, db:
                db.execute('BEGIN IMMEDIATE')
                row = db.execute(
                    "SELECT units,progress,partner FROM capacity_ledger "
                    "WHERE op=? AND direction='out'", (op,)).fetchone()
                if row is None:
                    return 'missing'
                units, progress, _partner = row
                target = min(units, up_to)
                if target < progress:
                    return 'conflict'
                if target > progress:
                    db.execute("UPDATE capacity_ledger SET progress=? "
                               "WHERE op=? AND direction='out'", (target, op))
                    progress = target
                return {'units': units, 'progress': progress}
        except sqlite3.Error:
            return 'unknown'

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
            return self._decide(db, 'workflow_holds', ticket, normal=True)

    def _decide(self, db, table, ticket, normal):
        """Apply the durable first decision of a normal or elastic ticket."""
        row = db.execute('SELECT decision FROM %s WHERE ticket=?' % table,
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
        if not self._has_room(db, normal, capacity):
            # Before rejecting the new application, hand over the slots of
            # protected reservations whose worker is confirmed gone.
            self._reclaim_dead(db)
        if not self._has_room(db, normal, capacity):
            db.execute("INSERT INTO %s VALUES (?, 'rejected')" % table, (ticket,))
            return 409
        db.execute("INSERT INTO %s VALUES (?, 'admitted')" % table, (ticket,))
        return 204

    def elastic_put(self, ticket):
        """Admit or reject an elastic ticket; its decision is durable."""
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT 1 FROM elastic_holds WHERE ticket=?',
                             (ticket,)).fetchone()
            if row is None:
                count = db.execute(
                    'SELECT COUNT(*) FROM elastic_holds').fetchone()[0]
                if count >= self.MAX_ELASTIC_TICKETS:
                    # Full ticket registry: no new decision, no new record.
                    return 409
            return self._decide(db, 'elastic_holds', ticket, normal=False)

    def elastic_delete(self, ticket):
        """Release an elastic slot and durably forbid future admission.

        An admitted ticket becomes permanently withdrawn (later PUT replays
        410).  A never-seen ticket records a withdrawal.  A rejected ticket
        replies 204 but keeps its durable rejection, so it still replays 409.
        """
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT decision FROM elastic_holds WHERE ticket=?',
                             (ticket,)).fetchone()
            if row is not None:
                if row[0] == _DECISION_ADMITTED:
                    db.execute(
                        "UPDATE elastic_holds SET decision='withdrawn' "
                        'WHERE ticket=?', (ticket,))
                return 204
            count = db.execute('SELECT COUNT(*) FROM elastic_holds').fetchone()[0]
            if count >= self.MAX_ELASTIC_TICKETS:
                # The cap includes decisions left by unknown-ticket deletes.
                return 409
            db.execute("INSERT INTO elastic_holds VALUES (?, 'withdrawn')",
                       (ticket,))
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
            elastic = ELASTIC_PATH.fullmatch(self.path)
            run = RUN_PATH.fullmatch(self.path)
            if old is not None:
                self._reply(204 if pool.reserve(old.group(1)) else 409)
            elif managed is not None:
                self._reply(pool.workflow_put(managed.group(1)))
            elif elastic is not None:
                self._reply(pool.elastic_put(elastic.group(1)))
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
            elastic = ELASTIC_PATH.fullmatch(self.path)
            if old is not None:
                pool.release(old.group(1))
                self._reply(204)
            elif managed is not None:
                self._reply(pool.workflow_delete(managed.group(1)))
            elif elastic is not None:
                self._reply(pool.elastic_delete(elastic.group(1)))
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
# Operator-driven capacity exchange between independent pools
# ---------------------------------------------------------------------------
#
# The exchange state file records which pool name maps to which pool file and
# one durable decision row per operation id.  Pool files additionally carry a
# lending ledger, so even if the operator process dies mid-operation the
# durable per-pool facts (deducted, credited, masked, returned) are the source
# of truth.  Every operation takes advisory flocks on the involved pool files;
# a lock that cannot be had within the operator budget yields ``unknown`` and
# the operation is resumed by retrying with the same id.

_EXCHANGE_MAX_OPS = 256
# Any operator call that cannot confirm its effect returns ``unknown`` well
# within this budget; the same id retries later.  Both the advisory flock on
# pool files and the SQLite transactions draw from the same deadline.
_EXCHANGE_LOCK_TIMEOUT = 1.5
_EXCHANGE_CALL_BUDGET = 1.5


def _remaining(deadline):
    return max(0.05, deadline - time.monotonic())


class _PoolLockTimeout(Exception):
    pass


def _canonical(path):
    return os.path.abspath(os.fspath(path))


@contextmanager
def _file_locks(paths, timeout=_EXCHANGE_LOCK_TIMEOUT):
    """Hold an advisory exclusive flock on every distinct path.

    Acquisition order is fixed (sorted) so two operators can never deadlock.
    The whole attempt is bounded: a file held elsewhere makes the operation
    report ``unknown`` well inside the two-second budget.
    """
    acquired = []
    deadline = time.monotonic() + timeout
    try:
        for path in sorted({_canonical(p) for p in paths}):
            descriptor = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
            try:
                while True:
                    try:
                        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        acquired.append(descriptor)
                        break
                    except BlockingIOError:
                        if time.monotonic() >= deadline:
                            raise _PoolLockTimeout()
                        time.sleep(0.02)
            except BaseException:
                os.close(descriptor)
                raise
        yield
    finally:
        for descriptor in acquired:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(descriptor)
            except OSError:
                pass


def _derive_lend_state(source_row, target_row):
    """Map durable ledger rows for one op to the operator-facing state."""
    if source_row is None or target_row is None:
        return None
    if (target_row['progress'] >= target_row['units']
            and source_row['progress'] >= source_row['units']):
        return 'returned'
    if target_row['available'] == 0 or source_row['state'] == 'draining':
        return 'draining'
    return 'active'


class CapacityExchange:
    """Lend spare entitlement between pools of one operator deployment.

    ``path`` is local operator state; ``pools`` maps 2-8 pool names to
    ``Pool`` instances that were configured with an explicit entitlement.
    """

    MAX_POOLS = 8

    def __init__(self, path, pools):
        try:
            path_text = os.fspath(path)
        except TypeError:
            raise ValueError('invalid exchange path') from None
        if not isinstance(path_text, str):
            raise ValueError('invalid exchange path')
        parent = os.path.dirname(os.path.abspath(path_text))
        if not os.path.isdir(parent):
            raise ValueError('exchange path directory does not exist')
        try:
            items = list(pools.items())
        except AttributeError:
            raise ValueError('expected a mapping of 2-8 pools') from None
        if not 2 <= len(items) <= self.MAX_POOLS:
            raise ValueError('expected a mapping of 2-8 pools')
        names, files = set(), set()
        for name, pool in items:
            if not isinstance(name, str) or not TICKET.fullmatch(name):
                raise ValueError('invalid pool name')
            if not isinstance(pool, Pool) or not pool.explicit_entitlement:
                raise ValueError('pool %r has no explicit entitlement' % name)
            canonical = _canonical(pool.path)
            if name in names:
                raise ValueError('duplicate pool name')
            names.add(name)
            files.add(canonical)
        if len(files) != len(items):
            raise ValueError('pool files must be distinct')
        if _canonical(path_text) in files:
            raise ValueError('exchange path must not be a pool file')
        self.path = path_text
        self.pools = dict(items)
        self._lock_path = path_text + '.lock'
        # Make sure the serialization lock file exists before any caller
        # tries to flock it.
        os.close(os.open(self._lock_path, os.O_RDWR | os.O_CREAT, 0o600))
        # Constructors for the same state file also serialize, so concurrent
        # processes cannot race on table creation or mapping registration.
        with self._serialized():
            with self._db() as db, db:
                db.execute('BEGIN IMMEDIATE')
                db.execute('CREATE TABLE IF NOT EXISTS exchange_pools ('
                           'name TEXT PRIMARY KEY, path TEXT NOT NULL)')
                # state is one of pending/blocked/active/draining/returned.
                # uncertain marks an attempt whose effect was not confirmed.
                db.execute('CREATE TABLE IF NOT EXISTS exchange_ops ('
                           'op TEXT PRIMARY KEY, source TEXT NOT NULL, '
                           'target TEXT NOT NULL, units INTEGER NOT NULL, '
                           'state TEXT NOT NULL, uncertain INTEGER NOT NULL)')
                stored = dict(db.execute(
                    'SELECT name,path FROM exchange_pools').fetchall())
                wanted = {name: _canonical(pool.path)
                          for name, pool in self.pools.items()}
                if stored:
                    if stored != wanted:
                        raise ValueError(
                            'pool mapping differs from the registered exchange')
                else:
                    for name, value in wanted.items():
                        db.execute('INSERT INTO exchange_pools VALUES (?,?)',
                                   (name, value))

    def _db(self):
        return closing(sqlite3.connect(self.path, timeout=2))

    @contextmanager
    def _serialized(self):
        """Serialize all operator calls that share this exchange file."""
        descriptor = os.open(self._lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX)
            yield
        finally:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
            except OSError:
                pass
            os.close(descriptor)

    def _read_op(self, op):
        with self._db() as db:
            row = db.execute(
                'SELECT source,target,units,state,uncertain '
                'FROM exchange_ops WHERE op=?', (op,)).fetchone()
        if row is None:
            return None
        return {'source': row[0], 'target': row[1], 'units': row[2],
                'state': row[3], 'uncertain': bool(row[4])}

    def _write_op(self, op, state=None, uncertain=None):
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            if state is not None:
                db.execute('UPDATE exchange_ops SET state=? WHERE op=?',
                           (state, op))
            if uncertain is not None:
                db.execute('UPDATE exchange_ops SET uncertain=? WHERE op=?',
                           (1 if uncertain else 0, op))

    def _register(self, op, source, target, units):
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute(
                'SELECT source,target,units,state,uncertain '
                'FROM exchange_ops WHERE op=?', (op,)).fetchone()
            if row is not None:
                if tuple(row[:3]) != (source, target, units):
                    raise ValueError(
                        'operation id is bound to different arguments')
                return {'source': row[0], 'target': row[1], 'units': row[2],
                        'state': row[3], 'uncertain': bool(row[4])}
            count = db.execute('SELECT COUNT(*) FROM exchange_ops').fetchone()[0]
            if count >= _EXCHANGE_MAX_OPS:
                raise ValueError('too many exchange operation ids')
            db.execute("INSERT INTO exchange_ops VALUES (?,?,?,?, 'pending', 0)",
                       (op, source, target, units))
            return {'source': source, 'target': target, 'units': units,
                    'state': 'pending', 'uncertain': False}

    # -- lending ------------------------------------------------------------

    def lend(self, op, source, target, units):
        if not isinstance(op, str) or not TICKET.fullmatch(op):
            raise ValueError('invalid operation id')
        if not isinstance(source, str) or not TICKET.fullmatch(source):
            raise ValueError('invalid source pool name')
        if not isinstance(target, str) or not TICKET.fullmatch(target):
            raise ValueError('invalid target pool name')
        if source not in self.pools:
            raise ValueError('source pool is not registered')
        if target not in self.pools:
            raise ValueError('target pool is not registered')
        if source == target:
            raise ValueError('source and target must differ')
        if type(units) is not int or not 1 <= units <= 4096:
            raise ValueError('units must be an integer in 1..4096')
        with self._serialized():
            record = self._register(op, source, target, units)
            if record['state'] in ('draining', 'returned'):
                # Recall already started; a lend retry never lends again.
                return record['state']
            return self._lend(op, record)

    def _lend(self, op, record):
        source = self.pools[record['source']]
        target = self.pools[record['target']]
        units = record['units']
        deadline = time.monotonic() + _EXCHANGE_CALL_BUDGET
        try:
            with _file_locks((source.path, target.path)):
                result = self._apply_lend(op, record, source, target, units,
                                          deadline)
        except _PoolLockTimeout:
            self._write_op(op, uncertain=True)
            return 'unknown'
        if result == 'active':
            self._write_op(op, state='active', uncertain=False)
        elif result == 'blocked':
            self._write_op(op, state='blocked', uncertain=False)
        elif result == 'draining' or result == 'returned':
            self._write_op(op, state=result, uncertain=False)
        else:
            self._write_op(op, uncertain=True)
        return result

    def _apply_lend(self, op, record, source, target, units, deadline):
        source_row = source.ledger_status(op, _remaining(deadline))
        target_row = target.ledger_status(op, _remaining(deadline))
        if source_row == 'unknown' or target_row == 'unknown':
            return 'unknown'
        if source_row is not None and target_row is not None:
            # A recall may have returned units on the receiving side but
            # died before crediting the source.  Finish that credit here so
            # a lend retry reports the true state instead of losing units.
            if target_row['progress'] > source_row['progress']:
                status = source.ledger_recall_credit(
                    op, target_row['progress'], _remaining(deadline))
                if not isinstance(status, dict):
                    return 'unknown'
                source_row = source.ledger_status(op, _remaining(deadline))
                if source_row == 'unknown':
                    return 'unknown'
        derived = _derive_lend_state(source_row, target_row)
        if derived is not None:
            return derived
        if source_row is not None:
            # The source deduction committed, but the receiving credit did
            # not.  Finish the credit, or undo the deduction when the target
            # can no longer take the units.
            status = target.ledger_lend_in(op, record['source'], units,
                                           _remaining(deadline))
            if status in ('ok', 'exists'):
                return 'active'
            if status == 'blocked':
                if source.ledger_rollback_out(op, _remaining(deadline)) == 'ok':
                    return 'blocked'
                return 'unknown'
            return 'unknown'
        if target_row is not None:
            # A receiving credit without a source deduction can never have
            # been produced by this implementation; refuse to guess.
            return 'unknown'
        status = target.ledger_can_borrow(units, _remaining(deadline))
        if status == 'unknown':
            return 'unknown'
        if status == 'blocked':
            return 'blocked'
        status = source.ledger_lend_out(op, record['target'], units,
                                        _remaining(deadline))
        if status == 'unknown':
            return 'unknown'
        if status == 'blocked':
            return 'blocked'
        if status == 'conflict':
            return 'unknown'
        status = target.ledger_lend_in(op, record['source'], units,
                                       _remaining(deadline))
        if status in ('ok', 'exists'):
            return 'active'
        if status == 'blocked':
            if source.ledger_rollback_out(op, _remaining(deadline)) == 'ok':
                return 'blocked'
            return 'unknown'
        return 'unknown'

    # -- recall -------------------------------------------------------------

    def recall(self, op):
        if not isinstance(op, str) or not TICKET.fullmatch(op):
            raise ValueError('invalid operation id')
        with self._serialized():
            record = self._read_op(op)
            if record is None:
                raise ValueError('operation id is not registered')
            if record['state'] == 'returned':
                return 'returned'
            if record['state'] == 'blocked':
                raise ValueError('operation did not lend')
            return self._recall(op, record)

    def _recall(self, op, record):
        deadline = time.monotonic() + _EXCHANGE_CALL_BUDGET
        source = self.pools[record['source']]
        target = self.pools[record['target']]
        try:
            with _file_locks((source.path, target.path)):
                return self._apply_recall(op, record, source, target, deadline)
        except _PoolLockTimeout:
            return 'unknown'

    def _apply_recall(self, op, record, source, target, deadline):
        source_row = source.ledger_status(op, _remaining(deadline))
        target_row = target.ledger_status(op, _remaining(deadline))
        if source_row == 'unknown' or target_row == 'unknown':
            return 'unknown'
        if source_row is None and target_row is None:
            if record['state'] == 'pending':
                # The lend was registered but its outcome was never
                # confirmed; only repeating lend with this id may resolve it.
                return 'unknown'
            if record['uncertain']:
                return 'unknown'
            raise ValueError('operation did not lend')
        if source_row is None:
            return 'unknown'
        if target_row is None:
            # Finish the receiving credit of a lend interrupted mid-way so
            # the units can be returned instead of being stranded.
            status = target.ledger_lend_in(op, record['source'],
                                           source_row['units'],
                                           _remaining(deadline))
            if status == 'blocked':
                if source.ledger_rollback_out(op, _remaining(deadline)) == 'ok':
                    self._write_op(op, state='blocked', uncertain=False)
                    raise ValueError('operation did not lend')
                return 'unknown'
            if status not in ('ok', 'exists'):
                return 'unknown'
            target_row = target.ledger_status(op, _remaining(deadline))
            if target_row in (None, 'unknown'):
                return 'unknown'
        if record['state'] == 'pending':
            self._write_op(op, state='active', uncertain=False)
        # From here the remaining units of this lend may never admit new
        # work again, no matter how the operator process ends or retries.
        if target.ledger_recall_mask(op, _remaining(deadline)) != 'ok':
            return 'unknown'
        outcome = target.ledger_recall_return(op, _remaining(deadline))
        if not isinstance(outcome, dict):
            return 'unknown'
        credit = source.ledger_recall_credit(op, outcome['progress'],
                                              _remaining(deadline))
        if not isinstance(credit, dict):
            return 'unknown'
        if outcome['remaining'] == 0:
            self._write_op(op, state='returned')
            return 'returned'
        self._write_op(op, state='draining')
        return 'draining'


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


# ---------------------------------------------------------------------------
# Restartable gang (multi-pool) batch queue with head-of-queue floor
# ---------------------------------------------------------------------------
#
# A gang job starts only when one of its 1-4 preference-ordered combinations
# fits across all named pools at once.  The queue state file is independent
# of every pool file; each pool file keeps the actual slot rows and the active
# head floor, so the legacy HTTP entries enforce the same occupancy and floor
# rules even while no queue process is alive.  All scheduling for one queue
# path is serialized by an advisory lock on ``<queue>.lock``; the per-pool
# flocks taken during a dispatch additionally detect a pool file held by an
# external process and bound the unknown-result latency to the 2s budget.

_GANG_MAX_TICKETS = 1024
_GANG_MAX_ALTERNATIVES = 4
_GANG_MAX_COMBO_GROUPS = 8
_GANG_MAX_SLOTS = 4096
# A dispatch that cannot confirm a relevant pool answers unknown inside 2s.
_GANG_LOCK_TIMEOUT = 1.25
_GANG_DISPATCH_BUDGET = 1.9


class _GangUnconfirmable(Exception):
    """A relevant pool's state could not be confirmed in time."""


def _gang_parse_combo(value):
    return tuple(tuple((name, int(slots))) for name, slots in json.loads(value))


def _gang_dump_combo(combo):
    return json.dumps([[name, int(slots)] for name, slots in combo])


def _gang_parse_alternatives(value):
    return tuple(
        tuple((name, int(slots)) for name, slots in combo)
        for combo in json.loads(value))


def _gang_dump_alternatives(alternatives):
    return json.dumps([
        [[name, int(slots)] for name, slots in combo]
        for combo in alternatives])


class GangQueue:
    """Durable, restartable queue of multi-pool gang batch jobs.

    ``path`` is the queue state file; ``pools`` maps 2-8 pool names to the
    :class:`Pool` objects backing them.  Pool files must be pairwise distinct
    and distinct from the queue file, and each pool file may be bound to at
    most one queue.  Name-to-file correspondence is persisted and checked on
    every reopen.
    """

    MAX_TICKETS = _GANG_MAX_TICKETS

    def __init__(self, path, pools):
        try:
            path_text = os.fspath(path)
        except TypeError:
            raise ValueError('invalid queue path') from None
        if not isinstance(path_text, str) or not path_text:
            raise ValueError('invalid queue path')
        parent = os.path.dirname(os.path.abspath(path_text))
        if not os.path.isdir(parent):
            raise ValueError('queue path directory does not exist')
        try:
            items = list(pools.items())
        except AttributeError:
            raise ValueError('expected a mapping of 2-8 pools') from None
        if not 2 <= len(items) <= 8:
            raise ValueError('expected a mapping of 2-8 pools')
        names, files = set(), set()
        for name, pool in items:
            if not isinstance(name, str) or not TICKET.fullmatch(name):
                raise ValueError('invalid pool name')
            if not isinstance(pool, Pool):
                raise ValueError('pool %r is not a Pool instance' % name)
            canonical = _canonical(pool.path)
            if name in names:
                raise ValueError('duplicate pool name')
            if canonical in files:
                raise ValueError('pool files must be distinct')
            names.add(name)
            files.add(canonical)
        queue_canonical = _canonical(path_text)
        if queue_canonical in files:
            raise ValueError('queue path must not be a pool file')

        self.path = path_text
        self._queue_canonical = queue_canonical
        self.pools = dict(items)
        self._lock_path = path_text + '.lock'
        # Ensure the serialization lock file exists before concurrent opens.
        os.close(os.open(self._lock_path, os.O_RDWR | os.O_CREAT, 0o600))

        with self._serialized():
            with self._db() as db, db:
                db.execute('BEGIN IMMEDIATE')
                db.execute('CREATE TABLE IF NOT EXISTS queue_pools ('
                           'name TEXT PRIMARY KEY, path TEXT NOT NULL)')
                db.execute('CREATE TABLE IF NOT EXISTS gang_tickets ('
                           'ticket TEXT PRIMARY KEY, seq INTEGER NOT NULL '
                           'UNIQUE, alternatives TEXT NOT NULL, '
                           "state TEXT NOT NULL CHECK(state IN "
                           "('waiting','granted','finished')), "
                           'chosen TEXT)')
                db.execute('CREATE TABLE IF NOT EXISTS gang_meta ('
                           'id INTEGER PRIMARY KEY CHECK(id=1), '
                           'bypass_count INTEGER NOT NULL DEFAULT 0)')
                db.execute('INSERT OR IGNORE INTO gang_meta(id) VALUES (1)')
                stored = dict(db.execute(
                    'SELECT name,path FROM queue_pools').fetchall())
                wanted = {name: _canonical(pool.path)
                          for name, pool in self.pools.items()}
                if stored:
                    if stored != wanted:
                        raise ValueError(
                            'pool mapping differs from the registered queue')
                else:
                    for name, value in wanted.items():
                        db.execute(
                            'INSERT INTO queue_pools VALUES (?,?)',
                            (name, value))

        # Bind every pool file to this queue.  A pool already bound to a
        # different queue file is a mapping conflict and raises ValueError.
        for name in sorted(self.pools):
            result = self.pools[name].gang_register_queue(self._queue_canonical)
            if result != 'ok':
                raise RuntimeError('cannot register pool %r with queue' % name)

    def _db(self, timeout=2):
        return closing(sqlite3.connect(self.path, timeout=timeout))

    @contextmanager
    def _serialized(self):
        descriptor = os.open(self._lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX)
            yield
        finally:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(descriptor)
            except OSError:
                pass

    # -- validation and registration ---------------------------------------

    def _normalize_alternatives(self, alternatives):
        if isinstance(alternatives, (str, bytes, bytearray)):
            raise ValueError('alternatives must be a sequence of combinations')
        try:
            raw_alternatives = list(alternatives)
        except TypeError:
            raise ValueError('alternatives must be a sequence of combinations'
                             ) from None
        if not 1 <= len(raw_alternatives) <= _GANG_MAX_ALTERNATIVES:
            raise ValueError('at most 4 alternatives are allowed')
        normalized = []
        for combo in raw_alternatives:
            if isinstance(combo, (str, bytes, bytearray)):
                raise ValueError('each alternative must be a combo sequence')
            try:
                groups = list(combo)
            except TypeError:
                raise ValueError('invalid combination') from None
            if not 1 <= len(groups) <= _GANG_MAX_COMBO_GROUPS:
                raise ValueError('a combination needs 1-8 pool groups')
            parsed = []
            seen = set()
            for group in groups:
                try:
                    name, slots = group
                except (TypeError, ValueError):
                    raise ValueError('invalid (pool, slots) group') from None
                if not isinstance(name, str) or not TICKET.fullmatch(name):
                    raise ValueError('invalid pool name in combination')
                if name not in self.pools:
                    raise ValueError('combination references unknown pool %r'
                                     % name)
                # type(...) is exact: bool is a subclass of int but must be
                # rejected even though isinstance(True, int) is true.
                if type(slots) is not int:
                    raise ValueError('slot count must be an integer')
                if not 1 <= slots <= _GANG_MAX_SLOTS:
                    raise ValueError('slot count must be in 1..4096')
                if name in seen:
                    raise ValueError('duplicate pool in one combination')
                seen.add(name)
                parsed.append((name, slots))
            # Internal order is irrelevant to identity and the public shape
            # is always sorted by pool name; preference order between the
            # alternatives themselves is preserved.
            parsed.sort(key=lambda pair: pair[0])
            normalized.append(tuple(parsed))
        return tuple(normalized)

    def _read_ticket(self, ticket):
        with self._db() as db:
            row = db.execute(
                'SELECT seq, alternatives, state, chosen FROM gang_tickets '
                'WHERE ticket=?', (ticket,)).fetchone()
        if row is None:
            return None
        return {
            'seq': row[0],
            'alternatives': _gang_parse_alternatives(row[1]),
            'state': row[2],
            'chosen': _gang_parse_combo(row[3]) if row[3] is not None else None,
        }

    def _waiting_order(self):
        with self._db() as db:
            rows = db.execute(
                "SELECT ticket, seq, alternatives FROM gang_tickets "
                "WHERE state='waiting' ORDER BY seq").fetchall()
        return [{'ticket': ticket, 'seq': seq,
                 'alternatives': _gang_parse_alternatives(alts)}
                for ticket, seq, alts in rows]

    def submit(self, ticket, alternatives):
        """Register a gang job, or replay the current result of its ticket.

        A repeated submit with the identical canonical alternatives returns
        the ticket's current ``(state, combination)`` and never changes the
        first-submission order.  Changed combinations or preference order raise
        ValueError without modifying any decision.
        """
        ticket = _validate_ticket(ticket)
        normalized = self._normalize_alternatives(alternatives)
        with self._serialized():
            with self._db() as db, db:
                db.execute('BEGIN IMMEDIATE')
                row = db.execute(
                    'SELECT alternatives, state, chosen FROM gang_tickets '
                    'WHERE ticket=?', (ticket,)).fetchone()
                if row is None:
                    count = db.execute(
                        'SELECT COUNT(*) FROM gang_tickets').fetchone()[0]
                    if count >= _GANG_MAX_TICKETS:
                        raise ValueError('too many gang queue tickets')
                    seq = db.execute(
                        'SELECT COALESCE(MAX(seq), 0) + 1 FROM gang_tickets'
                    ).fetchone()[0]
                    db.execute(
                        'INSERT INTO gang_tickets '
                        '(ticket, seq, alternatives, state, chosen) '
                        'VALUES (?, ?, ?, ?, NULL)',
                        (ticket, seq,
                         _gang_dump_alternatives(normalized), 'waiting'))
                    return ('waiting', None)
                stored = _gang_parse_alternatives(row[0])
                if stored != normalized:
                    raise ValueError(
                        'ticket alternatives differ from the registration')
                state = row[1]
                if state == 'granted':
                    return ('granted', _gang_parse_combo(row[2]))
                if state == 'finished':
                    return ('finished', None)
                return ('waiting', None)

    def status(self, ticket):
        """Return ``(state, combination)`` for a registered ticket, else None."""
        ticket = _validate_ticket(ticket)
        record = self._read_ticket(ticket)
        if record is None:
            return None
        if record['state'] == 'granted':
            return ('granted', record['chosen'])
        return (record['state'], None)

    # -- scheduling ---------------------------------------------------------

    def _combo_feasible(self, combo, floor_aware, deadline):
        """Check one combo against one shared old-rule facet per pool."""
        for name, slots in combo:
            pool = self.pools[name]
            remaining = max(0.05, deadline - time.monotonic())
            try:
                fit = pool.gang_can_take(
                    slots, floor_aware, timeout=min(2.0, remaining))
            except sqlite3.Error:
                raise _GangUnconfirmable(name) from None
            if not fit:
                return False
        return True

    def _select(self, waiting, index, deadline):
        """Apply head priority and the one-bypass rule for ``waiting[index]``.

        Returns the decision dict when this dispatch call owns the selected
        grant, or None when the ticket must keep waiting (head priority or an
        earlier later ticket wins).  The scheduler never grants a ticket other
        than the one this call was asked to dispatch.
        """
        head = waiting[0]
        # The head first gets its first combination that fits the REAL
        # margins; its own floor never blocks the head itself.
        for combo in head['alternatives']:
            if self._combo_feasible(combo, False, deadline):
                if waiting[index]['ticket'] == head['ticket']:
                    return {'ticket': head['ticket'], 'combo': combo,
                            'bypass': False, 'head': head['ticket']}
                return None
        # Head cannot form any combination: the first dispatchable ticket
        # after it wins.  Existing head floors constrain later queue jobs;
        # with no floor row yet the check is identical to the real rule, so
        # the first successful crossing is never limited by a floor.
        for candidate in waiting[1:index + 1]:
            for combo in candidate['alternatives']:
                if self._combo_feasible(combo, True, deadline):
                    if candidate['ticket'] == waiting[index]['ticket']:
                        return {'ticket': candidate['ticket'], 'combo': combo,
                                'bypass': True, 'head': head['ticket']}
                    # An earlier ticket beyond the head is the winner; this
                    # call can only dispatch its own ticket.
                    return None
        return None

    def _rollback_grants(self, ticket, combo):
        for name, _slots in combo:
            self.pools[name].gang_release(ticket)

    def _publish(self, decision):
        """Commit grants, bypass count and the head floor together-ish.

        Pool slot rows and floor rows are committed per pool first; the queue
        grant plus bypass count is committed last so a retry of an
        interrupted publish converges via the idempotent gang rows.  Returns
        'ok', 'waiting' (capacity vanished at commit; no decision consumed)
        or 'unknown' (state could not be confirmed).
        """
        ticket = decision['ticket']
        combo = decision['combo']
        bypass = decision['bypass']
        head_ticket = decision['head']

        grant_results = []
        for name, slots in combo:
            result = self.pools[name].gang_grant(
                ticket, slots, self._queue_canonical, floor=bypass)
            grant_results.append((name, result))
            if result == 'full':
                # A race with old admissions consumed the last slots; undo the
                # deductions already made and let the caller re-schedule.
                self._rollback_grants(ticket, combo)
                return 'waiting'
            if result in ('unknown', 'conflict'):
                self._rollback_grants(ticket, combo)
                return 'unknown'

        if bypass:
            head_record = self._read_ticket(head_ticket)
            if head_record is None or head_record['state'] != 'waiting':
                # The head left between selection and publish; drop this
                # bypass attempt rather than installing a stale floor.
                self._rollback_grants(ticket, combo)
                return 'waiting'
            preferred = head_record['alternatives'][0]
            for name, need in preferred:
                if self.pools[name].gang_set_floor(head_ticket, need) != 'ok':
                    self._rollback_grants(ticket, combo)
                    return 'unknown'
        else:
            # The head itself is leaving the waiting queue: its old floor,
            # if any, dies immediately in every pool.
            for pool in self.pools.values():
                if pool.gang_clear_floor() != 'ok':
                    self._rollback_grants(ticket, combo)
                    return 'unknown'

        try:
            with self._db() as db, db:
                db.execute('BEGIN IMMEDIATE')
                cursor = db.execute(
                    "UPDATE gang_tickets SET state='granted', chosen=? "
                    'WHERE ticket=? AND state=\'waiting\'',
                    (_gang_dump_combo(combo), ticket))
                if cursor.rowcount != 1:
                    # The ticket reached a terminal state through another
                    # path; the idempotent pool rows already match.
                    return 'unknown'
                if bypass:
                    db.execute(
                        'UPDATE gang_meta SET bypass_count=bypass_count+1 '
                        'WHERE id=1')
        except sqlite3.Error:
            return 'unknown'
        return 'ok'

    def dispatch(self, ticket, *, checkpoint=None):
        """Grant this ticket when the scheduler selects it.

        Returns ``(state, combination)``.  A waiting call that is not selected
        returns ``('waiting', None)``; unconfirmable pool state returns
        ``('unknown', None)`` within two seconds.  Terminal replays and
        no-change waiting calls never invoke ``checkpoint``; a publish calls
        it with ``'before_publish'`` just before the irreversible commit and
        with ``'after_publish'`` once every durable effect is visible.
        """
        ticket = _validate_ticket(ticket)
        if checkpoint is not None and not callable(checkpoint):
            raise ValueError('checkpoint must be callable')
        with self._serialized():
            record = self._read_ticket(ticket)
            if record is None:
                raise ValueError('ticket is not registered')
            if record['state'] == 'granted':
                return ('granted', record['chosen'])
            if record['state'] == 'finished':
                return ('finished', None)

            waiting = self._waiting_order()
            try:
                index = next(i for i, item in enumerate(waiting)
                             if item['ticket'] == ticket)
            except StopIteration:
                # Row says waiting but the ordered list missed it (should be
                # impossible under the queue lock); treat as no-change wait.
                return ('waiting', None)

            # Only pools touched by the head..this-ticket slice of the queue
            # can influence this dispatch's selection.  Lock them in sorted
            # order with a bounded wait so an external lock holder produces
            # unknown well inside the two-second budget.
            relevant = set()
            for item in waiting[:index + 1]:
                for combo in item['alternatives']:
                    relevant.update(name for name, _slots in combo)
            lock_paths = [self.pools[name].path for name in sorted(relevant)]
            deadline = time.monotonic() + _GANG_DISPATCH_BUDGET
            try:
                with _file_locks(lock_paths, timeout=_GANG_LOCK_TIMEOUT):
                    try:
                        decision = self._select(waiting, index, deadline)
                    except _GangUnconfirmable:
                        return ('unknown', None)
                    if decision is None:
                        return ('waiting', None)
                    # The selected combination is fixed and final; no
                    # irreversible promise has been made yet.
                    if checkpoint is not None:
                        checkpoint('before_publish')
                    outcome = self._publish(decision)
            except _PoolLockTimeout:
                return ('unknown', None)

            if outcome == 'ok':
                if checkpoint is not None:
                    # Commitment is durable and queryable after reopen and the
                    # HTTP entries are already bound by it; the caller has not
                    # yet received the return value.
                    checkpoint('after_publish')
                return ('granted', decision['combo'])
            if outcome == 'unknown':
                return ('unknown', None)
            return ('waiting', None)

    def finish(self, ticket):
        """Withdraw a waiting ticket or release every slot of a granted one.

        A finished ticket can never be dispatched again; repeated calls replay
        ``('finished', None)``.  Release is only reported finished after every
        involved pool confirms its deletion, so a partial release never looks
        complete.
        """
        ticket = _validate_ticket(ticket)
        with self._serialized():
            record = self._read_ticket(ticket)
            if record is None:
                raise ValueError('ticket is not registered')
            if record['state'] == 'finished':
                return ('finished', None)

            if record['state'] == 'granted':
                combo = record['chosen']
                for name, _slots in combo:
                    if self.pools[name].gang_release(ticket) != 'ok':
                        return ('unknown', None)
                self._set_state_finished(ticket)
                return ('finished', None)

            # Waiting withdrawal: remove any defensive partial rows, and if
            # this ticket is the current head, drop its floor before the
            # queue state flips so a failed cleanup can be retried.
            head = self._waiting_order()[0] if self._waiting_order() else None
            is_head = head is not None and head['ticket'] == ticket
            for pool in self.pools.values():
                if pool.gang_release(ticket) != 'ok':
                    return ('unknown', None)
            if is_head:
                for pool in self.pools.values():
                    if pool.gang_clear_floor() != 'ok':
                        return ('unknown', None)
            self._set_state_finished(ticket)
            return ('finished', None)

    def _set_state_finished(self, ticket):
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            db.execute("UPDATE gang_tickets SET state='finished' "
                       'WHERE ticket=?', (ticket,))

    def bypass_count(self):
        """Current number of effective head-crossing grants (observability)."""
        with self._db() as db:
            row = db.execute('SELECT bypass_count FROM gang_meta '
                             'WHERE id=1').fetchone()
        return int(row[0]) if row else 0


# Incremental audit facets and offline PUT rehearsal live in their own
# module so offline tools need not import the HTTP machinery; re-export the
# public names through the reservations package contract.
from pool_audit import NAMESPACES as AUDIT_NAMESPACES  # noqa: E402
from pool_audit import PoolExport, PoolMirror  # noqa: E402

