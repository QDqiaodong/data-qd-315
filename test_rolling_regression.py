"""Regression tests for RollingPool same-address rolling generations.

These tests drive the real entry point (the public ``RollingPool`` context
manager) over real loopback TCP connections and real forked generation
processes sharing one SQLite pool file.  Synchronization gates and the
per-request PID/dispatch log live next to the pool file so the top-level
``make`` functions (which only receive the pool) can coordinate without any
test-only import trickery.
"""

import os
import sys
import time
import unittest
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from reservations import Pool, RollingPool, handler  # noqa: E402


# ---------------------------------------------------------------------------
# Top-level make functions (importable / fork-inherited) with file gates.
# ---------------------------------------------------------------------------

def _paths(pool):
    base = os.fspath(pool.path)
    return {
        'log': base + '.rolling-log',
        'hold_enter': base + '.hold-enter',
        'hold_gate': base + '.hold-gate',
        'bad_enter': base + '.bad-enter',
        'bad_gate': base + '.bad-gate',
        'good_enter': base + '.good-enter',
        'good_gate': base + '.good-gate',
    }


def _log(pool, line):
    with open(_paths(pool)['log'], 'a', encoding='utf-8') as handle:
        handle.write(line + '\n')


def _wait_file(path, timeout=15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if os.path.exists(path):
            return True
        time.sleep(0.02)
    raise AssertionError('timed out waiting for %s' % path)


def _wait_log(path, needle, timeout=15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if os.path.exists(path):
            with open(path, 'r', encoding='utf-8') as handle:
                lines = handle.read().splitlines()
            if any(needle in line for line in lines):
                return lines
        time.sleep(0.02)
    raise AssertionError('timed out waiting for log line %r' % needle)


def _recording_handler(pool, label):
    log_path = _paths(pool)['log']
    base = handler(pool)

    class RecordingHandler(base):
        def _record(self):
            with open(log_path, 'a', encoding='utf-8') as handle:
                handle.write('REQ pid=%d gen=%s %s %s\n'
                             % (os.getpid(), label, self.command, self.path))

        def do_PUT(self):
            self._record()
            super().do_PUT()

        def do_DELETE(self):
            self._record()
            super().do_DELETE()

    return RecordingHandler


def make_simple(pool):
    _log(pool, 'MAKE simple pid=%d' % os.getpid())
    return _recording_handler(pool, 'simple')


def make_alt(pool):
    _log(pool, 'MAKE alt pid=%d' % os.getpid())
    return _recording_handler(pool, 'alt')


def make_hold_v1(pool):
    """First generation: parks the committed hold-slot PUT before replying."""
    paths = _paths(pool)
    _log(pool, 'MAKE hold-v1 pid=%d' % os.getpid())
    base = handler(pool)
    hold_ticket = 'hold-slot'

    class HoldGenerationHandler(base):
        def do_PUT(self):
            if self.path == '/workflow-holds/' + hold_ticket:
                # The durable reservation is committed (slot occupied) before
                # the handler is parked waiting for the test's release gate.
                status = pool.workflow_put(hold_ticket)
                with open(paths['hold_enter'], 'w') as handle:
                    handle.write(str(status))
                deadline = time.monotonic() + 30
                while (not os.path.exists(paths['hold_gate'])
                       and time.monotonic() < deadline):
                    time.sleep(0.02)
                self._reply(status)
                _log(pool, 'REQ pid=%d gen=hold-v1 PUT %s status=%d'
                           % (os.getpid(), self.path, status))
                return
            _log(pool, 'REQ pid=%d gen=hold-v1 PUT %s'
                       % (os.getpid(), self.path))
            super().do_PUT()

        def do_DELETE(self):
            _log(pool, 'REQ pid=%d gen=hold-v1 DELETE %s'
                       % (os.getpid(), self.path))
            super().do_DELETE()

    return HoldGenerationHandler


def make_bad_exit(pool):
    """Candidate that stays in preparation until released, then exits."""
    paths = _paths(pool)
    _log(pool, 'MAKE bad-exit pid=%d' % os.getpid())
    with open(paths['bad_enter'], 'w') as handle:
        handle.write('1')
    deadline = time.monotonic() + 30
    while not os.path.exists(paths['bad_gate']) and time.monotonic() < deadline:
        time.sleep(0.02)
    # Exit before ever constructing/serving the handler: no readiness message.
    os._exit(42)


def make_good_gated(pool):
    """Candidate that blocks inside make until the parked connections exist."""
    paths = _paths(pool)
    _log(pool, 'MAKE good-gated pid=%d' % os.getpid())
    with open(paths['good_enter'], 'w') as handle:
        handle.write('1')
    deadline = time.monotonic() + 30
    while not os.path.exists(paths['good_gate']) and time.monotonic() < deadline:
        time.sleep(0.02)
    return _recording_handler(pool, 'good-gated')


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

def http_status(address, method, path, timeout=10):
    conn = HTTPConnection(address[0], address[1], timeout=timeout)
    try:
        conn.request(method, path, headers={'Connection': 'close'})
        with conn.getresponse() as response:
            return response.status
    finally:
        conn.close()


class RequestThread(Thread):
    def __init__(self, address, method, path, timeout=30):
        super().__init__(daemon=True)
        self.address = address
        self.method = method
        self.path = path
        self.timeout = timeout
        self.status = None
        self.error = None

    def run(self):
        conn = HTTPConnection(self.address[0], self.address[1],
                             timeout=self.timeout)
        try:
            conn.request(self.method, self.path,
                         headers={'Connection': 'close'})
            with conn.getresponse() as response:
                self.status = response.status
        except Exception as exc:  # reported to the asserting thread
            self.error = repr(exc)
        finally:
            conn.close()


def read_log(path):
    path = Path(path)
    if not path.exists():
        return []
    return path.read_text(encoding='utf-8').splitlines()


def pid_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


class RollingPoolTests(unittest.TestCase):
    def test_basic_switch_terminal_replay_and_clean_reap(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            db = root / 'pool.db'
            with RollingPool(db, 2, make_simple) as pool:
                address = pool.address
                self.assertEqual(address[0], '127.0.0.1')
                p1 = pool.active_pid
                self.assertTrue(pid_alive(p1))
                _wait_log(str(db) + '.rolling-log', 'MAKE simple pid=%d' % p1)

                # Old and managed namespaces share the two real slots.
                self.assertEqual(http_status(address, 'PUT', '/holds/old-a'),
                                 204)
                self.assertEqual(
                    http_status(address, 'PUT', '/workflow-holds/man-a'), 204)

                self.assertEqual(pool.reload('gen-two', make_alt), 'switched')
                p2 = pool.active_pid
                self.assertNotEqual(p2, p1)
                _wait_log(str(db) + '.rolling-log', 'MAKE alt pid=%d' % p2)
                # The old generation drained (only the completed requests) and
                # was reaped; at most two processes existed.
                deadline = time.monotonic() + 10
                while pid_alive(p1) and time.monotonic() < deadline:
                    time.sleep(0.02)
                self.assertFalse(pid_alive(p1))

                # Same id + same function: terminal replay, no new process.
                before = [l for l in read_log(str(db) + '.rolling-log')
                          if l.startswith('MAKE alt')]
                self.assertEqual(pool.reload('gen-two', make_alt), 'switched')
                after = [l for l in read_log(str(db) + '.rolling-log')
                         if l.startswith('MAKE alt')]
                self.assertEqual(before, after)
                self.assertEqual(pool.active_pid, p2)

                # Same id with a different function object is rejected.
                with self.assertRaises(ValueError):
                    pool.reload('gen-two', make_simple)

                # Traffic after the switch is served by the new PID and shares
                # the durable file capacity (both slots are taken by old-a
                # and man-a).
                self.assertEqual(
                    http_status(address, 'PUT', '/workflow-holds/man-b'), 409)
                lines = read_log(str(db) + '.rolling-log')
                self.assertTrue(any('pid=%d' % p2 in l and 'man-b' in l
                                    for l in lines))

            # Context exit closes the listener and reaps the active child.
            deadline = time.monotonic() + 10
            while pid_alive(p2) and time.monotonic() < deadline:
                time.sleep(0.02)
            self.assertFalse(pid_alive(p2))

    def test_invalid_arguments_and_thirty_two_id_limit(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            db = root / 'pool.db'
            # Constructor validation mirrors Pool's strict capacity rule.
            with self.assertRaises(ValueError):
                RollingPool(root / 'bad.db', -1, make_simple)
            with self.assertRaises(ValueError):
                RollingPool(root / 'bad.db', True, make_simple)
            with self.assertRaises(ValueError):
                RollingPool(root / 'bad.db', 1, None)

            with RollingPool(db, 1, make_simple) as pool:
                address = pool.address
                with self.assertRaises(ValueError):
                    pool.reload('Bad-Id', make_simple)
                with self.assertRaises(ValueError):
                    pool.reload('a' * 65, make_simple)
                with self.assertRaises(ValueError):
                    pool.reload('', make_simple)
                with self.assertRaises(ValueError):
                    pool.reload('has space', make_simple)
                with self.assertRaises(ValueError):
                    pool.reload(123, make_simple)
                with self.assertRaises(ValueError):
                    pool.reload('ok-id', None)

                pids = [pool.active_pid]
                for index in range(32):
                    rid = 'id-%02d' % index
                    self.assertEqual(pool.reload(rid, make_simple),
                                     'switched', rid)
                    pids.append(pool.active_pid)
                self.assertEqual(len(set(pids)), 33)

                # The 33rd distinct registered id exceeds the manager cap.
                with self.assertRaises(ValueError):
                    pool.reload('id-32', make_simple)

                make_lines = [l for l in read_log(str(db) + '.rolling-log')
                              if l.startswith('MAKE simple')]
                self.assertEqual(len(make_lines), 33)  # initial + 32 reloads
                # Terminal replays never start a generation.
                self.assertEqual(pool.reload('id-00', make_simple), 'switched')
                self.assertEqual(pool.reload('id-31', make_simple), 'switched')
                self.assertEqual(
                    len([l for l in read_log(str(db) + '.rolling-log')
                         if l.startswith('MAKE simple')]), 33)
                # Changing the function bound to a registered id raises.
                with self.assertRaises(ValueError):
                    pool.reload('id-00', make_alt)

                # The fixed address still serves the legacy one-request API.
                self.assertEqual(http_status(address, 'PUT', '/holds/one'),
                                 204)

            for pid in pids:
                deadline = time.monotonic() + 10
                while pid_alive(pid) and time.monotonic() < deadline:
                    time.sleep(0.02)
                self.assertFalse(pid_alive(pid), 'generation %d leaked' % pid)

    def test_full_rolling_scenario_parked_connections_pid_capacity_peak(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            db = root / 'pool.db'
            gates = {name: root / ('pool.db.' + name)
                     for name in ('hold-enter', 'hold-gate', 'bad-enter',
                                  'bad-gate', 'good-enter', 'good-gate')}
            reload_threads = []
            client_threads = []
            try:
                with RollingPool(db, 1, make_hold_v1) as pool:
                    address = pool.address
                    p1 = pool.active_pid
                    _wait_log(str(db) + '.rolling-log',
                              'MAKE hold-v1 pid=%d' % p1)

                    # 1) Hang the single slot on a committed-but-unanswered
                    #    managed reservation in generation 1.
                    holder = RequestThread(
                        address, 'PUT', '/workflow-holds/hold-slot')
                    holder.start()
                    client_threads.append(holder)
                    self.assertEqual(
                        _wait_file(str(gates['hold-enter'])), True)
                    time.sleep(0.3)
                    self.assertIsNone(holder.status,
                                      'holder must stay unanswered while gated')

                    # 2) Failed candidate: 15 connections send new-ticket
                    #    applications while preparation is underway.  The
                    #    candidate exits before readiness.
                    first_result = {}

                    def first_reload():
                        first_result['outcome'] = pool.reload(
                            'roll-a', make_bad_exit)

                    bad_reload = Thread(target=first_reload, daemon=True)
                    bad_reload.start()
                    reload_threads.append(bad_reload)
                    self.assertEqual(
                        _wait_file(str(gates['bad-enter'])), True)

                    failed = [
                        RequestThread(address, 'PUT',
                                      '/workflow-holds/fail-%02d' % i)
                        for i in range(15)]
                    for thread in failed:
                        thread.start()
                        client_threads.append(thread)

                    deadline = time.monotonic() + 10
                    while pool.peak_parked < 4 and time.monotonic() < deadline:
                        time.sleep(0.02)
                    self.assertEqual(pool.peak_parked, 4,
                                     'parked accepted connections cap at 4')
                    time.sleep(0.5)  # let the rest queue in the kernel

                    gates['bad-gate'].touch()
                    bad_reload.join(30)
                    self.assertFalse(bad_reload.is_alive())
                    self.assertEqual(first_result.get('outcome'), 'rejected')

                    for thread in failed:
                        thread.join(30)
                        self.assertFalse(thread.is_alive())
                        self.assertIsNone(thread.error)
                    self.assertEqual([t.status for t in failed], [409] * 15)

                    lines = read_log(str(db) + '.rolling-log')
                    fail_lines = [l for l in lines
                                  if '/workflow-holds/fail-' in l]
                    self.assertEqual(len(fail_lines), 15)
                    self.assertTrue(all('pid=%d' % p1 in l
                                        for l in fail_lines),
                                    'failed-window applications must be '
                                    'answered by the original PID')
                    self.assertEqual(pool.active_pid, p1)

                    # Rejected id is terminal: replay verbatim, no restart;
                    # switching its make object is a ValueError.
                    self.assertEqual(pool.reload('roll-a', make_bad_exit),
                                     'rejected')
                    with self.assertRaises(ValueError):
                        pool.reload('roll-a', make_good_gated)

                    # 3) Successful candidate with another 15 parked
                    #    applications; they must be answered by the new PID.
                    second_result = {}

                    def second_reload():
                        second_result['outcome'] = pool.reload(
                            'roll-b', make_good_gated)

                    good_reload = Thread(target=second_reload, daemon=True)
                    good_reload.start()
                    reload_threads.append(good_reload)
                    self.assertEqual(
                        _wait_file(str(gates['good-enter'])), True)

                    succeeded = [
                        RequestThread(address, 'PUT',
                                      '/workflow-holds/succ-%02d' % i)
                        for i in range(15)]
                    for thread in succeeded:
                        thread.start()
                        client_threads.append(thread)

                    deadline = time.monotonic() + 10
                    while pool.peak_parked < 4 and time.monotonic() < deadline:
                        time.sleep(0.02)
                    self.assertEqual(pool.peak_parked, 4)
                    time.sleep(0.5)

                    gates['good-gate'].touch()
                    good_reload.join(30)
                    self.assertFalse(good_reload.is_alive())
                    self.assertEqual(second_result.get('outcome'), 'switched')

                    p2 = pool.active_pid
                    self.assertNotEqual(p2, p1, 'real generation PID changes')
                    _wait_log(str(db) + '.rolling-log',
                              'MAKE good-gated pid=%d' % p2)

                    for thread in succeeded:
                        thread.join(30)
                        self.assertFalse(thread.is_alive())
                        self.assertIsNone(thread.error)
                    self.assertEqual([t.status for t in succeeded], [409] * 15)

                    lines = read_log(str(db) + '.rolling-log')
                    succ_lines = [l for l in lines
                                  if '/workflow-holds/succ-' in l]
                    self.assertEqual(len(succ_lines), 15)
                    self.assertTrue(all('pid=%d' % p2 in l
                                        for l in succ_lines),
                                    'success-window applications must be '
                                    'answered by the new PID')

                    # Terminal switched retry does not restart the generation.
                    good_make_count = len([
                        l for l in read_log(str(db) + '.rolling-log')
                        if l.startswith('MAKE good-gated')])
                    self.assertEqual(pool.reload('roll-b', make_good_gated),
                                     'switched')
                    self.assertEqual(pool.active_pid, p2)
                    self.assertEqual(
                        len([l for l in read_log(str(db) + '.rolling-log')
                             if l.startswith('MAKE good-gated')]),
                        good_make_count)

                    # 4) The previous generation is still draining the original
                    #    holder connection: a fresh id is busy and not
                    #    registered (no make process started).
                    self.assertEqual(pool.reload('roll-c', make_simple),
                                     'busy')
                    self.assertFalse(
                        any(l.startswith('MAKE simple')
                            for l in read_log(str(db) + '.rolling-log')),
                        'busy reload must not start a candidate')

                    # 5) Release the original slot's parked response.
                    gates['hold-gate'].touch()
                    holder.join(30)
                    self.assertFalse(holder.is_alive())
                    self.assertIsNone(holder.error)
                    self.assertEqual(holder.status, 204,
                                     'the original connection still gets 204')
                    _wait_log(str(db) + '.rolling-log',
                              'hold-slot status=204')

                    # Generation 1 drains and is reaped for real.
                    deadline = time.monotonic() + 15
                    while pool._retired is not None and time.monotonic() < deadline:
                        time.sleep(0.02)
                    self.assertIsNone(pool._retired)
                    deadline = time.monotonic() + 10
                    while pid_alive(p1) and time.monotonic() < deadline:
                        time.sleep(0.02)
                    self.assertFalse(pid_alive(p1), 'old PID must be reaped')

                    # 6) Free the durable slot through the fixed address (now
                    #    served by P2), then replay every ticket from both
                    #    rolling windows: rejections are durable 409s; a
                    #    brand-new ticket takes the freed slot with 204.
                    self.assertEqual(
                        http_status(address, 'DELETE',
                                    '/workflow-holds/hold-slot'), 204)
                    for i in range(15):
                        self.assertEqual(
                            http_status(address, 'PUT',
                                        '/workflow-holds/fail-%02d' % i), 409)
                        self.assertEqual(
                            http_status(address, 'PUT',
                                        '/workflow-holds/succ-%02d' % i), 409)
                    self.assertEqual(
                        http_status(address, 'PUT',
                                    '/workflow-holds/fresh-one'), 204)
                    self.assertEqual(
                        http_status(address, 'PUT',
                                    '/workflow-holds/fresh-two'), 409)

                    # The shared pool file is the single source of truth and
                    # enforces the real capacity of one slot.
                    reopened = Pool(db, 1)
                    self.assertEqual(reopened.workflow_put('fresh-three'), 409)
                    self.assertEqual(reopened.workflow_put('hold-slot'), 410)

                    # Free the slot taken by fresh-one so the retryable busy
                    # id can roll again and serve a fresh old-entry request.
                    self.assertEqual(
                        http_status(address, 'DELETE',
                                    '/workflow-holds/fresh-one'), 204)

                    # The busy id is retryable once draining finished.
                    self.assertEqual(pool.reload('roll-c', make_simple),
                                     'switched')
                    p3 = pool.active_pid
                    self.assertNotIn(p3, (p1, p2))
                    _wait_log(str(db) + '.rolling-log',
                              'MAKE simple pid=%d' % p3)
                    self.assertEqual(
                        http_status(address, 'PUT', '/holds/after-roll-c'),
                        204)

                    # Peak parked was bounded at four for the whole life.
                    self.assertLessEqual(pool.peak_parked, 4)

                # Context exit reaps the final generation (P3) as well.
                deadline = time.monotonic() + 10
                while pid_alive(p3) and time.monotonic() < deadline:
                    time.sleep(0.02)
                self.assertFalse(pid_alive(p3))
            finally:
                for gate in gates.values():
                    try:
                        gate.touch()
                    except OSError:
                        pass
                for thread in reload_threads + client_threads:
                    thread.join(5)


if __name__ == '__main__':
    unittest.main()
