"""Entitlement, elastic admission and cross-pool lending regressions.

The exchange scenario drives two real loopback HTTP pools and real operator
processes over the pool SQLite files, including a pool file that another
process has locked.
"""

import fcntl
import multiprocessing
import os
import sqlite3
import time
import unittest
from contextlib import contextmanager
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

from reservations import CapacityExchange, Pool, handler


@contextmanager
def serve(application):
    class QuietServer(ThreadingHTTPServer):
        allow_reuse_address = True
        daemon_threads = True

        def handle_error(self, request, client_address):
            pass

    with QuietServer(('127.0.0.1', 0), application) as server:
        worker = Thread(target=server.serve_forever,
                        kwargs={'poll_interval': 0.01})
        worker.start()
        try:
            yield server.server_address
        finally:
            server.shutdown()
            worker.join()


def http(endpoint, method, path, timeout=5):
    conn = HTTPConnection(*endpoint, timeout=timeout)
    try:
        conn.request(method, path, headers={'Connection': 'close'})
        with conn.getresponse() as response:
            return response.status
    finally:
        conn.close()


def _specs(east_path, west_path):
    return {'east': (os.fspath(east_path), 3, 3),
            'west': (os.fspath(west_path), 3, 1)}


def _open_pools(specs):
    return {name: Pool(path, capacity, entitlement=entitlement)
            for name, (path, capacity, entitlement) in specs.items()}


def _child_lend(state, specs, op, source, target, units, results):
    pools = _open_pools(specs)
    results.put(CapacityExchange(state, pools).lend(
        op, source, target, units))


def _child_recall(state, specs, op, results):
    pools = _open_pools(specs)
    results.put(CapacityExchange(state, pools).recall(op))


def _child_result(target, *args):
    results = multiprocessing.get_context('fork').Queue()
    process = multiprocessing.get_context('fork').Process(
        target=target, args=args + (results,))
    process.start()
    try:
        value = results.get(timeout=20)
    finally:
        process.join(20)
        results.close()
        process.close()
    return value


def _lock_holder(path, ready, release):
    descriptor = os.open(path, os.O_RDWR)
    fcntl.flock(descriptor, fcntl.LOCK_EX)
    ready.set()
    release.wait(20)
    fcntl.flock(descriptor, fcntl.LOCK_UN)
    os.close(descriptor)


def _elastic_record_count(path):
    with sqlite3.connect(path) as db:
        return db.execute('SELECT COUNT(*) FROM elastic_holds').fetchone()[0]


class EntitlementTests(unittest.TestCase):
    def test_entitlement_validation_migration_and_conflicts(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'pool.db'
            # Boolean, out-of-range and capacity-exceeding values are refused.
            for bad in (True, -1, 4, 4097, 1.5, '1'):
                with self.subTest(entitlement=bad):
                    with self.assertRaises(ValueError):
                        Pool(path, 3, entitlement=bad)
            self.assertEqual(_elastic_record_count(path)
                             if os.path.exists(path) else 0, 0)
            pool = Pool(path, 3, entitlement=2)
            self.assertEqual(pool.entitlement, 2)
            self.assertTrue(pool.explicit_entitlement)
            # Reopening without the argument uses the stored explicit value.
            self.assertEqual(Pool(path, 3).entitlement, 2)
            self.assertEqual(Pool(path, 3, entitlement=2).entitlement, 2)
            with self.assertRaises(ValueError):
                Pool(path, 3, entitlement=3)
            with self.assertRaises(ValueError):
                Pool(path, 4, entitlement=2)

            # A legacy file implicitly defaulted to capacity can become
            # explicit once, if its existing normal holds still fit.
            legacy = Path(temp) / 'legacy.db'
            with sqlite3.connect(legacy) as db:
                db.execute('CREATE TABLE capacity '
                           '(id INTEGER PRIMARY KEY CHECK(id=1), slots INTEGER)')
                db.execute('INSERT INTO capacity VALUES (1, 3)')
                db.execute('CREATE TABLE holds (ticket TEXT PRIMARY KEY)')
                db.execute("INSERT INTO holds VALUES ('a')")
                db.execute("INSERT INTO holds VALUES ('b')")
            old = Pool(legacy, 3)
            self.assertEqual(old.entitlement, 3)
            self.assertFalse(old.explicit_entitlement)
            explicit = Pool(legacy, 3, entitlement=2)
            self.assertEqual(explicit.entitlement, 2)
            self.assertTrue(explicit.explicit_entitlement)
            with self.assertRaises(ValueError):
                Pool(legacy, 3, entitlement=3)

            crowded = Path(temp) / 'crowded.db'
            with sqlite3.connect(crowded) as db:
                db.execute('CREATE TABLE capacity '
                           '(id INTEGER PRIMARY KEY CHECK(id=1), slots INTEGER)')
                db.execute('INSERT INTO capacity VALUES (1, 3)')
                db.execute('CREATE TABLE holds (ticket TEXT PRIMARY KEY)')
                for index in range(3):
                    db.execute('INSERT INTO holds VALUES (?)', ('h%d' % index,))
            with self.assertRaises(ValueError):
                Pool(crowded, 3, entitlement=2)
            self.assertEqual(Pool(crowded, 3).entitlement, 3)

    def test_normal_admission_respects_own_entitlement(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'pool.db'
            pool = Pool(path, 3, entitlement=2)
            self.assertIs(pool.reserve('normal-a'), True)
            self.assertIs(pool.reserve('normal-b'), True)
            # The third normal ticket is refused even though a physical slot
            # is free: own entitlement is exhausted.
            self.assertIs(pool.reserve('normal-c'), False)
            self.assertEqual(pool.workflow_put('managed'), 409)
            # Elastic admission may use nothing here (no borrowed units), so
            # the second physical slot is only for normal work.
            self.assertEqual(pool.elastic_put('elastic-a'), 409)
            self.assertEqual(pool.elastic_put('elastic-b'), 409)
            # Replays keep their decisions.
            self.assertEqual(pool.workflow_put('managed'), 409)
            pool.release('normal-a')
            self.assertEqual(pool.workflow_put('managed'), 409,
                             'durable rejection never reopens')
            self.assertIs(pool.reserve('normal-d'), True)

    def test_elastic_decisions_deletes_and_ticket_registry_cap(self):
        with TemporaryDirectory() as temp:
            pool = Pool(Path(temp) / 'pool.db', 4096, entitlement=4096)
            with serve(handler(pool)) as address:
                self.assertEqual(http(address, 'PUT', '/elastic-holds/e-a'), 204)
                self.assertEqual(http(address, 'PUT', '/elastic-holds/e-a'), 204)
                self.assertEqual(http(address, 'DELETE',
                                      '/elastic-holds/e-a'), 204)
                self.assertEqual(http(address, 'PUT', '/elastic-holds/e-a'), 410)
                self.assertEqual(http(address, 'DELETE',
                                      '/elastic-holds/e-a'), 204)
                self.assertEqual(http(address, 'PUT', '/elastic-holds/e-a'), 410)

                # A never-seen delete records a withdrawal; its PUT is 410.
                self.assertEqual(http(address, 'DELETE',
                                      '/elastic-holds/e-never'), 204)
                self.assertEqual(http(address, 'PUT', '/elastic-holds/e-never'), 410)

    def test_elastic_registry_cap_blocks_unseen_tickets_only(self):
        with TemporaryDirectory() as temp:
            pool = Pool(Path(temp) / 'cap.db', 4096, entitlement=4096)
            with serve(handler(pool)) as address:
                # Register 1023 admitted elastic tickets, then spend the last
                # place on an unknown-ticket DELETE.
                for index in range(1023):
                    self.assertEqual(
                        http(address, 'PUT', '/elastic-holds/reg-%04d' % index),
                        204)
                self.assertEqual(http(address, 'DELETE',
                                      '/elastic-holds/cap-marker'), 204)
                self.assertEqual(_elastic_record_count(pool.path), 1024)

                # At the cap, unseen tickets cannot create records; neither
                # endpoint changes persistent state.
                self.assertEqual(http(address, 'PUT', '/elastic-holds/overflow'), 409)
                self.assertEqual(http(address, 'DELETE',
                                      '/elastic-holds/overflow-del'), 409)
                self.assertEqual(_elastic_record_count(pool.path), 1024)
                # Already registered tickets keep replaying their decision.
                self.assertEqual(http(address, 'PUT', '/elastic-holds/reg-0000'), 204)
                self.assertEqual(http(address, 'PUT', '/elastic-holds/reg-1022'), 204)
                self.assertEqual(http(address, 'PUT', '/elastic-holds/cap-marker'), 410)
                self.assertEqual(http(address, 'DELETE', '/elastic-holds/reg-0000'), 204)
                self.assertEqual(http(address, 'PUT', '/elastic-holds/reg-0000'), 410)
                self.assertEqual(_elastic_record_count(pool.path), 1024)


class ExchangeTests(unittest.TestCase):
    def test_minimal_self_checks_with_real_http_and_locked_pool(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            east_path, west_path = root / 'east.db', root / 'west.db'
            state = root / 'exchange.db'
            east, west = Pool(east_path, 3, entitlement=3), \
                Pool(west_path, 3, entitlement=1)
            specs = _specs(east_path, west_path)
            exchange = CapacityExchange(state, {'east': east, 'west': west})

            ready = multiprocessing.get_context('fork').Event()
            release = multiprocessing.get_context('fork').Event()
            holder = multiprocessing.get_context('fork').Process(
                target=_lock_holder, args=(os.fspath(west_path), ready, release))
            holder.start()
            self.assertTrue(ready.wait(10))

            with serve(handler(east)) as east_ep:
                request_status = {}

                def independent_request():
                    request_status['put'] = http(east_ep, 'PUT',
                                                 '/holds/transient-east')
                    request_status['delete'] = http(east_ep, 'DELETE',
                                                     '/holds/transient-east')

                thread = Thread(target=independent_request)
                thread.start()
                started = time.monotonic()
                first = exchange.lend('op-1', 'east', 'west', 2)
                elapsed = time.monotonic() - started
                self.assertEqual(first, 'unknown')
                self.assertLess(elapsed, 2.0)
                thread.join(10)
                self.assertEqual(request_status,
                                 {'put': 204, 'delete': 204},
                                 'east must process its own entry while west is locked')

            release.set()
            holder.join(10)
            self.assertFalse(holder.is_alive())

            # A fresh operator process resolves the same operation id.
            self.assertEqual(_child_result(
                _child_lend, os.fspath(state), specs, 'op-1', 'east', 'west', 2),
                'active')
            self.assertEqual(exchange.lend('op-1', 'east', 'west', 2), 'active')
            with self.assertRaises(ValueError):
                exchange.lend('op-1', 'east', 'west', 1)
            # Four units are in range but exceed the receiving pool's
            # original-entitlement-plus-outstanding limit: a durable blocked.
            self.assertEqual(exchange.lend('op-2', 'east', 'west', 4), 'blocked')
            # The id is bound to (east, west, 4) now; different parameters
            # are refused, and the id cap arguments are validated first.
            with self.assertRaises(ValueError):
                exchange.lend('op-2', 'east', 'west', 1)
            with self.assertRaises(ValueError):
                exchange.lend('op-3', 'east', 'east', 1)
            with self.assertRaises(ValueError):
                exchange.lend('op-3', 'east', 'west', True)

            with serve(handler(east)) as east_ep, serve(handler(west)) as west_ep:
                # East lent two units of its own entitlement: exactly one
                # ordinary ticket still fits.
                self.assertEqual(http(east_ep, 'PUT', '/holds/e-first'), 204)
                self.assertEqual(http(east_ep, 'PUT', '/holds/e-second'), 409)
                self.assertEqual(http(east_ep, 'PUT',
                                      '/workflow-holds/e-managed-blocked'), 409)

                # West: one own normal ticket, then a fresh ordinary managed
                # ticket must be rejected even though two slots are free.
                self.assertEqual(http(west_ep, 'PUT', '/holds/w-normal'), 204)
                self.assertEqual(http(west_ep, 'PUT',
                                      '/workflow-holds/w-managed-new'), 409)
                self.assertEqual(http(west_ep, 'PUT',
                                      '/elastic-holds/w-el-1'), 204)
                self.assertEqual(http(west_ep, 'PUT',
                                      '/elastic-holds/w-el-2'), 204)
                self.assertEqual(http(west_ep, 'PUT',
                                      '/elastic-holds/w-el-3'), 409)

                self.assertEqual(http(west_ep, 'DELETE', '/holds/w-normal'), 204)
                self.assertEqual(_child_result(
                    _child_recall, os.fspath(state), specs, 'op-1'), 'draining')
                # Two units are free on east now; still not the third.
                self.assertEqual(http(east_ep, 'PUT', '/holds/e-second'), 204)
                self.assertEqual(http(east_ep, 'PUT', '/holds/e-third'), 409)

                self.assertEqual(http(west_ep, 'DELETE',
                                      '/elastic-holds/w-el-1'), 204)
                # Before the second recall: west refuses new elastic work,
                # replays the already admitted elastic ticket, and east may
                # not spend the still-pending unit.
                self.assertEqual(http(west_ep, 'PUT',
                                      '/elastic-holds/w-el-new'), 409)
                self.assertEqual(http(west_ep, 'PUT',
                                      '/elastic-holds/w-el-2'), 204)
                self.assertEqual(http(east_ep, 'PUT', '/holds/e-third'), 409)

                self.assertEqual(_child_result(
                    _child_recall, os.fspath(state), specs, 'op-1'), 'returned')
                self.assertEqual(http(east_ep, 'PUT', '/holds/e-third'), 204)
                # Terminal replays change nothing.
                self.assertEqual(exchange.recall('op-1'), 'returned')
                self.assertEqual(exchange.lend('op-1', 'east', 'west', 2),
                                 'returned')
                self.assertEqual(http(east_ep, 'PUT', '/holds/e-fourth'), 409)

                self.assertEqual(http(west_ep, 'DELETE',
                                      '/elastic-holds/w-el-2'), 204)
                self.assertEqual(http(west_ep, 'PUT',
                                      '/workflow-holds/w-managed-new'), 409)
                self.assertEqual(http(west_ep, 'PUT', '/holds/w-new'), 204)

                # East now has one own free slot.  An ordinary admission and
                # a one-unit lend race for exactly that unit; only one wins.
                self.assertEqual(http(east_ep, 'DELETE', '/holds/e-third'), 204)
                race_status = {}

                def race_request():
                    race_status['put'] = http(east_ep, 'PUT', '/holds/race-east')

                thread = Thread(target=race_request)
                thread.start()
                outcome = exchange.lend('op-race', 'east', 'west', 1)
                deadline = time.monotonic() + 5
                while outcome == 'unknown' and time.monotonic() < deadline:
                    outcome = exchange.lend('op-race', 'east', 'west', 1)
                thread.join(10)
                self.assertIn(outcome, ('active', 'blocked'))
                self.assertIn(race_status['put'], (204, 409))
                wins = (1 if outcome == 'active' else 0) + \
                       (1 if race_status['put'] == 204 else 0)
                self.assertEqual(wins, 1,
                                 'the last own unit is used exactly once')
                if outcome == 'blocked':
                    self.assertIs(east.ledger_status('op-race'), None)

            release.set()

    def test_borrow_limit_uses_original_entitlement_and_outstanding_units(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            a_path, b_path = root / 'a.db', root / 'b.db'
            exchange = CapacityExchange(root / 'exchange.db', {
                'a': Pool(a_path, 3, entitlement=3),
                'b': Pool(b_path, 3, entitlement=2)})
            # b's original entitlement 2 plus one borrowed unit fills its
            # physical capacity exactly.
            self.assertEqual(exchange.lend('op-a', 'a', 'b', 1), 'active')
            # 2 + 1 outstanding + 1 more would exceed b's capacity 3.
            self.assertEqual(exchange.lend('op-b', 'a', 'b', 1), 'blocked')
            # b can lend its own two units, but a cannot receive two on top
            # of its own entitlement 3 (3 + 0 + 2 > capacity 3).
            self.assertEqual(exchange.lend('op-c', 'b', 'a', 2), 'blocked')
            # A blocked id is retryable, and a failed borrow leaves no ledger
            # row behind on either side.
            self.assertEqual(exchange.lend('op-d', 'a', 'b', 1), 'blocked')
            self.assertEqual(exchange.lend('op-d', 'a', 'b', 1), 'blocked')
            self.assertIs(exchange.pools['a'].ledger_status('op-d'), None)
            self.assertIs(exchange.pools['b'].ledger_status('op-d'), None)

    def test_invalid_exchange_configuration_and_registration(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            a = Pool(root / 'a.db', 3, entitlement=3)
            b = Pool(root / 'b.db', 3, entitlement=3)
            state = root / 'exchange.db'
            with self.assertRaises(ValueError):
                CapacityExchange(state, {'a': a})
            with self.assertRaises(ValueError):
                CapacityExchange(state, {'a': a, 'a2': a})
            with self.assertRaises(ValueError):
                CapacityExchange(state, {'a': a, 'b': b, 'c': Pool(
                    root / 'c.db', 3)})
            with self.assertRaises(ValueError):
                CapacityExchange(os.fspath(a.path), {'a': a, 'b': b})
            exchange = CapacityExchange(state, {'a': a, 'b': b})
            # The mapping is fixed for this state file.
            with self.assertRaises(ValueError):
                CapacityExchange(state, {'a': b, 'b': a})
            with self.assertRaises(ValueError):
                exchange.lend('Bad-Op', 'a', 'b', 1)
            with self.assertRaises(ValueError):
                exchange.lend('op', 'a', 'missing', 1)
            with self.assertRaises(ValueError):
                exchange.lend('op', 'a', 'b', 0)
            # Unregistered and never-applied operations cannot be recalled.
            with self.assertRaises(ValueError):
                exchange.recall('unknown-op')
            self.assertEqual(exchange.lend('blocked-op', 'a', 'b', 4), 'blocked')
            with self.assertRaises(ValueError):
                exchange.recall('blocked-op')
            # The id is now bound to its arguments.
            with self.assertRaises(ValueError):
                exchange.lend('blocked-op', 'a', 'b', 3)


if __name__ == '__main__':
    unittest.main()
