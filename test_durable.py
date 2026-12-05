import multiprocessing
import re
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Lock, Thread

from reservations import DurableCoordinator, Pool, handler



@contextmanager
def serve(application):
    class QuietServer(ThreadingHTTPServer):
        def handle_error(self, request, client_address):
            pass

    with QuietServer(('127.0.0.1', 0), application) as server:
        worker = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01})
        worker.start()
        try:
            yield server.server_address
        finally:
            server.shutdown()
            worker.join()


class Recorder:
    def __init__(self):
        self.entries = []
        self.lock = Lock()

    def add(self, entry):
        with self.lock:
            self.entries.append(entry)

    def snapshot(self):
        with self.lock:
            return tuple(self.entries)

    def clear(self):
        with self.lock:
            self.entries.clear()


class RecordingPool:
    """Delegates to a Pool while recording the actual HTTP-level operations."""

    def __init__(self, pool, label, recorder, before_put=None, after_put=None):
        self.pool = pool
        self.label = label
        self.recorder = recorder
        self.before_put = before_put
        self.after_put = after_put

    def reserve(self, ticket):
        admitted = self.pool.reserve(ticket)
        self.recorder.add((self.label, 'PUT', '/holds/' + ticket,
                           204 if admitted else 409))
        return admitted

    def release(self, ticket):
        self.pool.release(ticket)
        self.recorder.add((self.label, 'DELETE', '/holds/' + ticket, 204))

    def tickets(self):
        return self.pool.tickets()

    def workflow_put(self, ticket):
        path = '/workflow-holds/' + ticket
        self.recorder.add((self.label, 'PUT', path, 'sent'))
        if self.before_put is not None:
            self.before_put(ticket)
        status = self.pool.workflow_put(ticket)
        self.recorder.add((self.label, 'PUT', path, status))
        if self.after_put is not None:
            self.after_put(ticket, status)
        return status

    def workflow_delete(self, ticket):
        path = '/workflow-holds/' + ticket
        self.recorder.add((self.label, 'DELETE', path, 'sent'))
        status = self.pool.workflow_delete(ticket)
        self.recorder.add((self.label, 'DELETE', path, status))
        return status


def _http(endpoint, method, path):
    conn = HTTPConnection(*endpoint, timeout=5)
    try:
        conn.request(method, path)
        with conn.getresponse() as response:
            return response.status
    finally:
        conn.close()


def _child_acquire(state_path, ticket, participants):
    DurableCoordinator(state_path).acquire(ticket, participants)


def _child_cancel(state_path, ticket, results):
    results.put(DurableCoordinator(state_path).cancel(ticket))


def _child_acquire_result(state_path, ticket, participants, results):
    results.put(DurableCoordinator(state_path).acquire(ticket, participants))


def _child_result(function, *args):
    results = multiprocessing.Queue()
    process = multiprocessing.Process(target=function, args=args + (results,))
    process.start()
    try:
        value = results.get(timeout=15)
    finally:
        process.join(15)
        results.close()
        process.close()
    return value


class DurableCoordinatorTests(unittest.TestCase):
    def test_restart_after_sent_network_request_withdraws_in_reverse(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            state = root / 'coordinator.db'
            compute = Pool(root / 'compute.db', 1)
            network = Pool(root / 'network.db', 2)
            storage = Pool(root / 'storage.db', 1)
            self.assertTrue(network.reserve('other'))
            recorder = Recorder()
            entered, gate, finished = Event(), Event(), Event()
            network_probe = RecordingPool(
                network, 'network', recorder,
                before_put=lambda ticket: (entered.set(), gate.wait(10)),
                after_put=lambda ticket, status: finished.set() if gate.is_set() else None)
            compute_probe = RecordingPool(compute, 'compute', recorder)
            storage_probe = RecordingPool(storage, 'storage', recorder)

            class DropNextManagedDelete(handler(network_probe)):
                drop_next = False

                def do_DELETE(self):
                    match = re.fullmatch(
                        r'/workflow-holds/([a-z][a-z0-9-]{0,63})', self.path)
                    if match is not None and DropNextManagedDelete.drop_next:
                        DropNextManagedDelete.drop_next = False
                        # The pool applies and persists the release, then the
                        # reply is lost: the coordinator must not assume 204.
                        network_probe.workflow_delete(match.group(1))
                        recorder.add(('network', 'DELETE', self.path, 'reply-dropped'))
                        self.close_connection = True
                        return
                    super().do_DELETE()

            participants = []
            with serve(handler(compute_probe)) as compute_address, \
                    serve(DropNextManagedDelete) as network_address, \
                    serve(handler(storage_probe)) as storage_address:
                participants = [('compute', compute_address),
                                ('network', network_address),
                                ('storage', storage_address)]
                process = multiprocessing.Process(
                    target=_child_acquire, args=(state, 'job-a', participants))
                process.start()
                self.assertTrue(entered.wait(5), 'network request never reached the pool')
                process.terminate()
                process.join(5)
                self.assertFalse(process.is_alive())
                process.close()

                # The dead controller left compute admitted and network in flight.
                self.assertEqual(compute.tickets(), ())
                self.assertFalse(compute.reserve('old-job'))
                self.assertEqual(storage_probe.tickets(), ())
                entries = recorder.snapshot()

                # Resume in a fresh coordinator process object while the stored
                # network PUT is still real: the pool's answer is still 409.
                self.assertEqual(
                    DurableCoordinator(state).snapshot('job-a'),
                    ('open', (('compute', 'admitted'),
                              ('network', 'sending'),
                              ('storage', 'pending'))))

                DropNextManagedDelete.drop_next = True
                first = _child_result(_child_cancel, state, 'job-a')
                self.assertEqual(first, 'unknown')
                resumed = DurableCoordinator(state)
                self.assertNotIn(('compute', 'DELETE', '/workflow-holds/job-a', 'sent'),
                                 recorder.snapshot())
                # The unconfirmed network release must not free compute's slot.
                self.assertFalse(compute.reserve('old-job'))

                second = _child_result(_child_cancel, state, 'job-a')
                self.assertEqual(second, 'compensated')
                entries = recorder.snapshot()
                network_delete = entries.index(
                    ('network', 'DELETE', '/workflow-holds/job-a', 204))
                compute_delete = entries.index(
                    ('compute', 'DELETE', '/workflow-holds/job-a', 204))
                self.assertLess(network_delete, compute_delete)

                gate.set()
                self.assertTrue(finished.wait(5), 'blocked PUT never finished')
                entries = recorder.snapshot()
                self.assertIn(('network', 'PUT', '/workflow-holds/job-a', 410), entries,
                              'withdrawn ticket must reject the delayed PUT')
                # The old entry can now take the one genuinely free network slot.
                self.assertTrue(network.reserve('old-job-secondary'))
                self.assertFalse(network.reserve('overflow'))

                self.assertEqual(storage_probe.tickets(), ())
                before_retries = len(recorder.snapshot())
                self.assertEqual(resumed.cancel('job-a'), 'compensated')
                self.assertEqual(resumed.acquire('job-a', participants), 'compensated')
                self.assertEqual(len(recorder.snapshot()), before_retries,
                                 'terminal retries must not contact any pool')
                storage_entries = [e for e in recorder.snapshot() if e[0] == 'storage']
                self.assertEqual(storage_entries, [])

    def test_durable_rejection_survives_reopen_and_new_ticket_can_commit(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            state = root / 'coordinator.db'
            compute = Pool(root / 'compute.db', 1)
            network = Pool(root / 'network.db', 2)
            storage = Pool(root / 'storage.db', 1)
            self.assertTrue(network.reserve('old-1'))
            self.assertTrue(network.reserve('old-2'))
            recorder = Recorder()
            decision_made = Event()

            def after_put(ticket, status):
                if status == 409:
                    decision_made.set()

            network_probe = RecordingPool(
                network, 'network', recorder, after_put=after_put)
            compute_probe = RecordingPool(compute, 'compute', recorder)
            storage_probe = RecordingPool(storage, 'storage', recorder)

            class DropFirstManagedPut(handler(network_probe)):
                drop_next = True

                def do_PUT(self):
                    match = re.fullmatch(
                        r'/workflow-holds/([a-z][a-z0-9-]{0,63})', self.path)
                    if match is not None and DropFirstManagedPut.drop_next:
                        DropFirstManagedPut.drop_next = False
                        network_probe.workflow_put(match.group(1))
                        recorder.add(('network', 'PUT', self.path, 'reply-dropped'))
                        self.close_connection = True
                        return
                    super().do_PUT()

            with serve(handler(compute_probe)) as compute_address, \
                    serve(DropFirstManagedPut) as network_address, \
                    serve(handler(storage_probe)) as storage_address:
                participants = [('compute', compute_address),
                                ('network', network_address),
                                ('storage', storage_address)]
                coordinator = DurableCoordinator(state)
                self.assertEqual(coordinator.acquire('job-x', participants), 'unknown')
                self.assertTrue(decision_made.is_set())
                self.assertEqual(compute.tickets(), ())
                self.assertEqual(storage_probe.tickets(), ())

                # Make real network capacity available, then reopen both files.
                network.release('old-1')
                network.release('old-2')
                reopened_network = Pool(root / 'network.db', 2)
                self.assertEqual(reopened_network.tickets(), ())

                result = _child_result(_child_acquire_result, state, 'job-x', participants)
                self.assertEqual(result, 'compensated')
                entries = recorder.snapshot()
                self.assertIn(('network', 'PUT', '/workflow-holds/job-x', 409), entries)
                self.assertIn(('compute', 'DELETE', '/workflow-holds/job-x', 204), entries)
                self.assertNotIn(('storage', 'PUT', '/workflow-holds/job-x', 'sent'), entries)
                self.assertEqual(compute.tickets(), ())
                self.assertTrue(compute.reserve('other'))
                compute.release('other')

                fresh = DurableCoordinator(state)
                self.assertEqual(fresh.acquire('job-y', participants), 'committed')
                self.assertEqual(compute.tickets(), ())
                self.assertEqual(network.tickets(), ())
                self.assertEqual(storage.tickets(), ())
                entries = recorder.snapshot()
                self.assertIn(('network', 'PUT', '/workflow-holds/job-y', 204), entries)

                before_retry = len(recorder.snapshot())
                self.assertEqual(fresh.acquire('job-y', participants), 'committed')
                self.assertEqual(len(recorder.snapshot()), before_retry)
                with self.assertRaises(ValueError):
                    fresh.cancel('job-y')

    def test_managed_and_old_entries_share_capacity_but_not_ticket_identity(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            state = root / 'coordinator.db'
            network = Pool(root / 'network.db', 2)

            with serve(handler(network)) as address:
                path = '/workflow-holds/shared'
                manager = DurableCoordinator(state)
                self.assertEqual(manager.acquire('shared', [('network', address)]),
                                 'committed')
                # The old entry has its own ticket namespace and takes the
                # second real slot.
                self.assertTrue(network.reserve('shared'))
                self.assertFalse(network.reserve('third'))

                # Two concurrent same-ticket PUTs must share one decision and
                # never take a second slot (the one slot is already held here,
                # so both replies reflect the same durable admission).
                barrier = threading.Barrier(2)

                def concurrent_put():
                    barrier.wait(5)
                    return _http(address, 'PUT', path)

                with ThreadPoolExecutor(max_workers=2) as executor:
                    statuses = list(executor.map(lambda _: concurrent_put(), range(2)))
                self.assertEqual(statuses, [204, 204])

                # Releasing only the old ticket frees exactly one slot.
                network.release('shared')
                self.assertTrue(network.reserve('third'))
                self.assertFalse(network.reserve('fourth'))
                network.release('third')

                # A committed workflow is terminal: cancel is forbidden and
                # the idempotent PUT keeps its durable admission.
                with self.assertRaises(ValueError):
                    manager.cancel('shared')
                self.assertEqual(_http(address, 'PUT', path), 204)
                self.assertEqual(manager.acquire('shared', [('network', address)]),
                                 'committed')
                self.assertTrue(network.reserve('third'))

    def test_same_literal_ticket_old_and_new_entries_can_take_two_slots(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            network = Pool(root / 'network.db', 2)
            state = root / 'coordinator.db'
            with serve(handler(network)) as address:
                self.assertEqual(_http(address, 'PUT', '/holds/shared'), 204)
                self.assertEqual(network.tickets(), ('shared',))
                # The managed entry has its own share and leaves the second
                # real slot available for the old entry.
                manager = DurableCoordinator(state)
                self.assertEqual(manager.acquire('shared', [('network', address)]),
                                 'committed')
                self.assertFalse(network.reserve('third'))
                # Releasing the old literal ticket only frees its own share.
                self.assertEqual(_http(address, 'DELETE', '/holds/shared'), 204)
                self.assertEqual(network.tickets(), ())
                self.assertTrue(network.reserve('third'))
                self.assertFalse(network.reserve('fourth'))
                # The managed share is still held even though the old ticket
                # of the same spelling was released.
                network.release('third')
                self.assertTrue(network.reserve('third'))
                self.assertFalse(network.reserve('fourth'))

    def test_old_format_pool_file_opens_and_shares_capacity_with_managed(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            path = root / 'legacy.db'
            # Simulate a pool file created by the previous implementation.
            import sqlite3
            with sqlite3.connect(str(path)) as db:
                db.execute('CREATE TABLE capacity '
                           '(id INTEGER PRIMARY KEY CHECK(id=1), slots INTEGER)')
                db.execute('INSERT INTO capacity VALUES (1, 1)')
                db.execute('CREATE TABLE holds (ticket TEXT PRIMARY KEY)')
                db.execute("INSERT INTO holds VALUES ('legacy-ticket')")
            pool = Pool(path, 1)
            self.assertEqual(pool.tickets(), ('legacy-ticket',))
            with serve(handler(pool)) as address:
                # Managed capacity is constrained by the legacy hold.
                self.assertEqual(_http(address, 'PUT', '/workflow-holds/new'), 409)
                self.assertEqual(_http(address, 'PUT', '/holds/other'), 409)
                self.assertEqual(_http(address, 'DELETE', '/holds/legacy-ticket'), 204)
                self.assertEqual(_http(address, 'PUT', '/workflow-holds/new'), 409,
                                 'the rejected decision is durable after reopening')
                reopened = Pool(path, 1)
                self.assertEqual(_http(address, 'PUT', '/holds/other'), 204)
                self.assertEqual(reopened.tickets(), ('other',))

    def test_concurrent_first_put_uses_one_decision_and_one_slot(self):
        with TemporaryDirectory() as temp:
            pool = Pool(Path(temp) / 'pool.db', 1)
            with serve(handler(pool)) as address:
                barrier = threading.Barrier(2)

                def put():
                    barrier.wait(5)
                    return _http(address, 'PUT', '/workflow-holds/race')

                with ThreadPoolExecutor(max_workers=2) as executor:
                    statuses = list(executor.map(lambda _: put(), range(2)))
                self.assertEqual(statuses, [204, 204])
                # Only one real slot was consumed by the managed ticket.
                self.assertEqual(_http(address, 'PUT', '/holds/legacy'), 409)
                # A never-decided ticket may be withdrawn directly, and then
                # its PUT can never consume capacity.
                self.assertEqual(_http(address, 'DELETE', '/workflow-holds/never'), 204)
                self.assertEqual(_http(address, 'PUT', '/workflow-holds/never'), 410)
                # The withdrawn ticket never released race's admitted share.
                self.assertEqual(_http(address, 'PUT', '/holds/legacy'), 409)
                self.assertEqual(_http(address, 'DELETE', '/workflow-holds/race'), 204)
                self.assertEqual(_http(address, 'PUT', '/holds/legacy'), 204)
                # Reopening the same pool file preserves every decision.
                reopened = Pool(Path(temp) / 'pool.db', 1)
                self.assertEqual(reopened.workflow_put('race'), 410,
                                 'the confirmed withdrawal is durable')
                self.assertEqual(reopened.workflow_put('never'), 410)
                self.assertEqual(reopened.tickets(), ('legacy',))

    def test_repeated_status_codes_are_reused_without_extra_calls(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            state = root / 'coordinator.db'
            pool = Pool(root / 'pool.db', 1)
            recorder = Recorder()
            seen = {'count': 0}

            class Counted(RecordingPool):
                def workflow_put(self, ticket):
                    seen['count'] += 1
                    return super().workflow_put(ticket)

            counted = Counted(pool, 'pool', recorder)
            with serve(handler(counted)) as address:
                manager = DurableCoordinator(state)
                participants = [('p', address)]
                self.assertEqual(manager.acquire('a', participants), 'committed')
                self.assertEqual(manager.acquire('a', participants), 'committed')
                self.assertEqual(seen['count'], 1,
                                 'a committed ticket must not be re-requested')
                self.assertEqual(manager.acquire('b', participants), 'compensated',
                                 'capacity is already taken by a')
                self.assertEqual(manager.acquire('b', participants), 'compensated')
                # b's rejection was durable; no further PUT was attempted.
                self.assertEqual(seen['count'], 2)
                self.assertEqual(pool.workflow_put('b'), 409)
                self.assertEqual(pool.workflow_put('a'), 204)

    def test_invalid_inputs_raise_before_any_request(self):
        with TemporaryDirectory() as temp:
            state = Path(temp) / 'coordinator.db'
            coordinator = DurableCoordinator(state)
            bad = [
                ('Bad-Ticket', [('a', ('127.0.0.1', 1))]),
                ('x', []),
                ('x', [('p%d' % i, ('127.0.0.1', i + 1)) for i in range(9)]),
                ('x', [('a', ('127.0.0.1', 1)), ('a', ('127.0.0.1', 2))]),
                ('x', [('a', ('127.0.0.1', 1)), ('b', ('127.0.0.1', 1))]),
                ('x', [('a', ('localhost', 1))]),
                ('x', [('a', ('127.0.0.1', True))]),
                ('x', [('a', ('127.0.0.1', 0))]),
                ('x', [('a', ('127.0.0.1', 65536))]),
                ('x', [('a', ('127.0.0.1', 1.5))]),
            ]
            for ticket, participants in bad:
                with self.subTest(ticket=ticket, participants=participants):
                    with self.assertRaises(ValueError):
                        coordinator.acquire(ticket, participants)
            with self.assertRaises(ValueError):
                coordinator.cancel('unregistered')

            self.assertEqual(coordinator.acquire('resume', [('a', ('127.0.0.1', 9))]), 'unknown')

            with self.assertRaises(ValueError):
                coordinator.acquire('resume', [('b', ('127.0.0.1', 9))])
            with self.assertRaises(ValueError):
                coordinator.acquire('resume', [('a', ('127.0.0.1', 10))])


if __name__ == '__main__':
    unittest.main()
