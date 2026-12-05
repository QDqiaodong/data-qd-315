import fcntl
import multiprocessing
import time
import os
import unittest
from contextlib import contextmanager
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from multiprocessing import Process, Queue, Value
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

from reservations import (DurableCoordinator, Pool, handler,
                          _process_witness, _starttime, _worker_state)


@contextmanager
def serve(application):
    class QuietServer(ThreadingHTTPServer):
        allow_reuse_address = True
        daemon_threads = True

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


@contextmanager
def serve_on(port, application):
    """Bind a fixed loopback port so a restarted pool keeps its endpoint."""
    class FixedPortServer(ThreadingHTTPServer):
        allow_reuse_address = True

    with FixedPortServer(('127.0.0.1', port), application) as server:
        worker = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01})
        worker.start()
        try:
            yield server.server_address
        finally:
            server.shutdown()
            worker.join()


def http(endpoint, method, path, body=None):
    conn = HTTPConnection(*endpoint, timeout=5)
    try:
        conn.request(method, path, body=body)
        with conn.getresponse() as response:
            return response.status
    finally:
        conn.close()


def run_put(endpoint, ticket, run_id, witness):
    import json
    from reservations import _starttime
    pid = os.getpid()
    return http(endpoint, 'PUT', '/workflow-runs/%s/%s' % (ticket, run_id),
                json.dumps({'witness': witness, 'pid': pid,
                            'starttime': _starttime(pid)}))


def _hold_lock(path):
    descriptor = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    return descriptor


class PoolRunProtectionTests(unittest.TestCase):
    def test_protection_requires_living_holder_and_real_admitted_slot(self):
        with TemporaryDirectory() as temp:
            pool = Pool(Path(temp) / 'pool.db', 1)
            self.assertEqual(pool.workflow_put('job-a'), 204)
            witness = Path(temp) / 'witness'

            # No witness exists yet: the pool cannot confirm any worker and
            # reports a temporary inability rather than an ownership conflict.
            self.assertEqual(pool.workflow_run_put(
                'job-a', 'run-1', str(witness), 1000, 1), 503)

            descriptor = _hold_lock(witness)
            try:
                # Rejected decisions cannot be protected and keep their 409.
                self.assertEqual(pool.workflow_put('job-b'), 409)
                self.assertEqual(pool.workflow_run_put(
                    'job-b', 'run-1', str(witness), os.getpid(), _starttime(os.getpid())),
                    409)
                # Unknown tickets / withdrawn tickets never produce a slot.
                self.assertEqual(pool.workflow_run_put(
                    'job-c', 'run-1', str(witness), os.getpid(), _starttime(os.getpid())),
                    410)
                # The living holder protects the admitted reservation.
                pid, start = os.getpid(), _starttime(os.getpid())
                self.assertEqual(pool.workflow_run_put(
                    'job-a', 'run-1', str(witness), pid, start), 204)
                # Idempotent re-confirmation by the same worker.
                self.assertEqual(pool.workflow_run_put(
                    'job-a', 'run-1', str(witness), pid, start), 204)
                # A different run_id or a different process is refused.
                self.assertEqual(pool.workflow_run_put(
                    'job-a', 'run-2', str(witness), pid, start), 409)
                self.assertEqual(pool.workflow_run_put(
                    'job-a', 'run-1', str(witness), pid + 1, start), 409)
                # A reused PID with a different start time cannot inherit it.
                self.assertEqual(pool.workflow_run_put(
                    'job-a', 'run-1', str(witness), pid, start + 1), 409)
                # While the worker lives, delete is blocked and capacity held.
                self.assertEqual(pool.workflow_delete('job-a'), 409)
                self.assertFalse(pool.reserve('new-job'))
                self.assertEqual(pool.workflow_put('new-job'), 409)
            finally:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
                os.close(descriptor)

            # Lock released means the worker's exit is confirmed.  Reclamation
            # hands the slot to the next application without an operator call.
            self.assertEqual(pool.reserve('new-job'), True)
            self.assertEqual(pool.workflow_put('job-a'), 410)
            self.assertEqual(pool.workflow_put('new-job'), 409,
                             'the durable rejection is still replayed')

    def test_delete_confirms_release_only_after_worker_exit(self):
        with TemporaryDirectory() as temp:
            pool = Pool(Path(temp) / 'pool.db', 1)
            self.assertEqual(pool.workflow_put('job-a'), 204)
            witness = Path(temp) / 'witness'
            descriptor = _hold_lock(witness)
            try:
                self.assertEqual(pool.workflow_run_put(
                    'job-a', 'run-1', str(witness), os.getpid(),
                    _starttime(os.getpid())), 204)
                self.assertEqual(pool.workflow_delete('job-a'), 409)
            finally:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
                os.close(descriptor)
            self.assertEqual(pool.workflow_delete('job-a'), 204)
            self.assertEqual(pool.workflow_put('job-a'), 410)
            self.assertTrue(pool.reserve('new-job'))

    def test_unknown_liveness_keeps_the_slot(self):
        with TemporaryDirectory() as temp:
            pool = Pool(Path(temp) / 'pool.db', 1)
            self.assertEqual(pool.workflow_put('job-a'), 204)
            missing = Path(temp) / 'never-created'
            descriptor = _hold_lock(Path(temp) / 'real')
            try:
                self.assertEqual(pool.workflow_run_put(
                    'job-a', 'run-1', str(Path(temp) / 'real'),
                    os.getpid(), _starttime(os.getpid())), 204)
            finally:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
                os.close(descriptor)
            # The bound witness disappears without a clean release: liveness
            # cannot be proven, so neither delete nor a new admission wins.
            os.unlink(Path(temp) / 'real')
            self.assertEqual(pool.workflow_delete('job-a'), 409)
            self.assertFalse(pool.reserve('new-job'))
            self.assertEqual(pool.workflow_put('new-job'), 409)


def _worker_target(state_path, ticket, run_id, participants, commands, results,
                   entered, counter):
    """Dedicated single-job worker process."""
    coordinator = DurableCoordinator(state_path)
    if participants is not None:
        coordinator.acquire(ticket, participants)
    while True:
        command = commands.get()
        kind = command[0]
        if kind == 'stop':
            results.put('stopped')
            return

        def work(should_raise=command[1]):
            with counter.get_lock():
                counter.value += 1
            entered.set()
            # The test releases the callback once it has observed entry.
            commands.get()
            if should_raise:
                raise RuntimeError('work failed')

        try:
            result = coordinator.run(ticket, run_id, work)
            results.put(('ran-result', result))
        except BaseException as exc:  # propagate semantics: report the type
            results.put(('raised', type(exc).__name__))


def _start_worker(state_path, ticket, run_id, participants):
    commands, results = Queue(), Queue()
    entered = multiprocessing.Event()
    counter = Value('i', 0)
    process = Process(target=_worker_target,
                      args=(state_path, ticket, run_id, participants,
                            commands, results, entered, counter))
    process.start()
    return process, commands, results, entered, counter


def _wait(results, timeout=15):
    return results.get(timeout=timeout)


class WorkerLifecycleTests(unittest.TestCase):
    def _managed_commit(self, coordinator, ticket, compute_address,
                        network_address):
        return coordinator.acquire(ticket, [
            ('compute', compute_address), ('network', network_address)])

    def test_full_lifecycle_protection_reclaim_and_cross_process_conflict(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            state = root / 'coordinator.db'
            compute = Pool(root / 'compute.db', 1)
            network = Pool(root / 'network.db', 2)

            class FailFirstRunPut(handler(network)):
                fail_next = True

                def do_PUT(self):
                    from reservations import RUN_PATH
                    if RUN_PATH.fullmatch(self.path) and FailFirstRunPut.fail_next:
                        FailFirstRunPut.fail_next = False
                        self.send_response(503)
                        self.send_header('Content-Length', '0')
                        self.end_headers()
                        return
                    super().do_PUT()

            with serve(handler(compute)) as compute_address, \
                    serve(FailFirstRunPut) as network_address:
                participants = [('compute', compute_address),
                                ('network', network_address)]
                # The old /holds share of network occupies one of two slots.
                self.assertEqual(http(network_address, 'PUT', '/holds/job-a'), 204)
                coordinator = DurableCoordinator(state)
                self.assertEqual(self._managed_commit(
                    coordinator, 'job-a', compute_address, network_address),
                    'committed')

                worker, commands, results, entered, counter = _start_worker(
                    state, 'job-a', 'run-a', None)
                try:
                    commands.put(('run', False))
                    self.assertEqual(_wait(results), ('ran-result', 'unknown'))
                    # compute already protected, network never confirmed.
                    self.assertEqual(http(compute_address, 'DELETE',
                                          '/workflow-holds/job-a'), 409)
                    self.assertEqual(http(compute_address, 'PUT',
                                          '/holds/other'), 409)
                    self.assertEqual(counter.value, 0)

                    # Same real worker retries; the callback now enters.
                    commands.put(('run', False))
                    self.assertTrue(entered.wait(10), 'callback never entered')

                    # Restart the network HTTP service and reopen its file while
                    # the worker remains alive.
                    with serve(handler(Pool(root / 'network.db', 2))) \
                            as restarted_network:
                        self.assertEqual(http(restarted_network, 'DELETE',
                                              '/workflow-holds/job-a'), 409)
                        self.assertEqual(http(restarted_network, 'PUT',
                                              '/workflow-holds/job-c'), 409)
                        self.assertEqual(http(restarted_network, 'PUT',
                                              '/holds/job-a'), 204)
                        self.assertEqual(coordinator.retire('job-a'), 'busy')

                    # A different process using the same run_id cannot take over.
                    other, other_cmd, other_res, other_entered, other_counter = \
                        _start_worker(state, 'job-a', 'run-a', None)
                    other_cmd.put(('run', False))
                    self.assertEqual(_wait(other_res), ('ran-result', 'conflict'))
                    other_cmd.put(('stop',))
                    self.assertEqual(_wait(other_res), 'stopped')
                    other.join(10)
                    other.close()
                    self.assertEqual(other_counter.value, 0)

                    # Let the real callback finish: the run reports ran once.
                    commands.put(('release',))
                    self.assertEqual(_wait(results), ('ran-result', 'ran'))
                    commands.put(('run', False))
                    self.assertEqual(_wait(results), ('ran-result', 'ran'))
                    self.assertEqual(counter.value, 1)

                    # Force-kill the worker and wait for the kernel witness to
                    # clear. The controller sends nothing in the meantime.
                    worker.terminate()
                    worker.join(10)
                    self.assertFalse(worker.is_alive())
                    worker.close()
                    self._wait_for_witness_clear(coordinator, 'job-a')

                    with serve(handler(Pool(root / 'network.db', 2))) \
                            as network_after:
                        # Old interface takes over compute's freed slot.
                        self.assertEqual(http(compute_address, 'PUT',
                                              '/holds/job-d'), 204)
                        # Managed interface takes over network's freed slot.
                        self.assertEqual(http(network_after, 'PUT',
                                              '/workflow-holds/job-e'), 204)
                        # The old /holds/job-a is untouched by reclamation.
                        self.assertEqual(http(network_after, 'PUT',
                                              '/holds/job-a'), 204)
                        # The earlier durable rejection still replays 409.
                        self.assertEqual(http(network_after, 'PUT',
                                              '/workflow-holds/job-c'), 409)
                        # The reclaimed managed ticket is now gone for good.
                        self.assertEqual(http(network_after, 'PUT',
                                              '/workflow-holds/job-a'), 410)
                        self.assertEqual(http(network_after, 'DELETE',
                                              '/workflow-holds/job-a'), 204)
                finally:
                    try:
                        if worker.is_alive():
                            worker.terminate()
                            worker.join(10)
                    except ValueError:
                        pass

    @staticmethod
    def _wait_for_witness_clear(coordinator, ticket):
        bound, _ = coordinator._read_run(ticket)
        for _ in range(100):
            if _worker_state(bound['witness']) is False:
                return
            time.sleep(0.05)
        raise AssertionError('worker witness never released')

    def test_partial_confirmation_then_retire_releases_remaining_pools(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            state = root / 'coordinator.db'
            compute = Pool(root / 'compute.db', 1)
            network = Pool(root / 'network.db', 1)
            compute_port, network_port = 8121, 8122

            class NetworkAlways503(handler(network)):
                def do_PUT(self):
                    from reservations import RUN_PATH
                    if RUN_PATH.fullmatch(self.path):
                        self.send_response(503)
                        self.send_header('Content-Length', '0')
                        self.end_headers()
                        return
                    super().do_PUT()

            participants = [('compute', ('127.0.0.1', compute_port)),
                            ('network', ('127.0.0.1', network_port))]
            with serve_on(compute_port, handler(compute)):
                with serve_on(network_port, NetworkAlways503):
                    worker, commands, results, entered, counter = _start_worker(
                        state, 'job-p', 'run-p', participants)
                    try:
                        commands.put(('run', False))
                        self.assertEqual(_wait(results), ('ran-result', 'unknown'))
                        self.assertEqual(counter.value, 0)
                    finally:
                        worker.terminate()
                        worker.join(10)
                        worker.close()

            # compute's protected slot can be reclaimed immediately; network's
            # never-protected admitted reservation still counts as occupied.
            self.assertEqual(compute.reserve('new-compute'), True)
            # Restart both pool HTTP services on their same fixed endpoints and
            # reopen the files, mirroring a service restart after worker death.
            with serve_on(compute_port, handler(Pool(root / 'compute.db', 1))), \
                    serve_on(network_port,
                             handler(Pool(root / 'network.db', 1))) as network_after:
                self.assertEqual(http(network_after, 'PUT',
                                      '/workflow-holds/new-network'), 409)
                reopened = DurableCoordinator(state)
                self._wait_for_witness_clear(reopened, 'job-p')
                self.assertEqual(reopened.retire('job-p'), 'released')
                self.assertEqual(reopened.retire('job-p'), 'released')
                # The earlier 409 still replays for that rejected ticket, but a
                # fresh ticket immediately takes the slot retire freed.
                self.assertEqual(http(network_after, 'PUT',
                                      '/workflow-holds/new-network'), 409)
                self.assertEqual(http(network_after, 'PUT',
                                      '/workflow-holds/fresh-network'), 204)

    def test_callback_runs_once_and_failed_work_becomes_conflict(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            state = root / 'coordinator.db'
            pool = Pool(root / 'pool.db', 1)
            second = Pool(root / 'second.db', 1)
            with serve(handler(pool)) as address, \
                    serve(handler(second)) as second_address:
                participants = [('only', address)]
                coordinator = DurableCoordinator(state)
                self.assertEqual(coordinator.acquire('job-r', participants),
                                 'committed')
                coordinator2 = DurableCoordinator(state)
                calls = []

                def work():
                    calls.append(1)

                self.assertEqual(coordinator.run('job-r', 'run-r', work), 'ran')
                self.assertEqual(coordinator.run('job-r', 'run-r', work), 'ran')
                self.assertEqual(coordinator2.run('job-r', 'run-r', work), 'ran')
                self.assertEqual(len(calls), 1)

                coordinator3 = DurableCoordinator(state)
                self.assertEqual(coordinator3.acquire(
                    'job-f', [('only', second_address)]), 'committed')

                def failing():
                    raise RuntimeError('boom')

                with self.assertRaises(RuntimeError):
                    coordinator3.run('job-f', 'run-f', failing)
                self.assertEqual(coordinator3.run('job-f', 'run-f', failing),
                                 'conflict')

    def test_invalid_run_arguments_raise_without_contacting_pools(self):
        with TemporaryDirectory() as temp:
            state = Path(temp) / 'coordinator.db'
            coordinator = DurableCoordinator(state)
            with self.assertRaises(ValueError):
                coordinator.run('missing', 'run-x', lambda: None)
            with serve(handler(Pool(Path(temp) / 'p.db', 1))) as address:
                self.assertEqual(coordinator.acquire(
                    'open-job', [('p', address)]), 'committed')
                with self.assertRaises(ValueError):
                    coordinator.run('open-job', 'Bad-Run', lambda: None)
                with self.assertRaises(ValueError):
                    coordinator.run('open-job', 'run-x', 'not callable')
            with self.assertRaises(ValueError):
                coordinator.retire('missing')

    def test_run_endpoint_over_http_confirms_and_rejects_other_process(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            pool = Pool(root / 'pool.db', 1)
            self.assertEqual(pool.workflow_put('job-h'), 204)
            witness_path, descriptor = _process_witness(root / 'coord.db')
            try:
                with serve(handler(pool)) as address:
                    self.assertEqual(run_put(address, 'job-h', 'run-h',
                                             witness_path), 204)
                    self.assertEqual(run_put(address, 'job-h', 'run-h',
                                             witness_path), 204)
                    # A second, different run_id over real HTTP is refused.
                    self.assertEqual(run_put(address, 'job-h', 'run-other',
                                             witness_path), 409)
                    self.assertEqual(http(address, 'DELETE',
                                          '/workflow-holds/job-h'), 409)
            finally:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
                os.close(descriptor)
            # Reopening the pool file after the worker exit still reclaims.
            reopened = Pool(root / 'pool.db', 1)
            self.assertTrue(reopened.reserve('next'))
            self.assertEqual(reopened.workflow_put('job-h'), 410)


if __name__ == '__main__':
    unittest.main()
