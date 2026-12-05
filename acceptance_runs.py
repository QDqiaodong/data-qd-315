"""Real-process acceptance driver for the run/retire worker-liveness feature.

Run with: python3 -I acceptance_runs.py
Uses only the standard library and the project's reservations module.
"""
import multiprocessing
import os
import sys
import time
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from reservations import DurableCoordinator, Pool, handler  # noqa: E402


def serve(application, port=0):
    class Server(ThreadingHTTPServer):
        allow_reuse_address = True
        daemon_threads = True

    server = Server(('127.0.0.1', port), application)
    thread = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01},
                    daemon=True)
    thread.start()

    def stop():
        server.shutdown()
        server.server_close()
        thread.join(5)

    server.stop = stop
    return server


def http(endpoint, method, path, body=None):
    conn = HTTPConnection(*endpoint, timeout=5)
    try:
        conn.request(method, path, body=body)
        with conn.getresponse() as response:
            return response.status
    finally:
        conn.close()


def worker_main(state, ticket, run_id, commands, results, entered, counter):
    coordinator = DurableCoordinator(state)
    while True:
        command = commands.get()
        if command == 'stop':
            return

        def work():
            with counter.get_lock():
                counter.value += 1
            entered.set()
            commands.get()  # block until the harness releases the callback

        result = coordinator.run(ticket, run_id, work)
        results.put(result)


def start_worker(state, ticket, run_id):
    commands, results = multiprocessing.Queue(), multiprocessing.Queue()
    entered, counter = multiprocessing.Event(), multiprocessing.Value('i', 0)
    process = multiprocessing.Process(
        target=worker_main,
        args=(state, ticket, run_id, commands, results, entered, counter))
    process.start()
    return process, commands, results, entered, counter


def wait_witness_dead(coordinator, ticket):
    bound, _ = coordinator._read_run(ticket)
    for _ in range(200):
        from reservations import _worker_state
        if _worker_state(bound['witness']) is False:
            return
        time.sleep(0.02)
    raise RuntimeError('worker never confirmed dead')


def main():
    with TemporaryDirectory() as temp:
        root = Path(temp)
        state = root / 'coordinator.db'
        compute = Pool(root / 'compute.db', 1)
        network = Pool(root / 'network.db', 2)

        class FailFirstRun(handler(network)):
            fail = True

            def do_PUT(self):
                from reservations import RUN_PATH
                if RUN_PATH.fullmatch(self.path) and FailFirstRun.fail:
                    FailFirstRun.fail = False
                    self.send_response(503)
                    self.send_header('Content-Length', '0')
                    self.end_headers()
                    return
                super().do_PUT()

        compute_server = serve(handler(compute))
        network_server = serve(FailFirstRun)
        compute_ep, network_ep = (compute_server.server_address,
                                  network_server.server_address)
        participants = [('compute', compute_ep), ('network', network_ep)]
        try:
            print('old /holds/job-a network      :',
                  http(network_ep, 'PUT', '/holds/job-a'))
            coordinator = DurableCoordinator(state)
            print('managed acquire job-a         :',
                  coordinator.acquire('job-a', participants))

            worker, cmds, results, entered, counter = start_worker(
                state, 'job-a', 'run-a')

            cmds.put('run')
            print('run after network 503         :', results.get(timeout=15))
            print('  callback count              :', counter.value)
            print('DELETE compute while starting :',
                  http(compute_ep, 'DELETE', '/workflow-holds/job-a'))
            print('new job on compute            :',
                  http(compute_ep, 'PUT', '/holds/other'))

            cmds.put('run')
            assert entered.wait(10), 'callback never entered'
            print('retry entered callback, count :', counter.value)

            # Restart the network HTTP service (fresh process/server) and
            # reopen its pool file. A fresh port is used because the forked
            # worker inherited the original listening socket descriptor.
            network_server.stop()
            network_server = serve(handler(Pool(root / 'network.db', 2)))
            network_ep2 = network_server.server_address
            print('(network service restarted on', network_ep2[1], ')')
            print('DELETE network while alive    :',
                  http(network_ep2, 'DELETE', '/workflow-holds/job-a'))
            print('new managed ticket (full)     :',
                  http(network_ep2, 'PUT', '/workflow-holds/job-c'))
            print('repeat old /holds/job-a       :',
                  http(network_ep2, 'PUT', '/holds/job-a'))
            print('retire while worker alive     :',
                  coordinator.retire('job-a'))

            other, ocmds, ores, oentered, ocounter = start_worker(
                state, 'job-a', 'run-a')
            ocmds.put('run')
            print('other process same run_id     :', ores.get(timeout=15))
            ocmds.put('stop'); other.join(10)
            print('  other callback count        :', ocounter.value)

            cmds.put('release')
            print('first completed run           :', results.get(timeout=15))
            cmds.put('run')
            print('repeated run (same worker)    :', results.get(timeout=15))
            print('  callback count (must be 1)  :', counter.value)

            worker.terminate(); worker.join(10)
            wait_witness_dead(coordinator, 'job-a')

            print('-- after forced worker exit, controller idle --')
            print('old-entry new ticket compute  :',
                  http(compute_ep, 'PUT', '/holds/job-d'))
            print('managed new ticket network    :',
                  http(network_ep2, 'PUT', '/workflow-holds/job-e'))
            print('old /holds/job-a still present:',
                  http(network_ep2, 'PUT', '/holds/job-a'))
            print('rejected job-c replay         :',
                  http(network_ep2, 'PUT', '/workflow-holds/job-c'))
            print('reclaimed managed job-a       :',
                  http(network_ep2, 'PUT', '/workflow-holds/job-a'))
        finally:
            compute_server.stop()
            network_server.stop()


if __name__ == '__main__':
    main()
