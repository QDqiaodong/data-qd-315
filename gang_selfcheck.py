#!/usr/bin/env python3
"""Minimal acceptance self-check for the restartable GangQueue.

Implements the two scenarios from the task specification using real fork
processes, SIGKILL at the two publish boundaries, and real loopback HTTP
requests against the unchanged legacy /holds, /workflow-holds and
/elastic-holds entries.  Run with:

    python3 -B gang_selfcheck.py

The script exits non-zero on the first failed assertion and prints the actual
remaining normal/total quota of every relevant pool at each checkpoint.
Only the Python standard library and the project's reservations module are
used.
"""

import fcntl
import multiprocessing
import os
import signal
import sqlite3
import sys
import time
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from reservations import CapacityExchange, GangQueue, Pool, handler  # noqa: E402

# name -> (physical slots, own entitlement)
POOL_SPECS = {
    'compute': (2, 1),
    'storage': (1, 1),
    'archive': (2, 2),
    'aux': (1, 1),
    'spare': (1, 1),
}
SCENARIO_ONE_POOLS = ('compute', 'storage', 'archive', 'aux')


def make_pools(root, names=POOL_SPECS):
    return {name: Pool(root / (name + '.db'), cap, entitlement=ent)
            for name, (cap, ent) in names.items()}


def make_specs(root, names=POOL_SPECS):
    return {name: [os.fspath(root / (name + '.db')), cap, ent]
            for name, (cap, ent) in names.items()}


def serve(pool):
    class Server(ThreadingHTTPServer):
        allow_reuse_address = True
        daemon_threads = True

    server = Server(('127.0.0.1', 0), handler(pool))
    thread = Thread(target=server.serve_forever,
                    kwargs={'poll_interval': 0.01}, daemon=True)
    thread.start()
    return server


def http(endpoint, method, path, timeout=5):
    conn = HTTPConnection(*endpoint, timeout=timeout)
    try:
        conn.request(method, path, headers={'Connection': 'close'})
        with conn.getresponse() as response:
            return response.status
    finally:
        conn.close()


def print_margins(label, pools, names=SCENARIO_ONE_POOLS):
    print('  [margins] %s' % label)
    for name in names:
        s = pools[name].gang_snapshot()
        print('    %-8s cap=%d own_normal=%d admissible_total=%d '
              'normal_used=%d elastic_used=%d | normal_free=%d total_free=%d '
              'floor_need=%d floor_normal=%d floor_total=%d floor_head=%s'
              % (name, s['capacity'], s['own'], s['allowed_total'],
                 s['normal_used'], s['elastic_used'],
                 s['normal_free'], s['total_free'], s['floor_need'],
                 s['floor_normal'], s['floor_total'], s['floor_head']))


# ---------------------------------------------------------------------------
# Real-process worker entry points (top-level so fork children resolve them)
# ---------------------------------------------------------------------------

def dispatch_kill_worker(qpath, specs, ticket, mode, marker):
    pools = {name: Pool(Path(spec[0]), spec[1], entitlement=spec[2])
             for name, spec in specs.items()}
    queue = GangQueue(qpath, pools)

    def checkpoint(phase):
        with open(marker, 'a', encoding='utf-8') as handle:
            handle.write(phase + '\n')
            handle.flush()
            os.fsync(handle.fileno())
        if mode == 'before_kill' and phase == 'before_publish':
            os.kill(os.getpid(), signal.SIGKILL)
        if mode == 'after_kill' and phase == 'after_publish':
            os.kill(os.getpid(), signal.SIGKILL)

    queue.dispatch(ticket, checkpoint=checkpoint)


def reopen_retry_worker(qpath, specs, result_queue):
    pools = {name: Pool(Path(spec[0]), spec[1], entitlement=spec[2])
             for name, spec in specs.items()}
    queue = GangQueue(qpath, pools)
    middle = queue.dispatch('middle')
    small = queue.dispatch('small')
    result_queue.put((middle, small, queue.bypass_count()))


def unknown_dispatch_worker(qpath, specs, ticket, result_queue):
    pools = {name: Pool(Path(spec[0]), spec[1], entitlement=spec[2])
             for name, spec in specs.items()}
    queue = GangQueue(qpath, pools)
    started = time.monotonic()
    result = queue.dispatch(ticket)
    result_queue.put((result, time.monotonic() - started))


def reorder_worker(qpath, specs, result_queue):
    pools = {name: Pool(Path(spec[0]), spec[1], entitlement=spec[2])
             for name, spec in specs.items()}
    queue = GangQueue(qpath, pools)
    head = queue.dispatch('head-job')
    tail = queue.dispatch('tail-job')
    result_queue.put((head, tail, queue.bypass_count()))


def lock_holder(path, ready, release):
    descriptor = os.open(path, os.O_RDWR)
    fcntl.flock(descriptor, fcntl.LOCK_EX)
    ready.set()
    release.wait(30)
    fcntl.flock(descriptor, fcntl.LOCK_UN)
    os.close(descriptor)


def wait_process(process, timeout=20):
    process.join(timeout)
    if process.is_alive():
        process.terminate()
        process.join(5)
        if process.is_alive():
            process.kill()
            process.join(5)
        raise AssertionError('worker process did not exit')


# ---------------------------------------------------------------------------
# Scenario 1: the spelled-out long/middle/small sequence with two SIGKILLs
# ---------------------------------------------------------------------------

def scenario_one():
    print('\n=== scenario 1: head priority, one bypass, two kill boundaries ===')
    with TemporaryDirectory(prefix='gang-selfcheck-') as temp:
        root = Path(temp)
        qpath = root / 'gang-queue.db'
        pools = make_pools(root)
        specs = make_specs(root)

        exchange = CapacityExchange(root / 'exchange.db', pools)
        lend = exchange.lend('lend-spare-compute', 'spare', 'compute', 1)
        assert lend == 'active', lend
        print('  lend spare -> compute 1:', lend)

        servers = {name: serve(pool) for name, pool in pools.items()}
        endpoints = {name: server.server_address
                     for name, server in servers.items()}
        ctx = multiprocessing.get_context('fork')
        try:
            # The old ticket occupies storage's single slot first.
            status = http(endpoints['storage'], 'PUT', '/holds/storage-old')
            assert status == 204, status
            print('  old /holds/storage-old on storage: 204 (storage full)')

            queue = GangQueue(qpath, pools)
            assert queue.submit(
                'large', [[('compute', 1), ('storage', 1)]]) == ('waiting', None)
            assert queue.submit(
                'middle', [[('storage', 1)],
                           [('archive', 2), ('aux', 1)]]) == ('waiting', None)
            assert queue.submit(
                'small', [[('compute', 1)]]) == ('waiting', None)
            print('  submitted large, middle (2 alternatives), small in order')

            # The job itself asks for small first: the scheduler winner is
            # middle (first feasible after the blocked head large), so small
            # must keep waiting and nothing is granted as a side effect.
            small_first = queue.dispatch('small')
            assert small_first == ('waiting', None), small_first
            assert queue.status('middle') == ('waiting', None)
            assert queue.bypass_count() == 0
            print('  dispatch(small) in driver process -> waiting (no grant)')

            # --- First real process: kill at before_publish ----------------
            marker_one = root / 'checkpoint-1.log'
            worker_one = ctx.Process(
                target=dispatch_kill_worker,
                args=(os.fspath(qpath), specs, 'middle',
                      'before_kill', os.fspath(marker_one)))
            worker_one.start()
            wait_process(worker_one)
            exit_one = worker_one.exitcode
            assert exit_one == -signal.SIGKILL, exit_one
            phases_one = marker_one.read_text().splitlines()
            assert phases_one == ['before_publish'], phases_one
            worker_one.close()
            print('  subprocess middle killed at before_publish; marker:',
                  phases_one, 'exitcode', exit_one)

            # Nothing irreversible happened: legacy entries win the slots.
            assert http(endpoints['archive'], 'PUT',
                        '/holds/probe-archive-1') == 204
            assert http(endpoints['archive'], 'PUT',
                        '/holds/probe-archive-2') == 204
            assert http(endpoints['aux'], 'PUT', '/holds/probe-aux') == 204
            assert http(endpoints['compute'], 'PUT',
                        '/holds/probe-compute') == 204
            reopened = GangQueue(qpath, pools)
            assert reopened.status('middle') == ('waiting', None)
            assert reopened.bypass_count() == 0
            print_margins('after before_publish kill + old probes', pools)
            print('  old entries took archive x2, aux x1, compute x1: 204')

            # Release every probe ticket through the legacy entry points.
            assert http(endpoints['archive'], 'DELETE',
                        '/holds/probe-archive-1') == 204
            assert http(endpoints['archive'], 'DELETE',
                        '/holds/probe-archive-2') == 204
            assert http(endpoints['aux'], 'DELETE',
                        '/holds/probe-aux') == 204
            assert http(endpoints['compute'], 'DELETE',
                        '/holds/probe-compute') == 204
            print('  released all probe tickets via DELETE /holds/...')

            # --- Second real process: kill at after_publish ----------------
            marker_two = root / 'checkpoint-2.log'
            worker_two = ctx.Process(
                target=dispatch_kill_worker,
                args=(os.fspath(qpath), specs, 'middle',
                      'after_kill', os.fspath(marker_two)))
            worker_two.start()
            wait_process(worker_two)
            exit_two = worker_two.exitcode
            assert exit_two == -signal.SIGKILL, exit_two
            phases_two = marker_two.read_text().splitlines()
            assert phases_two == ['before_publish', 'after_publish'], phases_two
            worker_two.close()
            print('  new subprocess middle killed at after_publish; marker:',
                  phases_two, 'exitcode', exit_two)

            # Legacy HTTP now observes the committed gang grant and floor.
            assert http(endpoints['archive'], 'PUT',
                        '/holds/observe-archive') == 409
            assert http(endpoints['aux'], 'PUT', '/holds/observe-aux') == 409
            normal_managed = http(
                endpoints['compute'], 'PUT',
                '/workflow-holds/compute-managed-1')
            assert normal_managed == 409, normal_managed
            elastic_one = http(
                endpoints['compute'], 'PUT', '/elastic-holds/compute-el-1')
            assert elastic_one == 204, elastic_one
            elastic_two = http(
                endpoints['compute'], 'PUT', '/elastic-holds/compute-el-2')
            assert elastic_two == 409, elastic_two
            print_margins('after after_publish kill + HTTP floor probes', pools)
            print('  HTTP: archive/aux full=409; compute normal managed=409; '
                  'elastic1=204 elastic2=409')

            compute_snap = pools['compute'].gang_snapshot()
            assert compute_snap['floor_head'] == 'large'
            assert compute_snap['floor_need'] == 1
            assert compute_snap['floor_normal'] == 1
            assert compute_snap['floor_total'] == 1
            assert pools['archive'].gang_snapshot()['total_free'] == 0
            assert pools['aux'].gang_snapshot()['total_free'] == 0
            assert reopened.bypass_count() == 1

            # --- Reopen the queue in yet another real process --------------
            result_queue = ctx.Queue()
            reopen_worker = ctx.Process(
                target=reopen_retry_worker,
                args=(os.fspath(qpath), specs, result_queue))
            reopen_worker.start()
            middle_result, small_result, bypass_seen = result_queue.get(
                timeout=20)
            wait_process(reopen_worker)
            reopen_worker.close()
            print('  reopen subprocess retry middle ->', middle_result)
            print('  reopen subprocess dispatch small ->', small_result,
                  'bypass_count', bypass_seen)
            assert middle_result == (
                'granted', (('archive', 2), ('aux', 1))), middle_result
            assert small_result == ('waiting', None), small_result
            assert bypass_seen == 1

            # Driver-side reopen for the remaining deterministic sequence.
            queue = GangQueue(qpath, pools)
            assert queue.status('middle') == (
                'granted', (('archive', 2), ('aux', 1)))
            assert queue.dispatch('small') == ('waiting', None)

            # Free storage's original old ticket: the head large now fits.
            assert http(endpoints['storage'], 'DELETE',
                        '/holds/storage-old') == 204
            large_result = queue.dispatch('large')
            assert large_result == (
                'granted', (('compute', 1), ('storage', 1))), large_result
            print('  after storage release dispatch(large) ->', large_result)
            assert queue.finish('large') == ('finished', None)
            print('  finish(large) released compute+storage gang slots')

            # Release the first elastic probe; the earlier rejected managed
            # ticket still replays its durable 409; a fresh normal ticket
            # takes the real empty slot.
            assert http(endpoints['compute'], 'DELETE',
                        '/elastic-holds/compute-el-1') == 204
            replay = http(endpoints['compute'], 'PUT',
                          '/workflow-holds/compute-managed-1')
            assert replay == 409, replay
            fresh_normal = http(endpoints['compute'], 'PUT',
                                '/holds/compute-fresh-normal')
            assert fresh_normal == 204, fresh_normal
            print('  elastic el-1 released; rejected managed replay = 409; '
                  'fresh compute normal = 204')
            print_margins('compute after large finish + elastic release',
                          pools, ('compute',))

            # End middle: archive 2 and aux 1 become assignable again.
            assert queue.finish('middle') == ('finished', None)
            assert http(endpoints['archive'], 'PUT',
                        '/holds/fresh-archive-1') == 204
            assert http(endpoints['archive'], 'PUT',
                        '/holds/fresh-archive-2') == 204
            assert http(endpoints['archive'], 'PUT',
                        '/holds/fresh-archive-3') == 409
            assert http(endpoints['aux'], 'PUT', '/holds/fresh-aux-1') == 204
            print_margins('after finish(middle) + fresh legacy allocations',
                          pools)
            print('  finish(middle); archive new x2=204 third=409; aux=204')
        finally:
            for server in servers.values():
                server.shutdown()
                server.server_close()

    print('SCENARIO 1 PASSED')


# ---------------------------------------------------------------------------
# Scenario 2: a real process holding an flock on storage makes dispatch
# answer unknown within 2s; unrelated archive HTTP keeps working; after the
# lock is released the original order schedules normally and the lock conflict
# consumed no bypass opportunity and left no permanent rejection.
# ---------------------------------------------------------------------------

def scenario_two():
    print('\n=== scenario 2: locked pool -> unknown, unrelated HTTP proceeds ===')
    with TemporaryDirectory(prefix='gang-selfcheck-lock-') as temp:
        root = Path(temp)
        qpath = root / 'gang-lock-queue.db'
        names = {'storage': (1, 1), 'archive': (2, 2)}
        pools = make_pools(root, names)
        specs = make_specs(root, names)
        servers = {name: serve(pool) for name, pool in pools.items()}
        endpoints = {name: server.server_address
                     for name, server in servers.items()}
        ctx = multiprocessing.get_context('fork')

        ready = ctx.Event()
        release = ctx.Event()
        holder = ctx.Process(
            target=lock_holder,
            args=(os.fspath(root / 'storage.db'), ready, release))
        holder.start()
        assert ready.wait(10), 'lock holder never acquired the flock'
        print('  real lock holder holds flock on storage.db')

        try:
            queue = GangQueue(qpath, pools)
            assert queue.submit(
                'head-job', [[('archive', 1), ('storage', 1)]]) == (
                'waiting', None)
            assert queue.submit(
                'tail-job', [[('archive', 1)]]) == ('waiting', None)

            result_queue = ctx.Queue()
            worker = ctx.Process(
                target=unknown_dispatch_worker,
                args=(os.fspath(qpath), specs, 'head-job', result_queue))
            worker.start()
            result, elapsed = result_queue.get(timeout=15)
            wait_process(worker)
            worker.close()
            print('  locked dispatch(head-job) in real process ->', result,
                  'dispatch elapsed %.3fs (budget 2.0s)' % elapsed)
            assert result == ('unknown', None), result
            assert elapsed < 2.0, elapsed

            # The unaffected archive pool still serves legacy requests.
            archive_status = http(endpoints['archive'], 'PUT',
                                  '/holds/archive-during-lock')
            assert archive_status == 204, archive_status
            print('  archive /holds during storage lock ->', archive_status)
            assert http(endpoints['archive'], 'DELETE',
                        '/holds/archive-during-lock') == 204

            # The failed attempt changed nothing durable.
            check = GangQueue(qpath, pools)
            assert check.status('head-job') == ('waiting', None)
            assert check.status('tail-job') == ('waiting', None)
            assert check.bypass_count() == 0
            assert pools['storage'].gang_snapshot()['floor_head'] is None
            with sqlite3.connect(root / 'storage.db') as db:
                counts = {
                    'holds': db.execute('SELECT COUNT(*) FROM holds').fetchone()[0],
                    'workflow_holds': db.execute(
                        "SELECT COUNT(*) FROM workflow_holds").fetchone()[0],
                    'elastic_holds': db.execute(
                        "SELECT COUNT(*) FROM elastic_holds").fetchone()[0],
                    'gang_holds': db.execute(
                        'SELECT COUNT(*) FROM gang_holds').fetchone()[0],
                    'gang_floor': db.execute(
                        'SELECT COUNT(*) FROM gang_floor').fetchone()[0],
                }
            print('  storage rows after unknown dispatch:', counts)
            assert counts == {'holds': 0, 'workflow_holds': 0,
                              'elastic_holds': 0, 'gang_holds': 0,
                              'gang_floor': 0}, counts
        finally:
            release.set()
            holder.join(15)
            assert not holder.is_alive(), 'lock holder did not release'
            holder.close()
        print('  lock released; holder process exited')

        # No permanent rejection was left behind: a fresh managed ticket on
        # storage is admitted immediately after the lock disappears.
        fresh = http(endpoints['storage'], 'PUT',
                     '/workflow-holds/storage-fresh-after-lock')
        assert fresh == 204, fresh
        assert http(endpoints['storage'], 'DELETE',
                    '/workflow-holds/storage-fresh-after-lock') == 204
        print('  fresh storage managed ticket after unlock -> 204 '
              '(no permanent rejection)')

        # Re-dispatch in original order in a fresh process.
        order_queue = ctx.Queue()
        order_worker = ctx.Process(
            target=reorder_worker,
            args=(os.fspath(qpath), specs, order_queue))
        order_worker.start()
        head_result, tail_result, bypass_count = order_queue.get(timeout=20)
        wait_process(order_worker)
        order_worker.close()
        print('  post-unlock ordered dispatch -> head:', head_result,
              'tail:', tail_result, 'bypass_count:', bypass_count)
        assert head_result == (
            'granted', (('archive', 1), ('storage', 1))), head_result
        assert tail_result == ('granted', (('archive', 1),)), tail_result
        # Head is the queue head, so no bypass was consumed anywhere.
        assert bypass_count == 0

        # Storage's single slot is now really occupied by the gang grant.
        assert http(endpoints['storage'], 'PUT',
                    '/holds/storage-after-grant') == 409
        print_margins('final scenario 2 pools', pools,
                      ('storage', 'archive'))
        for server in servers.values():
            server.shutdown()
            server.server_close()

    print('SCENARIO 2 PASSED')


def main():
    scenario_one()
    scenario_two()
    print('\nALL GANG SELF-CHECKS PASSED')


if __name__ == '__main__':
    try:
        main()
    except Exception:
        print('\nGANG SELF-CHECK FAILED', file=sys.stderr)
        raise
