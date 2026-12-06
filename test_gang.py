"""Unit and real-process tests for the restartable GangQueue."""

import fcntl
import multiprocessing
import os
import signal
import sqlite3
import time
import unittest
from contextlib import contextmanager
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

from reservations import CapacityExchange, GangQueue, Pool, handler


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


def standard_pools(root):
    """The five-pool minimal-self-check topology with the spare->compute lend."""
    specs = {
        'compute': (root / 'compute.db', 2, 1),
        'storage': (root / 'storage.db', 1, 1),
        'archive': (root / 'archive.db', 2, 2),
        'aux': (root / 'aux.db', 1, 1),
        'spare': (root / 'spare.db', 1, 1),
    }
    pools = {name: Pool(path, cap, entitlement=ent)
             for name, (path, cap, ent) in specs.items()}
    exchange = CapacityExchange(root / 'exchange.db', pools)
    assert exchange.lend('lend-spare-compute', 'spare', 'compute', 1) == 'active'
    return pools


def full_scenario_queue(root, pools):
    pools['storage'].reserve('storage-old')
    queue = GangQueue(root / 'gang.db', pools)
    queue.submit('large', [[('compute', 1), ('storage', 1)]])
    queue.submit('middle', [[('storage', 1)],
                            [('archive', 2), ('aux', 1)]])
    queue.submit('small', [[('compute', 1)]])
    return queue


class GangValidationTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)

    def tearDown(self):
        self._temp.cleanup()

    def pools(self, names=('a', 'b')):
        return {name: Pool(self.root / (name + '.db'), 2, entitlement=2)
                for name in names}

    def test_constructor_mapping_conflicts(self):
        pools = self.pools()
        with self.assertRaises(ValueError):
            GangQueue(self.root / 'missing-dir' / 'q.db', pools)
        with self.assertRaises(ValueError):
            GangQueue(self.root / 'q.db', {})
        with self.assertRaises(ValueError):
            GangQueue(self.root / 'q.db',
                      {'a': pools['a']})  # fewer than two pools
        with self.assertRaises(ValueError):
            GangQueue(self.root / 'q.db',
                      {'Bad-Name': pools['a'], 'b': pools['b']})
        with self.assertRaises(ValueError):
            GangQueue(self.root / 'q.db',
                      {'a': object(), 'b': pools['b']})
        with self.assertRaises(ValueError):
            GangQueue(self.root / 'q.db',
                      {'a': pools['a'], 'b': pools['a']})
        with self.assertRaises(ValueError):
            GangQueue(self.root / 'a.db', pools)  # queue is a pool file

        queue = GangQueue(self.root / 'q.db', pools)
        self.assertEqual(queue.pools['a'].path, pools['a'].path)
        # Reopen with the same name/file mapping is fine.
        GangQueue(self.root / 'q.db', pools)
        # Swapped correspondence is a mapping conflict.
        swapped = {'a': pools['b'], 'b': pools['a']}
        with self.assertRaises(ValueError):
            GangQueue(self.root / 'q.db', swapped)
        # A different queue file cannot bind the same pool files.
        with self.assertRaises(ValueError):
            GangQueue(self.root / 'other.db', pools)

    def test_submit_argument_validation_and_canonical_combo(self):
        pools = self.pools(('compute', 'storage'))
        queue = GangQueue(self.root / 'q.db', pools)
        with self.assertRaises(ValueError):
            queue.submit('Bad-Ticket', [[('compute', 1)]])
        with self.assertRaises(ValueError):
            queue.submit('t1', [])
        with self.assertRaises(ValueError):
            queue.submit('t1', [[('compute', 1)]] * 5)
        with self.assertRaises(ValueError):
            queue.submit('t1', [[]])
        with self.assertRaises(ValueError):
            queue.submit('t1', [[('compute', 1)]] + [[('storage', 1)]] * 8)
        with self.assertRaises(ValueError):
            queue.submit('t1', [[('nope', 1)]])
        with self.assertRaises(ValueError):
            queue.submit('t1', [[('compute', 1), ('compute', 2)]])
        for bad_slots in (True, False, 1.0, '1', 0, -1, 4097):
            with self.subTest(bad_slots=bad_slots):
                with self.assertRaises(ValueError):
                    queue.submit('t-bad-%r' % (bad_slots,),
                                 [[('compute', bad_slots)]])
        # A malformed group raises rather than touching the registry.
        with self.assertRaises(ValueError):
            queue.submit('t2', [['compute']])
        self.assertIsNone(queue.status('t1'))

        # Internal group order is normalized to sorted (name, slots) tuples.
        result = queue.submit(
            't3', [[('storage', 1), ('compute', 2)]])
        self.assertEqual(result, ('waiting', None))
        self.assertEqual(
            queue.dispatch('t3'),
            ('granted', (('compute', 2), ('storage', 1))))
        # Same parameters with reversed inside-combo order replay the grant
        # without charging twice (gang row count stays one per pool).
        replay = queue.submit(
            't3', [[('compute', 2), ('storage', 1)]])
        self.assertEqual(replay,
                         ('granted', (('compute', 2), ('storage', 1))))
        with sqlite3.connect(pools['compute'].path) as db:
            self.assertEqual(
                db.execute('SELECT COUNT(*) FROM gang_holds').fetchone()[0], 1)
            self.assertEqual(
                db.execute('SELECT slots FROM gang_holds').fetchone()[0], 2)

    def test_retry_requires_identical_alternatives_and_keeps_order(self):
        pools = self.pools(('a', 'b'))
        queue = GangQueue(self.root / 'q.db', pools)
        alts = [[('a', 1)], [('b', 1), ('a', 1)]]
        self.assertEqual(queue.submit('job', alts), ('waiting', None))
        # Reversing group order inside a combo is the same identity.
        self.assertEqual(
            queue.submit('job', [[('a', 1)], [('a', 1), ('b', 1)]]),
            ('waiting', None))
        # Reordering the preference list changes the decision binding.
        with self.assertRaises(ValueError):
            queue.submit('job', [[('b', 1), ('a', 1)], [('a', 1)]])
        with self.assertRaises(ValueError):
            queue.submit('job', [[('a', 2)]])
        # First-submission order is unchanged.
        queue.submit('first', [[('a', 1)]])
        queue.submit('second', [[('b', 1)]])
        self.assertEqual(
            [item['ticket'] for item in queue._waiting_order()],
            ['job', 'first', 'second'])

    def test_ticket_registry_cap_includes_finished(self):
        pools = self.pools()
        queue = GangQueue(self.root / 'q.db', pools)
        for index in range(GangQueue.MAX_TICKETS):
            queue.submit('t-%04d' % index, [[('a', 1)]])
        with self.assertRaises(ValueError):
            queue.submit('overflow', [[('a', 1)]])
        # Finishing tickets does not free registry slots.
        for index in range(64):
            queue.finish('t-%04d' % index)
        with self.assertRaises(ValueError):
            queue.submit('overflow-2', [[('a', 1)]])
        # Re-submitting an existing ticket still works.
        self.assertEqual(queue.submit('t-0000', [[('a', 1)]]),
                         ('finished', None))

    def test_status_and_unregistered_dispatch_finish(self):
        pools = self.pools()
        queue = GangQueue(self.root / 'q.db', pools)
        self.assertIsNone(queue.status('ghost'))
        with self.assertRaises(ValueError):
            queue.status('Bad Ticket')
        with self.assertRaises(ValueError):
            queue.dispatch('ghost')
        with self.assertRaises(ValueError):
            queue.finish('ghost')
        with self.assertRaises(ValueError):
            queue.dispatch('Bad-Ticket')


class GangSchedulingTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.pools = standard_pools(self.root)
        self.queue = full_scenario_queue(self.root, self.pools)

    def tearDown(self):
        self._temp.cleanup()

    def test_head_priority_bypass_floor_and_full_lifecycle(self):
        q = self.queue
        # small is earlier-dispatched but the scheduler picks middle first.
        self.assertEqual(q.dispatch('small'), ('waiting', None))
        self.assertEqual(q.bypass_count(), 0)

        granted = q.dispatch('middle')
        self.assertEqual(granted,
                         ('granted', (('archive', 2), ('aux', 1))))
        self.assertEqual(q.bypass_count(), 1)
        # The bypass installed large's preferred-combo floor.
        compute = self.pools['compute'].gang_snapshot()
        self.assertEqual(compute['floor_head'], 'large')
        self.assertEqual((compute['floor_normal'], compute['floor_total']),
                         (1, 1))
        # Legacy decisions obey the floor and the gang occupancy.
        self.assertEqual(self.pools['compute'].workflow_put('compute-managed'),
                         409)
        self.assertEqual(self.pools['compute'].elastic_put('compute-el-1'),
                         204)
        self.assertEqual(self.pools['compute'].elastic_put('compute-el-2'),
                         409)
        self.assertFalse(self.pools['archive'].reserve('archive-old-2'))
        self.assertFalse(self.pools['aux'].reserve('aux-old'))

        # A reopened queue replays the grant without double billing and the
        # floor still keeps small waiting.
        reopened = GangQueue(self.root / 'gang.db', self.pools)
        self.assertEqual(reopened.dispatch('middle'), granted)
        self.assertEqual(reopened.dispatch('small'), ('waiting', None))
        with sqlite3.connect(self.pools['archive'].path) as db:
            self.assertEqual(
                db.execute('SELECT SUM(slots) FROM gang_holds '
                           "WHERE ticket='middle'").fetchone()[0], 2)

        # Storage frees: head large takes its preferred combo and the floor
        # dies with the head.
        self.pools['storage'].release('storage-old')
        self.assertEqual(q.dispatch('large'),
                         ('granted', (('compute', 1), ('storage', 1))))
        self.assertIsNone(
            self.pools['compute'].gang_snapshot()['floor_head'])
        self.assertEqual(q.finish('large'), ('finished', None))
        self.assertEqual(q.finish('large'), ('finished', None))
        self.assertEqual(q.dispatch('large'), ('finished', None))

        # Releasing the elastic probe and replaying the rejected managed
        # ticket preserves durable decisions; a fresh normal ticket fits.
        self.assertEqual(self.pools['compute'].elastic_delete('compute-el-1'),
                         204)
        self.assertEqual(
            self.pools['compute'].workflow_put('compute-managed'), 409)
        self.assertTrue(self.pools['compute'].reserve('compute-fresh'))

        # Ending middle returns archive x2 and aux x1 to new tickets.
        self.assertEqual(q.finish('middle'), ('finished', None))
        self.assertTrue(self.pools['archive'].reserve('arch-new-1'))
        self.assertTrue(self.pools['archive'].reserve('arch-new-2'))
        self.assertFalse(self.pools['archive'].reserve('arch-new-3'))
        self.assertTrue(self.pools['aux'].reserve('aux-new-1'))
        # small was never granted and can be withdrawn.
        self.assertEqual(q.finish('small'), ('finished', None))
        self.assertEqual(q.status('small'), ('finished', None))

    def test_checkpoint_fires_only_on_real_publish(self):
        pools = {
            'a': Pool(self.root / 'cp-a.db', 1, entitlement=1),
            'b': Pool(self.root / 'cp-b.db', 1, entitlement=1),
        }
        queue = GangQueue(self.root / 'cp-q.db', pools)
        queue.submit('job', [[('a', 1), ('b', 1)]])
        phases = []
        self.assertEqual(
            queue.dispatch('job', checkpoint=phases.append),
            ('granted', (('a', 1), ('b', 1))))
        self.assertEqual(phases, ['before_publish', 'after_publish'])

        replay_phases = []
        self.assertEqual(
            queue.dispatch('job', checkpoint=replay_phases.append),
            ('granted', (('a', 1), ('b', 1))))
        self.assertEqual(replay_phases, [])

        queue.finish('job')
        finish_phases = []
        self.assertEqual(
            queue.dispatch('job', checkpoint=finish_phases.append),
            ('finished', None))
        self.assertEqual(finish_phases, [])

        # A waiting no-change call never invokes the checkpoint.  Use fresh
        # pool files: a pool file may belong to only one queue.
        wait_pools = {
            'a': Pool(self.root / 'cp-wa.db', 1, entitlement=1),
            'b': Pool(self.root / 'cp-wb.db', 1, entitlement=1),
        }
        wait_pools['a'].reserve('blocker')
        queue2 = GangQueue(self.root / 'cp-wq.db', wait_pools)
        queue2.submit('head', [[('a', 1)]])
        queue2.submit('other', [[('b', 1)]])
        wait_phases = []
        # The head cannot form its combo; dispatching the head itself is a
        # no-change waiting call and must not touch the checkpoint.
        self.assertEqual(
            queue2.dispatch('head', checkpoint=wait_phases.append),
            ('waiting', None))
        self.assertEqual(wait_phases, [])

    def test_finishing_waiting_head_clears_floor_for_next_head(self):
        pools = {
            'a': Pool(self.root / 'fh-a.db', 1, entitlement=1),
            'b': Pool(self.root / 'fh-b.db', 1, entitlement=1),
        }
        pools['a'].reserve('a-old-holder')
        queue = GangQueue(self.root / 'fh-q.db', pools)
        queue.submit('head', [[('a', 1)]])
        queue.submit('bypass', [[('b', 1)]])
        queue.submit('next', [[('a', 1)]])
        # head blocked on a; bypass is the first feasible later ticket.
        self.assertEqual(queue.dispatch('bypass'),
                         ('granted', (('b', 1),)))
        self.assertEqual(queue.bypass_count(), 1)
        self.assertEqual(pools['a'].gang_snapshot()['floor_head'], 'head')
        # Withdraw the waiting head: its floor must vanish immediately.
        self.assertEqual(queue.finish('head'), ('finished', None))
        self.assertIsNone(pools['a'].gang_snapshot()['floor_head'])
        # 'next' is now head; freeing a lets it grant as a head (no new
        # bypass count) even though the old bypass already happened.
        pools['a'].release('a-old-holder')
        self.assertEqual(queue.dispatch('next'),
                         ('granted', (('a', 1),)))
        self.assertEqual(queue.bypass_count(), 1)
        # The bypassed ticket still owns b until explicitly finished.
        self.assertEqual(queue.finish('bypass'), ('finished', None))
        with sqlite3.connect(pools['b'].path) as db:
            self.assertEqual(
                db.execute('SELECT COUNT(*) FROM gang_holds').fetchone()[0], 0)

    def test_finish_granted_releases_all_pools_or_reports_unknown(self):
        pools = {
            'a': Pool(self.root / 'fr-a.db', 4, entitlement=4),
            'b': Pool(self.root / 'fr-b.db', 3, entitlement=3),
        }
        queue = GangQueue(self.root / 'fr-q.db', pools)
        queue.submit('big', [[('a', 3), ('b', 2)]])
        self.assertEqual(queue.dispatch('big'),
                         ('granted', (('a', 3), ('b', 2))))
        # Both pool rows exist with the requested multiplicities.
        self.assertEqual(pools['a'].gang_snapshot()['normal_used'], 3)
        self.assertEqual(pools['b'].gang_snapshot()['normal_used'], 2)
        self.assertEqual(queue.finish('big'), ('finished', None))
        self.assertEqual(pools['a'].gang_snapshot()['normal_used'], 0)
        self.assertEqual(pools['b'].gang_snapshot()['normal_used'], 0)
        # Repeat finish is the terminal replay.
        self.assertEqual(queue.finish('big'), ('finished', None))


def _lock_holder(path, ready, release):
    descriptor = os.open(path, os.O_RDWR)
    fcntl.flock(descriptor, fcntl.LOCK_EX)
    ready.set()
    release.wait(30)
    fcntl.flock(descriptor, fcntl.LOCK_UN)
    os.close(descriptor)


class GangLockAndProcessTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)

    def tearDown(self):
        self._temp.cleanup()

    def test_locked_pool_makes_dispatch_unknown_and_other_http_proceeds(self):
        storage = Pool(self.root / 'storage.db', 1, entitlement=1)
        archive = Pool(self.root / 'archive.db', 2, entitlement=2)
        ctx = multiprocessing.get_context('fork')
        ready, release = ctx.Event(), ctx.Event()
        holder = ctx.Process(target=_lock_holder,
                             args=(os.fspath(self.root / 'storage.db'),
                                   ready, release))
        holder.start()
        self.assertTrue(ready.wait(10))
        try:
            with serve(handler(storage)) as storage_ep, \
                    serve(handler(archive)) as archive_ep:
                queue = GangQueue(self.root / 'lock-q.db',
                                  {'storage': storage, 'archive': archive})
                queue.submit('head-job',
                             [[('archive', 1), ('storage', 1)]])
                started = time.monotonic()
                result = queue.dispatch('head-job')
                elapsed = time.monotonic() - started
                self.assertEqual(result, ('unknown', None))
                self.assertLess(elapsed, 2.0)
                # The unaffected pool's HTTP entry processes normally.
                self.assertEqual(http(archive_ep, 'PUT',
                                     '/holds/archive-probe'), 204)
                self.assertEqual(http(archive_ep, 'DELETE',
                                     '/holds/archive-probe'), 204)
                # The failed attempt consumed no bypass and wrote no rows.
                self.assertEqual(queue.bypass_count(), 0)
                self.assertIsNone(
                    storage.gang_snapshot()['floor_head'])
                with sqlite3.connect(storage.path) as db:
                    for table in ('holds', 'workflow_holds',
                                  'elastic_holds', 'gang_holds',
                                  'gang_floor'):
                        self.assertEqual(
                            db.execute(
                                'SELECT COUNT(*) FROM %s' % table).fetchone()[0],
                            0, table)
        finally:
            release.set()
            holder.join(15)
            self.assertFalse(holder.is_alive())
            holder.close()

        # After the lock is gone the same ticket schedules in original order
        # and leaves no permanent rejection.
        queue = GangQueue(self.root / 'lock-q.db',
                          {'storage': storage, 'archive': archive})
        self.assertEqual(queue.dispatch('head-job'),
                         ('granted', (('archive', 1), ('storage', 1))))

    def test_kill_at_before_publish_leaves_no_effect(self):
        marker = self.root / 'kill-marker.log'
        specs = {
            'a': [os.fspath(self.root / 'kill-a.db'), 2, 2],
            'b': [os.fspath(self.root / 'kill-b.db'), 1, 1],
        }
        process = multiprocessing.get_context('fork').Process(
            target=_kill_before_publish_worker,
            args=(os.fspath(self.root / 'kill-q.db'), specs,
                  os.fspath(marker)))
        process.start()
        process.join(20)
        if process.is_alive():
            process.kill()
            process.join(5)
            self.fail('kill worker did not terminate at checkpoint')
        self.assertEqual(process.exitcode, -signal.SIGKILL)
        process.close()
        self.assertEqual(marker.read_text().splitlines(),
                         ['before_publish'])

        # No queue decision, no slots and no floor survived.
        pools = {name: Pool(Path(spec[0]), spec[1], entitlement=spec[2])
                 for name, spec in specs.items()}
        queue = GangQueue(self.root / 'kill-q.db', pools)
        self.assertEqual(queue.status('kill-job'), ('waiting', None))
        self.assertEqual(queue.bypass_count(), 0)
        self.assertTrue(pools['a'].reserve('legacy-a-1'))
        self.assertTrue(pools['a'].reserve('legacy-a-2'))
        self.assertFalse(pools['a'].reserve('legacy-a-3'))
        self.assertTrue(pools['b'].reserve('legacy-b-1'))


def _kill_before_publish_worker(qpath, specs, marker_path):
    pools = {name: Pool(Path(spec[0]), spec[1], entitlement=spec[2])
             for name, spec in specs.items()}
    queue = GangQueue(qpath, pools)
    queue.submit('kill-job', [[('a', 2), ('b', 1)]])

    def checkpoint(phase):
        with open(marker_path, 'a', encoding='utf-8') as handle:
            handle.write(phase + '\n')
            handle.flush()
            os.fsync(handle.fileno())
        if phase == 'before_publish':
            os.kill(os.getpid(), signal.SIGKILL)

    queue.dispatch('kill-job', checkpoint=checkpoint)


if __name__ == '__main__':
    unittest.main()
