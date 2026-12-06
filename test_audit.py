"""Acceptance tests for incremental audit facets and offline PUT rehearsal.

Covers the full contract of :class:`PoolExport` / :class:`PoolMirror`:

* sealed facets include committed-but-unanswered writes and the two newest
  versions survive reopen;
* full and incremental paging is cursor-stable under reopen and WAL
  truncation, with one-key-per-page transfers;
* mirror ingestion conflicts leave prior progress untouched, and re-sent
  pages replay their original result across reopen;
* offline rehearsal reproduces the exact old/new decision sequences;
* a million-row facet pages inside a 128 MiB address budget;
* total ``wchar`` between the first seal and the completed delta stays
  below 1 MiB across every helper process.
"""

import json
import multiprocessing
import os
import resource
import sqlite3
import sys
import time
import unittest
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from reservations import CapacityExchange, Pool, PoolExport, PoolMirror, handler  # noqa: E402


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def serve(pool, gate=None):
    """Run a real loopback HTTP pool in this process (background thread)."""
    base = handler(pool)

    class GatedHandler(base):
        def do_PUT(self):
            if gate is not None and self.path == '/elastic-holds/float':
                status = pool.elastic_put('float')
                gate['enter'].set()
                deadline = time.monotonic() + 30
                while (not gate['release'].is_set()
                       and time.monotonic() < deadline):
                    time.sleep(0.01)
                self._reply(status)
                return
            super().do_PUT()

    class Server(ThreadingHTTPServer):
        allow_reuse_address = True
        daemon_threads = True

    server = Server(('127.0.0.1', 0), GatedHandler)
    thread = Thread(target=server.serve_forever,
                    kwargs={'poll_interval': 0.01}, daemon=True)
    thread.start()
    server._thread = thread
    return server


def stop_server(server):
    server.shutdown()
    server.server_close()
    server._thread.join(5)


def http(endpoint, method, path):
    conn = HTTPConnection(*endpoint, timeout=10)
    try:
        conn.request(method, path, headers={'Connection': 'close'})
        with conn.getresponse() as response:
            return response.status
    finally:
        conn.close()


def _child_server(pool_path, capacity, gate, ready):
    """Dedicated HTTP-pool process; float commits before the gate releases."""
    pool = Pool(pool_path, capacity)
    server = serve(pool, gate=gate)
    ready.put(server.server_address)
    try:
        gate['hold'].wait()
    finally:
        stop_server(server)


def _read_wchar():
    with open('/proc/%d/io' % os.getpid(), 'r', encoding='utf-8') as handle:
        for line in handle:
            if line.startswith('wchar:'):
                return int(line.split()[1])
    raise RuntimeError('wchar unavailable')


def drain_pages(export, base, target, limit):
    """Consume every page of one facet pair; return pages and all rows."""
    pages, rows, after = [], [], None
    while True:
        page = export.page(base, target, after=after, limit=limit)
        pages.append(page)
        rows.extend(page['rows'])
        if page['next'] is None:
            return pages, rows
        after = page['next']


# ---------------------------------------------------------------------------
# tests
# ---------------------------------------------------------------------------

class AuditScenarioTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        # Real HTTP pool: own entitlement 2 and two borrowed slots.
        self.pool_path = self.root / 'pool.db'
        self.lender_path = self.root / 'lender.db'
        self.exchange_path = self.root / 'exchange.db'
        self.pool = Pool(self.pool_path, 4, entitlement=2)
        lender = Pool(self.lender_path, 2, entitlement=2)
        exchange = CapacityExchange(
            self.exchange_path,
            {'main': self.pool, 'lender': lender})
        self.assertEqual(exchange.lend('loan-1', 'lender', 'main', 2),
                         'active')
        with sqlite3.connect(self.pool_path) as db:
            db.execute('PRAGMA journal_mode=WAL')

    def tearDown(self):
        self._temp.cleanup()

    def assertCleanWAL(self):
        wal = Path(str(self.pool_path) + '-wal')
        if wal.exists():
            self.assertLessEqual(wal.stat().st_size, 0)

    def test_full_audit_mirror_and_preview_scenario(self):
        endpoint_pool = serve(self.pool)
        endpoint = endpoint_pool.server_address
        try:
            # Initial committed state: shared (old), keep (managed), deny.
            self.assertEqual(http(endpoint, 'PUT', '/holds/shared'), 204)
            self.assertEqual(http(endpoint, 'PUT',
                                  '/workflow-holds/keep'), 204)
            self.assertEqual(http(endpoint, 'PUT',
                                  '/workflow-holds/deny'), 409)
            self.assertEqual(http(endpoint, 'PUT',
                                  '/workflow-holds/deny'), 409)

            export = PoolExport(self.pool)
            source = export.source
            # Own entitlement 2 is fully used; borrowed two slots leave two
            # total slots free; no elastic ticket is registered yet.
            header_v1 = export.seal()
            self.assertEqual(header_v1, (source, 1, 0, 2, 1024))

            # After seal one: release shared, let a normal transient occupy
            # and release, and withdraw a never-seen managed ticket.  The
            # unseen DELETE durably records a 'withdrawn' decision.
            self.assertEqual(http(endpoint, 'DELETE',
                                  '/holds/shared'), 204)
            self.assertEqual(http(endpoint, 'PUT',
                                  '/holds/transient'), 204)
            self.assertEqual(http(endpoint, 'DELETE',
                                  '/holds/transient'), 204)
            self.assertEqual(http(endpoint, 'DELETE',
                                  '/workflow-holds/unused'), 204)
        finally:
            stop_server(endpoint_pool)

        # --- float commits, then the HTTP process exits before answering ---
        gate = {
            'enter': multiprocessing.get_context('fork').Event(),
            'release': multiprocessing.get_context('fork').Event(),
            'hold': multiprocessing.get_context('fork').Event(),
        }
        ready = multiprocessing.get_context('fork').Queue()
        child = multiprocessing.get_context('fork').Process(
            target=_child_server,
            args=(str(self.pool_path), 4, gate, ready))
        child.start()
        child_endpoint = ready.get(timeout=15)
        conn = HTTPConnection(*child_endpoint, timeout=10)
        try:
            conn.request('PUT', '/elastic-holds/float',
                         headers={'Connection': 'close'})
            self.assertTrue(gate['enter'].wait(15))
            # The decision is committed while the client still waits.
            with sqlite3.connect(self.pool_path) as db:
                row = db.execute(
                    "SELECT decision FROM elastic_holds "
                    "WHERE ticket='float'").fetchone()
            self.assertEqual(row, ('admitted',))
        finally:
            conn.close()
            # The HTTP process exits before sending the float response.
            child.terminate()
            child.join(15)
            self.assertFalse(child.is_alive())
            ready.close()
            child.close()

        # Reopen the export: source is invariant and version increments.
        export = PoolExport(Pool(self.pool_path, 4))
        self.assertEqual(export.source, source)
        header_v2 = export.seal()
        # keep still occupies one normal slot; float is the only elastic
        # admission; the two borrowed slots keep the total margin at two.
        self.assertEqual(header_v2, (source, 2, 1, 2, 1023))

        # The v1->v2 delta has exactly shared, unused and float.
        delta_pages, delta_rows = drain_pages(export, 1, 2, limit=1)
        self.assertEqual(len(delta_pages), 3)
        self.assertTrue(all(len(p['rows']) == 1 for p in delta_pages))
        self.assertEqual(
            sorted((ns, ticket) for ns, ticket, _ in delta_rows),
            [('elastic-holds', 'float'),
             ('holds', 'shared'),
             ('workflow-holds', 'unused')])
        by_key = {(ns, ticket): decision
                  for ns, ticket, decision in delta_rows}
        self.assertIsNone(by_key[('holds', 'shared')])
        self.assertEqual(by_key[('workflow-holds', 'unused')], 'withdrawn')
        self.assertEqual(by_key[('elastic-holds', 'float')], 'admitted')
        # Ordering and cursor stability under identical re-reads.
        self.assertEqual(
            [(ns, ticket) for ns, ticket, _ in delta_rows],
            sorted((ns, ticket) for ns, ticket, _ in delta_rows))
        replayed = export.page(1, 2,
                               after=delta_pages[0]['next'], limit=1)
        self.assertEqual(replayed['rows'], delta_pages[1]['rows'])
        self.assertEqual(replayed['next'], delta_pages[1]['next'])

        # --- mirror: full image of v1 one page at a time --------------------
        mirror_path = self.root / 'mirror.db'
        mirror = PoolMirror(mirror_path)
        self.assertIsNone(mirror.preview([('workflow-holds', 'deny')]))
        full_pages, full_rows = drain_pages(export, None, 1, limit=1)
        # Sending the last page directly without the first page conflicts.
        self.assertEqual(mirror.ingest(full_pages[-1]), 'conflict')
        outcomes = [mirror.ingest(p) for p in full_pages[:-1]]
        self.assertTrue(all(o == 'partial' for o in outcomes))
        foreign = json.loads(json.dumps(full_pages[-1]))
        foreign['source'] = 'other-pool'
        foreign['target'] = dict(foreign['target'], source='other-pool')
        self.assertEqual(mirror.ingest(foreign), 'conflict')
        self.assertEqual(mirror.ingest(full_pages[-1]), 'active')
        self.assertEqual(
            sorted((ns, ticket) for ns, ticket, _ in full_rows),
            sorted((('holds', 'shared'),
                    ('workflow-holds', 'keep'),
                    ('workflow-holds', 'deny'))))

        # Old-image rehearsal: deny, fresh, try-one, fresh, try-two.
        actions = [
            ('workflow-holds', 'deny'),
            ('workflow-holds', 'fresh'),
            ('elastic-holds', 'try-one'),
            ('workflow-holds', 'fresh'),
            ('elastic-holds', 'try-two'),
        ]
        expected_old = (
            (409, 'replay'), (409, 'first'), (204, 'first'),
            (409, 'replay'), (204, 'first'))
        self.assertEqual(mirror.preview(actions), expected_old)
        # Rehearsal never mutates the complete image.
        self.assertEqual(mirror.preview(actions), expected_old)

        # --- restart the live HTTP pool, withdraw keep, truncate the WAL ----
        gate2 = {
            'enter': multiprocessing.get_context('fork').Event(),
            'release': multiprocessing.get_context('fork').Event(),
            'hold': multiprocessing.get_context('fork').Event(),
        }
        ready2 = multiprocessing.get_context('fork').Queue()
        child2 = multiprocessing.get_context('fork').Process(
            target=_child_server,
            args=(str(self.pool_path), 4, gate2, ready2))
        child2.start()
        endpoint2 = ready2.get(timeout=15)
        try:
            self.assertEqual(http(endpoint2, 'DELETE',
                                  '/workflow-holds/keep'), 204)
            with sqlite3.connect(self.pool_path) as db:
                db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        finally:
            gate2['hold'].set()
            child2.join(15)
            ready2.close()
            child2.close()
        self.assertCleanWAL()

        # Reopen both sides; the live withdrawal is newer than the image.
        export = PoolExport(Pool(self.pool_path, 4))
        mirror = PoolMirror(mirror_path)
        # The v1 final page still replays its original 'active' result.
        self.assertEqual(mirror.ingest(full_pages[-1]), 'active')
        # Move the mirror to v2 via the delta, one key per page.
        self.assertEqual(mirror.ingest(delta_pages[-1]), 'conflict')
        partial = [mirror.ingest(p) for p in delta_pages[:-1]]
        self.assertTrue(all(o == 'partial' for o in partial))
        self.assertEqual(mirror.ingest(delta_pages[-1]), 'active')

        # New image still replays keep's old 204 despite the live withdrawal.
        self.assertEqual(mirror.preview([('workflow-holds', 'keep')]),
                         ((204, 'replay'),))
        # New-margin rehearsal sequence.
        self.assertEqual(
            mirror.preview(actions),
            ((409, 'replay'), (204, 'first'), (204, 'first'),
             (204, 'replay'), (409, 'first')))


class MirrorConflictTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.pool = Pool(self.root / 'pool.db', 2)

    def tearDown(self):
        self._temp.cleanup()

    def test_conflict_rules_and_validation(self):
        export = PoolExport(self.pool)
        export.seal()
        mirror = PoolMirror(self.root / 'mirror.db')
        page = export.page(None, 1, limit=128)

        # Malformed pages are conflicts, not exceptions.
        for bad in (None, 1, [], {}, {'source': 'x'},
                    {**page, 'target': 'nope'},
                    {**page, 'rows': ((1, 2, 3),)}):
            self.assertEqual(mirror.ingest(bad), 'conflict')

        # A full transfer with a non-null after cannot start.
        self.assertEqual(
            mirror.ingest({**page, 'after': 'eyJhIjogMX0'}), 'conflict')
        self.assertEqual(mirror.ingest(page), 'active')

        # Producer-side parameter validation.
        with self.assertRaises(ValueError):
            export.page(None, 1, limit=0)
        with self.assertRaises(ValueError):
            export.page(None, 1, limit=129)
        with self.assertRaises(ValueError):
            export.page(1, 1)
        with self.assertRaises(ValueError):
            export.page(None, 99)
        with self.assertRaises(ValueError):
            export.page(1, 2, after='not-a-cursor')

        # Preview input validation.
        with self.assertRaises(ValueError):
            mirror.preview([('holds',)])
        with self.assertRaises(ValueError):
            mirror.preview([('Bad-NS', 'ticket')])
        with self.assertRaises(ValueError):
            mirror.preview([('holds', 'Bad Ticket')])
        with self.assertRaises(ValueError):
            mirror.preview([('holds', 'x')] * 1025)

    def test_holds_rejection_leaves_no_decision_and_elastic_registry(self):
        pool = Pool(self.root / 'small.db', 1)
        export = PoolExport(pool)
        export.seal()
        mirror = PoolMirror(self.root / 'small-mirror.db')
        pages, _ = drain_pages(export, None, 1, limit=128)
        for page in pages[:-1]:
            self.assertEqual(mirror.ingest(page), 'partial')
        self.assertEqual(mirror.ingest(pages[-1]), 'active')
        self.assertEqual(
            mirror.preview([('holds', 'h1'), ('holds', 'h2'),
                            ('holds', 'h2')]),
            ((204, 'first'), (409, 'first'), (409, 'first')))
        # A mirror whose sealed header reports no elastic registry room.
        tiny = Pool(self.root / 'tiny.db', 1)
        export_tiny = PoolExport(tiny)
        export_tiny.seal()
        mirror_tiny = PoolMirror(self.root / 'tiny-mirror.db')
        pages, _ = drain_pages(export_tiny, None, 1, limit=128)
        for page in pages:
            mirror_tiny.ingest(page)
        with sqlite3.connect(mirror_tiny.path) as db:
            db.execute("UPDATE meta SET value=? WHERE key='elastic_left'",
                       (json.dumps(0),))
        self.assertEqual(
            mirror_tiny.preview([('elastic-holds', 'e1')]),
            ((409, 'registry_full'),))

    def test_replay_across_reopen_and_partial_progress_preserved(self):
        export = PoolExport(self.pool)
        export.seal()
        self.pool.reserve('a')
        self.pool.reserve('b')
        export.seal()
        mirror_path = self.root / 'mirror.db'
        mirror = PoolMirror(mirror_path)
        pages, _ = drain_pages(export, None, 2, limit=1)
        # Two rows, one per page: first partial, final page active.
        first, final = pages[0], pages[-1]
        self.assertEqual(mirror.ingest(first), 'partial')
        # Re-sending the confirmed page replays 'partial'.
        self.assertEqual(mirror.ingest(first), 'partial')
        rogue = json.loads(json.dumps(final))
        rogue['source'] = 'foreign'
        rogue['target'] = dict(rogue['target'], source='foreign')
        self.assertEqual(mirror.ingest(rogue), 'conflict')
        del mirror
        mirror = PoolMirror(mirror_path)
        # Reopen preserves staged progress and the partial replay.
        self.assertEqual(mirror.ingest(first), 'partial')
        self.assertEqual(mirror.ingest(final), 'active')
        self.assertEqual(mirror.ingest(final), 'active')
        # A delta whose base is the now-active image version is accepted.
        self.pool.reserve('c')
        export.seal()
        delta_pages, _ = drain_pages(export, 2, 3, limit=1)
        for page in delta_pages[:-1]:
            self.assertEqual(mirror.ingest(page), 'partial')
        self.assertEqual(mirror.ingest(delta_pages[-1]), 'active')

    def test_tombstone_delta_deletes_image_key_in_every_namespace(self):
        pool = Pool(self.root / 'p.db', 6)
        pool.reserve('h1')
        pool.reserve('h2')
        pool.workflow_put('w1')
        pool.elastic_put('e1')
        export = PoolExport(pool)
        export.seal()
        mirror = PoolMirror(self.root / 'mirror.db')
        full_pages, _ = drain_pages(export, None, 1, limit=2)
        for page in full_pages[:-1]:
            self.assertEqual(mirror.ingest(page), 'partial')
        self.assertEqual(mirror.ingest(full_pages[-1]), 'active')

        # Mutate every namespace, including a full-row hold deletion and an
        # elastic admission withdrawn into a different decision.
        pool.release('h1')
        pool.workflow_delete('w1')
        pool.elastic_delete('e1')
        pool.workflow_put('w2')
        export.seal()
        delta_pages, delta_rows = drain_pages(export, 1, 2, limit=1)
        self.assertIn(('holds', 'h1', None), delta_rows)
        for page in delta_pages[:-1]:
            self.assertEqual(mirror.ingest(page), 'partial')
        self.assertEqual(mirror.ingest(delta_pages[-1]), 'active')

        # The committed image must equal the target facet exactly.
        with sqlite3.connect(mirror.path) as db:
            image = sorted(db.execute(
                'SELECT namespace, ticket, decision FROM image'))
        with sqlite3.connect(
                str(self.root / 'p.db.audit/facet-2.db')) as db:
            facet = sorted(db.execute(
                'SELECT namespace, ticket, decision FROM rows'))
        self.assertEqual(image, facet)
        self.assertNotIn(('holds', 'h1', 'admitted'), image)
        self.assertIn(('elastic-holds', 'e1', 'withdrawn'), image)

    def test_full_page_carrying_tombstone_is_conflict(self):
        export = PoolExport(self.pool)
        export.seal()
        mirror = PoolMirror(self.root / 'mirror.db')
        page = export.page(None, 1, limit=128)
        forged = json.loads(json.dumps(page))
        forged['rows'] = (('holds', 'ghost', None),)
        self.assertEqual(mirror.ingest(forged), 'conflict')
        # No transfer was opened by the rejected page.
        self.assertIsNone(mirror.preview([('holds', 'x')]))


def _million_fill(args):
    pool_path, total = args
    resource.setrlimit(resource.RLIMIT_AS, (128 * 1024 * 1024,
                                           128 * 1024 * 1024))
    pool = Pool(pool_path, 2_000_000)
    with pool._db() as db, db:
        db.execute('BEGIN IMMEDIATE')
        # Chunked inserts keep the resident set flat under the 128 MiB cap.
        for start in range(0, total, 10000):
            batch = [('t%07d' % i,)
                     for i in range(start, min(start + 10000, total))]
            db.executemany('INSERT INTO holds VALUES (?)', batch)
    os._exit(0)


def _million_seal_and_page(args):
    pool_path, result_path = args
    resource.setrlimit(resource.RLIMIT_AS, (128 * 1024 * 1024,
                                           128 * 1024 * 1024))
    pool = Pool(pool_path, 2_000_000)
    export = PoolExport(pool)
    header = export.seal()
    count = 0
    after = None
    while True:
        page = export.page(None, header[1], after=after, limit=128)
        count += len(page['rows'])
        if page['next'] is None:
            break
        after = page['next']
    # Hand the small result back through a file (not a multiprocessing queue
    # whose feeder-thread cleanup would allocate under the tight rlimit) and
    # exit immediately so interpreter shutdown never trips MemoryError.
    with open(result_path, 'w', encoding='utf-8') as handle:
        json.dump({'header': header, 'count': count}, handle)
    os._exit(0)


class MillionRowTests(unittest.TestCase):
    def test_million_row_facet_pages_under_memory_limit_across_reopen(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            pool_path = root / 'big.db'
            result_path = root / 'result.json'
            # spawn gives the constrained workers a pristine address space,
            # exactly like reopening the pool from a fresh service process.
            ctx = multiprocessing.get_context('spawn')
            fill = ctx.Process(target=_million_fill,
                               args=((str(pool_path), 1_000_000),))
            fill.start()
            fill.join(180)
            self.assertEqual(fill.exitcode, 0)
            fill.close()

            worker = ctx.Process(
                target=_million_seal_and_page,
                args=((str(pool_path), str(result_path)),))
            worker.start()
            worker.join(300)
            self.assertEqual(worker.exitcode, 0)
            worker.close()
            with open(result_path, encoding='utf-8') as handle:
                outcome = json.load(handle)
            self.assertEqual(outcome['header'][1], 1)
            self.assertEqual(outcome['count'], 1_000_000)


class WriteBudgetTests(unittest.TestCase):
    def test_wchar_budget_between_seals_is_under_one_mib(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            pool_path = root / 'pool.db'
            pool = Pool(pool_path, 4, entitlement=2)
            lender = Pool(root / 'lender.db', 2, entitlement=2)
            CapacityExchange(root / 'exchange.db',
                             {'main': pool, 'lender': lender}).lend(
                'loan', 'lender', 'main', 2)
            with sqlite3.connect(pool_path) as db:
                db.execute('PRAGMA journal_mode=WAL')
            server = serve(pool)
            endpoint = server.server_address
            try:
                http(endpoint, 'PUT', '/holds/shared')
                http(endpoint, 'PUT', '/workflow-holds/keep')
                http(endpoint, 'PUT', '/workflow-holds/deny')
                export = PoolExport(pool)
                export.seal()
            finally:
                stop_server(server)

            start = _read_wchar()

            def child_work(queue):
                before = _read_wchar()
                local = PoolExport(Pool(pool_path, 4))
                Pool(pool_path, 4).release('shared')
                local.seal()
                _pages, rows = drain_pages(local, 1, 2, limit=128)
                queue.put((_read_wchar() - before,
                           [(ns, ticket) for ns, ticket, _ in rows]))

            ctx = multiprocessing.get_context('fork')
            queue = ctx.Queue()
            worker = ctx.Process(target=child_work, args=(queue,))
            worker.start()
            child_delta, keys = queue.get(timeout=60)
            worker.join(30)
            worker.close()
            queue.close()
            parent_delta = _read_wchar() - start
            self.assertEqual(keys, [('holds', 'shared')])
            self.assertLess(parent_delta + child_delta, 1024 * 1024,
                            (parent_delta, child_delta))


if __name__ == '__main__':
    unittest.main(verbosity=2)
