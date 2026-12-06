"""Incremental audit facets and offline PUT rehearsal for resource pools.

The audit layer never writes to the live pool file: every sealed facet is a
separate, immutable SQLite snapshot under a ``<pool>.audit`` directory.  Only
the two newest facets are retained, so reopening a pool can page both the
current and the immediately preceding version.

:class:`PoolMirror` is the offline receiver of trusted audit pages.  It keeps
one complete facet image plus the staged, not-yet-confirmed transfer state,
and :meth:`PoolMirror.preview` simulates ordered ``PUT`` work against that
complete image without writing anything back to the live pool.

Everything here uses the Python 3.9+ standard library only.
"""

import base64
import hashlib
import json
import os
import re
import sqlite3
import threading
import uuid
from contextlib import closing

TICKET = re.compile(r'[a-z][a-z0-9-]{0,63}')

NAMESPACES = ('holds', 'workflow-holds', 'elastic-holds')
_NAMESPACE_SET = frozenset(NAMESPACES)
_DECISION_SET = frozenset(('admitted', 'rejected', 'withdrawn'))

# At least a million facet rows must page within a 128 MiB address budget:
# keep SQLite's own page cache small and always stream rows through cursors.
_CACHE = '-2048'  # negative => kibibytes, 2 MiB per connection.
_PAGE_LIMIT = 128
_MAX_ACTIONS = 1024
_ELASTIC_REGISTRY = 1024

# Live-pool tables exposed in facets, in facet namespace order.
_SOURCES = (
    ('holds', 'holds'),
    ('workflow-holds', 'workflow_holds'),
    ('elastic-holds', 'elastic_holds'),
)


def _connect(path, *, uri=False, read_only=False):
    if read_only:
        target = path if uri else 'file:%s?mode=ro' % path
        db = sqlite3.connect(target, uri=True)
    else:
        db = sqlite3.connect(path, uri=uri)
    db.execute('PRAGMA cache_size=%s' % _CACHE)
    db.execute('PRAGMA temp_store=MEMORY')
    return db


def _audit_root(pool_path):
    return os.path.abspath(os.fspath(pool_path)) + '.audit'


def _snapshot_path(root, version):
    return os.path.join(root, 'facet-%d.db' % version)


def _encode_cursor(target_version, namespace, ticket):
    raw = '%d\x1f%s\x1f%s' % (target_version, namespace, ticket)
    token = base64.urlsafe_b64encode(raw.encode('utf-8')).rstrip(b'=')
    return token.decode('ascii')


def _decode_cursor(token):
    if not isinstance(token, str) or not token:
        raise ValueError('invalid page cursor')
    try:
        padded = token + '=' * (-len(token) % 4)
        raw = base64.urlsafe_b64decode(padded.encode('ascii')).decode('utf-8')
    except (ValueError, UnicodeDecodeError):
        raise ValueError('invalid page cursor') from None
    parts = raw.split('\x1f')
    if len(parts) != 3:
        raise ValueError('invalid page cursor')
    version_text, namespace, ticket = parts
    if namespace not in _NAMESPACE_SET or not _valid_ticket(ticket):
        raise ValueError('invalid page cursor')
    try:
        return int(version_text), namespace, ticket
    except ValueError:
        raise ValueError('invalid page cursor') from None


def _valid_ticket(ticket):
    return isinstance(ticket, str) and TICKET.fullmatch(ticket) is not None


def _checksum(page):
    blob = (
        '\x1e'.join((
            page['source'],
            '' if page['base'] is None else str(page['base']),
            str(page['target']['version']),
            '' if page['after'] is None else page['after'],
            '' if page['next'] is None else page['next'],
        ))
        + '\x1d'
        + '\x1d'.join('%s\x1f%s\x1f%s' % (ns, ticket,
                                          '' if decision is None else decision)
                      for ns, ticket, decision in page['rows'])
    )
    return hashlib.sha256(blob.encode('utf-8')).hexdigest()


# ---------------------------------------------------------------------------
# Producer side: sealed facets of a live pool
# ---------------------------------------------------------------------------

class PoolExport:
    """Seal immutable audit facets of one pool object.

    The pool file keeps its exact schema and journal behaviour.  All audit
    state (stable identity, facet index and snapshot files) lives in the
    sibling ``<pool>.audit`` directory and is shared between processes that
    reopen the same pool file.
    """

    def __init__(self, pool):
        self._pool_path = os.path.abspath(os.fspath(pool.path))
        self._root = _audit_root(self._pool_path)
        os.makedirs(self._root, exist_ok=True)
        self._lock = threading.Lock()
        with self._index() as db, db:
            db.execute(
                'CREATE TABLE IF NOT EXISTS meta ('
                'key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID')
            db.execute(
                'CREATE TABLE IF NOT EXISTS facets ('
                'version INTEGER PRIMARY KEY, source TEXT NOT NULL, '
                'normal_free INTEGER NOT NULL, total_free INTEGER NOT NULL, '
                'elastic_left INTEGER NOT NULL) WITHOUT ROWID')
            row = db.execute(
                "SELECT value FROM meta WHERE key='source'").fetchone()
            if row is None:
                source = uuid.uuid4().hex
                db.execute('INSERT INTO meta(key, value) VALUES (?, ?)',
                           ('source', source))
            else:
                source = row[0]
        self.source = source

    def _index(self, *, read_only=False):
        return closing(_connect(os.path.join(self._root, 'index.db'),
                                read_only=read_only))

    # -- sealing ------------------------------------------------------------

    def seal(self):
        """Snapshot the current committed state; return the new facet header.

        The header tuple is ``(source, version, normal_free, total_free,
        elastic_left)``.  A single read transaction over the live pool
        supplies the whole facet, so committed-but-unanswered writes are
        included and workers are never reclaimed.
        """
        with self._lock:
            with self._index() as index, index:
                index.execute('BEGIN IMMEDIATE')
                version = int(index.execute(
                    'SELECT COALESCE(MAX(version), 0) FROM facets'
                ).fetchone()[0]) + 1
                source = index.execute(
                    "SELECT value FROM meta WHERE key='source'").fetchone()[0]
                with closing(_connect(self._pool_path)) as live:
                    live.execute('BEGIN')
                    try:
                        normal_free, total_free, elastic_left = \
                            self._read_margins(live)
                        snap_path = _snapshot_path(self._root, version)
                        tmp_path = snap_path + '.new'
                        try:
                            os.unlink(tmp_path)
                        except FileNotFoundError:
                            pass
                        with closing(_connect(tmp_path)) as snap:
                            snap.execute('PRAGMA journal_mode=DELETE')
                            snap.execute('PRAGMA synchronous=FULL')
                            snap.execute(
                                'CREATE TABLE rows ('
                                'namespace TEXT NOT NULL, ticket TEXT NOT NULL, '
                                'decision TEXT NOT NULL, '
                                'PRIMARY KEY (namespace, ticket)) WITHOUT ROWID')
                            self._copy_rows(live, snap)
                            snap.commit()
                        os.replace(tmp_path, snap_path)
                        index.execute(
                            'INSERT INTO facets(version, source, normal_free, '
                            'total_free, elastic_left) VALUES (?, ?, ?, ?, ?)',
                            (version, source, normal_free, total_free,
                             elastic_left))
                        self._prune(index, version)
                        index.commit()
                    finally:
                        live.rollback()
        return (source, version, normal_free, total_free, elastic_left)

    def _read_margins(self, db):
        """Margins from real occupancy, entitlements and the head floor."""
        capacity = db.execute(
            'SELECT slots FROM capacity').fetchone()[0]
        entitlement = db.execute(
            'SELECT entitlement FROM pool_config').fetchone()[0]
        lent = db.execute(
            "SELECT COALESCE(SUM(units - progress), 0) FROM capacity_ledger "
            "WHERE direction='out' AND state IN ('active','draining')"
        ).fetchone()[0]
        active = db.execute(
            "SELECT COALESCE(SUM(available), 0) FROM capacity_ledger "
            "WHERE direction='in'").fetchone()[0]
        own = entitlement - lent
        allowed = min(capacity, own + active)
        normal_used = db.execute(
            'SELECT (SELECT COUNT(*) FROM holds) + '
            "(SELECT COUNT(*) FROM workflow_holds "
            "WHERE decision='admitted') + "
            'COALESCE((SELECT SUM(slots) FROM gang_holds), 0)'
        ).fetchone()[0]
        elastic_used = db.execute(
            "SELECT COUNT(*) FROM elastic_holds "
            "WHERE decision='admitted'").fetchone()[0]
        used = normal_used + elastic_used
        normal_free = max(0, own - normal_used)
        total_free = max(0, allowed - used)
        floor_row = db.execute(
            'SELECT need FROM gang_floor WHERE id=1').fetchone()
        if floor_row is not None:
            need = int(floor_row[0])
            normal_free -= min(need, normal_free)
            total_free -= min(need, total_free)
        registered = db.execute(
            'SELECT COUNT(*) FROM elastic_holds').fetchone()[0]
        elastic_left = max(0, _ELASTIC_REGISTRY - registered)
        return normal_free, total_free, elastic_left

    def _copy_rows(self, live, snap):
        """Stream all three namespaces through one server-side cursor."""
        parts, params = [], []
        for namespace, table in _SOURCES:
            if table == 'holds':
                parts.append(
                    "SELECT ? AS namespace, ticket, 'admitted' AS decision "
                    'FROM holds')
            else:
                parts.append(
                    'SELECT ? AS namespace, ticket, decision FROM %s' % table)
            params.append(namespace)
        cursor = live.execute(
            ' UNION ALL '.join(parts) + ' ORDER BY 1, 2', params)
        batch = []
        while True:
            chunk = cursor.fetchmany(1024)
            if not chunk:
                break
            batch.extend(chunk)
            if len(batch) >= 8192:
                snap.executemany(
                    'INSERT OR REPLACE INTO rows(namespace, ticket, decision) '
                    'VALUES (?, ?, ?)', batch)
                batch.clear()
        if batch:
            snap.executemany(
                'INSERT OR REPLACE INTO rows(namespace, ticket, decision) '
                'VALUES (?, ?, ?)', batch)

    def _prune(self, index, current_version):
        # Keep the current and the immediately preceding version only.
        stale_rows = index.execute(
            'SELECT version FROM facets WHERE version < ? ORDER BY version',
            (current_version - 1,)).fetchall()
        for (version,) in stale_rows:
            index.execute('DELETE FROM facets WHERE version=?', (version,))
            try:
                os.unlink(_snapshot_path(self._root, version))
            except FileNotFoundError:
                pass

    # -- paging -------------------------------------------------------------

    def page(self, base, target, after=None, limit=128):
        """Read one page of facet ``target`` as a full image or delta."""
        if type(limit) is not int or not 1 <= limit <= _PAGE_LIMIT:
            raise ValueError('invalid page limit')
        if type(target) is not int or target < 1:
            raise ValueError('invalid target version')
        if base is not None and (type(base) is not int or base < 1
                                 or base >= target):
            raise ValueError('invalid base version')
        if after is not None and not isinstance(after, str):
            raise ValueError('invalid page cursor')
        with self._index(read_only=True) as index:
            header_row = index.execute(
                'SELECT source, normal_free, total_free, elastic_left '
                'FROM facets WHERE version=?', (target,)).fetchone()
            if header_row is None:
                raise ValueError('unknown target version')
            if base is not None and index.execute(
                    'SELECT 1 FROM facets WHERE version=?',
                    (base,)).fetchone() is None:
                raise ValueError('unknown base version')
        target_path = _snapshot_path(self._root, target)
        if not os.path.exists(target_path):
            raise ValueError('missing facet snapshot')
        cursor_namespace = cursor_ticket = None
        if after is not None:
            cursor_version, cursor_namespace, cursor_ticket = \
                _decode_cursor(after)
            if cursor_version != target:
                raise ValueError('cursor does not belong to target facet')
        target_header = {
            'source': header_row[0],
            'version': target,
            'normal_free': header_row[1],
            'total_free': header_row[2],
            'elastic_left': header_row[3],
        }
        if base is None:
            rows = self._full_scan(target_path, cursor_namespace,
                                   cursor_ticket, limit + 1)
        else:
            base_path = _snapshot_path(self._root, base)
            if not os.path.exists(base_path):
                raise ValueError('missing base snapshot')
            rows = self._diff_scan(base_path, target_path,
                                   cursor_namespace, cursor_ticket,
                                   limit + 1)
        page_rows = [tuple(row) for row in rows[:limit]]
        if len(rows) > limit:
            last_ns, last_ticket = page_rows[-1][0], page_rows[-1][1]
            next_token = _encode_cursor(target, last_ns, last_ticket)
        else:
            next_token = None
        return {
            'source': header_row[0],
            'base': base,
            'target': target_header,
            'after': after,
            'next': next_token,
            'rows': page_rows,
        }

    def _full_scan(self, target_path, namespace, ticket, fetch):
        with closing(_connect(target_path, read_only=True)) as db:
            if namespace is None:
                return db.execute(
                    'SELECT namespace, ticket, decision FROM rows '
                    'ORDER BY namespace, ticket LIMIT ?', (fetch,)).fetchall()
            return db.execute(
                'SELECT namespace, ticket, decision FROM rows '
                'WHERE (namespace, ticket) > (?, ?) '
                'ORDER BY namespace, ticket LIMIT ?',
                (namespace, ticket, fetch)).fetchall()

    def _diff_scan(self, base_path, target_path, namespace, ticket, fetch):
        base_uri = 'file:%s?mode=ro' % base_path
        target_uri = 'file:%s?mode=ro' % target_path
        with closing(_connect(target_uri, uri=True)) as db:
            db.execute('ATTACH ? AS base', (base_uri,))
            where = ''
            args = []
            if namespace is not None:
                where = 'WHERE (ns, ticket) > (?, ?) '
                args.extend((namespace, ticket))
            args.append(fetch)
            # Full outer join reduced to net changes:
            #   key only in target, or changed decision -> target decision
            #   key only in base                       -> NULL (delete)
            #   unchanged keys are emitted by neither branch.
            return db.execute(
                'SELECT ns, ticket, decision FROM ('
                'SELECT t.namespace AS ns, t.ticket AS ticket, '
                't.decision AS decision '
                'FROM rows t LEFT JOIN base.rows b '
                'ON b.namespace = t.namespace AND b.ticket = t.ticket '
                'WHERE b.ticket IS NULL OR b.decision != t.decision '
                'UNION ALL '
                'SELECT b.namespace, b.ticket, NULL '
                'FROM base.rows b LEFT JOIN rows t '
                'ON t.namespace = b.namespace AND t.ticket = b.ticket '
                'WHERE t.ticket IS NULL'
                ') ' + where + 'ORDER BY ns, ticket LIMIT ?',
                args).fetchall()


# ---------------------------------------------------------------------------
# Consumer side: trusted page ingestion and offline rehearsal
# ---------------------------------------------------------------------------

class PoolMirror:
    """Offline receiver of trusted audit pages plus PUT rehearsal."""

    def __init__(self, path):
        try:
            path_text = os.fspath(path)
        except TypeError:
            raise ValueError('invalid mirror path') from None
        if not isinstance(path_text, str):
            raise ValueError('invalid mirror path')
        parent = os.path.dirname(os.path.abspath(path_text))
        if not os.path.isdir(parent):
            raise ValueError('mirror directory does not exist')
        self.path = os.path.abspath(path_text)
        with self._db() as db, db:
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('PRAGMA synchronous=NORMAL')
            db.execute(
                'CREATE TABLE IF NOT EXISTS image ('
                'namespace TEXT NOT NULL, ticket TEXT NOT NULL, '
                'decision TEXT NOT NULL, '
                'PRIMARY KEY (namespace, ticket)) WITHOUT ROWID')
            db.execute(
                'CREATE TABLE IF NOT EXISTS staging ('
                'namespace TEXT NOT NULL, ticket TEXT NOT NULL, '
                'decision TEXT, '
                'PRIMARY KEY (namespace, ticket)) WITHOUT ROWID')
            db.execute(
                'CREATE TABLE IF NOT EXISTS replay ('
                'identity TEXT PRIMARY KEY, checksum TEXT NOT NULL, '
                'result TEXT NOT NULL) WITHOUT ROWID')
            db.execute(
                'CREATE TABLE IF NOT EXISTS meta ('
                'key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID')

    def _db(self):
        return closing(_connect(self.path))

    # -- ingestion ----------------------------------------------------------

    def ingest(self, page):
        """Apply one trusted page.

        Returns ``partial`` while a transfer is still open, ``active`` once a
        full image or delta becomes the current image, or ``conflict`` when
        the page cannot be applied.  Conflicts never mutate the stored image
        or already-acknowledged transfer progress.  Re-sending the most
        recently confirmed page (including a final page, across reopen)
        replays its original result.
        """
        parsed = self._parse(page)
        if parsed is None:
            return 'conflict'
        source, base, target_version, after, rows, checksum = parsed
        identity = '%s\x1f%s\x1f%s\x1f%s' % (
            source, '' if base is None else base, target_version,
            '' if after is None else after)
        with self._db() as db, db:
            db.execute('BEGIN IMMEDIATE')
            replayed = db.execute(
                'SELECT checksum, result FROM replay WHERE identity=?',
                (identity,)).fetchone()
            if replayed is not None:
                db.rollback()
                if replayed[0] != checksum:
                    return 'conflict'
                return replayed[1]
            result = self._apply(db, page, source, base, target_version,
                                 after, rows)
            if result == 'conflict':
                db.rollback()
                return 'conflict'
            db.execute(
                'INSERT INTO replay(identity, checksum, result) '
                'VALUES (?, ?, ?)', (identity, checksum, result))
            db.commit()
            return result

    def _parse(self, page):
        if not isinstance(page, dict):
            return None
        try:
            source = page['source']
            base = page['base']
            target = page['target']
            after = page['after']
            next_token = page['next']
            rows = page['rows']
        except (KeyError, TypeError):
            return None
        if not isinstance(source, str) or not source:
            return None
        if base is not None and (type(base) is not int or base < 1):
            return None
        if not isinstance(target, dict):
            return None
        try:
            target_source = target['source']
            target_version = target['version']
            normal_free = target['normal_free']
            total_free = target['total_free']
            elastic_left = target['elastic_left']
        except (KeyError, TypeError):
            return None
        if target_source != source:
            return None
        if type(target_version) is not int or target_version < 1:
            return None
        if base is not None and base >= target_version:
            return None
        for value in (normal_free, total_free, elastic_left):
            if type(value) is not int or value < 0:
                return None
        if after is not None and not isinstance(after, str):
            return None
        if next_token is not None and not isinstance(next_token, str):
            return None
        if not isinstance(rows, (tuple, list)) or len(rows) > _PAGE_LIMIT:
            return None
        normalized = []
        for row in rows:
            if not isinstance(row, (tuple, list)) or len(row) != 3:
                return None
            namespace, ticket, decision = row
            if namespace not in _NAMESPACE_SET or not _valid_ticket(ticket):
                return None
            if decision is not None:
                if decision not in _DECISION_SET:
                    return None
                if namespace == 'holds' and decision != 'admitted':
                    return None
            normalized.append((namespace, ticket, decision))
        return (source, base, target_version, after,
                tuple(normalized), _checksum(page))

    def _apply(self, db, page, source, base, target_version, after, rows):
        transfer = self._read_meta(db, 'transfer')
        if transfer is None:
            if base is None:
                if after is not None:
                    # A full load must start with its very first page.
                    return 'conflict'
                image_source = self._read_meta(db, 'source')
                if image_source is not None and image_source != source:
                    return 'conflict'
            else:
                image_source = self._read_meta(db, 'source')
                image_version = self._read_int(db, 'image_version')
                if image_source is None or image_version is None:
                    # No complete image to delta from.
                    return 'conflict'
                if image_source != source or image_version != base:
                    return 'conflict'
                if after is not None:
                    return 'conflict'
            db.execute('DELETE FROM staging')
            transfer = {'source': source, 'base': base,
                        'target': target_version, 'after': ''}
            self._write_meta(db, 'transfer', transfer)
        else:
            if (transfer['source'] != source
                    or transfer['base'] != base
                    or transfer['target'] != target_version
                    or transfer['after'] != ('' if after is None else after)):
                return 'conflict'
        if transfer['base'] is None:
            # A full image never carries tombstones: every row is a decision.
            if any(decision is None for _ns, _ticket, decision in rows):
                return 'conflict'
        for namespace, ticket, decision in rows:
            # A NULL decision is a tombstone: keep it in staging as an
            # explicit NULL so _commit can delete the matching image key.
            db.execute(
                'INSERT INTO staging(namespace, ticket, decision) '
                'VALUES (?, ?, ?) ON CONFLICT(namespace, ticket) '
                'DO UPDATE SET decision=excluded.decision',
                (namespace, ticket, decision))
        if page['next'] is None:
            return self._commit(db, page, source, target_version)
        transfer['after'] = page['next']
        self._write_meta(db, 'transfer', transfer)
        return 'partial'

    def _commit(self, db, page, source, target_version):
        transfer = self._read_meta(db, 'transfer')
        if transfer['base'] is None:
            db.execute('DELETE FROM image')
            db.execute(
                'INSERT INTO image(namespace, ticket, decision) '
                'SELECT namespace, ticket, decision FROM staging')
        else:
            for namespace, ticket, decision in db.execute(
                    'SELECT namespace, ticket, decision FROM staging'):
                if decision is None:
                    db.execute(
                        'DELETE FROM image WHERE namespace=? AND ticket=?',
                        (namespace, ticket))
                else:
                    db.execute(
                        'INSERT INTO image(namespace, ticket, decision) '
                        'VALUES (?, ?, ?) ON CONFLICT(namespace, ticket) '
                        'DO UPDATE SET decision=excluded.decision',
                        (namespace, ticket, decision))
        db.execute('DELETE FROM staging')
        db.execute('DELETE FROM meta WHERE key=?', ('transfer',))
        target = page['target']
        self._write_meta(db, 'source', source)
        self._write_meta(db, 'image_version', target_version)
        self._write_meta(db, 'normal_free', int(target['normal_free']))
        self._write_meta(db, 'total_free', int(target['total_free']))
        self._write_meta(db, 'elastic_left', int(target['elastic_left']))
        return 'active'

    def _read_meta(self, db, key):
        row = db.execute('SELECT value FROM meta WHERE key=?',
                         (key,)).fetchone()
        if row is None:
            return None
        return json.loads(row[0])

    def _write_meta(self, db, key, value):
        db.execute(
            'INSERT INTO meta(key, value) VALUES (?, ?) '
            'ON CONFLICT(key) DO UPDATE SET value=excluded.value',
            (key, json.dumps(value, separators=(',', ':'))))

    def _read_int(self, db, key):
        row = db.execute('SELECT value FROM meta WHERE key=?',
                         (key,)).fetchone()
        return None if row is None else int(json.loads(row[0]))

    # -- offline rehearsal --------------------------------------------------

    def preview(self, actions):
        """Simulate ordered PUTs against the current complete image.

        Returns ``None`` until a full image exists.  Invalid inputs raise
        :class:`ValueError`.  Rehearsal never writes the image or the live
        pool: each call starts from the durable sealed margins, and image
        lookups stay inside SQLite so million-row images fit the memory
        budget.
        """
        try:
            items = list(actions)
        except TypeError:
            raise ValueError('invalid actions') from None
        if len(items) > _MAX_ACTIONS:
            raise ValueError('too many actions')
        parsed = []
        for item in items:
            if not isinstance(item, (tuple, list)) or len(item) != 2:
                raise ValueError('invalid action')
            namespace, ticket = item
            if namespace not in _NAMESPACE_SET or not _valid_ticket(ticket):
                raise ValueError('invalid action')
            parsed.append((namespace, ticket))
        with self._db() as db:
            if self._read_meta(db, 'source') is None:
                return None
            normal_free = self._read_int(db, 'normal_free')
            total_free = self._read_int(db, 'total_free')
            elastic_left = self._read_int(db, 'elastic_left')
            if normal_free is None:
                return None
            # Batch-local decisions live in a TEMP table: at most 1024 rows,
            # never the whole image.  TEMP changes roll back automatically.
            db.execute('DROP TABLE IF EXISTS temp.preview_local')
            db.execute(
                'CREATE TEMP TABLE preview_local ('
                'namespace TEXT NOT NULL, ticket TEXT NOT NULL, '
                'decision TEXT NOT NULL, '
                'PRIMARY KEY (namespace, ticket)) WITHOUT ROWID')
            results = []
            for namespace, ticket in parsed:
                row = db.execute(
                    'SELECT decision FROM preview_local '
                    'WHERE namespace=? AND ticket=?',
                    (namespace, ticket)).fetchone()
                if row is None:
                    row = db.execute(
                        'SELECT decision FROM image '
                        'WHERE namespace=? AND ticket=?',
                        (namespace, ticket)).fetchone()
                if row is not None:
                    results.append((self._status(row[0]), 'replay'))
                    continue
                if namespace == 'holds':
                    # Old /holds rejections leave no durable decision.
                    if normal_free >= 1 and total_free >= 1:
                        normal_free -= 1
                        total_free -= 1
                        db.execute(
                            'INSERT INTO preview_local VALUES (?, ?, ?)',
                            (namespace, ticket, 'admitted'))
                        results.append((204, 'first'))
                    else:
                        results.append((409, 'first'))
                    continue
                if namespace == 'workflow-holds':
                    if normal_free >= 1 and total_free >= 1:
                        normal_free -= 1
                        total_free -= 1
                        decision = 'admitted'
                        results.append((204, 'first'))
                    else:
                        decision = 'rejected'
                        results.append((409, 'first'))
                    db.execute(
                        'INSERT INTO preview_local VALUES (?, ?, ?)',
                        (namespace, ticket, decision))
                    continue
                # Elastic: admission and capacity rejection both consume one
                # registry slot; only admission consumes total capacity.
                if elastic_left <= 0:
                    results.append((409, 'registry_full'))
                    continue
                elastic_left -= 1
                if total_free >= 1:
                    total_free -= 1
                    decision = 'admitted'
                    results.append((204, 'first'))
                else:
                    decision = 'rejected'
                    results.append((409, 'first'))
                db.execute(
                    'INSERT INTO preview_local VALUES (?, ?, ?)',
                    (namespace, ticket, decision))
            db.rollback()
        return tuple(results)

    @staticmethod
    def _status(decision):
        if decision == 'admitted':
            return 204
        if decision == 'rejected':
            return 409
        return 410
