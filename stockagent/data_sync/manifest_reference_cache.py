"""Disposable, signature-bound manifest references for the original GC owner.

The caller still enumerates and stats the complete live namespace while holding
its original publication owner. This cache saves repeated JSON validation only;
it cannot establish absence, current heads, pins, process use or unlink permission.
"""
from __future__ import annotations

import hashlib
from concurrent.futures import FIRST_COMPLETED, wait
import itertools
import json
import os
from pathlib import Path
import shutil
import sqlite3
import stat

from stockagent.data_sync.desync_snapshots import SnapshotError, _safe_relative_path

CONTRACT = 'stockagent.manifest_reference_cache.v1'
MAX_ENTRY_BYTES = 16 * 1024**2
MAX_DATABASE_BYTES = 512 * 1024**2


def iter_manifest_signatures(cold, pool, *, workers, batch_size):
    """Enumerate/stat bounded directory chunks on the original worker pool.

    Directory latency must not leave all metadata workers idle while a single
    main thread enumerates the HDD. At most one future advances each iterator.
    Closing waits for its original pending I/O before releasing any iterator.
    """
    def directory_rows(dataset):
        if not dataset.is_dir(follow_symlinks=False):
            raise SnapshotError('unexpected cold manifest namespace member')
        with os.scandir(dataset.path) as entries:
            for entry in entries:
                if not entry.name.endswith('.json'):
                    continue
                info = entry.stat(follow_symlinks=False)
                if not stat.S_ISREG(info.st_mode):
                    raise SnapshotError('cold manifest is not a regular file')
                yield Path(entry.path), (info.st_dev, info.st_ino, info.st_size,
                                         info.st_mtime_ns, info.st_ctime_ns)

    def take(iterator):
        return tuple(itertools.islice(iterator, batch_size))

    with os.scandir(Path(cold)/'manifests') as datasets:
        pending = {}
        def submit_directory():
            dataset = next(datasets, None)
            if dataset is not None:
                rows = directory_rows(dataset)
                pending[pool.submit(take, rows)] = rows
        try:
            for _ in range(workers):
                submit_directory()
            while pending:
                completed = wait(pending, return_when=FIRST_COMPLETED)[0]
                for future in completed:
                    rows = pending.pop(future)
                    try:
                        batch = future.result()
                    except BaseException:
                        rows.close()
                        raise
                    if len(batch) == batch_size:
                        pending[pool.submit(take, rows)] = rows
                    else:
                        rows.close()
                        submit_directory()
                    yield batch
        finally:
            for future in pending:
                future.cancel()
            if pending:
                wait(pending)
            for rows in pending.values():
                rows.close()


class ManifestReferenceCache:
    """One bounded SQLite file per cold authority, under its existing owner."""

    def __init__(self, root: Path, cold: Path, validator: str, *, reserve_bytes=0, read_only=False):
        self.db = None
        self.hits = self.misses = self.stored = 0
        if type(reserve_bytes) is not int or reserve_bytes < 0:
            raise ValueError('invalid reference cache reserve')
        self.root, self.cold = Path(root).absolute(), Path(cold).absolute()
        self.validator, self.reserve_bytes = validator, reserve_bytes
        if (self.root.parent.resolve(strict=True) != self.root.parent
                or self.cold.resolve(strict=True) != self.cold):
            raise ValueError('reference cache authority is redirected')
        self.writable = not read_only and shutil.disk_usage(self.root.parent).free > reserve_bytes
        if self.writable:
            self.root.mkdir(mode=0o700, exist_ok=True)
        info = self.root.lstat()
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_mode & 0o077 or self.root.resolve(strict=True) != self.root):
            raise ValueError('reference cache is not an owned private directory')
        self.root_identity = (info.st_dev, info.st_ino)
        cold_info = self.cold.stat()
        self.cold_identity = (cold_info.st_dev, cold_info.st_ino)
        key = hashlib.sha256(str(self.cold).encode()).hexdigest()
        self.path = self.root/(key+'.sqlite3')
        access = os.O_RDWR | os.O_CREAT if self.writable else os.O_RDONLY
        fd = os.open(self.path, access | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
        try:
            opened = os.fstat(fd)
            if (not stat.S_ISREG(opened.st_mode) or opened.st_uid != os.geteuid()
                    or opened.st_mode & 0o077 or opened.st_nlink != 1
                    or opened.st_size > MAX_DATABASE_BYTES):
                raise ValueError('reference cache database is not bounded private metadata')
            self.file_identity = (opened.st_dev, opened.st_ino)
            self.db = (sqlite3.connect(self.path, timeout=0) if self.writable else
                       sqlite3.connect(self.path.as_uri()+'?mode=ro', uri=True, timeout=0))
            self._guard()
            if self.writable:
                self.db.execute('PRAGMA synchronous=NORMAL')
                page_size = self.db.execute('PRAGMA page_size').fetchone()[0]
                self.db.execute(f'PRAGMA max_page_count={MAX_DATABASE_BYTES//page_size}')
                self.db.execute('CREATE TABLE IF NOT EXISTS manifest_refs '
                                '(relative TEXT PRIMARY KEY, payload BLOB NOT NULL, checksum TEXT NOT NULL)')
        except BaseException:
            if self.db is not None:
                self.db.close()
                self.db = None
            raise
        finally:
            os.close(fd)

    def _guard(self):
        root, database = self.root.lstat(), self.path.lstat()
        if ((root.st_dev, root.st_ino) != self.root_identity or not stat.S_ISDIR(root.st_mode)
                or root.st_uid != os.geteuid() or root.st_mode & 0o077
                or (database.st_dev, database.st_ino) != self.file_identity
                or not stat.S_ISREG(database.st_mode) or database.st_uid != os.geteuid()
                or database.st_mode & 0o077 or database.st_nlink != 1):
            raise ValueError('reference cache identity changed')

    def _binding(self, relative, signature):
        return {'cold_root':str(self.cold), 'cold_identity':list(self.cold_identity),
                'relative':relative, 'signature':list(signature), 'validator':self.validator}

    def suggested_owners(self, member):
        """Positive lookup hints only. The caller must open each candidate's current D manifest."""
        self._guard()
        needle = json.dumps(member, ensure_ascii=False).encode()
        return [row[0] for row in self.db.execute(
            'SELECT relative FROM manifest_refs WHERE instr(payload,?)>0 LIMIT 32', (needle,))]

    def get(self, relative, signature):
        try:
            self._guard()
            row = self.db.execute('SELECT payload, checksum FROM manifest_refs '
                                  'WHERE relative=? AND length(payload)<=?',
                                  (relative, MAX_ENTRY_BYTES)).fetchone()
            if row is not None:
                raw, checksum = row
                if not isinstance(raw, bytes) or hashlib.sha256(raw).hexdigest() != checksum:
                    raise ValueError('reference cache checksum differs')
                value = json.loads(raw)
                if not isinstance(value, dict):
                    raise ValueError('reference cache record is not a mapping')
                refs = value.get('references')
                if (value.get('contract') != CONTRACT
                        or value.get('binding') != self._binding(relative, signature)
                        or value.get('snapshot_id') != Path(relative).stem
                        or not isinstance(refs, list) or not refs
                        or not all(isinstance(ref, str) and ref.startswith('objects/') for ref in refs)
                        or len(set(refs)) != len(refs)):
                    raise ValueError('reference cache binding differs')
                for ref in refs:
                    _safe_relative_path(ref, 'cached manifest reference')
                self.hits += 1
                return set(refs)
        except (OSError, ValueError, TypeError, KeyError, SnapshotError, sqlite3.Error, RecursionError):
            pass  # A miss always returns to the complete source validator.
        self.misses += 1
        return None

    def put(self, relative, signature, snapshot_id, references):
        if not self.writable:
            return
        try:
            self._guard()
            if shutil.disk_usage(self.root).free <= self.reserve_bytes:
                return
            value = {'contract':CONTRACT, 'binding':self._binding(relative, signature),
                     'snapshot_id':snapshot_id, 'references':sorted(references)}
            raw = json.dumps(value, sort_keys=True, separators=(',', ':')).encode()
            if len(raw) > MAX_ENTRY_BYTES:
                return  # Oversized metadata retains its original full-read path.
            self.db.execute('INSERT OR REPLACE INTO manifest_refs VALUES (?, ?, ?)',
                            (relative, raw, hashlib.sha256(raw).hexdigest()))
            self.stored += 1
        except (OSError, ValueError, TypeError, sqlite3.Error):
            pass  # Cache write failures do not invalidate freshly read source data.

    def close(self):
        if self.db is not None:
            try:
                self.db.commit()
            except sqlite3.Error:
                pass
            finally:
                self.db.close()
                self.db = None
