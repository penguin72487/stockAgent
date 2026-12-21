"""Local, disposable byte proofs for completed producer generations."""
from __future__ import annotations

from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
import hashlib
import json
import os
import re
import sqlite3
import stat
import struct
import subprocess

from stockagent.data_sync.desync_snapshots import SnapshotError

_REPO = Path(__file__).resolve().parents[2]
_BOOT = Path('/proc/sys/kernel/random/boot_id')
_APP_ID = 0x53535031
_HASH = re.compile(r'[0-9a-f]{64}\Z')
_PROOF_PAGE_ROWS = 512
_FOP = 'data_tw_index_derivatives_ticks'
_CAPTURES = 'shioaji_fop_captures'


def generation(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _encoded(generation_fields, mode):
    return struct.pack('<QQQqqH', *generation_fields, mode)


@dataclass(frozen=True, slots=True)
class SealedMember:
    path: Path
    sha256: str
    identity: tuple[int, int, int, int, int]
    mode: int


def _read_sealed(path: Path, *, maximum_bytes=None):
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    with os.fdopen(descriptor, 'rb') as stream:
        before = os.fstat(stream.fileno())
        if (not stat.S_ISREG(before.st_mode) or before.st_mode & 0o222
                or before.st_uid != os.geteuid() or before.st_nlink != 1):
            raise SnapshotError('producer seal requires an owned readonly regular file')
        raw = None
        if maximum_bytes is None:
            digest = hashlib.file_digest(stream, 'sha256').hexdigest()
        else:
            if not 0 < before.st_size <= maximum_bytes:
                raise SnapshotError('producer batch manifest exceeds its bound')
            raw = stream.read(before.st_size + 1)
            if len(raw) != before.st_size:
                raise SnapshotError('producer batch manifest bytes changed')
            digest = hashlib.sha256(raw).hexdigest()
        after = path.lstat()
        end = os.fstat(stream.fileno())
        if (generation(before) != generation(end) or generation(before) != generation(after)
                or (before.st_mode, before.st_uid, before.st_nlink) !=
                   (after.st_mode, after.st_uid, after.st_nlink)):
            raise SnapshotError('sealed producer member changed while hashing')
    return SealedMember(path, digest, generation(before), stat.S_IMODE(before.st_mode)), raw


def hash_sealed_member(path: Path) -> SealedMember:
    """Bind the producer's single complete byte read to its final sealed inode."""
    return _read_sealed(path)[0]


def _location(source: Path, *, captures=False):
    """Accept only the registered provider path and the enrolled E workspace."""
    try:
        name = source.relative_to(_REPO).parts[0]
    except (ValueError, IndexError):
        return None
    if not name.startswith('data_'):
        return None
    from stockagent.data_sync.dataset_version_layout import version_policy
    from stockagent.data_sync import workspace_volume

    if name not in version_policy(_REPO)['roots']:
        return None
    root = (_REPO / name).resolve(strict=True)
    if root != _REPO / name:
        return None
    config = workspace_volume.configuration()
    workspace = Path(config['mount_point'])
    # FOP captures are native to the checkout. Only their disposable index
    # lives on E. All other producers retain the original E placement guard.
    device = root.stat().st_dev
    if device != workspace.stat().st_dev and not (
            captures and name == _FOP and device == _REPO.stat().st_dev):
        return None
    index_root = workspace / 'migration' / 'producer-source-seals-v1'
    # The boot identifier prevents a new mount/device assignment from
    # qualifying a proof stamped by another kernel. Old proofs are optional.
    boot = _BOOT.read_text().strip()
    if not re.fullmatch(r'[0-9a-f-]{36}', boot):
        raise SnapshotError('invalid producer seal boot identity')
    return root, index_root / (name + '.sqlite'), boot, config


def _check_directory(path):
    info = path.lstat()
    if (not stat.S_ISDIR(info.st_mode) or path.resolve(strict=True) != path
            or stat.S_IMODE(info.st_mode) != 0o700 or info.st_uid != os.geteuid()):
        raise SnapshotError('producer seal index directory is redirected or shared')


def _open(path, *, write=False):
    if write and not os.path.lexists(path):
        try:
            descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
        except FileExistsError:
            pass
        else:
            os.close(descriptor)
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) != 0o600 or info.st_nlink != 1):
        raise SnapshotError('producer seal index file is redirected or shared')
    connection = sqlite3.connect(path.as_uri() + ('?mode=rw' if write else '?mode=ro'), uri=True, timeout=0.2)
    try:
        connection.execute('PRAGMA trusted_schema=OFF')
        application = connection.execute('PRAGMA application_id').fetchone()[0]
        if write and application == 0:
            with connection:
                # The second check also handles two original writers starting
                # before either process has initialized the database.
                connection.execute('BEGIN IMMEDIATE')
                application = connection.execute('PRAGMA application_id').fetchone()[0]
                if application == 0 and not connection.execute('SELECT 1 FROM sqlite_schema LIMIT 1').fetchone():
                    connection.execute('PRAGMA application_id=' + str(_APP_ID))
                    connection.execute('CREATE TABLE batches('
                                       'path BLOB PRIMARY KEY, manifest_sha TEXT NOT NULL, '
                                       'members INTEGER NOT NULL, bytes INTEGER NOT NULL) WITHOUT ROWID')
                    connection.execute('CREATE TABLE members('
                                       'path BLOB PRIMARY KEY, boot TEXT NOT NULL, generation BLOB NOT NULL, '
                                       'sha TEXT NOT NULL, batch_path BLOB NOT NULL REFERENCES batches(path)) '
                                       'WITHOUT ROWID')
                elif application != _APP_ID:
                    raise SnapshotError('producer seal index has another application identity')
        elif application != _APP_ID:
            raise SnapshotError('producer seal index has another application identity')
        if write:
            connection.execute('PRAGMA foreign_keys=ON')
        if not os.path.samestat(info, path.lstat()):
            raise SnapshotError('producer seal index was replaced while opening')
        return connection
    except BaseException:
        connection.close()
        raise


def _manifest_members(archived):
    from stockagent.data.partitioned_parquet import CONTRACT, MAX_MANIFEST_BYTES, ROW_PARTS_CONTRACT, _digest

    manifest, raw = _read_sealed(archived, maximum_bytes=MAX_MANIFEST_BYTES)
    value = json.loads(raw)
    if not isinstance(value, dict) or value.get('contract') not in {CONTRACT, ROW_PARTS_CONTRACT}:
        raise SnapshotError('producer batch has no recognized generation contract')
    identity = value.pop('manifest_sha256', None)
    if identity != _digest(value) or archived.name != f'generation_{identity}.json':
        raise SnapshotError('producer batch identity differs from its immutable name')
    return manifest, {(row['path'], row['sha256'], row['bytes']) for row in value['members']}


@contextmanager
def _writable_index(location, required_bytes):
    root, path, _, config = location
    from stockagent.data.working_parquet import admit_source_growth

    capacity = admit_source_growth(root, required_bytes, wait_for_sample=False)
    available, backing = capacity.get('available_bytes'), capacity.get('physical_free_bytes')
    floor = max(config['minimum_free_bytes'], capacity.get('minimum_free_bytes') or 0)
    if (capacity.get('state') != 'admitted'
            or type(available) is not int or type(backing) is not int
            or min(available, backing) < floor + required_bytes):
        raise SnapshotError('producer seal index has no optional write headroom')
    with _reserved_index(path, config, required_bytes, floor) as connection:
        yield connection


@contextmanager
def _reserved_index(path, config, required_bytes, floor):
    from stockagent.data_sync import workspace_volume

    with workspace_volume.reserve_write(required_bytes, key=hashlib.sha256(os.fsencode(path)).hexdigest(),
                                        c=config, minimum_free_bytes=floor, timeout_seconds=0.2):
        _check_directory(path.parent.parent)
        path.parent.mkdir(mode=0o700, exist_ok=True)
        _check_directory(path.parent)
        with closing(_open(path, write=True)) as connection, connection:
            yield connection


def commit_batch(archived: Path, members: list[SealedMember]) -> bool:
    """Commit only new member stamps after the writer seals a generation."""
    if not members:
        return False
    try:
        # An unavailable E index cannot block the authoritative writer.
        location = _location(archived)
        if location is None:
            return False
        root, _, boot, _ = location
        manifest, declared = _manifest_members(archived)
        root_device = root.stat().st_dev
        if manifest.identity[0] != root_device or archived.resolve(strict=True) != archived:
            raise SnapshotError('producer batch manifest is redirected or off volume')
        batch_path = os.fsencode(archived.relative_to(root).as_posix())
        records = []
        for member in members:
            relative = member.path.relative_to(root).as_posix()
            current = member.path.lstat()
            if (not _HASH.fullmatch(member.sha256) or member.identity != generation(current)
                    or member.mode != stat.S_IMODE(current.st_mode) or current.st_nlink != 1
                    or current.st_dev != root_device or current.st_uid != os.geteuid()
                    or not stat.S_ISREG(current.st_mode) or member.mode & 0o222
                    or member.path.resolve(strict=True) != member.path):
                raise SnapshotError('producer batch member no longer matches the sealed generation')
            if (member.path.relative_to(archived.parent.parent).as_posix(),
                    member.sha256, member.identity[2]) not in declared:
                raise SnapshotError('producer batch member is absent from the sealed generation')
            records.append((os.fsencode(relative), boot, _encoded(member.identity, member.mode),
                            member.sha256, batch_path))
        # _manifest_members already hashed and verified the immutable JSON.
        # Its portable byte SHA differs from the canonical hash in its name.
        # Do not stamp the mutable pointer, or any unexamined referenced part.
        records.append((batch_path, boot, _encoded(manifest.identity, manifest.mode),
                        manifest.sha256, batch_path))
        with _writable_index(location, 128 * 1024 + len(records) * 8192) as connection:
            connection.execute('INSERT INTO batches VALUES (?,?,?,?) ON CONFLICT(path) DO NOTHING',
                               (batch_path, manifest.sha256, len(members),
                                sum(member.identity[2] for member in members)))
            if connection.execute('SELECT manifest_sha FROM batches WHERE path=?',
                                  (batch_path,)).fetchone() != (manifest.sha256,):
                raise SnapshotError('producer batch reuses an immutable path for other bytes')
            connection.executemany('INSERT INTO members VALUES (?,?,?,?,?) ON CONFLICT(path) DO UPDATE SET '
                                   'boot=excluded.boot,generation=excluded.generation,sha=excluded.sha,'
                                   'batch_path=excluded.batch_path WHERE '
                                   '(boot,generation,sha,batch_path) IS NOT '
                                   '(excluded.boot,excluded.generation,excluded.sha,excluded.batch_path)', records)
        return True
    except (OSError, ValueError, TypeError, KeyError, sqlite3.Error, subprocess.SubprocessError, SnapshotError):
        # The immutable generation and its portable bytes are authoritative.
        # A missing observation merely takes the normal archive hash path.
        return False


class _ParquetDigest:
    """Arrow writes once. Digest the bytes accepted by the sibling fd."""
    def __init__(self, stream):
        self.stream = stream
        self.digest = hashlib.sha256()
        self.size = 0

    @property
    def closed(self):
        return self.stream.closed

    def write(self, data):
        n = self.stream.write(data)
        if n != len(data):
            raise OSError('short capture part write')
        self.digest.update(data)
        self.size += n
        return n


def capture_batch(directory: Path, identifier: str):
    """Only official UUID captures produce seals. Unrelated sinks are untouched."""
    root = _REPO / _FOP / _CAPTURES
    if (directory.absolute() == root and re.fullmatch('[0-9a-f]{32}', identifier or '')
            and root.resolve() == root):
        return _CaptureBatch(root, identifier)
    return None


class _CaptureBatch:
    def __init__(self, root, identifier):
        self.root = root
        self.identifier = identifier
        self._parts = []

    def write(self, path, frame, **options):
        import pyarrow.parquet as pq
        from downloader.artifact_io import _open_temporary_stream, _temporary_path

        path = path.absolute()
        if (not path.is_relative_to(self.root) or path.parent.resolve(strict=True) != path.parent
                or not re.fullmatch(
                    r'(ticks|book_events|book_1s)/trade_date=\d{4}-\d{2}-\d{2}/hour=\d{2}/'
                    rf'capture={self.identifier}-worker=\d{{2,4}}-part=\d{{6,}}-\d+[.]parquet',
                    path.relative_to(self.root).as_posix())):
            raise SnapshotError('capture part outside the designated writer tree')
        temporary = _temporary_path(path)
        with _open_temporary_stream(temporary, 0o444) as stream:
            sink = _ParquetDigest(stream)
            try:
                pq.write_table(frame.to_arrow(), sink, **options)
                stream.flush()
                # Never overwrite a prior capture, even on a name collision.
                os.link(temporary, path, follow_symlinks=False)
            finally:
                temporary.unlink(missing_ok=True)
            info = os.fstat(stream.fileno())
            if (info.st_size != sink.size or info.st_nlink != 1 or info.st_mode & 0o222
                    or info.st_uid != os.geteuid() or not stat.S_ISREG(info.st_mode)
                    or generation(path.lstat()) != generation(info)):
                raise SnapshotError('capture part identity changed at publication')
            self._parts.append(SealedMember(path, sink.digest.hexdigest(), generation(info),
                                            stat.S_IMODE(info.st_mode)))

    def commit(self):
        """One optional transaction per drained worker, never on the tick path."""
        if not self._parts:
            return False
        try:
            location = _location(self.root, captures=True)
            if location is None:
                return False
            root, index, boot, config = location
            device = root.stat().st_dev
            digest = hashlib.sha256(b'capture-parts-v1\0' + boot.encode())
            records = []
            total = 0
            for part in sorted(self._parts, key=lambda p: p.path):
                relative = os.fsencode(part.path.relative_to(root))
                if (part.identity[0] != device or generation(part.path.lstat()) != part.identity
                        or part.path.resolve(strict=True) != part.path):
                    raise SnapshotError('capture changed before batch commit')
                stamp = _encoded(part.identity, part.mode)
                digest.update(relative + b'\0' + stamp + bytes.fromhex(part.sha256))
                records.append((relative, boot, stamp, part.sha256))
                total += part.identity[2]
            key = b'\0capture-v1/' + digest.digest()
            # Charge the E ledger once for the index, independent of C writes.
            with _reserved_index(index, config, 128 * 1024 + len(records) * 8192,
                                 config['minimum_free_bytes']) as connection:
                connection.execute('INSERT INTO batches VALUES (?,?,?,?) ON CONFLICT(path) DO NOTHING',
                                   (key, digest.hexdigest(), len(records), total))
                # Any conflicting path rolls back the whole optional batch.
                connection.executemany('INSERT INTO members VALUES (?,?,?,?,?)',
                                       (record + (key,) for record in records))
            self._parts.clear()
            return True
        except (OSError, ValueError, TypeError, KeyError, sqlite3.Error, subprocess.SubprocessError, SnapshotError):
            return False


def finmind_free_owner(root: Path) -> bool:
    return root.absolute() == _REPO / 'data_finmind'


def _free_stamp(location, owner_root, local, receipt, sealed, batch_sha):
    # A portable receipt alone proves no current filesystem generation.
    root, _, boot, _ = location
    dataset = receipt.get('dataset')
    day = receipt.get('date') or receipt.get('snapshot_date_taipei')
    if (owner_root != root or not finmind_free_owner(root) or not isinstance(sealed, SealedMember)
            or not isinstance(dataset, str) or not re.fullmatch('[a-zA-Z0-9_]+', dataset)
            or not isinstance(day, str) or not re.fullmatch('[0-9]{4}-[0-9]{2}-[0-9]{2}', day)
            or local.parts != ('receipts', dataset, day + '.json')):
        raise SnapshotError('FinMind seal is outside the native Free partition')
    relative = (f'market_intraday/{dataset}/year={day[:4]}/date={day}.parquet'
                if 'date' in receipt else f'snapshots/{dataset}/snapshot={day}-full.parquet')
    path = root / relative
    info = path.lstat()
    if (sealed.path != path or receipt.get('parquet_path') != relative
            or receipt.get('sha256') != sealed.sha256 or receipt.get('parquet_size_bytes') != info.st_size
            or generation(info) != sealed.identity or sealed.mode != stat.S_IMODE(info.st_mode)
            or info.st_nlink != 1 or info.st_uid != os.geteuid() or info.st_dev != root.stat().st_dev
            or not stat.S_ISREG(info.st_mode) or info.st_mode & 0o222 or path.resolve(strict=True) != path):
        raise SnapshotError('FinMind seal no longer matches its installed partition')
    return os.fsencode(relative), boot, _encoded(sealed.identity, sealed.mode), sealed.sha256, batch_sha


def index_finmind_receipt(owner_root: Path, receipt_path: Path, receipt: dict, *, archived=(),
                          sealed: SealedMember | None = None) -> bool:
    """Index the settled native receipt and its exact recorded members.

    This outbox is a positive list of observed commits. SQLite state, legacy
    controls and filesystem mutations outside these receipts need their own
    coverage before a consumer can use it to omit a source walk.
    """
    owner_root, receipt_path = owner_root.absolute(), receipt_path.absolute()
    finmind = _REPO / 'data_finmind'
    owners = {finmind: 'free', finmind/'complement': 'complement', finmind/'sponsor': 'sponsor'}
    owner = owners.get(owner_root)
    if owner is None or receipt_path == owner_root or not receipt_path.is_relative_to(owner_root):
        return False
    local = receipt_path.relative_to(owner_root)
    audited_tree = (local.parts[0] == 'receipts' or owner == 'complement'
                    and local.parts[:3] == ('working_incremental_v1', 'receipts', 'USStockPriceMinute'))
    if not audited_tree or local.suffix != '.json':
        return False
    try:
        from stockagent.data_sync.packed_member_stream import read_stable_bytes

        location = _location(receipt_path)
        if location is None:
            return False
        # The caller used the native durable writer. Bind the exact installed
        # JSON, including correction metadata and archived receipt identities.
        raw = read_stable_bytes(receipt_path, maximum=16 * 1024**2)
        if json.loads(raw) != receipt:
            return False
        relative = receipt_path.relative_to(finmind).as_posix()
        members = {relative: {'sha256': hashlib.sha256(raw).hexdigest(), 'bytes': len(raw)}}
        for evidence in (receipt, receipt.get('previous_source', {}), receipt.get('previous_source_receipt', {})):
            for name_key, hash_key, size_key in (
                    ('parquet_path', 'sha256', 'parquet_size_bytes'),
                    ('raw_response_path', 'raw_response_sha256', None)):
                name = evidence.get(name_key)
                if name is None:
                    continue
                if not isinstance(name, str) or Path(name).is_absolute() or '..' in Path(name).parts:
                    raise SnapshotError('FinMind receipt member is outside its writer root')
                path = owner_root/name
                digest = evidence.get(hash_key)
                size = evidence.get(size_key) if size_key is not None else None
                if not isinstance(digest, str) or not _HASH.fullmatch(digest):
                    raise SnapshotError('FinMind receipt has an invalid member SHA')
                info = path.lstat()
                if (not stat.S_ISREG(info.st_mode) or path.resolve(strict=True) != path
                        or size is not None and size != info.st_size):
                    raise SnapshotError('FinMind receipt member path or length differs')
                members.setdefault(path.relative_to(finmind).as_posix(), {'sha256': digest, 'bytes': info.st_size})
        for path, digest in archived:
            path = path.absolute()
            if (not path.is_relative_to(owner_root) or not _HASH.fullmatch(digest)
                    or path.resolve(strict=True) != path or not path.is_file()):
                raise SnapshotError('FinMind archived receipt member is outside its settled scope')
            members[path.relative_to(finmind).as_posix()] = {'sha256': digest, 'bytes': path.stat().st_size}
        member_list = [{'path': name, **proof} for name, proof in sorted(members.items())]
        payload = json.dumps({'contract': 'finmind_producer_batch_v1', 'writer': owner,
            'receipt': relative, 'members': member_list}, sort_keys=True, separators=(',', ':')).encode()
        batch_sha = hashlib.sha256(payload).hexdigest()
        with _writable_index(location, 256 * 1024 + 2 * len(payload) + (16384 if sealed else 0)) as connection:
            connection.execute('CREATE TABLE IF NOT EXISTS writer_commits('
                               'sequence INTEGER PRIMARY KEY, writer TEXT NOT NULL, '
                               'batch_sha TEXT NOT NULL UNIQUE, manifest BLOB NOT NULL)')
            connection.execute('INSERT INTO writer_commits(writer,batch_sha,manifest) VALUES (?,?,?) '
                               'ON CONFLICT(batch_sha) DO NOTHING',
                               (owner, batch_sha, payload))
            if sealed is not None:
                # One row per live path, sharing this transaction, lease and
                # existing immutable outbox. No schema rewrite of older tables.
                stamp = _free_stamp(location, owner_root, local, receipt, sealed, batch_sha)
                if connection.execute('SELECT writer,manifest FROM writer_commits WHERE batch_sha=?',
                                      (batch_sha,)).fetchone() != (owner, payload):
                    raise SnapshotError('FinMind outbox identity mismatch')
                connection.execute('CREATE TABLE IF NOT EXISTS free_stamps('
                                   'path BLOB PRIMARY KEY, boot TEXT NOT NULL, generation BLOB NOT NULL, '
                                   'sha TEXT NOT NULL, batch_sha TEXT NOT NULL REFERENCES writer_commits(batch_sha)) '
                                   'WITHOUT ROWID')
                connection.execute('INSERT INTO free_stamps VALUES (?,?,?,?,?) ON CONFLICT(path) DO UPDATE SET '
                                   'boot=excluded.boot,generation=excluded.generation,sha=excluded.sha,'
                                   'batch_sha=excluded.batch_sha WHERE (boot,generation,sha,batch_sha) IS NOT '
                                   '(excluded.boot,excluded.generation,excluded.sha,excluded.batch_sha)', stamp)
        return True
    except (OSError, ValueError, TypeError, AttributeError, sqlite3.Error, subprocess.SubprocessError, SnapshotError):
        return False


class SourceSeals:
    def __init__(self, connection, prefix, boot, source):
        self.connection, self.prefix, self.boot = connection, prefix, boot
        self.source = source
        self.reused_members = 0
        self.reused_bytes = 0
        self._page = {}
        self._first = None
        self._last = None
        self._at_end = False
        self._failed = False
        # Both sides use path-keyed ranges. Older or non-FinMind indexes
        # retain the single range query. A missing outbox row cannot match.
        query = ('SELECT m.path,m.boot,m.generation,m.sha,'
                 '(m.path=m.batch_path AND m.sha=b.manifest_sha) '
                 'FROM members m JOIN batches b ON b.path=m.batch_path WHERE m.path >= ?1 ')
        if connection.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='free_stamps'").fetchone():
            query += ("UNION ALL SELECT s.path,s.boot,s.generation,s.sha,0 FROM free_stamps s "
                      "JOIN writer_commits w ON w.batch_sha=s.batch_sha WHERE s.path >= ?1 AND w.writer='free' ")
        self._select = query + 'ORDER BY 1 LIMIT ?2'

    def _lookup(self, key):
        if self._first is None or key < self._first or not self._at_end and key > self._last:
            rows = self.connection.execute(self._select, (key, _PROOF_PAGE_ROWS)).fetchall()
            self._page = {path: (boot, signature, sha, manifest) for path, boot, signature, sha, manifest in rows}
            self._first = key
            self._at_end = len(rows) < _PROOF_PAGE_ROWS
            self._last = rows[-1][0] if rows else key
        return self._page.get(key)

    def match(self, entry, previous):
        if (self._failed or previous is None or entry.source_stat is None or entry.mode & 0o222
                or entry.read_path is not None or entry.atomic_json_control):
            return False
        manifest = not entry.path.endswith('.parquet')
        if manifest and (not entry.path.endswith('.json') or not re.fullmatch(
                r'generation_[0-9a-f]{64}[.]json', entry.path.rsplit('/', 1)[-1])):
            return False
        try:
            row = self._lookup(os.fsencode(self.prefix + entry.path))
        except sqlite3.Error:
            self._failed = True
            return False
        digest = previous.get('sha256')
        if (not isinstance(digest, str) or not _HASH.fullmatch(digest)
                or previous.get('size') != entry.size or entry.source_stat[2] != entry.size
                or row != (self.boot, _encoded(entry.source_stat, entry.mode), digest, manifest)):
            return False
        # A census can predate a correction. Recheck the named inode at the
        # point of reuse. On drift the ordinary reader enforces its own fence.
        try:
            current = (self.source / entry.path).lstat()
        except OSError:
            return False
        if (generation(current) != entry.source_stat or stat.S_IMODE(current.st_mode) != entry.mode
                or not stat.S_ISREG(current.st_mode) or current.st_uid != os.geteuid() or current.st_nlink != 1):
            return False
        entry.sha256 = digest
        self.reused_members += 1
        self.reused_bytes += entry.size
        return True


def open_source_seals(stack, source: Path):
    try:
        location = _location(source, captures=True)
        if location is None:
            return None
        root, path, boot, config = location
        if not os.path.lexists(path):
            return None
        from stockagent.data_sync import workspace_volume
        workspace_volume.check(c=config)
        _check_directory(path.parent)
        relative = source.relative_to(root).as_posix()
        connection = stack.enter_context(closing(_open(path)))
        return SourceSeals(connection, '' if relative == '.' else relative + '/', boot, source)
    except (OSError, ValueError, sqlite3.Error, subprocess.SubprocessError, SnapshotError):
        return None
