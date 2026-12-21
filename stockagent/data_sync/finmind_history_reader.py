"""Indexed on-demand reads for the three frozen FinMind US-minute trees."""
from __future__ import annotations

from contextlib import ExitStack, closing, contextmanager, nullcontext
from functools import partial
from itertools import islice
from pathlib import Path, PurePosixPath
import hashlib
import json
import os
import re
import sqlite3
import stat
import struct
import tempfile
import threading
import time

from downloader.artifact_io import atomic_write_bytes
from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError, _fsync_directory


DATASET = 'finmind-free'
HISTORY_TREES = ('parquet', 'receipts', 'receipt_history')
SCOPES = tuple(f'complement/{role}/USStockPriceMinute' for role in HISTORY_TREES)
STATE = 'finmind-us-minute-cold-history-v1'
MOUNT_PROOF = STATE + '.index_mount_proof'
RETENTION = Path('/var/lib/stockagent-packed-retention')
_APP_ID = 0x464D4831
_REQUEST_LIMIT = 256 * 1024**2


class HistoryMemberNotFound(FileNotFoundError):
    """The authenticated fixed inventory has no entry for this exact name."""


class HistoryIndexNeedsRebuild(SnapshotError):
    """An enrolled derived E index must be regenerated from its fixed D inventory."""


class HistoryIndexNeedsMountProof(HistoryIndexNeedsRebuild):
    """Only the mounted device changed in the recorded file generations."""


def scope_for(name):
    head, separator, child = name.partition('/USStockPriceMinute')
    role = head.removeprefix('complement/')
    return role if separator and head == f'complement/{role}' and role in HISTORY_TREES and (
        not child or child.startswith('/')) else None


def empty_receipt_staging(name, size):
    return (scope_for(name) == 'receipts' and size == 0
            and packed._is_private_writer_staging(name, ('artifact_io_atomic_sibling_v1',)))


def _signature(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or path.resolve(strict=True) != path:
        raise SnapshotError('FinMind cold index or authority file is redirected')
    return packed._source_stat(info)


def _regular_private_directory(path):
    info = path.lstat()
    if (not stat.S_ISDIR(info.st_mode) or path.resolve(strict=True) != path
            or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700):
        raise SnapshotError('FinMind cold history needs an owned private directory')


def reader_pin():
    return RETENTION/'research-pins'/STATE/'source.pin.json'


def carries_fixed_history(cold, head, anchor, *, state=None, compare=False):
    """Authenticate the frozen scope of a full publication that crossed a remount."""
    selection = head.manifest['source'].get('selection', {})
    if head.manifest_sha256 == anchor or 'finmind_history_anchor_sha256' in selection:
        return head.manifest_sha256 == anchor or selection['finmind_history_anchor_sha256'] == anchor
    if state is None:
        if cold != Path('/srv/stockagent-packed/.local-state/private-history'):
            return False
        from stockagent.data_sync.workspace_volume import configuration
        state = Path(configuration()['mount_point'])/'migration'/STATE
    _regular_private_directory(state)
    packed._validate_hash(anchor, 'FinMind historical reader SHA')
    packed._validate_hash(head.manifest_sha256, 'FinMind current manifest SHA')
    path = state/f'scope-{anchor}-{head.manifest_sha256}.json'
    if not compare and not os.path.lexists(path):
        return False
    from stockagent.data_sync.packed_member_stream import read_stable_bytes
    fixed = packed.resolve_packed_pin(cold, reader_pin(), expected_dataset=DATASET, require_objects=False)
    if fixed.manifest_sha256 != anchor or head.manifest.get('dataset') != DATASET:
        return False
    identity = {'contract':STATE+'.full_head_scope.v1', 'anchor':anchor, 'head':head.manifest_sha256,
                'fixed_inventory':fixed.manifest['archive']['inventory']['sha256'],
                'head_inventory':head.manifest['archive']['inventory']['sha256'], 'scopes':list(SCOPES)}

    def recorded():
        try:
            info = path.lstat()
        except FileNotFoundError:
            return None
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) != 0o600):
            raise SnapshotError('FinMind historical scope proof ownership changed')
        prior = json.loads(read_stable_bytes(path, maximum=65536))
        if any(prior.get(key) != value for key, value in identity.items()) or type(prior.get('matches')) is not bool:
            raise SnapshotError('FinMind historical scope proof belongs to a different pair of versions')
        return prior['matches']

    result = recorded()
    if result is not None or not compare:
        return result is True
    with (packed._try_publication_lock(state/'scope-compare.lock'),
          packed._try_publication_lock(cold/'.local-state/locks/publish-retention-global.lock', shared=True)):
        result = recorded()
        if result is not None:
            return result
        current = packed.resolve_latest_packed(cold, DATASET, require_objects=False)
        if current.manifest_sha256 != head.manifest_sha256:
            return False
        # Reserve only the replaceable progress and proof records. The input is
        # streamed in path order from D and the existing fixed index on E.
        with (reserve_E(state, 64*1024, fixed_control=True),
              open_index(cold, fixed, state/(anchor+'.json')) as (index, descriptor)):
            total = sum(head.manifest['source'][k] for k in ('files', 'directories', 'symlinks'))
            progress_path = state/'scope-comparison-progress.json'
            def publish(done, status):
                receipt = {**identity,'state':status,'files_completed':done,'files_total':total,
                           'observed_at_epoch':time.time()}
                atomic_write_bytes(progress_path, json.dumps(receipt).encode(), mode=0o600, durable=False)
            publish(0, 'running')
            done = 0
            last = time.monotonic()
            indexed = iter(index.execute('SELECT path,body FROM entries ORDER BY path'))
            matches = True
            matched = 0
            for done, row in enumerate(packed._iter_inventory(cold, head.manifest), 1):
                if scope_for(row['path']):
                    member = next(indexed, None)
                    if member is None or member[0] != row['path']:
                        matches = False
                        break
                    prior = json.loads(member[1])
                    # Encoded placement may change between packs. All original
                    # fields including kind, mode, contents and links must agree.
                    prior.pop('storage', None)
                    if prior != {k:v for k,v in row.items() if k != 'storage'}:
                        matches = False
                        break
                    matched += 1
                if done % 8192 == 0 and time.monotonic()-last >= 15:
                    publish(done, 'running')
                    last = time.monotonic()
            counts = descriptor['counts']
            if set(counts) != set(HISTORY_TREES) or not all(v['files'] and v['directories'] for v in counts.values()):
                raise SnapshotError('FinMind retained index lacks a frozen subtree')
            expected = sum(v['files']+v['directories'] for v in counts.values())
            matches = matches and next(indexed, None) is None and matched == expected and done == total
            if (packed.resolve_latest_packed(cold, DATASET, require_objects=False).manifest_sha256 != head.manifest_sha256
                    or packed.resolve_packed_pin(cold, reader_pin(), expected_dataset=DATASET,
                                                 require_objects=False).manifest_sha256 != anchor):
                return False
            proof = {**identity,'matches':matches,'matched_items':matched,'expected_items':expected}
            atomic_write_bytes(path, json.dumps(proof).encode(), mode=0o600, durable=True)
            publish(done, 'verified' if matches else 'different')
            return matches


def retain_reader_version(cold, fixed):
    """Protect the original D cut serving all three trees with one standard pin."""
    from stockagent.data_sync.packed_member_stream import read_stable_bytes
    from stockagent.data_sync.packed_retention import RESEARCH_PIN_CONTRACT, RESEARCH_PIN_MARKER

    pin = reader_pin()
    _regular_private_directory(pin.parent.parent)
    marker = json.loads(read_stable_bytes(RETENTION/RESEARCH_PIN_MARKER, maximum=4096))
    if marker != {'contract': RESEARCH_PIN_CONTRACT, 'schema_version': 1}:
        raise SnapshotError('the original retention registry is not enrolled')
    with packed._try_publication_lock(cold/'.local-state/locks/publish-retention-global.lock', shared=True):
        _authority(cold, fixed)
        pin.parent.mkdir(mode=0o700, exist_ok=True)
        _regular_private_directory(pin.parent)
        if not os.path.lexists(pin):
            packed.write_packed_pin(pin, fixed, exclusive=True)
        held = packed.resolve_packed_pin(cold, pin, expected_dataset=DATASET, require_objects=False)
        if held.manifest_sha256 != fixed.manifest_sha256:
            raise SnapshotError('FinMind service reader already protects another fixed version')
    return pin


class _ReceiptVersion:
    """One private proof, never a new pin, reader handle or payload cache."""

    def __init__(self, fixed, pin, generation):
        self.pin = pin
        self.generation = generation
        self.manifest = fixed.manifest
        self.manifest_sha256 = fixed.manifest_sha256
        self.manifest_path = fixed.manifest_path
        expected = _signature(self.manifest_path)
        # Resolve checked the pin against its original bytes. Bind that digest
        # to this exact manifest inode, fencing replacements during resolution.
        if (packed.sha256_file(self.manifest_path) != self.manifest_sha256
                or _signature(self.manifest_path) != expected
                or _signature(pin) != generation or pin.lstat().st_nlink != 1):
            raise SnapshotError('FinMind receipt version changed during resolution')
        self.original = expected

    def current(self):
        return (_signature(self.manifest_path) == self.original
                and _signature(self.pin) == self.generation and self.pin.lstat().st_nlink == 1)


class _ReceiptVersions:
    """Coalesce concurrent misses for the same fixed Complement version only."""
    def __init__(self):
        self.lock = threading.Lock()
        self.value = None

    def resolve(self, cold, pin, generation):
        # Never retain a publication lock, SQLite connection, ZIP or decoded
        # receipt across windows. A miss re-enters the canonical pin resolver.
        packed._check_packed_read_authority(cold)
        with self.lock:
            prior = self.value
            if (prior is not None and prior.pin == pin and prior.generation == generation
                    and prior.manifest_path.parent == cold/'manifests'/DATASET):
                try:
                    if prior.current():
                        return prior
                except OSError:
                    pass  # Re-enter the fixed resolver for its canonical missing-file error.
            self.value = None
            fixed = packed.resolve_packed_pin(cold, pin, expected_dataset=DATASET, require_objects=False)
            self.value = _ReceiptVersion(fixed, pin, generation)
            return self.value


_receipt_versions = _ReceiptVersions()
if hasattr(os, 'register_at_fork'):
    os.register_at_fork(after_in_child=_receipt_versions.__init__)


def _authority(cold, fixed):
    if fixed.manifest['dataset'] != DATASET:
        raise SnapshotError('FinMind history requires its original private dataset')
    packed._check_packed_read_authority(cold)
    expected = cold/'manifests'/DATASET/(fixed.manifest['snapshot_id']+'.json')
    if fixed.manifest_path != expected or expected.resolve(strict=True) != expected:
        raise SnapshotError('FinMind fixed manifest changed')
    if isinstance(fixed, _ReceiptVersion):
        if not fixed.current():
            raise SnapshotError('FinMind retained receipt version changed')
    elif packed.sha256_file(expected) != fixed.manifest_sha256:
        raise SnapshotError('FinMind fixed manifest changed')
    descriptor = fixed.manifest['archive']['inventory']
    inventory = packed._read_object_path(cold, descriptor['relpath'], 'FinMind fixed inventory')
    signature = _signature(inventory)
    if signature[2] != descriptor['bytes']:
        raise SnapshotError('FinMind fixed inventory length changed')
    return inventory, signature


def build_index(cold, fixed, state, *, progress=lambda _event: None, guard=lambda: None,
                reserve=lambda _size: nullcontext(), reserve_proof=None):
    """Authenticate the fixed inventory once and index only selected paths."""
    cold, state = cold.absolute(), state.absolute()
    _regular_private_directory(state)
    with packed._try_publication_lock(state/'index-owner.lock'):
        document = state/(fixed.manifest_sha256+'.json')
        if os.path.lexists(document):
            try:
                with open_index(cold, fixed, document) as (_, binding):
                    return binding
            except HistoryIndexNeedsRebuild:
                if os.path.lexists(document.with_suffix('.sqlite')):
                    # Secure the receipt allocation before reading either
                    # immutable file. A refusal must not repeat GiB of I/O.
                    with (reserve_proof or reserve)(64*1024):
                        return _reauthenticate_index(cold, fixed, document, progress, guard)
        elif os.path.lexists(document.with_suffix('.sqlite')):
            # A crash can leave the installed private derived DB without its
            # descriptor. Only replace an index carrying this exact identity.
            path = document.with_suffix('.sqlite')
            _signature(path)
            info = path.stat()
            if stat.S_IMODE(info.st_mode) != 0o400 or info.st_nlink != 1 or info.st_uid != os.geteuid():
                raise SnapshotError('FinMind orphaned index has an unexpected owner or mode')
            with closing(sqlite3.connect(path.as_uri()+'?mode=ro&immutable=1', uri=True)) as db:
                if (db.execute('PRAGMA application_id').fetchone() != (_APP_ID,)
                        or db.execute('SELECT sha FROM manifest').fetchall() != [(fixed.manifest_sha256,)]):
                    raise SnapshotError('FinMind orphaned index belongs to another release')
        rows = sum(fixed.manifest['source'][key] for key in ('files','directories','symlinks'))
        growth = rows * 896 + fixed.manifest['archive']['inventory']['bytes'] + 512*1024**2
        with reserve(growth):
            return _build_index(cold, fixed, state, progress, guard)


def _build_index(cold, fixed, state, progress, guard):
    expected = state / f'{fixed.manifest_sha256}.sqlite'
    document = expected.with_suffix('.json')
    counts = {role: {'files': 0, 'directories': 0, 'logical_bytes': 0} for role in HISTORY_TREES}
    with packed._try_publication_lock(cold/'.local-state/locks/publish-retention-global.lock', shared=True):
        inventory, original = _authority(cold, fixed)
        with tempfile.TemporaryDirectory(prefix='finmind-cold-index-', dir=state) as temporary:
            index = Path(temporary) / 'rows.sqlite'
            with closing(sqlite3.connect(index)) as db:
                db.execute('PRAGMA journal_mode=OFF')
                db.execute('PRAGMA synchronous=OFF')
                db.execute('PRAGMA cache_size=-32768')
                db.execute(f'PRAGMA application_id={_APP_ID}')
                db.execute('CREATE TABLE entries(path TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID')
                db.execute('CREATE TABLE manifest(sha TEXT NOT NULL)')
                db.execute('INSERT INTO manifest VALUES (?)', (fixed.manifest_sha256,))
                buffered = []
                last = 0.0
                total = sum(int(fixed.manifest['source'][key]) for key in ('files', 'directories', 'symlinks'))

                def flush():
                    db.executemany('INSERT INTO entries VALUES (?,?)', buffered)
                    buffered.clear()

                def rows():
                    nonlocal last
                    for number, row in enumerate(packed._iter_inventory(cold, fixed.manifest), 1):
                        role = scope_for(row['path'])
                        if role is not None:
                            if row['kind'] == 'directory':
                                counts[role]['directories'] += 1
                            elif row['kind'] == 'file':
                                counts[role]['files'] += 1
                                counts[role]['logical_bytes'] += row['size']
                            else:
                                raise SnapshotError('FinMind frozen histories require regular files')
                            buffered.append((row['path'], json.dumps(row, separators=(',', ':')).encode()))
                            if len(buffered) == 4096:
                                flush()
                        if number % 8192 == 0 and time.monotonic() - last >= 5:
                            guard()
                            progress({'phase': 'indexing_D_history', 'files_completed': number,
                                      'files_total': total, 'counts': counts})
                            last = time.monotonic()
                        yield row

                packed._validate_inventory(fixed.manifest, rows(), retain_object_members=False)
                flush()
                db.commit()
            if not all(count['directories'] and count['files'] for count in counts.values()):
                raise SnapshotError('FinMind fixed release does not contain all three historical trees')
            guard()
            if _authority(cold, fixed) != (inventory, original):
                raise SnapshotError('FinMind fixed inventory changed while indexing')
            with index.open('rb') as handle:
                os.fchmod(handle.fileno(), 0o400)
                os.fsync(handle.fileno())
            os.replace(index, expected)
            _fsync_directory(state)
            result = {'contract': STATE, 'manifest_sha256': fixed.manifest_sha256,
                'inventory_sha256': fixed.manifest['archive']['inventory']['sha256'],
                'snapshot_id': fixed.manifest['snapshot_id'], 'index_generation': list(_signature(expected)),
                'inventory_generation': list(original), 'counts': counts}
            atomic_write_bytes(document, json.dumps(result, sort_keys=True).encode(), durable=True, mode=0o600)
    return result


def _index_context(cold, fixed, document):
    from stockagent.data_sync.packed_member_stream import read_stable_bytes

    document = document.absolute()
    _regular_private_directory(document.parent)
    expected_name = fixed.manifest_sha256 + '.json'
    if document.name != expected_name:
        raise SnapshotError('FinMind history index name differs from its fixed manifest')
    binding = json.loads(read_stable_bytes(document, maximum=32 * 1024))
    path = document.with_suffix('.sqlite')
    inventory, original = _authority(cold, fixed)
    if (binding.get('contract') != STATE or binding.get('manifest_sha256') != fixed.manifest_sha256
            or binding.get('snapshot_id') != fixed.manifest['snapshot_id']
            or binding.get('inventory_sha256') != fixed.manifest['archive']['inventory']['sha256']):
        raise SnapshotError('FinMind history index descriptor belongs to another release')
    try:
        signature = _signature(path)
    except FileNotFoundError as exc:
        raise HistoryIndexNeedsRebuild('FinMind derived E history index is missing') from exc
    info = path.lstat()
    if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o400 or info.st_nlink != 1:
        raise SnapshotError('FinMind history index generation differs')
    for name, observed in (('inventory_generation', original), ('index_generation', signature)):
        recorded = binding.get(name)
        if not isinstance(recorded, list) or recorded[1:] != list(observed[1:]):
            raise SnapshotError('FinMind history index generation differs')
    return binding, inventory, original, path, signature


@contextmanager
def _open_index_database(path, fixed):
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro&immutable=1', uri=True)) as db:
        if (db.execute('PRAGMA application_id').fetchone() != (_APP_ID,)
                or db.execute('SELECT sha FROM manifest').fetchall() != [(fixed.manifest_sha256,)]):
            raise SnapshotError('FinMind history index database belongs to another release')
        yield db


def _mount_proof(document, binding):
    from stockagent.data_sync.packed_member_stream import read_stable_bytes

    path = document.with_suffix('.mount-proof.json')
    identity = hashlib.sha256(json.dumps(binding, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    prior = {}
    try:
        prior = json.loads(read_stable_bytes(path, maximum=16*1024))
    except FileNotFoundError:
        pass
    if (not isinstance(prior, dict) or prior.get('contract') != MOUNT_PROOF
            or prior.get('descriptor_sha256') != identity or prior.get('state') != 'verified'):
        prior = {}
    return path, identity, prior


@contextmanager
def open_index(cold, fixed, document):
    binding, _, original, path, signature = _index_context(cold, fixed, document)
    if binding['inventory_generation'] != list(original) or binding['index_generation'] != list(signature):
        _, _, proof = _mount_proof(document, binding)
        if proof.get('inventory_generation') != list(original) or proof.get('index_generation') != list(signature):
            raise HistoryIndexNeedsMountProof('FinMind volume remounted; reauthenticate the fixed inventory')
    if _signature(path) != signature:
        raise SnapshotError('FinMind history index generation differs')
    with _open_index_database(path, fixed) as db:
        yield db, binding
    if _signature(path) != signature:
        raise SnapshotError('FinMind history index changed during use')


def _reauthenticate_index(cold, fixed, document, progress, guard):
    """Bind a remounted index to the original descriptor without writing another index."""
    from stockagent.data_sync.immutable_cache_files import payload_info, stable_payload_hash

    binding, inventory, original, path, signature = _index_context(cold, fixed, document)
    proof_path, identity, prior = _mount_proof(document, binding)
    size = signature[2]
    total_bytes = size + original[2] if prior.get('index_sha256') else size
    last_report = 0.0
    def hashing(done):
        nonlocal last_report
        now = time.monotonic()
        if done in (0, size, total_bytes) or now-last_report >= 5:
            guard()
            progress({'phase':'reauthenticating_D_history_index','completed_bytes':done,'total_bytes':total_bytes})
            last_report = now
    hashing(0)
    digest = stable_payload_hash(path, payload_info(path), progress=hashing)
    if prior.get('index_sha256') == digest:
        # The prior exact row comparison already authenticated these index bytes.
        if stable_payload_hash(inventory, payload_info(inventory), progress=lambda n:hashing(size+n)) != binding['inventory_sha256']:
            raise SnapshotError('FinMind remounted inventory checksum differs')
    else:
        # Authenticate legacy indexes once by comparing the sorted streams.
        # The iterator verifies the fixed compressed inventory's object hash.
        counts = {role: {'files': 0, 'directories': 0, 'logical_bytes': 0} for role in HISTORY_TREES}
        total = sum(fixed.manifest['source'][kind] for kind in ('files', 'directories', 'symlinks'))
        last = 0.0
        with _open_index_database(path, fixed) as db:
            indexed = iter(db.execute('SELECT path,body FROM entries ORDER BY path'))
            progress({'phase': 'reauthenticating_D_history_index', 'files_completed': 0, 'files_total': total})
            for number, row in enumerate(packed._iter_inventory(cold, fixed.manifest), 1):
                role = scope_for(row['path'])
                if role is not None:
                    expected = (row['path'], json.dumps(row, separators=(',', ':')).encode())
                    if next(indexed, None) != expected:
                        raise SnapshotError('FinMind remounted index row differs from the fixed inventory')
                    if row['kind'] == 'directory':
                        counts[role]['directories'] += 1
                    elif row['kind'] == 'file':
                        counts[role]['files'] += 1
                        counts[role]['logical_bytes'] += row['size']
                    else:
                        raise SnapshotError('FinMind frozen histories require regular files')
                if number % 8192 == 0 and time.monotonic()-last >= 5:
                    guard()
                    progress({'phase': 'reauthenticating_D_history_index', 'files_completed': number, 'files_total': total})
                    last = time.monotonic()
            if next(indexed, None) is not None or counts != binding['counts']:
                raise SnapshotError('FinMind remounted index coverage differs from the fixed inventory')
    guard()
    if _index_context(cold, fixed, document) != (binding, inventory, original, path, signature):
        raise SnapshotError('FinMind inventory or index changed during remount authentication')
    proof = {'contract': MOUNT_PROOF, 'state': 'verified', 'descriptor_sha256': identity,
             'inventory_generation': list(original), 'index_generation': list(signature), 'index_sha256': digest}
    atomic_write_bytes(proof_path, json.dumps(proof, sort_keys=True).encode(), durable=True, mode=0o600)
    with open_index(cold, fixed, document) as (_, accepted):
        return accepted


def _shard_members(path):
    from stockagent.data_sync.workspace_relocation import signature, walk

    root = signature(path)
    if stat.S_ISREG(root[2]):
        yield '', 'file', root
    elif stat.S_ISDIR(root[2]):
        yield '', 'directory', root
        yield from walk(path)
    else:
        raise SnapshotError(f'unexpected FinMind source entry: {path.name}')


def _compare_shard(db, root, name, saved):
    """One source directory, one bounded index range and an exact restart witness."""
    from stockagent.data_sync.workspace_relocation import digest, signature

    def members(witness):
        for relative, kind, generation in _shard_members(root):
            witness.update(os.fsencode(relative) + b'\0')
            witness.update(struct.pack('>QQQQqqQQQ', *generation))
            yield relative, kind, generation

    if saved:
        witness = hashlib.sha256()
        for _ in members(witness):
            pass
        if witness.hexdigest() == saved[0]:
            return (*saved, True)
    # Most symbol directories contain hundreds of members. An exceptional
    # large directory falls back to point lookups instead of an unbounded map.
    cursor = db.execute('SELECT path,body FROM entries WHERE path>=? AND path<? LIMIT 8193',
                        (name+'/', name+'0'))
    rows = dict(cursor)
    individual = len(rows) > 8192
    if individual:
        rows.clear()
    files = directories = logical_bytes = uncommitted = 0
    witness = hashlib.sha256()
    for relative, kind, generation in members(witness):
        member = name + '/' + relative if relative else name
        if not relative or individual:
            found = db.execute('SELECT body FROM entries WHERE path=?', (member,)).fetchone()
            body = found[0] if found else None
        else:
            body = rows.get(member)
        if body is None and kind == 'file' and empty_receipt_staging(member, generation[3]):
            uncommitted += 1
            continue
        row = json.loads(body) if body is not None else {}
        if row.get('path') != member or row.get('kind') != kind or row.get('mode') != stat.S_IMODE(generation[2]):
            raise SnapshotError(f'FinMind fixed D subtree misses a source name, type or mode: {member}')
        if kind == 'file':
            live = root/relative if relative else root
            if (row['size'] != generation[3] or digest(live, no_follow=True) != row['sha256']
                    or signature(live) != generation):
                raise SnapshotError(f'FinMind C source file differs from its fixed D SHA: {member}')
            files += 1
            logical_bytes += generation[3]
        else:
            directories += 1
    return witness.hexdigest(), files, directories, logical_bytes, uncommitted, False


def _compare_batch(index, root, prefix, group):
    with closing(sqlite3.connect(index.as_uri()+'?mode=ro&immutable=1', uri=True)) as db:
        return [(name, _compare_shard(db, root/name, prefix+'/'+name, saved)) for name, saved in group]


def _readonly_tree(path):
    return path.resolve(strict=True) == path and bool(os.statvfs(path).f_flag & os.ST_RDONLY)


def _shard_receipt(binding, scope, name, proof):
    return hashlib.sha256(json.dumps([binding, scope, name, *proof], separators=(',', ':')).encode()).hexdigest()


def shard_binding(descriptor, source, boot):
    return hashlib.sha256(json.dumps([descriptor, str(source), boot], sort_keys=True).encode()).hexdigest()


def comparison_origin(document, descriptor, source, scopes, prior, *, boot_history=Path('/var/lib/stockagent/boot-recovery')):
    """Find the boot that actually compared C and authenticate its sealed shard journal."""
    from stockagent.data_sync.packed_member_stream import read_stable_bytes
    from stockagent.data_sync.workspace_relocation import signature

    journal = document.with_suffix('.C-shards-v1.sqlite')
    stamp = list(_signature(journal))
    info = journal.lstat()
    if info.st_uid != os.geteuid() or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o600:
        raise SnapshotError('FinMind historical comparison journal ownership changed')
    def roots_match():
        return all(_readonly_tree(source/prefix) and signature(source/prefix)==scopes[scope_for(prefix)]['source_root_generation']
                   for prefix in SCOPES)
    if not roots_match():
        raise SnapshotError('FinMind original comparison roots are no longer fixed')
    previous = prior.get('comparison_boot_id')
    if (isinstance(previous,str) and prior.get('comparison_journal_generation') == stamp
            and prior.get('comparison_binding') == shard_binding(descriptor,source,previous)
            and type(prior.get('comparison_shards')) is int and prior['comparison_shards'] > 0):
        return {k:prior[k] for k in ('comparison_boot_id','comparison_binding','comparison_shards','comparison_journal_generation')}

    with closing(sqlite3.connect(journal.as_uri()+'?mode=ro', uri=True)) as db:
        bindings = db.execute('SELECT DISTINCT binding FROM shards LIMIT 2').fetchall()
        if len(bindings) != 1:
            raise SnapshotError('FinMind original shard journal contains an incomplete or mixed comparison')
        key = bindings[0][0]
        boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
        if shard_binding(descriptor,source,boot) != key:
            # Older comparators stored only the SHA of (descriptor, alias, boot).
            # Accept only an exact preimage from the prior handoff or boot owner.
            boot = next((b for b in (previous, *(scopes[k].get('comparison_boot_id') for k in HISTORY_TREES))
                         if isinstance(b,str) and shard_binding(descriptor,source,b)==key), None)
            if boot is None:
                _regular_private_directory(boot_history)
                for path in boot_history.glob('first-*.json'):
                    m = re.fullmatch(r'first-([0-9a-f-]{36})-[a-zA-Z0-9-]+\.json',path.name)
                    if m and shard_binding(descriptor,source,m[1]) == key:
                        record = json.loads(read_stable_bytes(path,maximum=4*1024**2))
                        if record.get('startup',{}).get('wsl_boot_id') == m[1]:
                            boot = m[1]
                            break
            if boot is None:
                raise SnapshotError('FinMind original comparison boot has no matching fixed receipt')
        total = 0
        for prefix in SCOPES:
            counts = [0,0,0,0]
            names = set(os.listdir(source/prefix))
            for name,sha,witness,*values in db.execute(
                    'SELECT name,proof_sha,witness,files,dirs,bytes,empty FROM shards WHERE scope=? AND binding=?', (prefix,key)):
                if (name not in names or not all(type(v) is int and v>=0 for v in values)
                        or sha != _shard_receipt(key,prefix,name,[witness,*values])):
                    raise SnapshotError('FinMind historical shard receipt or source name differs')
                names.remove(name)
                counts = [a+b for a,b in zip(counts,values)]
                total += 1
            report = scopes[scope_for(prefix)]
            if names or counts != [report[k] for k in ('files','directories','logical_bytes','empty_uncommitted_staging_files')]:
                raise SnapshotError('FinMind historical comparison totals differ from the completed scope')
        if (not total or db.execute('SELECT count(*) FROM shards').fetchone() != (total,)
                or list(_signature(journal)) != stamp or not roots_match()):
            raise SnapshotError('FinMind historical comparison journal or scope changed during validation')
    return {'comparison_boot_id':boot,'comparison_binding':key,'comparison_shards':total,'comparison_journal_generation':stamp}


def compare_C(cold, fixed, document, source, *, progress=lambda _event: None, workers=4):
    """Authenticate D at both boundaries. Compare read-only C against E between them."""
    from stockagent.data_sync.workspace_relocation import signature, _bounded_as_ready

    if type(workers) is not int or not 1 <= workers <= 8:
        raise ValueError('history comparison requires one through eight workers')
    index = document.with_suffix('.sqlite')
    lock = cold/'.local-state/locks/publish-retention-global.lock'

    def fixed_binding():
        with packed._try_publication_lock(lock, shared=True), open_index(cold, fixed, document) as (_, binding):
            objects = {}
            for obj in fixed.manifest['archive']['objects']:
                path = packed._read_object_path(cold, obj['relpath'], 'FinMind original object')
                generation = packed._source_stat(path.lstat())
                if generation[2] != obj['bytes']:
                    raise SnapshotError('FinMind fixed D object length changed')
                objects[obj['sha256']] = generation
            return binding, objects

    binding, original = fixed_binding()
    maximum = sum(row['files'] for row in binding['counts'].values())
    checkpoint = document.with_suffix('.C-shards-v1.sqlite')
    if checkpoint.is_symlink() or checkpoint.exists() and (
            not checkpoint.is_file() or checkpoint.stat().st_uid != os.geteuid() or checkpoint.stat().st_nlink != 1):
        raise SnapshotError('FinMind history checkpoint is redirected')
    result = {}
    inspected = reused = 0
    roots = {}
    with closing(sqlite3.connect(checkpoint)) as journal:
        checkpoint.chmod(0o600)
        journal.execute('CREATE TABLE IF NOT EXISTS shards (scope TEXT, name TEXT, binding TEXT, proof_sha TEXT, '
                        'witness TEXT, files INTEGER, dirs INTEGER, bytes INTEGER, empty INTEGER, '
                        'PRIMARY KEY(scope,name)) WITHOUT ROWID')
        boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
        identity = shard_binding(binding, source, boot)
        for prefix in SCOPES:
            root = source/prefix
            before = signature(root)
            if not stat.S_ISDIR(before[2]) or not _readonly_tree(root):
                raise SnapshotError('FinMind retained C source is not its readonly bind')
            with closing(sqlite3.connect(index.as_uri()+'?mode=ro&immutable=1', uri=True)) as db:
                head = db.execute('SELECT body FROM entries WHERE path=?', (prefix,)).fetchone()
            if not head or json.loads(head[0]).get('mode') != stat.S_IMODE(before[2]):
                raise SnapshotError('FinMind fixed directory mode differs from source')
            roots[root] = before
            role = scope_for(prefix)
            files = directories = logical_bytes = uncommitted = 0
            previous = {}
            for name, checksum, *proof in journal.execute(
                    'SELECT name,proof_sha,witness,files,dirs,bytes,empty FROM shards WHERE scope=? AND binding=?',
                    (prefix, identity)):
                if checksum == _shard_receipt(identity, prefix, name, proof):
                    previous[name] = proof
            names = iter((name, previous.get(name)) for name in sorted(os.listdir(root)))
            groups = iter(lambda: list(islice(names, 8)), [])
            worker = partial(_compare_batch, index, root, prefix)
            finished = (map(worker, groups) if workers == 1 else
                        _bounded_as_ready(groups, worker, workers=workers, processes=True))
            last = 0.0
            for batch in finished:
                for name, (witness, count, dirs, size, empty, reused_hash) in batch:
                    if not reused_hash:
                        proof = (witness, count, dirs, size, empty)
                        journal.execute('INSERT OR REPLACE INTO shards VALUES(?,?,?,?,?,?,?,?,?)',
                                        (prefix, name, identity, _shard_receipt(identity,prefix,name,proof), *proof))
                    files += count
                    directories += dirs
                    logical_bytes += size
                    uncommitted += empty
                    inspected += count
                    reused += count if reused_hash else 0
                if time.monotonic() - last >= 5:
                    journal.commit()
                    progress({'phase': 'comparing_C_history', 'files_completed': inspected, 'files_total': maximum,
                              'scope': role, 'workers': workers, 'checkpoint_reused_files': reused})
                    last = time.monotonic()
            journal.commit()
            result[role] = {'files': files, 'directories': directories, 'logical_bytes': logical_bytes,
                            'comparison_boot_id': boot,
                            'source_root_generation': before, 'empty_uncommitted_staging_files': uncommitted}
    if any(signature(root) != stamp or not _readonly_tree(root) for root, stamp in roots.items()):
        raise SnapshotError('FinMind retained C root changed while comparing')
    if fixed_binding() != (binding, original):
        raise SnapshotError('FinMind fixed D generation changed while comparing C')
    return result


def _enter_reader_lock(reader, lock, *, receipt_pin=None):
    """Wait for the same physical publisher lock before any E reserve, decode or receipt change."""
    # Only a completed Complement request holding its response can outlast the
    # usual interactive timeout. Ten minutes spans two normal cold-tier turns.
    deadline = time.monotonic() + (600 if receipt_pin is not None else 3)
    pause = 0.2
    original = _signature(lock) if receipt_pin is not None else None

    def guard():
        if receipt_pin is not None and (_signature(reader_pin()) != receipt_pin or _signature(lock) != original):
            raise SnapshotError('FinMind retained receipt reader authority changed while waiting')

    while True:
        guard()
        try:
            reader.enter_context(packed._try_publication_lock(lock, shared=True))
        except packed.PackedPublicationBusy as busy:
            if receipt_pin is not None and (busy.lock_path != lock or busy.shared is not True
                                             or busy.lock_identity != original[:2]):
                raise
            remaining = deadline-time.monotonic()
            if remaining <= 0:
                raise
            time.sleep(min(pause, remaining))
            if receipt_pin is not None:
                pause = min(2.0, pause*2)
        else:
            guard()
            return


def _indexed_files(db, names, *, missing_ok=False):
    """Batch exact primary-key probes, preserving request order and miss semantics."""
    width = db.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER)
    if width < 1:
        raise SnapshotError('FinMind index cannot bind a name')
    selected = []
    for start in range(0, len(names), width):
        batch = names[start:start+width]
        for name in batch:
            if (not isinstance(name, str) or scope_for(name) is None
                    or packed._safe_relative_path(name, 'FinMind history member').as_posix() != name):
                raise SnapshotError('FinMind history request is outside the frozen scope')
        # Expand bound keys, never user-supplied SQL. CROSS JOIN keeps the
        # request as outer loop, so an index with millions of unrelated rows
        # cannot become the driving table. The same query serves both readers.
        keys = ','.join(['(?)'] * len(batch))
        query = ('WITH requested(path) AS (VALUES ' + keys + ') '
                 'SELECT e.path,e.body FROM requested AS q CROSS JOIN entries AS e ON e.path=q.path')
        found = {}
        for name, body in db.execute(query, batch):
            row = json.loads(body)
            if (name in found or row['path'] != name or row['kind'] != 'file'
                    or type(row['size']) is not int or row['size'] < 0):
                raise SnapshotError('FinMind history request does not name a regular file')
            found[name] = row
        for name in batch:
            if name in found:
                selected.append(found.pop(name))
            elif not missing_ok:
                raise HistoryMemberNotFound(name)
        if found:
            raise SnapshotError('FinMind index provided an unrequested member')
    return selected


def _selected_objects(cold, fixed, selected):
    needed = {digest for row in selected for digest, _ in packed._storage_extents(row['storage'], row['size'])}
    signatures = {}
    largest_directory = 0
    for obj in fixed.manifest['archive']['objects']:
        if obj['sha256'] not in needed:
            continue
        needed.remove(obj['sha256'])
        path = packed._read_object_path(cold, obj['relpath'], 'FinMind original object')
        signature = _signature(path)
        if signature[2] != obj['bytes']:
            raise SnapshotError('FinMind original packed object length differs')
        signatures[path] = signature
        if obj['kind'] == 'pack':
            largest_directory = max(largest_directory, obj.get('file_count', packed.MAX_PACK_MEMBERS))
        if not needed:
            break
    if needed:
        raise SnapshotError('FinMind original object is absent from its fixed manifest')
    return signatures, largest_directory


def _check_originals(cold, signatures):
    if any(_signature(path) != sig for path, sig in signatures.items()):
        raise SnapshotError('FinMind original packed object changed during read')
    packed._check_packed_read_authority(cold)


class _DecodeCapacity:
    """Admit overlapping readers against visible host/cgroup RAM, never E."""
    def __init__(self):
        self.lock = threading.Lock()
        self.inflight = 0

    @contextmanager
    def reserve(self, amount):
        from stockagent.data_sync.packed_sqlite_delta import resident_memory_headroom

        with self.lock:
            if self.inflight + amount > resident_memory_headroom():
                raise SnapshotError('FinMind direct history batch exceeds available RAM; split by pack')
            self.inflight += amount
        try:
            yield
        finally:
            with self.lock:
                self.inflight -= amount


_decode_capacity = _DecodeCapacity()
if hasattr(os, 'register_at_fork'):
    os.register_at_fork(after_in_child=_decode_capacity.__init__)


# Reuse directory metadata only. Each window still obtains its own file
# descriptor, revalidates the generation, opens the local ZIP header and
# verifies CRC, uncompressed length and the manifest SHA of every member.
import zipfile as _receipt_zip
class _ReceiptDirectory(_receipt_zip.ZipFile):
    _slot = None
    _guard = threading.Lock()

    def __init__(self, path, mode="r", *, identity):
        if mode != 'r' or not isinstance(path, Path):
            raise SnapshotError("only fixed local receipt packs can use the directory reader")
        self._identity = identity
        super().__init__(path, mode=mode)

    def _RealGetContents(self):
        from stockagent.data_sync.packed_sqlite_delta import resident_memory_headroom
        code = type(self)
        st = os.fstat(self.fp.fileno())
        sig = packed._source_stat(st)
        if sig != self._identity:
            raise SnapshotError('FinMind descriptor does not match the selected object')
        # One cached immutable directory in this process. No files, payloads
        # or authority decisions survive the reader lease.
        key = (self.filename, sig)
        with code._guard:
            prior = code._slot
            if prior and prior[0] == key and prior[1] <= resident_memory_headroom() // 8:
                self.NameToInfo, self.filelist, self.start_dir, self._comment = prior[2:]
                return
            code._slot = None
            del prior
            super()._RealGetContents()
            if packed._source_stat(os.fstat(self.fp.fileno())) != sig:
                raise SnapshotError("FinMind receipt archive changed during directory load")
            if len(self.NameToInfo) != len(self.filelist):
                raise SnapshotError("ambiguous duplicate receipt pack member")
            cost = sum(2048 + 8 * len(x.filename) + len(x.extra) + len(x.comment) for x in self.filelist)
            if cost and cost <= resident_memory_headroom() // 8:
                code._slot = (key, cost, self.NameToInfo, self.filelist, self.start_dir, self._comment)


def _reset_directory():
    _ReceiptDirectory._slot = None
    _ReceiptDirectory._guard = threading.Lock()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_directory)


def _read_indexed_bytes(cold, fixed, document, names, *, receipt_pin=None):
    """One publication lease, immutable SQLite index and physical ZIP pass per request.

    Accepted bytes remain private until all SHA, source, pin and index checks pass.
    Only the pinned Complement lookup may report an exact index miss as None.
    """
    if not isinstance(names, (list, tuple)) or not names:
        raise SnapshotError('FinMind direct history requires a nonempty list or tuple')
    cold = cold.absolute()
    receipts = receipt_pin is not None
    lock = cold/'.local-state/locks/publish-retention-global.lock'
    with ExitStack() as reader:
        names = tuple(names)
        if any(not isinstance(name, str) for name in names) or len(set(names)) != len(names):
            raise SnapshotError('FinMind direct history names are invalid or duplicated')
        if receipts and any(scope_for(name) != 'receipts' or not name.endswith('.json') for name in names):
            raise SnapshotError('only retained original receipts can wait for a publication')
        _enter_reader_lock(reader, lock, receipt_pin=receipt_pin)
        # A queued downloader may wait up to ten minutes. Admit index rows
        # only when it can actually read them, before opening the database.
        reader.enter_context(_decode_capacity.reserve(len(names) * 4096))
        inventory = packed._read_object_path(cold, fixed.manifest['archive']['inventory']['relpath'],
                                             'FinMind fixed inventory')
        control = {path: _signature(path) for path in (fixed.manifest_path, inventory, lock, document)}
        if receipts:
            control[reader_pin()] = receipt_pin
        with open_index(cold, fixed, document) as (db, _):
            selected = _indexed_files(db, names, missing_ok=receipts)
            by_name = {row['path']: row for row in selected}
            largest = max((row['size'] for row in selected), default=0)
            if receipts and largest > 16 * 1024**2:
                raise SnapshotError('FinMind retained receipt exceeds its byte limit')
            result = dict.fromkeys(names)
            if selected:
                signatures, members = _selected_objects(cold, fixed, selected)
                control.update(signatures)
                # Bytes already returned, one member being joined, decompressor
                # buffers and one physical ZIP directory. No fixed batch ceiling.
                peak = sum(row['size'] for row in selected) + largest + 2048 * members
                reader.enter_context(_decode_capacity.reserve(peak + 2 * min(largest, 8 * 1024**2)))

                def consume(stream, row):
                    name = row['path']
                    if by_name.pop(name, None) != row:
                        raise SnapshotError('FinMind direct member is unexpected or duplicated')
                    result[name] = b''.join(packed._verified_member_blocks(
                        stream, row['size'], row['sha256'], label=name))

                packed._materialize_indexed_files(cold, fixed.manifest, selected, None,
                    d_primary_native_blob_reads=False, d_primary_native_pack_reads=False,
                    durable=False, on_copy=None, durability_queue=None, consume_file=consume,
                    receipt_directory=(lambda path, mode: _ReceiptDirectory(
                        path, mode, identity=signatures[path])) if receipts else None)
                if by_name:
                    raise SnapshotError('FinMind direct member was not delivered')
        _check_originals(cold, control)
    return result


def read_fixed_history_bytes(snapshot_id, manifest_sha256, names):
    """Read originals in request order without extracting a second workset."""
    from stockagent.data_sync import workspace_volume as volume

    config = volume.configuration()
    volume.check(c=config)
    cold = Path(config['cold_root'])/'.local-state/private-history'
    fixed = packed.resolve_packed_snapshot_id(cold, DATASET, snapshot_id, require_objects=False)
    if fixed.manifest_sha256 != manifest_sha256:
        raise SnapshotError('FinMind on-demand request differs from its fixed D version')
    document = Path(config['mount_point'])/'migration'/STATE/(manifest_sha256+'.json')
    return _read_indexed_bytes(cold, fixed, document, names)


@contextmanager
def materialize(cold, fixed, document, names, workspace, *, reserve=lambda _n: nullcontext(), receipt_pin=None):
    """Decode selected originals to a leased E work directory, once per demand."""
    cold, workspace = cold.absolute(), workspace.absolute()
    _regular_private_directory(workspace)
    names = tuple(names)
    if not 1 <= len(names) <= 4096 or len(set(names)) != len(names):
        raise SnapshotError('FinMind history read requires a bounded list of distinct names')
    if receipt_pin is not None and (len(names) != 1 or scope_for(names[0]) != 'receipts'
                                    or not names[0].endswith('.json')):
        raise SnapshotError('only a retained original receipt can wait for a publication')
    with ExitStack() as working:
        reader = working.enter_context(ExitStack())
        lock = cold/'.local-state/locks/publish-retention-global.lock'
        _enter_reader_lock(reader, lock, receipt_pin=receipt_pin)
        with open_index(cold, fixed, document) as (db, _):
            selected = _indexed_files(db, names)
        total = sum(row['size'] for row in selected)
        if not 0 <= total <= _REQUEST_LIMIT:
            raise SnapshotError('FinMind history request exceeds its E read allowance')
        signatures, _ = _selected_objects(cold, fixed, selected)
        with reserve(total + len(selected) * 8192):
            scratch = workspace/'reader-worksets'
            scratch.mkdir(mode=0o700, exist_ok=True)
            _regular_private_directory(scratch)
            if scratch.stat().st_dev != workspace.stat().st_dev:
                raise SnapshotError('FinMind on-demand worksets are outside the E workspace')
            directory = Path(working.enter_context(
                tempfile.TemporaryDirectory(prefix='finmind-history-read-', dir=scratch)))

            def destination(row):
                target = directory.joinpath(*PurePosixPath(row['path']).parts)
                target.parent.mkdir(parents=True, exist_ok=True)
                return target

            packed._materialize_indexed_files(cold, fixed.manifest, selected, destination,
                d_primary_native_blob_reads=False, d_primary_native_pack_reads=False,
                durable=False, on_copy=None, durability_queue=None)
            _check_originals(cold, signatures)
        reader.close()
        yield directory


@contextmanager
def open_fixed_history(snapshot_id, manifest_sha256, names):
    """Resolve a caller's fixed FinMind history version and stage only its members on E."""
    from stockagent.data_sync import workspace_volume as volume

    config = volume.configuration()
    volume.check(c=config)
    cold = Path(config['cold_root'])/'.local-state/private-history'
    workspace = Path(config['mount_point'])/'migration'/STATE
    fixed = packed.resolve_packed_snapshot_id(cold, DATASET, snapshot_id, require_objects=False)
    if fixed.manifest_sha256 != manifest_sha256:
        raise SnapshotError('FinMind on-demand request differs from its fixed D version')
    with materialize(cold, fixed, workspace/(fixed.manifest_sha256+'.json'), names, workspace,
                     reserve=lambda size: reserve_E(workspace, size, transient_read=True)) as working:
        yield working


@contextmanager
def open_retained_member(owner_root, member_path, *, receipt_writer=False):
    """Borrow one original from the pinned FinMind reader without copying its tree."""
    from stockagent.data_sync import provider_workspace, workspace_volume as volume

    owner_root, member_path = Path(owner_root).absolute(), Path(member_path).absolute()
    if owner_root != provider_workspace.ROOT/'data_finmind/complement':
        raise HistoryMemberNotFound('FinMind reader is not enrolled for this owner')
    if not member_path.is_relative_to(owner_root):
        raise SnapshotError('FinMind requested path is outside the original owner')
    name = 'complement/' + member_path.relative_to(owner_root).as_posix()
    if scope_for(name) is None:
        raise SnapshotError('FinMind requested path is outside the retained scopes')
    pin = reader_pin()
    if not os.path.lexists(pin) and not pin.parent.exists():
        raise HistoryMemberNotFound(name)
    config = volume.configuration()
    volume.check(c=config)
    cold = Path(config['cold_root'])/'.local-state/private-history'
    receipt_generation = _signature(pin) if receipt_writer else None
    selected = packed.resolve_packed_pin(cold, pin, expected_dataset=DATASET, require_objects=False)
    workspace = Path(config['mount_point'])/'migration'/STATE
    with materialize(cold, selected, workspace/(selected.manifest_sha256+'.json'), [name], workspace,
                     receipt_pin=receipt_generation,
                     reserve=lambda size: reserve_E(workspace, size, transient_read=True)) as staged:
        yield staged/name, selected.manifest_sha256


def retained_receipts(owner_root, receipt_paths):
    """Look up a batch of missing Complement originals in input order."""
    from stockagent.data_sync import provider_workspace, workspace_volume as volume
    from stockagent.data_sync.cold_primary import pin_read_batch

    if not isinstance(receipt_paths, (tuple, list)) or not receipt_paths:
        raise SnapshotError('FinMind receipts require a nonempty list or tuple')
    owner_root = Path(owner_root).absolute()
    if owner_root != provider_workspace.ROOT/'data_finmind/complement':
        return (None,) * len(receipt_paths)
    scope = owner_root/'receipts/USStockPriceMinute'
    paths = tuple(Path(path).absolute() for path in receipt_paths)
    if any(not path.is_relative_to(scope) for path in paths):
        raise SnapshotError('FinMind receipt lookup is outside its retained scope')
    names = tuple('complement/' + path.relative_to(owner_root).as_posix() for path in paths)
    if any(not name.endswith('.json') or packed._safe_relative_path(name, 'FinMind receipt').as_posix() != name
           for name in names):
        raise SnapshotError('FinMind receipt lookup requires exact retained JSON paths')
    if scope.is_dir() and _readonly_tree(scope):
        # The legacy C directory can still answer existence queries locally.
        placement = provider_workspace.load()['providers'].get('finmind')
        if placement:
            original = Path(placement['backup'])/'complement/receipts/USStockPriceMinute'
            if original.is_dir() and scope.samefile(original):
                return (None,) * len(paths)
    pin = reader_pin()
    if not os.path.lexists(pin) and not pin.parent.exists():
        return (None,) * len(paths)
    config = volume.configuration()
    volume.check(c=config)
    cold = Path(config['cold_root'])/'.local-state/private-history'
    generation = _signature(pin)
    with pin_read_batch(Path(config['cold_root'])):
        fixed = _receipt_versions.resolve(cold, pin, generation)
        document = Path(config['mount_point'])/'migration'/STATE/(fixed.manifest_sha256+'.json')
        data = _read_indexed_bytes(cold, fixed, document, tuple(dict.fromkeys(names)), receipt_pin=generation)
    return tuple(data[name] for name in names)


def retained_receipt(owner_root, receipt_path):
    """Keep the downloader's scalar API on the same direct, pinned reader."""
    return retained_receipts(owner_root, (receipt_path,))[0]


@contextmanager
def reserve_E(state, bytes_required, *, transient_read=False, fixed_control=False, retirement_wave=False):
    from stockagent.data_sync import workspace_volume as volume
    from stockagent.data_sync.completed_forward_capacity import reserve_capacity

    config = volume.configuration()
    workspace = Path(config['mount_point'])
    if not state.is_relative_to(workspace/'migration'):
        raise SnapshotError('FinMind history metadata is outside the E workspace')
    if transient_read and (state != workspace/'migration'/STATE
                           or bytes_required > _REQUEST_LIMIT + 4096 * 8192):
        raise SnapshotError('transient FinMind history request exceeds the fixed reader workspace')
    if fixed_control and (state != workspace/'migration'/STATE or bytes_required != 64*1024 or transient_read):
        raise SnapshotError('FinMind reader proof must use the fixed control allocation')
    if retirement_wave and (state != workspace/'migration'/STATE or fixed_control or transient_read
                            or not 65536 < bytes_required <= 32*1024**2+65536):
        raise SnapshotError('FinMind retirement journal exceeds its bounded workspace')
    key = hashlib.sha256(STATE.encode()).hexdigest()
    temporary = fixed_control or transient_read or retirement_wave
    if temporary and volume.scratch_write_reserve(config, migration=True) < config['minimum_free_bytes']:
        with volume.reserve_write(bytes_required, key=key, c=config, migration=True):
            yield
        return
    # Short-lived reads are bounded to the selected originals, from an
    # already sealed D release. Count ext4's protected blocks toward the
    # guest reserve. The Windows E backing reserve remains fully enforced.
    minimum = volume.guest_write_reserve(config, sealed_drain=transient_read)
    namespace = workspace/'migration/provider-state-temporary-20261103/capacity-leases'
    with reserve_capacity(namespace, key=key, maximum_growth_bytes=bytes_required,
            capacity_bytes=2**63-1, minimum_free_bytes=minimum) as lease:
        volume.admit(bytes_required + lease['other_reserved_growth_bytes'], c=config,
                     sealed_drain=transient_read)
        yield
