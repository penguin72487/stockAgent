"""A fixed independent-file selection inside the reviewed close rollback root.

Unselected shared names stay with their original service. This is a partial
source, never a complete historical ledger or a generic namespace bypass.
"""
from __future__ import annotations

from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
import uuid

from stockagent.data_sync import offline_replay_policy as policy
from stockagent.data_sync import workspace_relocation as relocation, workspace_source_handoff as handoff
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json

DATASET = 'offline-candidate-close-independent-20261112'
PARENT = 'offline-candidate-close-20261112'
CONTRACT = 'stockagent.offline_candidate_selected_files.v1'
SOURCE_ROOT = Path(__file__).resolve().parents[2]/'service_data/live'
PRESERVED = ('.download.lock', 'receipt.json')
CLOSED_ALIAS_SCOPE = 'closed_ledger_alias_payload'
CLOSED_ALIAS_ROOT = 'tw_day_trade_unit_mgda_projection_l1.addition.s06xjidx'
CLOSED_ALIAS_INODE = 72722781
CLOSED_SIGNAL = 'ledger/signals.jsonl'


def _scope(source, dataset):
    if dataset not in {DATASET, PARENT} or source != SOURCE_ROOT/policy.ENROLLED[PARENT]:
        raise SnapshotError('partial candidate is outside the reviewed close scope')
    inode, receipt, digest = policy.SINGLE_SOURCES[PARENT]
    if (source.is_symlink() or source.resolve(strict=True) != source or source.stat().st_ino != inode
            or relocation.digest(source/receipt, no_follow=True) != digest):
        raise SnapshotError('partial candidate root or original receipt changed')
    return inode, digest


def closed_alias_root(source: Path) -> Path:
    root = source.parent/CLOSED_ALIAS_ROOT
    if root.resolve(strict=True) != root or not root.is_dir() or root.stat().st_ino != CLOSED_ALIAS_INODE:
        raise SnapshotError('reviewed closed ledger alias root differs')
    return root


def _closed_alias_members(source: Path, index: Path) -> tuple[set[str], dict]:
    if index is None:
        raise SnapshotError('closed ledger selection requires its original index location')
    previous = index.parent.parent.parent/DATASET/'source-index/files.sqlite'
    proof = binding(previous)
    validate(source, previous, DATASET, proof)
    def control(path):
        if path.parent.resolve(strict=True) != path.parent:
            raise SnapshotError('closed ledger predecessor control parent differs')
        with os.fdopen(os.open(path, os.O_NOFOLLOW | os.O_RDONLY | os.O_NONBLOCK), 'rb') as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= 128*1024:
                raise SnapshotError('closed ledger predecessor control is not a bounded regular file')
            payload = stream.read(128*1024+1)
            if len(payload) != info.st_size or relocation.signature_from_stat(info) != relocation.signature(path):
                raise SnapshotError('closed ledger predecessor control changed during observation')
            return json.loads(payload)
    first = control(source/'COLD_SOURCE_PARTIAL.json')
    signal = control(source/(CLOSED_SIGNAL+'.cold-restore.json'))
    fixed_signal = signal.get('selection', {})
    if (first.get('source_selection') != proof or first.get('dataset') != DATASET
            or signal.get('contract') != 'verified_D_prefix_retired_signal_aliases_v1'
            or signal.get('restore_only_signal_prefix') is not True or signal.get('complete_ledger_restore') is not False
            or fixed_signal.get('aliases') != [str(source/CLOSED_SIGNAL), str(closed_alias_root(source)/'signals.jsonl')]):
        raise SnapshotError('closed ledger predecessor bindings differ')
    with closing(sqlite3.connect(f'file:{previous}?mode=ro', uri=True)) as db:
        names = {name for name, in db.execute('SELECT path FROM retained')}
    if CLOSED_SIGNAL not in names or not all(name.startswith('ledger/') for name in names):
        raise SnapshotError('closed ledger retained namespace differs')
    return names-{CLOSED_SIGNAL}, {'partial_reader': first, 'signal_reader': {
        'dataset': 'tw-paper-closed-signal-recovery', 'snapshot_id': fixed_signal['snapshot_id'],
        'manifest_sha256': fixed_signal['D_manifest_sha256'],
        'logical_bytes': fixed_signal['logical_bytes'], 'logical_sha256': fixed_signal['logical_sha256']}}


def census(source: Path, *, dataset=DATASET, index: Path | None = None) -> tuple[list, list, dict]:
    _scope(source, dataset)
    closed = dataset == PARENT
    if closed:
        members, components = _closed_alias_members(source, index)
        paired = closed_alias_root(source)
    entries = list(relocation.walk(source))
    directories = {name: (kind, sig) for name, kind, sig in entries if kind == 'directory'}
    selected, retained, parents = [], [], set()
    device = source.stat().st_dev
    for name, kind, sig in entries:
        if kind == 'directory':
            continue
        if kind != 'file' or sig[0] != device:
            raise SnapshotError('partial candidate has redirected, special or cross-device members')
        if closed and name in members:
            other = paired/name.removeprefix('ledger/')
            if other.parent.resolve(strict=True) != other.parent or sig[8] != 2 or relocation.signature(other) != sig:
                raise SnapshotError('closed ledger path no longer names its reviewed alias')
        selected_member = (name in members or name == '.download.lock') if closed else (
            sig[8] == 1 and name != 'COLD_SOURCE_PARTIAL.json')
        if selected_member:
            selected.append((name, kind, sig))
            parents.update(p.as_posix() for p in Path(name).parents if p != Path('.'))
        else:
            retained.append((name, sig))
    for name in sorted(parents):
        if name not in directories:
            raise SnapshotError('partial candidate selected parent is absent')
        selected.append((name, *directories[name]))
    selected.sort(key=lambda row: row[0])
    files = [(name, sig) for name, kind, sig in selected if kind == 'file']
    names = {name for name, _ in files}
    if closed and (names != members | {'.download.lock'} or
                   {name for name, _ in retained} != {'receipt.json', 'COLD_SOURCE_PARTIAL.json',
                                                        CLOSED_SIGNAL+'.cold-restore.json'}):
        raise SnapshotError('unreviewed names in closed ledger alias source')
    if not closed and 'receipt.json' not in names:
        raise SnapshotError('partial source must retain its original receipt')
    summary = {'files': sum(name != '.download.lock' for name, _ in files),
               'logical_bytes': sum(sig[3] for _, sig in files),
               'allocated_bytes': 0 if closed else sum((source/name).stat().st_blocks*512 for name, _ in files),
               'retained_shared_files': len(retained),
               'retained_shared_bytes': sum(sig[3] for _, sig in retained),
               'source_scope': CLOSED_ALIAS_SCOPE if closed else 'independent_files_only'}
    if closed:
        summary['predecessor_readers'] = components
    return selected, retained, summary


def _rows_digest(rows):
    digest = hashlib.sha256()
    for row in rows:
        digest.update(json.dumps(list(row), ensure_ascii=False, separators=(',', ':')).encode()+b'\n')
    return digest.hexdigest()


def binding(index: Path) -> dict:
    with closing(sqlite3.connect(f'file:{index}?mode=ro', uri=True)) as db:
        row = db.execute("SELECT value FROM selection_meta WHERE key='selection'").fetchone()
    if row is None:
        raise SnapshotError('partial candidate selection binding is absent')
    return json.loads(row[0])


def validate(source: Path, index: Path, dataset: str, proof: dict) -> dict:
    inode, receipt_sha = _scope(source, dataset)
    if index.is_symlink() or not index.is_file() or index.resolve(strict=True) != index:
        raise SnapshotError('partial candidate index redirected')
    intent_path = index.parent/'intent.json'
    if intent_path.is_symlink() or intent_path.stat().st_size > 128*1024:
        raise SnapshotError('partial candidate intent differs')
    intent = json.loads(intent_path.read_bytes())
    if (intent.get('contract') != CONTRACT or intent.get('state') != 'indexed'
            or intent.get('source') != str(source) or intent.get('dataset') != dataset
            or not isinstance(proof, dict) or proof.get('contract') != CONTRACT
            or proof.get('dataset') != dataset
            or proof.get('source_root_inode') != inode or proof.get('receipt_sha256') != receipt_sha
            or proof != binding(index) or intent.get('selection') != proof):
        raise SnapshotError('partial candidate fixed selection identity differs')
    closed = dataset == PARENT
    if closed:
        members, components = _closed_alias_members(source, index)
        if proof.get('source_scope') != CLOSED_ALIAS_SCOPE or proof.get('predecessor_readers') != components:
            raise SnapshotError('closed ledger selected source scope differs')
    with closing(sqlite3.connect(f'file:{index}?mode=ro', uri=True)) as db:
        actual = _rows_digest(db.execute('SELECT path,kind,sig,bytes FROM files ORDER BY path'))
        retained = _rows_digest(db.execute('SELECT path,sig,bytes FROM retained ORDER BY path'))
        if actual != proof.get('selected_namespace_sha256') or retained != proof.get('retained_namespace_sha256'):
            raise SnapshotError('partial candidate selection membership changed')
        indexed = set()
        for name, kind, encoded, size in db.execute('SELECT path,kind,sig,bytes FROM files ORDER BY path'):
            from stockagent.data_sync.packed_snapshots import _safe_relative_path
            _safe_relative_path(name, 'selected candidate path')
            sig = json.loads(encoded)
            if kind == 'file':
                indexed.add(name)
            expected_links = 2 if closed and name != '.download.lock' else 1
            if (kind not in {'file', 'directory'} or not isinstance(sig, list) or len(sig) != 9
                    or kind == 'file' and (sig[8] != expected_links or size != sig[3] or not stat.S_ISREG(sig[2]))
                    or kind == 'directory' and (size != 0 or not stat.S_ISDIR(sig[2]))):
                raise SnapshotError('partial candidate index admits a non-independent member')
        if closed and indexed != members | {'.download.lock'}:
            raise SnapshotError('closed ledger index differs from its fixed predecessor')
    return intent


def check_source(source, db, proof, *, original_inode, original_lock_inode, source_rebind=None, progress=None):
    """Validate every selected name; unselected live bytes are not inputs."""
    info = source.lstat()
    if source.is_symlink() or not stat.S_ISDIR(info.st_mode) or info.st_ino != original_inode:
        raise SnapshotError('partial source root identity changed')
    total = db.execute('SELECT count(*) FROM files').fetchone()[0]
    if progress:
        progress(0, total)
    for done, (name, kind, encoded) in enumerate(db.execute('SELECT path,kind,sig FROM files ORDER BY path'), 1):
        path = source/name
        if path.parent.resolve(strict=True) != path.parent:
            raise SnapshotError('partial source parent redirected')
        actual, expected = relocation.signature(path), json.loads(encoded)
        if name == '.download.lock':
            valid = kind == 'file' and actual[1] == original_lock_inode and actual[8] == 1
        elif kind == 'directory':
            # These are parent containers, not a full-directory snapshot.
            # Unselected children may change size/clocks/link counts; keep
            # the parent inode, device, type/mode and ownership fixed.
            comparable = list(actual)
            for field in (3, 4, 5, 8):
                comparable[field] = expected[field]
            valid = handoff._same_source_generation(comparable, expected, source_rebind)
        else:
            valid = handoff._same_source_generation(actual, expected, source_rebind)
        if not valid:
            raise SnapshotError('selected source generation changed')
        if progress and (done % 1024 == 0 or done == total):
            progress(done, total)


def hash_index(source: Path, evidence: Path, *, guard, progress, dataset=DATASET):
    """Atomically fix membership, then use the original resumable SHA loop."""
    from stockagent.data_sync.offline_replay_pairs import hash_index_rows
    evidence.mkdir(mode=0o700, parents=True, exist_ok=True)
    if evidence.resolve(strict=True) != evidence:
        raise SnapshotError('partial source index root redirected')
    index = evidence/'files.sqlite'
    if not index.exists():
        selected, retained, summary = census(source, dataset=dataset, index=index)
        inode, receipt_sha = _scope(source, dataset)
        temporary = evidence/(uuid.uuid4().hex+'.partial.sqlite')
        fd = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        os.close(fd)
        try:
            with closing(sqlite3.connect(temporary)) as db:
                db.execute('PRAGMA synchronous=FULL')
                db.execute('CREATE TABLE files (path TEXT PRIMARY KEY,kind TEXT,sig TEXT,sha TEXT,bytes INTEGER,state TEXT)')
                db.execute('CREATE TABLE retained (path TEXT PRIMARY KEY,sig TEXT,bytes INTEGER)')
                db.execute('CREATE TABLE selection_meta (key TEXT PRIMARY KEY,value TEXT)')
                db.executemany('INSERT INTO files VALUES (?,?,?,NULL,?,?)', [
                    (name, kind, json.dumps(sig), sig[3] if kind == 'file' else 0, 'pending')
                    for name, kind, sig in selected])
                db.executemany('INSERT INTO retained VALUES (?,?,?)', [
                    (name, json.dumps(sig), sig[3]) for name, sig in retained])
                proof = {'contract': CONTRACT, 'dataset': dataset, 'source_root_inode': inode,
                    'receipt_sha256': receipt_sha,
                    'selected_namespace_sha256': _rows_digest(db.execute('SELECT path,kind,sig,bytes FROM files ORDER BY path')),
                    'retained_namespace_sha256': _rows_digest(db.execute('SELECT path,sig,bytes FROM retained ORDER BY path')),
                    'retained_shared_files': len(retained), 'retained_shared_bytes': sum(sig[3] for _, sig in retained)}
                if dataset == PARENT:
                    proof.update(source_scope=CLOSED_ALIAS_SCOPE, predecessor_readers=summary['predecessor_readers'])
                db.execute('INSERT INTO selection_meta VALUES (?,?)', ('selection', json.dumps(proof, sort_keys=True)))
                db.commit()
            os.link(temporary, index)
        finally:
            temporary.unlink(missing_ok=True)
    proof = binding(index)
    intent_path = evidence/'intent.json'
    if not intent_path.exists():
        atomic_write_json(intent_path, {'contract': CONTRACT, 'state': 'indexed', 'source': str(source),
            'dataset': dataset, 'source_root_signature': relocation.signature(source), 'selection': proof}, durable=True)
    intent = validate(source, index, dataset, proof)
    rebind = handoff._source_device_rebind(source, intent['source_root_signature'], relocation.signature(source))
    with closing(sqlite3.connect(index)) as db:
        db.execute('PRAGMA journal_mode=WAL')
        check_source(source, db, proof, original_inode=proof['source_root_inode'],
                     original_lock_inode=(source/'.download.lock').stat().st_ino, source_rebind=rebind)
        hash_index_rows(source, db, rebind=rebind, guard=guard, progress=progress)
    return index, proof
