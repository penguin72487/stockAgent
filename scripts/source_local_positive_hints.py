"""Positive-only local retirement scheduling. Nothing here authorizes removal.

The optional SQLite projection supplies locators. Only current control files,
bound to already checked queue candidates, can supply a short positive hint.
A miss goes to the canonical child with its own full protection checks.
"""
from contextlib import closing
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import stat
import time

ENV = 'STOCKAGENT_POSITIVE_REFERENCE_INDEX'
_LIMIT = 128
_HEX = re.compile('[0-9a-f]{64}')
_NAME = re.compile('[A-Za-z0-9][A-Za-z0-9_.-]{0,254}')
_SQL = """
SELECT f.scope, s.proof FROM targets t INDEXED BY reverse_target
JOIN subjects s ON t.subject=s.id
JOIN uses u INDEXED BY uses_back ON u.subject=s.id
JOIN frames f ON u.frame=f.id
JOIN current c ON c.scope=f.scope AND c.feed='pins' AND c.seen=f.id
WHERE t.digest=? AND t.kind='manifest' AND s.source=f.scope AND s.proof=f.evidence
  AND f.role='research' AND t.relation='research' AND f.quality='verified'
LIMIT 17
"""


def _require(test):
    if not test:
        raise ValueError('inapplicable positive hint')


def _hash(data):
    return sha256(data).hexdigest()


def _sig(st):
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def generation(path):
    st = path.lstat()
    _require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1)
    return _sig(st)


def _file_id(path, fd):
    _require(os.readlink(f'/proc/self/fd/{fd}') == str(path))
    st = os.fstat(fd)
    _require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and 0 < st.st_size <= 4194304)
    return _sig(st)


def _unique(pairs):
    body = dict(pairs)
    _require(len(body) == len(pairs))
    return body


def _projections(index, candidates):
    # Never create a database, journal or shared-memory sidecar.
    index = Path(index)
    _require(index.is_absolute() and index.resolve(strict=True) == index)
    for p in (index, index.parent):
        st = p.lstat()
        _require(st.st_uid == os.getuid() and not st.st_mode & 0o077)
    generation(index)
    _require(not any(os.path.lexists(str(index) + suffix) for suffix in ('-wal', '-shm', '-journal')))
    result = {}
    with closing(sqlite3.connect(index.as_uri() + '?mode=ro', uri=True,
                                 timeout=.05, isolation_level=None)) as db:
        db.execute('PRAGMA trusted_schema=OFF')
        db.execute('PRAGMA query_only=ON')
        db.execute('PRAGMA temp_store=MEMORY')
        stop = time.monotonic() + 1.0
        db.set_progress_handler(lambda: int(time.monotonic() > stop), 1000)
        db.execute('BEGIN')
        _require(db.execute('PRAGMA application_id').fetchone() == (0x53415249,))
        _require(db.execute('PRAGMA user_version').fetchone() == (1,))
        _require(db.execute("SELECT 1 FROM checkpoints WHERE feed='pins'").fetchone() == (1,))
        for key in candidates:
            ds, digest, private = key
            rows = list(db.execute(_SQL, (bytes.fromhex(digest),)))
            _require(len(rows) <= 16)
            auth = 'retention' if private else 'materialized'
            for scope, proof in rows:
                role, authority, dataset, slot = scope.split('/')
                if (role, authority, dataset) == ('research', auth, ds):
                    _require(_HEX.fullmatch(slot) and isinstance(proof, bytes) and len(proof) == 32)
                    result.setdefault(key, []).append((slot, proof.hex()))
        _require(not db.total_changes)
    return result


def _pending(stage):
    # Unobservable journals must never look absent.
    for name in ('retirement.json', 'private-D-retirement.json'):
        try:
            (stage / name).lstat()
        except FileNotFoundError:
            continue
        return True
    return False


def _fresh(start, now, limit):
    return (type(start) in (int, float) and type(now) in (int, float)
            and math.isfinite(start) and math.isfinite(now) and 0 <= now - start <= limit)


def _locations(key, snapshot, indexed, slots, materialized, retention):
    ds, digest, private = key
    for slot, proof in indexed.get(key, ()):
        if private:
            base = retention / 'research-pins'
            p = base / ('offline-candidate-' + ds) / 'source.pin.json'
        else:
            base = materialized / 'research-pins'
            p = slots.get(slot)
        if p and _hash(os.fsencode(p.relative_to(base))) == slot:
            yield p, 'research', proof
    if private:
        yield materialized / '.stream-repack-pins' / ds / (digest + '.pin.json'), 'stream', None
    else:
        forward = ds.removeprefix('completed-tw-forward-')
        if ds != forward and _HEX.fullmatch(forward):
            yield materialized / 'pins/completed-tw-forward' / (forward + '.pin.json'), 'forward', None
        yield materialized / ds / ('.' + snapshot + '.READY.json'), 'ready', None


def _matches(doc, kind, key, snapshot):
    ds, digest, _ = key
    _require(doc.get('manifest_sha256') == digest)
    if kind == 'ready':
        _require(doc.get('snapshot_id') == snapshot and _HEX.fullmatch(doc['inventory_sha256']))
        return
    body = doc['manifest']
    _require(body['snapshot_id'] == snapshot and doc.get('snapshot_id', snapshot) == snapshot)
    _require(doc.get('dataset', ds) == ds)
    if kind == 'stream':
        _require(doc.get('dataset') == ds and
                 doc.get('contract') == 'stockagent.stream_source_local_repack.v1.source-pin')
        return
    _require(doc.get('schema_version') == 1 and type(doc['schema_version']) is int)
    _require(body['dataset'] == ds)


def _slots(materialized):
    path = materialized / 'research-pins'
    _require(path.resolve(strict=True) == path)
    result = {}
    with os.scandir(path) as entries:
        for i, entry in enumerate(entries):
            _require(i < _LIMIT)
            if entry.name.startswith('staged-original-') and entry.is_dir(follow_symlinks=False):
                pin = Path(entry.path) / 'source.pin.json'
                result[_hash(os.fsencode(pin.relative_to(path)))] = pin
    return result


def _collect(candidates, prepared, indexed, workspace, materialized, retention, metrics):
    slots = _slots(materialized) if any(not k[2] for k in indexed) else {}
    left = 16 << 20

    def inspect(p, expected=None):
        nonlocal left
        with os.fdopen(os.open(p, os.O_RDONLY | os.O_NOFOLLOW | os.O_NOATIME |
                               os.O_NONBLOCK | os.O_CLOEXEC), 'rb') as f:
            sig = _file_id(p, f.fileno())
            left -= sig[2]
            _require(left >= 0)
            raw = f.read(sig[2] + 1)
            _require(len(raw) == sig[2] and _file_id(p, f.fileno()) == sig == generation(p))
        if expected:
            _require(_hash(raw) == expected)
        obj = json.loads(raw, object_pairs_hook=_unique)
        _require(type(obj) is dict)
        return obj, (p, sig)

    marker = None
    if any(k[2] for k in indexed):
        value, marker = inspect(retention / 'research-pins-enabled.json')
        _require(value == {'contract': 'stockagent.research_pins.v1', 'schema_version': 1}
                 and type(value['schema_version']) is int)
    found = {}
    for key, snap in candidates.items():
        ds, digest, private = key
        stage = workspace / 'migration/stream-source-repack-v1' / ds / digest
        if key not in prepared or _pending(stage):
            continue
        for p, kind, proof in _locations(key, snap, indexed, slots, materialized, retention):
            try:
                doc, pin = inspect(p, proof)
                _matches(doc, kind, key, snap)
            except (OSError, ValueError, LookupError, TypeError, RecursionError):
                continue
            checks = ((stage / 'prepared.json', prepared[key]), pin)
            if private and kind == 'research':
                checks += (marker,)
            found[key] = (stage, checks)
            if metrics is not None:
                metrics[kind] = metrics.get(kind, 0) + 1
            break
    if metrics is not None:
        metrics.update(index_candidates=len(indexed), control_bytes=(16 << 20) - left)
    return found


def _current(stage, checks):
    try:
        return (not _pending(stage) and all(generation(p) == sig and p.resolve(strict=True) == p
                                            for p, sig in checks))
    except (OSError, ValueError, RuntimeError):
        return False


def observe(candidates, prepared, *, index, workspace, materialized, retention, now, max_age,
            metrics=None):
    """Return only witnessed positives or None to request the native census."""
    try:
        if not index or not 2 <= len(candidates) <= _LIMIT:
            return None
        for (ds, digest, private), snapshot in candidates.items():
            _require(_NAME.fullmatch(ds) and _NAME.fullmatch(snapshot) and _HEX.fullmatch(digest)
                     and type(private) is bool)
        first, instant = now(), time.monotonic()
        indexed = _projections(index, candidates)
        found = _collect(candidates, prepared, indexed, workspace, materialized, retention, metrics)
        if not found:
            return None

        def refresh():
            if not (_fresh(first, now(), max_age) and _fresh(instant, time.monotonic(), max_age)):
                return None
            keys, private_keys = set(), set()
            for (name, digest, private), (stage, checks) in found.items():
                if _current(stage, checks):
                    (private_keys if private else keys).add((name, digest))
            if not keys and not private_keys:
                return None
            return {'observed_at_epoch': first, 'keys': frozenset(keys), 'private_keys': frozenset(private_keys)}

        hints = refresh()
        if hints:
            hints['_recheck_positive_controls'] = refresh
        return hints
    except (OSError, ValueError, TypeError, LookupError, OverflowError, RuntimeError, sqlite3.Error):
        return None
