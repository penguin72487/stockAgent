"""Verify retired external aliases without rewriting fixed research indexes.

Only the five enrolled, interrupted local research captures qualify. Source
values, mtime and inode must stay fixed; declining link counts and their ctime
are attested by full SHA. Packing and retirement retain their normal gates.
"""
from contextlib import closing
import json
from pathlib import Path
import stat
import time

from stockagent.data_sync import workspace_relocation as relocation
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json

CONTRACT = 'stockagent.research_retired_alias_generation.v1'
DATASETS = frozenset('offline-workset-futures-' + suffix for suffix in (
    '97d312faefd2d7a4', 'e73b4d85d7f73f15', '1ef37c9d0135f5c8',
    'd89daa17b7704eb0', 'ea0d85106f834468'))


def enrolled(dataset, index, source=None):
    from stockagent.data_sync import working_set_policy as policy, workspace_volume
    if dataset not in DATASETS:
        return False
    row = policy.enrollments().get(dataset)
    expected = (Path(workspace_volume.configuration()['mount_point']) /
                'migration/offline-replay-pairs-v1'/dataset/'source-index/files.sqlite')
    return bool(row and Path(index).absolute() == expected and not Path(index).is_symlink()
        and (source is None or Path(source) == policy.C_ROOT_VIEW /
             Path(row['source']).relative_to(policy.C_REFERENCE_ROOT)
             and not Path(source).is_symlink() and Path(source).resolve(strict=True) == Path(source)
             and Path(source).stat().st_ino == row['root_inode']))


def alias_only(old, actual):
    """The device is already normalized through the canonical C remount guard."""
    return (isinstance(old, list) and isinstance(actual, list) and len(old) == len(actual) == 9
        and all(type(x) is int and x >= 0 for x in old + actual)
        and stat.S_ISREG(old[2]) and all(old[i] == actual[i] for i in (0, 1, 2, 3, 4, 6, 7))
        and 0 < actual[8] < old[8] and actual[5] >= old[5])


def require_alias_turn(workspace, dataset):
    """A sealed sibling finishes its handoff before another alias epoch starts."""
    queue = Path(workspace)/'migration/offline-replay-pairs-v1'
    sealed = []
    for name in DATASETS:
        path = queue/name/'status.json'
        if not path.is_file() or path.is_symlink():
            continue
        value = json.loads(path.read_bytes())
        identity = value.get('source_identity')
        if (value.get('C_payload_retired') or not isinstance(identity, str)
                or len(identity) != 64 or any(c not in '0123456789abcdef' for c in identity)):
            continue
        prepared = path.parent/'archive'/identity/'prepared.json'
        if prepared.is_file() and not prepared.is_symlink():
            sealed.append((prepared.stat().st_mtime_ns, name))
    if sealed and min(sealed)[1] != dataset:
        raise BlockingIOError('sealed shared-alias research handoff pending; source retained')


def capture(source, index, dataset, *, cache_path=None, guard=lambda: None, progress=None):
    """Read only original bytes under the caller's source/alias locks.

    The cache binds this boot, exact immutable index generation and every
    current member generation. It cannot certify a later metadata generation.
    The fixed index and its original SHA remain unchanged.
    """
    from stockagent.data_sync import handoff_source_repack as handoff
    from stockagent.data_sync.workspace_source_handoff import _same_source_generation
    source, index = Path(source), Path(index)
    if not enrolled(dataset, index, source):
        raise SnapshotError('research alias repair is outside its enrolled source/index')
    baseline = relocation.signature(index)
    boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    cached = {}
    if cache_path is not None:
        cache_path = Path(cache_path)
        if cache_path.exists():
            if cache_path.is_symlink() or cache_path.stat().st_size > 32 * 1024**2:
                raise SnapshotError('research alias proof is redirected or oversized')
            value = json.loads(cache_path.read_bytes())
            if (value.get('contract') == CONTRACT and value.get('dataset') == dataset
                    and value.get('source') == str(source) and value.get('index_signature') == baseline
                    and value.get('boot_id') == boot):
                cached = value.get('overrides', {})
                if not isinstance(cached, dict):
                    raise SnapshotError('research alias proof members are invalid')
    rebind = handoff._source_index_rebind(source, index, source.stat().st_ino)
    overrides, checked, hashed, reused, last = {}, {}, 0, 0, 0.
    with closing(handoff._index_connection(index)) as db:
        total = db.execute('SELECT count(*) FROM files').fetchone()[0]
        for count, (name, kind, encoded, digest, size, state) in enumerate(
                db.execute('SELECT path,kind,sig,sha,bytes,state FROM files'), 1):
            guard()
            member = source/handoff.p._safe_relative_path(name, 'fixed research member')
            old, before = json.loads(encoded), relocation.signature(member)
            if not _same_source_generation(before, old, rebind):
                actual = before.copy()
                if rebind is not None and old[0] == rebind[0] and before[0] == rebind[1]:
                    actual[0] = old[0]
                if (kind != 'file' or state != 'verified' or size != old[3]
                        or not alias_only(old, actual)):
                    raise SnapshotError('research member differs beyond retired hardlink metadata')
                handoff.p._validate_hash(digest, 'fixed research member SHA')
                key = (tuple(before), digest)
                if cached.get(name) == actual or key in checked:
                    reused += 1
                else:
                    if relocation.digest(member, no_follow=True) != digest:
                        raise SnapshotError('research hardlink metadata changed with different source bytes')
                    hashed += 1
                    checked[key] = True
                if relocation.signature(member) != before:
                    raise BlockingIOError('research hardlink changed during full SHA verification')
                overrides[name] = actual
            if progress and (count == total or time.monotonic() - last >= 1):
                progress({'stage': 'checking_source_namespace', 'inventory_items_completed': count,
                          'inventory_items_total': total})
                last = time.monotonic()
    if relocation.signature(index) != baseline:
        raise SnapshotError('fixed research index changed during alias verification')
    if cache_path is not None:
        atomic_write_json(cache_path, {'contract': CONTRACT, 'dataset': dataset, 'source': str(source),
            'index_signature': baseline, 'boot_id': boot, 'overrides': overrides,
            'full_SHA_reads': hashed, 'unchanged_proofs_reused': reused,
            'source_files_deleted': 0, 'fixed_index_modified': False,
            'observed_at_epoch': time.time()}, durable=True)
    return overrides
