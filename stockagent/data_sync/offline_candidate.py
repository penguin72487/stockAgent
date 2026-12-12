"""Fixed offline candidate enrollment and the canonical E materialized reader.

The original replay owner calls it before indexed packing and journalled
retirement. Reviewed abandoned reader copies use the existing cache cleanup
owner; source and complete-reader retirement stay in their original lifecycles.
"""
from __future__ import annotations

from collections import Counter
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import stat
import time

from stockagent.data_sync import offline_replay_pairs, packed_snapshots as packed
from stockagent.data_sync import workspace_relocation, workspace_source_handoff
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.offline_replay_policy import SINGLE_SOURCES, SHARED_LIVE_WAIT, shared_live_inode_remains
from stockagent.data_sync.packed_retention import RESEARCH_PIN_MARKER, RESEARCH_PIN_CONTRACT

RETENTION = Path('/var/lib/stockagent-packed-retention')
READER_CONTRACT = 'stockagent.offline_candidate_reader.v1'
def reject_shared_live_hint(source: Path, dataset: str) -> None:
    """Two current inode stats can prove a blocker, never absence or deletion."""
    if shared_live_inode_remains(source, dataset):
        raise SnapshotError(SHARED_LIVE_WAIT)


def check_source(source: Path, dataset: str) -> dict:
    """Check the full namespace and reject any hardlink outside this dataset."""
    if dataset not in SINGLE_SOURCES:
        raise SnapshotError('offline candidate is not explicitly enrolled')
    reject_shared_live_hint(source, dataset)
    if (source/'COLD_SOURCE_PARTIAL.json').exists() or (source/'COLD_SOURCE_PARTIAL.json').is_symlink():
        raise SnapshotError('offline candidate partial archive requires composite source handoff')
    from stockagent.data_sync.offline_replay_policy import SOURCE_OVERRIDES
    if dataset in SOURCE_OVERRIDES:
        from stockagent.data_sync import archived_working_sets
        if source != SOURCE_OVERRIDES[dataset]:
            raise SnapshotError('working-set source path differs from enrollment')
        return archived_working_sets.source_summary(dataset)
    inode, receipt, digest = SINGLE_SOURCES[dataset]
    tree = offline_replay_pairs._namespace(source)
    if (source.stat().st_ino != inode or receipt not in tree or tree[receipt][0] != 'file'
            or workspace_relocation.digest(source/receipt, no_follow=True) != digest):
        raise SnapshotError('offline candidate original root or completion receipt differs')
    links = Counter((sig[0], sig[1]) for kind, sig in tree.values() if kind == 'file')
    allow_shared = dataset in SOURCE_OVERRIDES
    files = logical = allocated = 0
    external_groups = set()
    seen = set()
    for name, (kind, sig) in tree.items():
        if kind not in {'file', 'directory'}:
            raise SnapshotError('offline candidate has unsupported source members')
        if kind == 'directory' or name == '.download.lock':
            continue
        key = (sig[0], sig[1])
        if links[key] != sig[8] and not allow_shared:
            raise SnapshotError(SHARED_LIVE_WAIT)
        if links[key] != sig[8]:
            external_groups.add(key)
        files += 1
        logical += sig[3]
        if key not in seen and links[key] == sig[8]:
            allocated += (source/name).stat().st_blocks*512
            seen.add(key)
    return {'files': files, 'logical_bytes': logical, 'allocated_bytes': allocated,
            **({'external_hardlink_groups': len(external_groups)} if allow_shared else {})}


def check_root(source: Path, recorded: list) -> None:
    current = source.lstat()
    if (source.is_symlink() or not source.is_dir() or source.resolve(strict=True) != source
            or not isinstance(recorded, list) or len(recorded) != 2 or current.st_ino != recorded[1]
            or current.st_dev != recorded[0] and not workspace_source_handoff._canonical_c_source(source, current.st_dev)):
        raise SnapshotError('offline candidate original root changed')


def _pin_path(dataset: str) -> Path:
    packed.validate_slug(dataset, 'offline dataset')
    return RETENTION/'research-pins'/('offline-candidate-'+dataset)/'source.pin.json'


def bind_reader(private: Path, dataset: str, manifest_sha: str, source: Path, *, source_selection=None,
                fixed_snapshot_id=None, existing_only=False) -> dict:
    """Called under the original publication/retention owners before C unlink."""
    # Recovery may explicitly retain an independently decoded physical
    # generation after a different encoding of that content became latest.
    resolved = (packed.resolve_packed_snapshot_id(private, dataset, fixed_snapshot_id)
                if fixed_snapshot_id is not None else packed.resolve_latest_packed(private, dataset))
    if resolved.manifest_sha256 != manifest_sha:
        raise SnapshotError('offline candidate reader does not bind the committed D version')
    marker = RETENTION/RESEARCH_PIN_MARKER
    expected = {'contract': RESEARCH_PIN_CONTRACT, 'schema_version': 1}
    if marker.is_symlink() or json.loads(marker.read_bytes()) != expected:
        raise SnapshotError('original retention pin registry is unavailable')
    pin = _pin_path(dataset)
    pin.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if pin.parent.resolve(strict=True) != pin.parent:
        raise SnapshotError('offline candidate pin directory redirected')
    if pin.exists() or pin.is_symlink():
        fixed = packed.resolve_packed_pin(private, pin, expected_dataset=dataset)
        if (fixed.manifest_sha256 != manifest_sha
                or fixed_snapshot_id is not None and fixed.manifest['snapshot_id'] != fixed_snapshot_id):
            raise SnapshotError('offline candidate existing reader pin differs')
    else:
        if existing_only:raise SnapshotError('retained candidate reader pin disappeared')
        packed.write_packed_pin(pin, resolved, exclusive=True)
    # Resolve the installed pin through the same API that the reader uses.
    fixed = packed.resolve_packed_pin(private, pin, expected_dataset=dataset)
    result = {'contract': READER_CONTRACT, 'state': 'fixed_pin_ready', 'dataset': dataset,
              'manifest_sha256': fixed.manifest_sha256, 'snapshot_id': fixed.manifest['snapshot_id'],
              'pin_path': str(pin), 'original_source': str(source), 'materialization_location': 'E',
              'full_restore_performed': False}
    if fixed.manifest.get('metadata',{}).get('storage_contract')=='stockagent.minute_compressed_working_set.v1' and dataset=='offline-workset-minute-parity':
        result['representation']='compressed-minute-cache-v1'
    if fixed.manifest.get('metadata',{}).get('storage_contract')=='offline_paper_source_parts_v1':
        from stockagent.data_sync.offline_replay_policy import APPROVED_PAPER_REPAIR_CANDIDATES
        if dataset not in APPROVED_PAPER_REPAIR_CANDIDATES:raise SnapshotError('paper catalog outside enrollment')
        result['representation']='offline_paper_source_parts_v1'
    if source_selection is not None:
        from stockagent.data_sync.offline_candidate_selection import DATASET, PARENT, CONTRACT, CLOSED_ALIAS_SCOPE
        if (dataset not in {DATASET, PARENT} or source_selection.get('contract') != CONTRACT
                or source_selection.get('dataset') != dataset):
            raise SnapshotError('partial reader selection is outside the reviewed dataset')
        result.update(source_scope=CLOSED_ALIAS_SCOPE if dataset == PARENT else 'independent_files_only',
                      source_selection=source_selection,
                      full_source_restore_ready=False)
    return result


def require_reader(private: Path, dataset: str, binding: dict, *, resolved=None) -> packed.ResolvedSnapshot:
    if (binding.get('contract') != READER_CONTRACT or binding.get('state') != 'fixed_pin_ready'
            or binding.get('dataset') != dataset or binding.get('pin_path') != str(_pin_path(dataset))):
        raise SnapshotError('offline candidate fixed reader binding differs')
    if resolved is not None and not isinstance(resolved,packed.ResolvedSnapshot):
        raise SnapshotError('offline candidate current-call publication proof differs')
    fixed = packed.resolve_packed_pin(private, _pin_path(dataset), expected_dataset=dataset,
        **({'require_objects':False} if resolved is not None else {}))
    if resolved is not None and (resolved.manifest_sha256!=fixed.manifest_sha256
            or resolved.manifest!=fixed.manifest or resolved.manifest_path!=fixed.manifest_path):
        raise SnapshotError('offline candidate current-call publication proof differs')
    if (fixed.manifest_sha256 != binding.get('manifest_sha256')
            or fixed.manifest['snapshot_id'] != binding.get('snapshot_id')):
        raise SnapshotError('offline candidate reader pin changed')
    representation=(fixed.manifest.get('metadata',{}).get('storage_contract')=='stockagent.minute_compressed_working_set.v1'
                    and dataset=='offline-workset-minute-parity')
    if representation != (binding.get('representation')=='compressed-minute-cache-v1'):
        raise SnapshotError('offline candidate reader representation differs')
    if ((fixed.manifest.get('metadata',{}).get('storage_contract')=='offline_paper_source_parts_v1')
            != (binding.get('representation')=='offline_paper_source_parts_v1')):
        raise SnapshotError('offline paper original reader representation differs')
    from stockagent.data_sync.offline_candidate_selection import DATASET, PARENT, CLOSED_ALIAS_SCOPE
    if dataset == DATASET or dataset == PARENT and ('source_scope' in binding or 'source_scope' in fixed.manifest.get('metadata', {})):
        from stockagent.data_sync.stream_repack import _identity
        proof = binding.get('source_selection')
        scope = CLOSED_ALIAS_SCOPE if dataset == PARENT else 'independent_files_only'
        if (not isinstance(proof, dict) or binding.get('source_scope') != scope
                or binding.get('full_source_restore_ready') is not False
                or fixed.manifest['metadata'].get('source_scope') != scope
                or fixed.manifest['metadata'].get('source_selection_sha256') != _identity(proof)):
            raise SnapshotError('partial reader scope differs from its fixed D manifest')
    return fixed


def _prune_interrupted_working_reader(private, workspace, dataset, binding, *, progress=None):
    """The reviewed working-set owner retires its exact abandoned fetch copies.

    Retained unknown members are recorded and not repeatedly re-audited. A new
    attempt has a new canonical UUID, so it is selected independently. Complete
    readers, mutable active trees and other snapshot generations are excluded.
    """
    from stockagent.data_sync import materialized_cache, working_set_policy
    if dataset not in working_set_policy.enrollments():
        raise SnapshotError('automatic staging cleanup requires a reviewed working set')
    require_reader(private, dataset, binding)
    queue = workspace/'migration/offline-replay-pairs-v1'/dataset
    target = workspace/'restore/offline-candidates'
    directory = target/dataset
    record = queue/'abandoned-copy-cleanup.json'
    if record.is_symlink() or queue.resolve(strict=True) != queue:
        raise SnapshotError('working reader cleanup controls redirected')
    previous = materialized_cache._read_json(record) if record.exists() else {}
    examined = set(previous.get('partial_names', [])) if (
        previous.get('contract') == 'stockagent.abandoned_reader_copy_cleanup.v1'
        and previous.get('dataset') == dataset and previous.get('state') == 'completed'
        and previous.get('manifest_sha256') == binding['manifest_sha256']
        and previous.get('snapshot_id') == binding['snapshot_id']) else set()
    prefix = f".{binding['snapshot_id']}.partial."
    names = sorted(path.name for path in directory.iterdir()
                   if path.name.startswith(prefix) and path.name not in examined
                   and len(path.name.removeprefix(prefix)) == 32
                   and all(c in '0123456789abcdef' for c in path.name.removeprefix(prefix))) if directory.exists() else []
    if not names:
        return previous
    started = time.time()
    base = {'contract':'stockagent.abandoned_reader_copy_cleanup.v1', 'dataset':dataset,
            'snapshot_id':binding['snapshot_id'], 'manifest_sha256':binding['manifest_sha256'],
            'partial_names':sorted(examined | set(names)), 'started_at_epoch':started,
            'owner_pid':os.getpid()}
    def report(event):
        atomic_write_json(record, {**base, 'state':'running', 'observed_at_epoch':time.time(),
                                   'progress':event}, durable=True)
        if progress is not None:
            progress({**event, 'cleanup_stage':event.get('stage'), 'stage':'reclaiming_abandoned_E_copies'})
    report({'stage':'partial-copy-audit', 'completed_items':0, 'total_items':len(names)})
    try:
        result = materialized_cache.prune_partial_materializations(private, target, dataset,
            binding['snapshot_id'], names, receipt_dir=queue/'abandoned-copy-receipts',
            apply=True, manual_immediate=True,
            d_primary_native_reads=private == Path('/srv/stockagent-packed/.local-state/private-history'),
            progress=report)
    except Exception as error:
        atomic_write_json(record, {**base, 'state':'blocked', 'observed_at_epoch':time.time(),
                                   'error':type(error).__name__+': '+str(error)}, durable=True)
        raise
    value = {**base, 'state':'completed', 'observed_at_epoch':time.time(), 'receipt':result['receipt'],
             'deleted_files':result['deleted_files'], 'deleted_allocated_bytes':result['deleted_allocated_bytes']}
    atomic_write_json(record, value, durable=True)
    return value


def restore_growth_bytes(private: Path, binding: dict, fixed: packed.ResolvedSnapshot) -> int:
    """Bound one cold reader's E tree. Decode scratch uses its own lease."""
    if binding.get('representation') == 'compressed-minute-cache-v1':
        raise SnapshotError('minute reader uses independent image admission')
    if binding.get('representation') == 'offline_paper_source_parts_v1':
        from stockagent.data_sync import paper_candidate_stream
        # The outer catalog only measures the index, not the original tree.
        logical = paper_candidate_stream.load_catalog(private, binding)['logical_bytes']
    else:
        logical = fixed.manifest['source']['logical_bytes']
    if type(logical) is not int or logical < 0:
        raise SnapshotError('invalid working tree size')
    return logical + 64 * 1024**2


def restore(private: Path, workspace: Path, dataset: str, binding: dict, *, ttl_days=1,
            verify_existing=False, progress=None, prune_interrupted=False, minimum_free_bytes=0) -> dict:
    """Demand-driven full E restore with existing capacity, lease and READY checks."""
    from stockagent.data_sync import materialized_cache, workspace_volume
    config = workspace_volume.configuration()
    workspace_volume.check(c=config)
    if type(prune_interrupted) is not bool:
        raise SnapshotError('interrupted reader cleanup requires an explicit boolean')
    if workspace != Path(config['mount_point']):
        raise SnapshotError('offline candidate reader must use the enrolled E workspace')
    fixed = require_reader(private, dataset, binding)
    if binding.get('representation')=='compressed-minute-cache-v1':
        from stockagent.data_sync import archived_working_sets,minute_cache_archive
        state=archived_working_sets._state_root(dataset)
        state.mkdir(mode=0o700,parents=True,exist_ok=True)
        return minute_cache_archive.prepare_reader(dataset,binding,state,
            progress=progress or (lambda _event:None))
    target = workspace/'restore/offline-candidates'
    if target.is_symlink() or target.resolve() != target:
        raise SnapshotError('offline candidate E reader path redirected')
    if prune_interrupted:
        _prune_interrupted_working_reader(private, workspace, dataset, binding, progress=progress)
    # Use the same filesystem reservation pool as indexed packing. No raw
    # allocation is attempted before the entire requested dataset can fit.
    native_packs = private == Path('/srv/stockagent-packed/.local-state/private-history')
    budget = restore_growth_bytes(private, binding, fixed)
    paper=binding.get('representation')=='offline_paper_source_parts_v1'
    key = hashlib.sha256(('offline-restore:'+binding['manifest_sha256']).encode()).hexdigest()
    result = materialized_cache.use_materialized_snapshot(private, target, dataset,
        snapshot_id=binding['snapshot_id'], ttl_days=ttl_days, verify_existing=verify_existing,
        write_admission=lambda: workspace_volume.reserve_write(budget, key=key, c=config,
            **({'minimum_free_bytes': minimum_free_bytes} if minimum_free_bytes else {})),
        d_primary_native_pack_reads=native_packs,
        **({'paper_binding':binding} if paper else {}),
        **({'progress': progress} if progress is not None else {}))
    require_reader(private, dataset, binding)
    if binding.get('full_source_restore_ready') is False:
        result.update(source_scope=binding['source_scope'], full_source_restore_ready=False)
    return result


def expire_restore(private: Path, workspace: Path, dataset: str, binding: dict) -> dict:
    """Use the original lease/process/READY eviction rules, never the D pin."""
    from stockagent.data_sync.materialized_cache import evict_materialized_snapshots
    dataset = packed.validate_slug(dataset, 'dataset')
    snapshot = packed.validate_slug(binding.get('snapshot_id'), 'snapshot_id')
    target = workspace/'restore/offline-candidates'
    if target.is_symlink() or target.resolve() != target:
        raise SnapshotError('offline candidate E reader path redirected')
    if not target.exists():
        return {'state': 'no_materialized_copy'}
    # A lease that is absent, already cold or still fresh cannot be evicted by
    # this non-forced owner. Avoid resolving every D pin at startup merely to
    # discover that fact. This hint authorizes no deletion or recovery claim;
    # a due/unknown lease still passes every original cold/process/READY gate.
    lease = target/'.cache-state/leases'/dataset/(snapshot+'.json')
    try:
        if lease.is_symlink() or lease.stat().st_size > 128*1024:
            raise ValueError('restore lease metadata differs')
        value = json.loads(lease.read_bytes())
        expires = value.get('expires_ns')
        if (value.get('dataset') != dataset
                or value.get('snapshot_id') != binding['snapshot_id']
                or type(expires) is not int or expires < 0):
            raise ValueError('restore lease identity differs')
        if value.get('state') == 'cold-only' or expires > time.time_ns():
            return {'state': 'no_expired_materialization', 'payloads_removed': 0}
    except FileNotFoundError:
        return {'state': 'no_materialized_lease', 'payloads_removed': 0}
    except (OSError, ValueError, TypeError, AttributeError):
        pass  # Invalid metadata is handled by the original fail-closed owner.
    require_reader(private, dataset, binding)
    return evict_materialized_snapshots(private, target, dataset=dataset,
        snapshot_id=binding['snapshot_id'])
