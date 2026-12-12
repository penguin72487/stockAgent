"""Return registered immutable archives to D when E needs workspace.

The existing placement timer and location index remain the owners. A return
changes only physical location, never a manifest, source value or research pin.
Unknown E objects and mutable materializations are deliberately outside scope.
"""
from __future__ import annotations

from collections import Counter
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from functools import partial
import hashlib
import errno
import json
import os
from pathlib import Path
import re
import shutil
import stat
import threading
import time
import traceback
import uuid

from stockagent.data_sync import packed_object_placement as placement, packed_snapshots as packed
from stockagent.data_sync import workspace_volume
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json, _fsync_directory
from stockagent.data_sync.materialized_cache import process_references_many

CONTRACT = 'stockagent.packed_archive_headroom.v1'
SDK = 'offline-workset-shioaji-sdk'
SLACK_BYTES = 16 * 1024**3
D_RESERVE_BYTES = 32 * 1024**3
SMALL_RETURN_BATCH = 4
ROW_KEYS = ('authority', 'relative', 'sha256', 'bytes', 'physical_relative',
            'E_signature', 'D_signature', 'dataset', 'source_manifest')


class ArchiveReaderBusy(BlockingIOError):
    """The verified D object is ready, but its E inode still has a consumer."""


def D_return_budget(available_bytes, additional_reserve_bytes=0):
    """Space for new D payload, excluding the original protection floors."""
    return max(0, available_bytes-D_RESERVE_BYTES-additional_reserve_bytes)


def order_registered_returns(rows, budget):
    """Finish admitted handoffs, then interleave both queues in their remaining proportions."""
    threshold = packed.MIN_NATIVE_IMMUTABLE_HASH_BYTES
    admitted, small, large, oversized = [], [], [], []
    small_count = large_count = 0
    for row in rows:
        if row['state'] != 'E_authoritative':
            admitted.append(row)
            continue
        is_small = row['bytes'] < threshold
        small_count += is_small
        large_count += not is_small
        if row['bytes'] > budget:
            oversized.append(row)
        elif is_small:
            small.append(row)
        else:
            large.append(row)
    # Cluster the small files by their existing dataset and CAS directory. A
    # partially completed transaction always keeps its previous queue position.
    small.sort(key=lambda row: (row['authority'], row['dataset'], row['relative']))
    large.sort(key=lambda row: (-row['bytes'], row['authority'], row['relative']))
    if not small or not large:
        return admitted + small + large + oversized
    # Integer proportional scheduling avoids deferring hundreds of per-file
    # handoffs to the tail, while the first fitting large file still gets a turn.
    mixed = []
    si = li = 0
    share = min(small_count, 8 * large_count)
    while si < len(small) and li < len(large):
        if si * large_count < (li + 1) * share:
            mixed.append(small[si])
            si += 1
        else:
            mixed.append(large[li])
            li += 1
    return admitted + mixed + small[si:] + large[li:] + oversized


def prepared_install_reservation(workspace, now):
    """Keep a funded wave of sealed commits ahead of other D writes."""
    path = workspace/'migration/source-local-exact-repack/prepared-install-queue-status.json'
    try:
        value = placement.regular_document(path, limit=4*1024**2)
        stamp = value.get('observed_at_epoch')
        entries = value.get('entries')
        if (value.get('contract') != 'stockagent.prepared_stream_install_queue.v1'
                or type(stamp) not in (int,float) or not 0 <= now-stamp <= 180
                or not isinstance(entries, list) or len(entries) > 1024):
            return 0
    except (OSError, KeyError, TypeError, AttributeError, ValueError, SnapshotError):
        return 0  # Scheduling hint only; the actual D write owner serializes commits.
    ready, previous_sizes, seen = [], [], set()
    for item in entries:
        if not isinstance(item, dict) or item.get('relief_head_owner'):
            continue
        size = item.get('encoded_bytes_remaining')
        if type(size) is not int or not 0 < size < 2**63:
            continue
        state = item.get('state')
        if state in ('waiting', 'installing', 'waiting_relief'):
            previous_sizes.append(size)
        if (item.get('E_prepared_verified') is not True
                or item.get('origin') not in ('cold', 'private_cold')
                or not (state in ('waiting', 'running') or state == 'retrying'
                        and item.get('error') in ('owner_busy', 'retirement_turn'))):
            continue
        free, reserve = item.get('D_free_bytes'), item.get('D_reserve_bytes')
        if (type(free) is not int or type(reserve) is not int or not 0 <= reserve <= free < 2**63
                or item.get('D_shortfall_bytes') != 0 or size+reserve > free):
            continue
        try:
            identity = (packed.validate_slug(item.get('dataset'), 'dataset'),
                        packed._validate_hash(item.get('expected_manifest_sha256'), 'manifest SHA'))
        except (TypeError, ValueError, SnapshotError):
            continue
        if identity in seen:
            continue
        seen.add(identity)
        ready.append((state != 'running', size, reserve, free))
    available = min((row[3] for row in ready), default=0)
    admitted, floor = 0, D_RESERVE_BYTES
    for _, size, reserve, _ in sorted(ready):
        if admitted+size+max(floor, reserve) <= available:
            admitted += size
            floor = max(floor, reserve)
    # An older snapshot or an unfunded queue keeps its existing one-job hint.
    return admitted or min(previous_sizes, default=0)


def single_cold_volume(policy):
    mode = policy.get('cold_residency', 'tiered')
    if mode not in ('tiered', 'D'):
        raise SnapshotError('unknown local archive residency')
    return mode == 'D'


def adopt_cold_residency(reviewed, *, active=None):
    """Update only the local destination; operator quotas and request clocks survive reinstallation."""
    active = placement.POLICY if active is None else Path(active)
    source = placement.load_policy(Path(reviewed))
    if not source or not single_cold_volume(source):
        raise SnapshotError('reviewed source must select the D cold volume')
    state = Path(source['state_root'])
    state.mkdir(mode=0o700, parents=True, exist_ok=True)
    with packed._try_publication_lock(state/'queue-owner.lock'):
        current = placement.load_policy(active)
        if current is None:
            if (state/'locations.sqlite').exists() or (state/'returns').exists():
                raise SnapshotError('missing live policy for existing archive registrations')
            from stockagent.data_sync.cold_primary import _check_d_primary_mount
            workspace_volume.check()
            _check_d_primary_mount(Path(source['cold_root']))
            archives = Path(source['workspace_root'])/'archives'
            if archives.is_symlink() or (archives.exists() and any(archives.iterdir())):
                raise SnapshotError('existing E archive requires its original location index')
            merged = source
        else:
            workspace_request(current)
            # A direction change never replaces the current operator's reserves,
            # headroom enrollment or maximum wave. Validate local roots above.
            merged = {**current, 'cold_residency': 'D'}
        if current != merged:
            from stockagent.data_sync.desync_snapshots import atomic_write_bytes
            atomic_write_bytes(active, packed._canonical_json_bytes(merged), mode=0o600)
        if placement.load_policy(active) != merged:
            raise SnapshotError('local archive residency readback differs')
        return {'cold_residency': 'D', 'policy_changed': current != merged,
                'workspace_headroom': workspace_request(merged)}


def workspace_request(policy):
    request = policy.get('workspace_headroom')
    if request is None:
        return None
    if (not isinstance(request, dict) or set(request) != {'available_bytes', 'requested_at_epoch'}
            or type(request['available_bytes']) is not int
            or not policy['reserve_bytes'] <= request['available_bytes'] < 2**63
            or type(request['requested_at_epoch']) is not int
            or not 0 < request['requested_at_epoch'] <= time.time()):
        raise SnapshotError('invalid workspace headroom request')
    return request


def D_returns_drained(policy, request, *, now):
    """An empty return queue cannot fund a separate E workspace request."""
    if not single_cold_volume(policy):
        return False
    try:
        status = placement.regular_document(Path(policy['state_root'])/'workspace-headroom.json',
                                            limit=128*1024)
    except (OSError, ValueError, SnapshotError):
        return False
    stamp = status.get('observed_at_epoch')
    return (status.get('contract') == CONTRACT and status.get('apply') is True
            and status.get('cold_residency') == 'D' and status.get('state') == 'cold_resident'
            and status.get('requested_at_epoch') == request['requested_at_epoch']
            and type(stamp) in (int, float) and -5 <= now-stamp <= 180
            and type(status.get('remaining_archive_objects')) is int
            and type(status.get('pending_returns')) is int
            and status['remaining_archive_objects'] == status['pending_returns'] == 0)


def _identity(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def _descriptor(row):
    relative = row['relative']
    digest = row['sha256']
    packed.validate_slug(row['dataset'], 'archive return dataset')
    if (row['authority'] not in {'public', 'private'} or not isinstance(relative, str)
            or not placement.OBJECT.fullmatch(relative) or not isinstance(digest, str)
            or not re.fullmatch('[a-f0-9]{64}', digest)
            or Path(relative).name.split('.')[0] != digest or Path(relative).parent.name != digest[:2]
            or type(row['bytes']) is not int or not 0 <= row['bytes'] < 2**63):
        raise SnapshotError('invalid registered archive address')
    return {key: row[key] for key in ROW_KEYS}


def waiting_for_retirement_turn(workspace, *, now):
    """Yield at a retirement boundary only to an enrolled, funded, short-lived waiter."""
    if workspace != placement.WORKSPACE:
        return False
    from stockagent.data_sync import retirement_turn
    try:
        policy = placement.load_policy()
        if not policy or policy.get('cold_residency') != 'D':
            return False
        q = placement.regular_document(placement.STATE/'workspace-headroom.json')
        deadline, stamp = q.get('turn_wait_until_epoch'), q.get('observed_at_epoch')
        minimum, reserve = q.get('smallest_remaining_object_bytes'), q.get('prepared_D_install_reserved_bytes')
        return (q.get('contract') == CONTRACT and q.get('apply') is True and q.get('cold_residency') == 'D'
                and q.get('requested_at_epoch') == (policy.get('workspace_headroom') or {}).get('requested_at_epoch')
                and q.get('state') == 'waiting_next_wave' and q.get('error_type') == 'PackedPublicationBusy'
                and q.get('reason') in {'publication owner busy: '+retirement_turn.INTENT_LOCK_NAME,
                                        'publication owner busy: '+retirement_turn.LOCK_NAME}
                and type(stamp) in (float, int) and 0 <= now-stamp <= 16
                and type(deadline) in (float, int) and now < deadline <= stamp+16
                and type(minimum) is int and minimum > 0 and type(reserve) is int and reserve >= 0
                and D_return_budget(shutil.disk_usage(placement.AUTHORITY).free, reserve) >= minimum)
    except (OSError, ValueError, SnapshotError):
        return False


def _return_D_digest(cold, target, count, *, native_admission=True):
    if cold in packed._NATIVE_IMMUTABLE_ROOTS:
        from stockagent.data_sync import cold_primary,windows_cold_io
        if native_admission and count>=packed.MIN_NATIVE_IMMUTABLE_HASH_BYTES:
            try:
                if count > packed.MAX_NATIVE_HASH_MEMBER_BYTES:
                    packed._check_native_pack_read_authority(cold)
                    return windows_cold_io.hash_file(target)
                proof=windows_cold_io.hash_many([target],single_read_admission=True)
                if set(proof)!={target}:
                    raise SnapshotError("registered D readback member differs")
                return proof[target]
            except windows_cold_io.NativeReadStartupUnavailable:
                pass  # Only transport admission failed. Independently read the entire same D inode.
            except OSError as error:
                if error.errno != errno.ENOMEM:
                    raise
                # A read-only native hash can be repeated through the same enrolled physical file.
        return cold_primary.hash_mounted_d_file(target, count)
    return packed._installed_object_sha256(cold, target)


def _mounted_return_copy(cold,source,target,row,*,on_created,on_copy,reserve):
    """Copy one registered E file through the other mount of the same D inode.

    The caller owns the original placement and publication leases. Its normal
    independent readback, resolver switch and E unlink still follow publication.
    """
    from stockagent.data_sync.cold_primary import d_primary_incoming_alias
    live_source = placement.signature(source)
    registered = json.loads(row['E_signature'])
    if (cold not in packed._NATIVE_IMMUTABLE_ROOTS or target!=cold/row['relative']
            or source!=placement.WORKSPACE/row['physical_relative']
            or not source.is_relative_to(placement.WORKSPACE/'archives')
            or source.parent.resolve(strict=True) != source.parent
            or live_source[0] != placement.WORKSPACE.stat().st_dev
            or live_source[1:] != registered[1:] or live_source[2] != row['bytes'] or reserve<D_RESERVE_BYTES):
        raise SnapshotError('mounted return differs from its registered source or reserve')
    size=row['bytes']
    if shutil.disk_usage(cold).free<reserve+size:
        raise SnapshotError('D reserve prevents returning the registered archive')
    directory=cold/'.local-state/incoming'
    directory.mkdir(parents=True,exist_ok=True)
    if directory.resolve(strict=True)!=directory:
        raise SnapshotError('D incoming directory redirected')
    stage=directory/('object-'+uuid.uuid4().hex+'.partial')
    with stage.open('xb'):
        on_created(stage)
    alias=d_primary_incoming_alias(stage)
    identity=stage.lstat()
    digest=hashlib.sha256()
    total=0
    next_progress=0.
    with (os.fdopen(os.open(source,os.O_RDONLY|os.O_NOFOLLOW|os.O_CLOEXEC),'rb',buffering=0) as reader,
          os.fdopen(os.open(alias,os.O_WRONLY|os.O_NOFOLLOW|os.O_CLOEXEC|os.O_NONBLOCK),'wb',buffering=0) as writer):
        handle=os.fstat(writer.fileno())
        if (handle.st_ino!=identity.st_ino or handle.st_size!=0 or handle.st_nlink!=1
                or not stat.S_ISREG(handle.st_mode) or not os.path.samestat(os.fstat(reader.fileno()),source.lstat())):
            raise SnapshotError('D return stream identity differs')
        while chunk:=reader.read(4*1024**2):
            if total+len(chunk)>size or shutil.disk_usage(cold).free<reserve+size-total:
                raise SnapshotError('D reserve or registered source length changed during copy')
            digest.update(chunk)
            view=memoryview(chunk)
            while view:
                written=writer.write(view)
                if not written:
                    raise OSError('short D archive write')
                view=view[written:]
            total+=len(chunk)
            if time.monotonic()>=next_progress:
                on_copy(total)
                next_progress=time.monotonic()+2
        os.fsync(writer.fileno())
    if (total!=size or digest.hexdigest()!=row['sha256'] or placement.signature(source)!=live_source
            or stage.stat().st_ino!=identity.st_ino or stage.stat().st_size!=size or stage.stat().st_nlink!=1):
        raise SnapshotError('mounted return copy failed its fixed source or D generation proof')
    packed._install_immutable_object(cold,stage,target,expected_sha256=row['sha256'])


def manage_acquisition_reserve(state, required_available_bytes):
    """Temporarily reserve the SDK workspace through the existing live gate.

    Native collectors already reread this acquisition-only policy. Keep its
    original bytes and restore them automatically; never overwrite a concurrent
    operator edit. Cache, trade/ledger and per-write reservation policies stay
    separate. The original placement queue owner serializes this transaction.
    """
    from stockagent.data_sync import cache_capacity
    from downloader.artifact_io import atomic_write_bytes
    policy = cache_capacity.ACQUISITION_POLICY_PATH
    record_path = Path(state)/'headroom-acquisition-reserve.json'
    if required_available_bytes is None and not record_path.exists():
        return None
    if required_available_bytes is not None and (
            type(required_available_bytes) is not int or not 0 < required_available_bytes < 2**63):
        raise ValueError('invalid scheduled SDK workspace reserve')
    cache_capacity.load_acquisition_verification_reserve(policy)
    current = policy.read_bytes()
    current_hash = hashlib.sha256(current).hexdigest()
    if record_path.exists():
        record = placement.regular_document(record_path)
        original = record.get('original_policy', '').encode()
        accepted = {record.get('applied_sha256')}
        if record.get('state') == 'write_pending':
            accepted.add(record.get('previous_policy_sha256'))
        if (record.get('contract') != CONTRACT+'.acquisition-reserve'
                or record.get('policy') != str(policy)
                or hashlib.sha256(original).hexdigest() != record.get('original_sha256')
                or current_hash not in accepted):
            raise SnapshotError('acquisition reserve changed outside its SDK transaction; retained')
    else:
        placement.regular_document(policy)
        original = current
        record = {'contract': CONTRACT+'.acquisition-reserve', 'policy': str(policy),
                  'original_policy': original.decode(), 'original_sha256': current_hash}
    source = json.loads(original)
    selected = max(source['minimum_free_bytes'], required_available_bytes or 0)
    target = (original if required_available_bytes is None else
              (json.dumps({**source, 'minimum_free_bytes': selected}, indent=2)+'\n').encode())
    record.update(state='write_pending', applied_sha256=hashlib.sha256(target).hexdigest(),
                  previous_policy_sha256=current_hash,
                  minimum_free_bytes=selected, observed_at_epoch=time.time())
    # Durable intent makes both sides of the atomic policy replacement
    # recoverable without guessing a previous operator setting.
    atomic_write_json(record_path, record, durable=True)
    if target != current:
        atomic_write_bytes(policy, target)
        _fsync_directory(policy.parent)
    record.update(state='restored' if required_available_bytes is None else 'active',
                  observed_at_epoch=time.time())
    atomic_write_json(record_path, record, durable=True)
    return record


def _reconcile_incoming(cold, target, row, journal, journal_path, process_check):
    """Retire only the exact interrupted incoming inode saved by the copier."""
    pending = journal.get('incoming')
    if pending is None:
        return
    if (not isinstance(pending, dict) or not isinstance(pending.get('name'), str)
            or re.fullmatch(r'object-[0-9a-f]{32}\.partial', pending['name']) is None):
        raise SnapshotError('archive return incoming identity is malformed')
    directory = cold/'.local-state/incoming'
    if directory.resolve(strict=True) != directory:
        raise SnapshotError('archive return incoming directory is redirected')
    path = directory/pending['name']
    if os.path.lexists(path):
        before = path.lstat()
        linked = target.is_file() and not target.is_symlink() and os.path.samestat(before, target.lstat())
        if (not stat.S_ISREG(before.st_mode) or before.st_dev != pending.get('device')
                or before.st_ino != pending.get('inode') or before.st_uid != pending.get('uid')
                or before.st_mode != pending.get('mode') or before.st_size > row['bytes']
                or before.st_nlink != (2 if linked else 1)):
            raise SnapshotError('archive return incoming changed or is shared')
        names, inodes = [path], {(before.st_dev, before.st_ino)}
        if cold in packed._NATIVE_IMMUTABLE_ROOTS:
            from stockagent.data_sync.cold_primary import d_primary_incoming_alias
            alias = d_primary_incoming_alias(path)
            names.append(alias)
            second = alias.lstat()
            inodes.add((second.st_dev, second.st_ino))
        if process_check(names, inode_keys=inodes, include_current_process=True):
            raise BlockingIOError('archive return incoming still has a reader')
        pending['state'] = 'unlink_pending'
        atomic_write_json(journal_path, journal, durable=True)
        if path.lstat() != before:
            raise SnapshotError('archive return incoming changed before retirement')
        path.unlink(); _fsync_directory(directory)
    journal.pop('incoming')
    atomic_write_json(journal_path, journal, durable=True)


def sdk_requirement(workspace, minimum_free_bytes):
    """Observe the original fixed SDK task; a wait is never D acceptance."""
    source = Path(workspace)/'migration/offline-replay-pairs-v1'/SDK/'status.json'
    if not source.exists():
        return None
    value = placement.regular_document(source, limit=1024**2)
    if (value.get('contract') != 'stockagent.offline_replay_pair_migration.v1'
            or value.get('dataset') != SDK or value.get('state') == 'completed'
            or value.get('C_payload_retired') is True):
        return None
    deferred = value.get('capacity_deferred')
    need = deferred.get('reserved_and_requested_growth_bytes', 0) if isinstance(deferred, dict) else 0
    if type(need) is not int or not 0 <= need < 2**63:
        raise SnapshotError('SDK workspace requirement is malformed')
    from stockagent.data_sync.completed_forward_capacity import capacity_status
    leases = Path(workspace)/'migration/provider-state-temporary-20261103/capacity-leases'
    reserved = capacity_status(leases)['reserved_growth_bytes'] if leases.is_dir() else 0
    # Once the original SDK owner holds a lease, do not forget the headroom
    # need just because it has cleared its old capacity-deferred observation.
    need = max(need, reserved)
    prior_path = placement.STATE/'headroom.json'
    if not need and prior_path.exists():
        prior = placement.regular_document(prior_path)
        if (prior.get('contract') == CONTRACT
                and prior.get('sdk_source_identity') == value.get('source_identity')
                and type(prior.get('sdk_growth_bytes')) is int):
            need = prior['sdk_growth_bytes']
    if not need:
        return None
    logical,files=value.get('logical_bytes'),value.get('files')
    if any(type(n) is not int or not 0<=n<2**62 for n in (logical,files)):
        raise SnapshotError('SDK D installation workload is unknown; registered E archives retained')
    # The original source stage reserves payload + per-file framing + 1 GiB
    # controls. Keep that conservative full-install allowance on D until the
    # SDK's own publication commits; freeing E must not strand its D install.
    sdk_D_install_bytes=0 if value.get('D_archive_committed') is True else logical+(files+1)*1024+1024**3
    return {'source_identity': value.get('source_identity'),
            'required_available_bytes': minimum_free_bytes+need+SLACK_BYTES,
            'sdk_growth_bytes': need, 'minimum_free_bytes': minimum_free_bytes,
            'sdk_D_install_bytes':sdk_D_install_bytes}


def priority_pending(workspace, *, state=None, now=None):
    """A fresh qualified space-reclaim request yields one ordinary GC turn.

    This is scheduling evidence only. Missing, stale, failed or unrelated
    work must never reserve the retirement gate or authorize data removal.
    """
    state = placement.STATE if state is None else Path(state)
    now = time.time() if now is None else now
    try:
        enabled = placement.regular_document(state/'sdk-headroom-enable.json')
        value = placement.regular_document(state/'headroom.json')
        sdk = placement.regular_document(Path(workspace)/'migration/offline-replay-pairs-v1'/SDK/'status.json', limit=1024**2)
        observed = value.get('observed_at_epoch')
        implementation = enabled.get('implementation_sha256', {})
        files = (Path(__file__), Path(__file__).resolve().parents[2]/'scripts/run_packed_object_placement.py')
        return (enabled.get('contract') == CONTRACT+'.enable' and value.get('contract') == CONTRACT
            and all(hashlib.sha256(path.read_bytes()).hexdigest() == implementation.get(path.name) for path in files)
            and sdk.get('contract') == 'stockagent.offline_replay_pair_migration.v1'
            and sdk.get('dataset') == SDK and sdk.get('state') != 'completed'
            and sdk.get('C_payload_retired') is not True
            and sdk.get('source_identity') == value.get('sdk_source_identity') == enabled.get('sdk_source_identity')
            and type(observed) in (int, float) and -5 <= now-observed <= 180
            and type(value.get('available_bytes')) is int and type(value.get('required_available_bytes')) is int
            and value['available_bytes'] < value['required_available_bytes']
            and (value.get('state') in {'checking','returning','waiting_next_wave'}
                 or value.get('state') == 'waiting' and value.get('error_type') == 'PackedPublicationBusy'))
    except (OSError, ValueError, TypeError, AttributeError, SnapshotError):
        return False


@dataclass
class VerifiedReturn:
    row: dict
    current: dict
    source: Path
    target: Path
    cold: Path
    identity: str
    journal_path: Path
    journal: dict


def _verify_return(locations, row, root, *, guard, progress, process_check,
                   additional_D_reserve_bytes, reverse_pending_handoff, prefer_mounted=False):
    """Commit the D encoded object while its E routing is intact."""
    if type(additional_D_reserve_bytes) is not int or not 0<=additional_D_reserve_bytes<2**63:
        raise ValueError('additional D work reservation must be a nonnegative byte count')
    descriptor = _descriptor(row)
    plan = {'contract': CONTRACT+'.plan', 'object': descriptor}
    identity = _identity(plan)
    root = Path(root)/identity
    root.mkdir(parents=True, mode=0o700, exist_ok=True)
    if root.resolve(strict=True) != root:
        raise SnapshotError('archive return journal is redirected')
    plan_path, journal_path = root/'plan.json', root/'journal.json'
    if plan_path.exists():
        if placement.regular_document(plan_path) != plan:
            raise SnapshotError('archive return fixed plan differs')
    else:
        atomic_write_json(plan_path, plan, durable=True)
    current = locations.get(row['authority'], row['relative'])
    if current is None or _descriptor(current) != descriptor:
        raise SnapshotError('archive return differs from its registered E object')
    journal = placement.regular_document(journal_path) if journal_path.exists() else {
        'contract': CONTRACT+'.journal', 'plan_sha256': identity, 'state': 'planned'}
    if (journal.get('contract') != CONTRACT+'.journal' or journal.get('plan_sha256') != identity
            or journal.get('state') not in {'planned', 'D_verified', 'E_unlink_pending', 'completed'}):
        raise SnapshotError('archive return journal identity differs')
    if (current['state'] not in {'E_authoritative', 'E_retired'}
            and not (reverse_pending_handoff and current['state'] in {'E_ready', 'D_unlink_pending'})):
        raise SnapshotError('archive return requires a completed original tier handoff')
    if current['state'] == 'E_retired' and current.get('retired_by') != identity:
        raise SnapshotError('archive return was retired by a different transaction')
    cold = locations.authority/('.local-state/private-history' if row['authority'] == 'private' else '')
    from stockagent.data_sync.local_migration_window import restore_waiver

    waiver = restore_waiver() if locations.authority == Path('/srv/stockagent-packed') else None
    target = cold/row['relative']
    source = locations.workspace/row['physical_relative']
    if (not source.is_relative_to(locations.workspace/'archives')
            or source.parent.resolve(strict=True) != source.parent
            or placement.OBJECT.fullmatch(row['relative']) is None
            or target.parent.is_symlink()):
        raise SnapshotError('archive return namespace differs')
    guard()
    if journal['state'] == 'planned':
        locations.physical(row)
        if source.lstat().st_nlink != 1:
            raise SnapshotError('archive return E object is shared')
        # An interrupted, journalled D incoming inode already consumes space.
        # Retire that exact scratch inode before admitting a replacement copy.
        _reconcile_incoming(cold, target, row, journal, journal_path, process_check)
        growth = row['bytes']
        already_present = os.path.lexists(target)
        if already_present:
            if placement.signature(target)[2] != growth:
                raise SnapshotError('existing D object length differs from the registered archive')
            growth = 0
        if growth and growth > D_return_budget(shutil.disk_usage(cold).free, additional_D_reserve_bytes):
            raise SnapshotError('D reserve prevents returning the registered archive')
        def copied(count):
            guard()
            progress({'stage': 'copying_D', 'copied_bytes': count,
                      'object_bytes': row['bytes']})
        def incoming(path):
            info = path.lstat()
            if (path.parent != cold/'.local-state/incoming' or path.parent.resolve(strict=True) != path.parent
                    or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size != 0):
                raise SnapshotError('archive return incoming creation differs')
            journal['incoming'] = {'name': path.name, 'device': info.st_dev, 'inode': info.st_ino,
                                   'uid': info.st_uid, 'mode': info.st_mode}
            atomic_write_json(journal_path, journal, durable=True)
        if not already_present:
            copy_start = time.monotonic()
            copied(0)
            reserve=D_RESERVE_BYTES+additional_D_reserve_bytes
            enrolled=cold in packed._NATIVE_IMMUTABLE_ROOTS and locations.workspace==placement.WORKSPACE
            mounted=enrolled and (row['bytes']<packed.MIN_NATIVE_IMMUTABLE_HASH_BYTES or prefer_mounted)
            if not mounted:
                try:
                    packed._install_immutable_object(cold, source, target, expected_sha256=row['sha256'],
                        retain_source=True, on_copy=copied, native_reserve_bytes=reserve, on_incoming=incoming)
                except SnapshotError as exc:
                    from stockagent.data_sync.windows_cold_io import _NO_INTEROP_MESSAGE, NativeWriterNotStarted
                    confirmed_startup_failure=isinstance(exc,NativeWriterNotStarted) or str(exc)==_NO_INTEROP_MESSAGE
                    if not enrolled or not confirmed_startup_failure or journal.get('incoming') or os.path.lexists(target):
                        raise
                    mounted=True  # The native launcher explicitly confirmed it never started file I/O.
                    progress({'stage':'copying_D','copied_bytes':0,'object_bytes':row['bytes'],
                              'native_unavailable':True})
            if mounted:
                _mounted_return_copy(cold,source,target,row,on_created=incoming,on_copy=copied,reserve=reserve)
            journal['copy_transport']='D_mount' if mounted else 'original'
            journal['copy_seconds'] = time.monotonic()-copy_start
            # Keep a successful copy's timing if its independent readback needs
            # another transport session. This field cannot authorize retirement.
            atomic_write_json(journal_path, journal, durable=True)
        else:
            packed._ensure_shared_packed_directory(cold, target.parent)
        before = placement.signature(target)
        # A fresh immutable install hashes its encoded payload. A preexisting
        # target or a resumed unproven install still needs an encoded check.
        if waiver and not already_present:
            journal.update(independent_D_readback=False, verify_seconds=0,
                           migration_restore_waiver=waiver)
        else:
            progress({'stage': 'verifying_D', 'copied_bytes': row['bytes'], 'object_bytes': row['bytes']})
            verify_start = time.monotonic()
            if (_return_D_digest(cold, target, before[2]) != row['sha256']
                    or placement.signature(target) != before):
                raise SnapshotError('returned D object readback differs')
            journal.update(independent_D_readback=True, verify_seconds=time.monotonic()-verify_start)
        locations.physical(row)
        _reconcile_incoming(cold, target, row, journal, journal_path, process_check)
        journal.update(state='D_verified', D_signature=before, observed_at_epoch=time.time())
        atomic_write_json(journal_path, journal, durable=True)
    if placement.signature(target) != journal.get('D_signature'):
        raise SnapshotError('returned D object changed after encoded verification')
    if (not waiver and journal['state'] != 'completed'
            and journal.get('independent_D_readback') is False):
        progress({'stage': 'verifying_D', 'copied_bytes': row['bytes'], 'object_bytes': row['bytes']})
        start = time.monotonic()
        if (_return_D_digest(cold, target, row['bytes']) != row['sha256']
                or placement.signature(target) != journal['D_signature']):
            raise SnapshotError('returned D object readback differs')
        journal.update(independent_D_readback=True, verify_seconds=time.monotonic()-start)
        atomic_write_json(journal_path, journal, durable=True)
    return VerifiedReturn(row, current, source, target, cold, identity, journal_path, journal)


def _retirement_source(locations, work):
    if os.path.lexists(work.source):
        locations.physical(work.row)
        info = work.source.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise SnapshotError('returned E archive became shared or redirected')
        return info
    if work.journal['state'] != 'E_unlink_pending' or work.current['state'] != 'E_retired':
        raise SnapshotError('returned E archive absent without its original unlink intent')
    return None


def _scan_sources(sources, process_check):
    return process_check([path for path, _ in sources],
                         inode_keys={(info.st_dev, info.st_ino) for _, info in sources},
                         include_current_process=True)


def _retire_return(locations, work, *, guard, progress, process_check, scanned=None):
    row, current = work.row, work.current
    source, target, journal = work.source, work.target, work.journal
    if journal['state'] == 'completed':
        if current['state'] != 'E_retired' or os.path.lexists(source):
            raise SnapshotError('completed archive return still has an E payload')
        return journal
    progress({'stage': 'retiring_E', 'copied_bytes': row['bytes'], 'object_bytes': row['bytes']})
    retire_start = time.monotonic()
    info = _retirement_source(locations, work)
    scan_seconds = 0.
    journal.pop('reader_check_batch', None)
    if info is not None:
        if scanned is not None and retire_start <= scanned[1]:
            from stockagent.data_sync.windows_cold_io import _stable
            if _stable(scanned[0], info):
                scan_seconds = scanned[2]
                journal['reader_check_batch'] = scanned[3]
            else:
                scanned = None
        else:
            scanned = None
        if scanned is None and _scan_sources([(source, info)], process_check):
            raise ArchiveReaderBusy('registered E archive still has a reader')
    guard()
    if placement.signature(target) != journal['D_signature']:
        raise SnapshotError('returned D object changed before reader handoff')
    # Existing old readers already understand E_retired and resolve the same
    # unchanged manifest path on D. No new reader state or global reload.
    if current['state'] != 'E_retired':
        locations.mark_retired(current, work.identity)
    if locations.resolve(work.cold, row['relative']) != target:
        raise SnapshotError('archive resolver has not handed the object back to D')
    if info is not None:
        journal.update(state='E_unlink_pending', observed_at_epoch=time.time(),
                       reclaimed_E_allocated_bytes=info.st_blocks*512)
        atomic_write_json(work.journal_path, journal, durable=True)
        locations.physical(row)
        if placement.signature(target) != journal['D_signature']:
            raise SnapshotError('returned D object changed before E retirement')
        if _scan_sources([(source, info)], process_check):
            raise ArchiveReaderBusy('registered E archive still has a reader')
        source.unlink()
    _fsync_directory(source.parent)
    journal.update(state='completed', observed_at_epoch=time.time(), bytes=row['bytes'],
                   independent_D_readback=journal.get('independent_D_readback', True), manifest_changed=False,
                   retire_seconds=time.monotonic()-retire_start+scan_seconds)
    atomic_write_json(work.journal_path, journal, durable=True)
    return journal


def return_one(locations, row, root, *, guard=lambda: None, progress=lambda _event: None,
               process_check=process_references_many, additional_D_reserve_bytes=0, reverse_pending_handoff=False,
               prefer_mounted=False):
    """Journal one exact E -> D return; callers hold original placement locks."""
    work = _verify_return(locations, row, root, guard=guard, progress=progress, process_check=process_check,
                          additional_D_reserve_bytes=additional_D_reserve_bytes,
                          reverse_pending_handoff=reverse_pending_handoff, prefer_mounted=prefer_mounted)
    return _retire_return(locations, work, guard=guard, progress=progress, process_check=process_check)


def _return_small_batch(locations, rows, root, *, guard, progress, additional_D_reserve_bytes,
                        process_check=process_references_many):
    """Share the first exact reader scan within one short publication lease."""
    verified, failed = [], None
    for row in rows:
        try:
            work = _verify_return(locations, row, root, guard=guard, progress=partial(progress, row),
                                  process_check=process_check,
                                  additional_D_reserve_bytes=additional_D_reserve_bytes, reverse_pending_handoff=True)
            info = _retirement_source(locations, work) if work.journal['state'] != 'completed' else None
        except (OSError, SnapshotError) as error:
            failed = row, error
            break
        verified.append((work, info))

    sources = [(work.source, info) for work, info in verified if info is not None]
    proofs = {}
    if len(sources) > 1:
        started = time.monotonic()
        try:
            if not _scan_sources(sources, process_check):
                now = time.monotonic()
                proofs = {path: (info, now+2, (now-started)/len(sources), len(sources)) for path, info in sources}
        except SnapshotError:
            # Each original single-file gate gets a fresh attempt. An
            # incomplete union observation cannot clear any reader.
            pass
    for work, _ in verified:
        try:
            result = _retire_return(locations, work, guard=guard, progress=partial(progress, work.row),
                                    process_check=process_check, scanned=proofs.get(work.source))
        except (OSError, SnapshotError) as error:
            result = error
        yield work.row, result
    if failed is not None:
        yield failed


def _small_return_batch(candidates, index, limit, budget):
    first = candidates[index]
    rows = []
    for row in candidates[index:index+limit]:
        if (row.get('state') != 'E_authoritative' or row['authority'] != first['authority']
                or row['dataset'] != first['dataset'] or row['bytes'] >= packed.MIN_NATIVE_IMMUTABLE_HASH_BYTES
                or row['bytes'] > budget):
            break
        rows.append(row)
        budget -= row['bytes']
    return rows or [first]


@contextmanager
def _wave_reports(path, enabled, *, interval=30):
    """Heartbeat a blocking original I/O call without advancing its data receipt."""
    gate, stopped = threading.Lock(), threading.Event()
    last = None
    thread = None
    progress_at = None

    def pulse():
        while not stopped.wait(interval):
            with gate:
                if last and last.get('state') == 'returning' and last.get('return_stage'):
                    stamp = time.time()
                    if stamp - last['observed_at_epoch'] >= interval:
                        try:
                            atomic_write_json(path, {**last, 'observed_at_epoch': stamp,
                                                     'owner_heartbeat_epoch': stamp}, durable=False)
                        except OSError:
                            pass  # The separate durable transaction still owns data acceptance.

    def publish(value):
        nonlocal last, thread, progress_at
        if not enabled:
            return
        with gate:
            prior = last or {}
            if (value.get('return_stage') and any(value.get(k) != prior.get(k) for k in
                    ('return_stage', 'dataset', 'active_object_bytes', 'active_object_copied_bytes'))
                    or last is not None and value.get('completed_objects', 0) > prior.get('completed_objects', 0)):
                progress_at = value['observed_at_epoch']
            elif progress_at is None:
                progress_at = max((r['observed_at_epoch'] for r in value.get('stage_samples', [])
                                   if type(r.get('observed_at_epoch')) in (int,float)), default=None)
            last = dict(value, progress_observed_at_epoch=progress_at)
            atomic_write_json(path, last, durable=False)
            if thread is None and last.get('return_stage'):
                thread = threading.Thread(target=pulse, name='archive-return-heartbeat', daemon=True)
                thread.start()
    try:
        yield publish
    finally:
        stopped.set()
        if thread is not None:
            thread.join()


@contextmanager
def return_publication_window(workspace, public, cold, dataset, *, wait_seconds, waiting, guard,
                              dataset_wait_seconds=0):
    """Wait on one contended global inode with all publication leases released."""
    from stockagent.data_sync import retirement_turn
    from stockagent.data_sync.cold_tiers import ColdTierOwnerBusy

    until = time.monotonic() + wait_seconds
    dataset_until = None
    dataset_lock = cold/'.local-state/locks'/('publish-'+dataset+'.lock')
    turn = workspace / 'migration/source-local-exact-repack'
    while True:
        guard()
        leases = ExitStack()
        try:
            leases.enter_context(retirement_turn.turn(turn, retirement=False))
            for directory in dict.fromkeys((public, cold)):
                leases.enter_context(packed._try_publication_lock(directory/'.local-state/locks/publish-retention-global.lock', shared=True))
            leases.enter_context(packed._try_publication_lock(dataset_lock))
            for path in (workspace/'migration/cold-install-write-owner.lock',
                         Path('/var/lib/stockagent/backup-stream/cycle.lock'),
                         Path('/var/lib/stockagent/lakehouse-control/source-replication-owner.lock')):
                leases.enter_context(packed._try_publication_lock(path))
        except packed.PackedPublicationBusy as error:
            leases.close()
            now = time.monotonic()
            left = until - now
            if error.lock_path == dataset_lock:
                if dataset_until is None:
                    dataset_until = now + dataset_wait_seconds
                left = min(left, dataset_until-now)
            if not error.lock_path or left <= 0:
                raise
            waiting(error, left)
            ColdTierOwnerBusy(error.lock_path.name, error.lock_path, error.lock_identity).wait_for_release(
                min(5.0, left), shared=error.shared)
            continue
        except BaseException:
            leases.close()
            raise
        with leases:
            yield
        return


def run_if_needed(*, apply=False, guard=lambda: None, max_objects=8, max_seconds=180):
    """Yield the original placement timer to a capacity-reclaiming D return."""
    from stockagent.data_sync import retirement_turn
    policy = placement.load_policy()
    if policy is None:
        return None
    workspace, state, public = map(Path, (policy['workspace_root'], policy['state_root'], policy['cold_root']))
    enable_path = state/'sdk-headroom-enable.json'
    config = workspace_volume.configuration()
    request = workspace_request(policy)
    single_D = single_cold_volume(policy)
    need = None
    if enable_path.exists() or enable_path.is_symlink():
        need = sdk_requirement(workspace, max(policy['reserve_bytes'], config['minimum_free_bytes']))
    if need is not None:
        enabled = placement.regular_document(enable_path)
        implementations = (Path(__file__), Path(__file__).resolve().parents[2]/'scripts/run_packed_object_placement.py')
        expected = enabled.get('implementation_sha256')
        if (enabled.get('contract') != CONTRACT+'.enable' or not isinstance(expected, dict)
                or any(hashlib.sha256(path.read_bytes()).hexdigest() != expected.get(path.name) for path in implementations)):
            raise SnapshotError('archive headroom implementation is not qualified')
        if need['source_identity'] != enabled.get('sdk_source_identity'):
            raise SnapshotError('archive headroom enrollment belongs to another SDK source')
    if need is None and request is None and not single_D:
        if apply and (state/'headroom-acquisition-reserve.json').exists():
            with packed._try_publication_lock(state/'queue-owner.lock'):
                restore_acquisition_reserve(state)
        return None
    general = need is None
    drain = general and single_D
    if general:
        need = {'required_available_bytes': request['available_bytes'] if request else policy['reserve_bytes'],
                'sdk_D_install_bytes': 0}
    locations = placement.Locations(state, workspace, public)
    returns = state/'returns'
    if apply:
        returns.mkdir(parents=True, mode=0o700, exist_ok=True)
    status = state/('workspace-headroom.json' if general else 'headroom.json')
    value = {'contract': CONTRACT, 'state': 'checking', 'observed_at_epoch': time.time(),
             'required_available_bytes': need['required_available_bytes'], 'completed_bytes': 0,
             'completed_objects': 0, 'reclaimed_E_allocated_bytes': 0, 'apply': apply,
             'sdk_source_identity': need.get('source_identity'), 'sdk_growth_bytes': need.get('sdk_growth_bytes'),
             'sdk_D_install_reserved_bytes':need['sdk_D_install_bytes'],
             'unknown_objects_touched': 0, 'source_values_changed': False}
    if general:
        value['requested_at_epoch'] = request['requested_at_epoch'] if request else 0
    if drain:
        value['cold_residency'] = 'D'
    started = time.monotonic()
    def report(**fields):
        if fields.get('state')=='returning':
            fields.setdefault('reason',None)
            fields.setdefault('error_type',None)
        if fields.get('state') in {'waiting','waiting_next_wave','blocked','cold_resident','headroom_ready'}:
            value.update(return_stage=None, active_object_bytes=None, active_object_copied_bytes=None,
                         return_stage_started_epoch=None)
        value.update(fields, observed_at_epoch=time.time())
        publish_report(value)
    with packed._try_publication_lock(state/'queue-owner.lock'), _wave_reports(status, apply) as publish_report:
        if single_D and placement.load_policy() != policy:
            raise packed.PackedPublicationBusy('archive residency changed before queue admission')
        if apply:
            if general:
                restore_acquisition_reserve(state)
            else:
                manage_acquisition_reserve(state, need['required_available_bytes'])
        if returns.exists() and returns.resolve(strict=True) != returns:
            raise SnapshotError('archive headroom transaction root is redirected')
        available = shutil.disk_usage(workspace).free
        D_install_reserve = need['sdk_D_install_bytes']
        previous_cursor = ''
        if drain:
            D_install_reserve = prepared_install_reservation(workspace, time.time())
            if workspace == placement.WORKSPACE:
                from stockagent.data_sync.frozen_sqlite_compaction import measured_install_reserve
                D_install_reserve = max(D_install_reserve,measured_install_reserve(workspace))
            value['prepared_D_install_reserved_bytes'] = D_install_reserve
            if status.is_file():
                previous = placement.regular_document(status)
                retry_native=previous.get('native_writer_retry_epoch')
                if (previous.get('requested_at_epoch')==value['requested_at_epoch']
                        and type(retry_native) in (int,float) and 0<retry_native-time.time()<=90):
                    value['native_writer_retry_epoch']=retry_native
                token = previous.get('oversize_probe_after')
                if isinstance(token,str) and len(token) < 250:
                    previous_cursor = token
                    value['oversize_probe_after'] = token
        if general and not drain and available >= need['required_available_bytes'] and status.exists():
            previous = placement.regular_document(status)
            if (previous.get('contract') == CONTRACT and previous.get('state') == 'headroom_ready'
                    and previous.get('pending_returns') == 0
                    and previous.get('requested_at_epoch') == value['requested_at_epoch']
                    and previous.get('required_available_bytes') == need['required_available_bytes']):
                return None
        from stockagent.data_sync import archive_return_receipts
        journals = archive_return_receipts.scan(returns, persist=apply)
        completed = journals.values()
        if general:
            completed = [row for row in completed if row.get('observed_at_epoch', 0) >= value['requested_at_epoch']]
        def timing(sample):
            return {key:sample[key] for key in ('observed_at_epoch','bytes','copy_seconds','verify_seconds','retire_seconds','copy_transport')
                    if key in sample}
        if drain:
            measured = (r for r in completed if r.get('state')=='completed' and r.get('independent_D_readback') is True
                        and 'retire_seconds' in r)
            value['stage_samples'] = [timing(r) for r in sorted(measured,key=lambda r:r['observed_at_epoch'])[-64:]]
        value.update(completed_bytes=sum(row.get('bytes', 0) for row in completed if row.get('state') == 'completed'),
                     completed_objects=sum(row.get('state') == 'completed' for row in completed),
                     reclaimed_E_allocated_bytes=sum(row.get('reclaimed_E_allocated_bytes', 0) for row in completed if row.get('state') == 'completed'))
        if drain:
            # Keep the previous complete observation visible until this census
            # has both the registration bytes and the unfinished return plans.
            value['available_bytes'] = available
        else:
            report(available_bytes=available)
        # Keep D-returned objects on D throughout this SDK transaction, even
        # after headroom recovers; the ordinary D -> E lane must not undo it.
        pending = set()
        candidates = []
        registered = {}
        if drain:
            if apply:
                workspace_volume.check(c=config)
                from stockagent.data_sync.cold_primary import _check_d_primary_mount
                _check_d_primary_mount(public)
            reader = locations._reader()
            if reader is None:
                archives = workspace/'archives'
                if (not archives.is_symlink() and (not archives.exists() or not any(archives.iterdir()))
                        and (not returns.exists() or not any(returns.iterdir()))):
                    report(state='cold_resident', remaining_archive_objects=0, remaining_archive_bytes=0,
                           smallest_remaining_object_bytes=0,
                           total_bytes=0, pending_returns=0)
                    return value
                report(state='blocked', reason='archive location index unavailable', error_type='placement_index_missing')
                return value
            for record in reader.execute("SELECT * FROM objects WHERE state != 'E_retired'"):
                row = dict(record)
                if row['state'] not in {'E_ready','D_unlink_pending','E_authoritative'}:
                    raise SnapshotError('unknown registered archive handoff state')
                _descriptor(row)
                registered[row['authority'],row['relative']] = row
        if general or available < need['required_available_bytes']:
            for folder, journal in sorted(journals.items()):
                if journal.get('state') == 'completed':
                    continue
                plan_path = folder/'plan.json'
                if not plan_path.exists():
                    continue
                row = placement.regular_document(plan_path)['object']
                _descriptor(row)
                key = row['authority'], row['relative']
                if drain:
                    indexed = registered.get(key) or locations.get(*key)
                    if (indexed is None or _descriptor(indexed) != _descriptor(row)
                            or indexed['state'] == 'E_retired' and indexed['retired_by'] != plan_path.parent.name):
                        # A historical plan can outlive the registration it described.
                        continue
                destination = public/('.local-state/private-history' if row['authority']=='private' else '')/row['relative']
                if (journal.get('incoming') is not None
                        or journal.get('state') in {'D_verified','E_unlink_pending'}
                        or os.path.lexists(destination)):
                    pending.add((row['authority'], row['relative']))
                candidates.append(row)
        outstanding = {key: row['bytes'] for key, row in registered.items()}
        if drain:
            for row in candidates:
                outstanding[row['authority'],row['relative']] = row['bytes']
            remaining_bytes = sum(outstanding.values())
            size_counts = Counter(outstanding.values())
            smallest = min(size_counts, default=0)
            value['small_remaining_objects']=sum(c for size,c in size_counts.items() if size<packed.MIN_NATIVE_IMMUTABLE_HASH_BYTES)
            value['small_remaining_bytes']=sum(size*c for size,c in size_counts.items() if size<packed.MIN_NATIVE_IMMUTABLE_HASH_BYTES)
            value['largest_remaining_object_bytes']=max(size_counts,default=0)
            report(remaining_archive_objects=len(outstanding), remaining_archive_bytes=remaining_bytes,
                   smallest_remaining_object_bytes=smallest)
            if not outstanding:
                report(state='cold_resident', total_bytes=value['completed_bytes'], pending_returns=0)
                return value
        if not drain and available >= need['required_available_bytes'] and (not general or not pending):
            report(state='headroom_ready', total_bytes=value['completed_bytes'], pending_returns=0)
            return None if general else value
        def current_budget():
            return D_return_budget(shutil.disk_usage(public).free, D_install_reserve)
        D_budget = current_budget() if general else None
        needs_D_retirement = (general and not drain and available >= max(policy['reserve_bytes'], config['minimum_free_bytes'])
                              and need['required_available_bytes']-available > D_budget)
        if needs_D_retirement and not pending:
            # Above the normal E floor, another partial move cannot close the
            # combined shortfall. Let the original D owner make real space.
            report(state='waiting', reason='D reserve prevents returning the registered archive',
                   total_bytes=value['completed_bytes']+need['required_available_bytes']-available,
                   error_type='D_capacity', pending_returns=0)
            return value
        reader = locations._reader()
        if reader is None:
            report(state='blocked', reason='no_registered_immutable_E_archives')
            return value
        names = [] if needs_D_retirement else ['local-tw-futures', 'local-tw-minute', *policy['warm_private_datasets']]
        seen = {(row['authority'], row['relative']) for row in candidates}
        fresh = [row for key,row in registered.items() if key not in seen] if drain else []
        if drain:
            names = []
        for name in dict.fromkeys(names):
            for row in reader.execute("SELECT * FROM objects WHERE dataset=? AND state='E_authoritative' ORDER BY bytes,relative", (name,)):
                key = row['authority'], row['relative']
                if key not in seen:
                    fresh.append(dict(row)); seen.add(key)
        if drain:
            fresh = order_registered_returns(fresh, D_budget)
        elif general:
            # Prefer the native batch lane. Large objects use native stream
            # readback and can hold the turn longer than independent packets.
            fresh.sort(key=lambda row: (row['bytes'] > packed.MAX_NATIVE_HASH_MEMBER_BYTES, -row['bytes']))
            remaining = need['required_available_bytes']-available
            selected, deferred = [], []
            for row in fresh:
                if row['bytes'] <= remaining:
                    selected.append(row)
                    remaining -= row['bytes']
                else:
                    deferred.append(row)
            # Prefer a small tail when no registered object fits the gap.
            fresh = selected+list(reversed(deferred))
        candidates.extend(fresh)
        oversized = []
        if drain:
            # One sequential registry read instead of probing every oversized
            # name on the HDD each minute. Still discover unjournalled D copies
            # over successive waves even when no new D bytes can be allocated.
            first = []
            for row in candidates:
                key = (row['authority'], row['relative'])
                if (key in pending or registered.get(key, {}).get('state') in {'E_ready','D_unlink_pending'}
                        or row['bytes'] <= D_budget):
                    first.append(row)
                else:
                    oversized.append(('/'.join(key),row))
            oversized.sort(key=lambda pair: (pair[0] <= previous_cursor,pair[0]))
            candidates = first + [row for _,row in oversized[:max_objects*2]]
        report(total_bytes=value['completed_bytes']+(remaining_bytes if drain else max(0, need['required_available_bytes']-available)),
               candidates=len(candidates), pending_returns=len(pending))
        wave_objects = 0
        deferred_datasets=set()
        deferred_authorities=set()
        reader_waits = set()
        capacity_limited = needs_D_retirement or (drain and bool(oversized))
        attempted=0
        oversize_checks = 0
        next_index = 0
        batch_small = drain and workspace == placement.WORKSPACE and public in packed._NATIVE_IMMUTABLE_ROOTS

        def completed(row, done):
            nonlocal smallest, remaining_bytes
            pending.discard((row['authority'], row['relative']))
            if drain:
                if done.get('independent_D_readback') is True and 'retire_seconds' in done:
                    value['stage_samples'] = (value['stage_samples']+[timing(done)])[-64:]
                size = outstanding.pop((row['authority'], row['relative']))
                if size < packed.MIN_NATIVE_IMMUTABLE_HASH_BYTES:
                    value['small_remaining_objects'] -= 1
                    value['small_remaining_bytes'] -= size
                remaining_bytes -= size
                size_counts[size] -= 1
                if size_counts[size] == 0:
                    del size_counts[size]
                    if size == value['largest_remaining_object_bytes']:
                        value['largest_remaining_object_bytes'] = max(size_counts, default=0)
                    if size == smallest:
                        smallest = min(size_counts, default=0)
                value.update(remaining_archive_objects=len(outstanding), remaining_archive_bytes=remaining_bytes,
                             smallest_remaining_object_bytes=smallest)
            total = value['completed_bytes']+done['bytes']
            report(state='returning', completed_objects=value['completed_objects']+1,
                   completed_bytes=total, streaming_bytes=total,
                   return_stage=None, active_object_bytes=None, active_object_copied_bytes=None,
                   reason=None, error_type=None, pending_returns=len(pending),
                   reclaimed_E_allocated_bytes=value['reclaimed_E_allocated_bytes']+done.get('reclaimed_E_allocated_bytes', 0),
                   available_bytes=shutil.disk_usage(workspace).free)

        def reader_wait(row, error):
            key = row['authority'], row['relative']
            pending.add(key)
            reader_waits.add(key)
            report(state='waiting_next_wave', reason=str(error), error_type='E_reader')

        for index, row in enumerate(candidates):
            if index < next_index:
                continue
            if wave_objects >= max_objects or attempted >= max_objects*2 or time.monotonic()-started > max_seconds:
                break
            dataset_key=(row['authority'],row['dataset'])
            if dataset_key in deferred_datasets or row['authority'] in deferred_authorities:
                continue
            key = row['authority'], row['relative']
            if needs_D_retirement and key not in pending:
                continue
            if general and not drain and value['available_bytes'] >= need['required_available_bytes'] and key not in pending:
                continue
            if general and key not in pending and row['bytes'] > D_budget:
                if drain:
                    if oversize_checks >= 2*max_objects:
                        capacity_limited = True
                        continue
                    oversize_checks += 1
                    value['oversize_probe_after'] = '/'.join(key)
                if not os.path.lexists(public/('.local-state/private-history' if row['authority']=='private' else '')/row['relative']):
                    capacity_limited = True
                    continue
            attempted+=1
            guard()
            if not apply:
                report(state='would_return_registered_archive', dataset=row['dataset'])
                return value
            cold = public/('.local-state/private-history' if row['authority'] == 'private' else '')
            try:
                workspace_volume.check(c=config)
                from stockagent.data_sync.cold_primary import _check_d_primary_mount
                _check_d_primary_mount(public)
                batch = [row]
                if batch_small and key not in pending:
                    limit = min(SMALL_RETURN_BATCH, max_objects-wave_objects, 2*max_objects-attempted+1)
                    batch = _small_return_batch(candidates, index, limit, D_budget)
                def waiting(error, left):
                    report(state='waiting_next_wave', reason=str(error), error_type='PackedPublicationBusy',
                           turn_wait_until_epoch=time.time()+left)
                # A D compression grant commonly takes longer than one old
                # 15-second probe. A fitting small head can wait for that turn
                # without holding any of the copy or publication leases.
                small_turn = batch_small and row['bytes'] < packed.MIN_NATIVE_IMMUTABLE_HASH_BYTES
                wait_limit = 75 if small_turn else 15
                wait_seconds = min(wait_limit, max(0, started + max_seconds - time.monotonic())) if drain else 0
                with return_publication_window(workspace, public, cold, row['dataset'], wait_seconds=wait_seconds,
                                               waiting=waiting, guard=guard,
                                               dataset_wait_seconds=10 if small_turn else 0):
                    value.pop('turn_wait_until_epoch', None)
                    if drain:
                        # The prepared owner can plan a funded wave while this
                        # return waits for the shared D write turn.
                        D_install_reserve = max(D_install_reserve, prepared_install_reservation(workspace, time.time()))
                        value['prepared_D_install_reserved_bytes'] = D_install_reserve
                    report(streaming_bytes=value['completed_bytes'],
                           total_bytes=max(value['total_bytes'], value['completed_bytes']+row['bytes']))
                    active = None
                    def progress(member, event):
                        nonlocal active
                        if event.get('native_unavailable') is True:
                            value['native_writer_retry_epoch']=time.time()+90
                        step = member['relative'], event['stage']
                        if active != step:
                            active = step
                            value['return_stage_started_epoch']=time.time()
                        report(state='returning', dataset=member['dataset'],
                               streaming_bytes=value['completed_bytes']+event['copied_bytes'],
                               return_stage=event['stage'], active_object_bytes=event['object_bytes'],
                               active_object_copied_bytes=event['copied_bytes'])
                    if len(batch) == 1:
                        done = return_one(locations, row, returns, guard=guard, progress=partial(progress, row),
                                          additional_D_reserve_bytes=D_install_reserve,
                                          **({'prefer_mounted':True} if drain and time.time()<value.get('native_writer_retry_epoch',0) else {}),
                                          **({'reverse_pending_handoff':True} if drain else {}))
                        completed(row, done)
                        wave_objects += 1
                    else:
                        outcomes = _return_small_batch(locations, batch, returns, guard=guard, progress=progress,
                                                       additional_D_reserve_bytes=D_install_reserve)
                        for next_index, (member, result) in enumerate(outcomes, start=index+1):
                            if next_index > index+1:
                                attempted += 1
                            if isinstance(result, ArchiveReaderBusy):
                                reader_wait(member, result)
                                continue
                            if isinstance(result, Exception):
                                raise result
                            completed(member, result)
                            wave_objects += 1
                if not drain and value['available_bytes'] >= need['required_available_bytes'] and (not general or not pending):
                    break
                if general:
                    D_budget = current_budget()
            except packed.PackedPublicationBusy as error:
                # Only an exact dataset lease says that the current dataset
                # is blocked. A shared D lease must not silently skip the
                # small-file head and give the next dataset every grant.
                path = error.lock_path
                shared = drain and path is not None and path.name != 'publish-'+row['dataset']+'.lock'
                private_lock = cold != public and path == cold/'.local-state/locks/publish-retention-global.lock'
                if shared:
                    if private_lock:
                        deferred_authorities.add(row['authority'])
                else:
                    deferred_datasets.add(dataset_key)
                report(state='waiting_next_wave',reason=str(error)[:240],
                       error_type=type(error).__name__,deferred_datasets=len(deferred_datasets))
                if (shared and not private_lock) or (drain and str(error).endswith((
                        ': '+retirement_turn.LOCK_NAME, ': '+retirement_turn.INTENT_LOCK_NAME,
                        ': cold-install-write-owner.lock'))):
                    break
                continue
            except ArchiveReaderBusy as error:
                reader_wait(row, error)
                if general:
                    # The current independently verified D object keeps its
                    # journal. Another unreferenced object can still finish.
                    D_budget = current_budget()
                    continue
                return value
            except (BlockingIOError, OSError, SnapshotError) as error:
                capacity = str(error) == 'D reserve prevents returning the registered archive'
                report(state='waiting', reason=str(error)[:240],
                       failure_stage=value.get('return_stage'), failure_errno=getattr(error,'errno',None),
                       failure_frames=[(Path(frame.filename).name,frame.name) for frame in traceback.extract_tb(error.__traceback__)[-4:]],
                       error_type='D_capacity' if capacity else type(error).__name__)
                if general and capacity:
                    capacity_limited = True
                    D_budget = current_budget()
                    continue
                return value
        ready = (not outstanding if drain else
                 value.get('available_bytes', 0) >= need['required_available_bytes'] and (not general or not pending))
        if general and not ready and not wave_objects and capacity_limited and not deferred_datasets and not reader_waits:
            report(state='waiting', reason='D reserve prevents returning the registered archive',
                   error_type='D_capacity', pending_returns=len(pending))
        elif not ready and reader_waits:
            report(state='waiting_next_wave', reason='registered E archive still has a reader',
                   error_type='E_reader', pending_returns=len(pending))
        else:
            report(state=('cold_resident' if drain else 'headroom_ready') if ready else 'waiting_next_wave', pending_returns=len(pending))
        return value


def restore_acquisition_reserve(state):
    """Restore the SDK's exact original policy once under the queue lock."""
    record_path = Path(state)/'headroom-acquisition-reserve.json'
    if record_path.exists() and placement.regular_document(record_path).get('state') != 'restored':
        return manage_acquisition_reserve(state, None)
