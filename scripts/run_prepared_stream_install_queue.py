#!/usr/bin/env python3
"""Install already sealed E source packs without waiting for unrelated builds."""
from __future__ import annotations

import fcntl
import errno
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import time
import zipfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts import run_source_local_repack_queue as q, run_stream_packed_repack as stream_cli
from stockagent.data_sync import packed_snapshots as p, retained_source_layout, sealed_history_retirement, source_repack_bloat, staged_head_capacity_relief, stream_repack, temporary_e_authority, workspace_volume
from stockagent.data_sync.archive_schedule import prepared_install_turn
from stockagent.data_sync.cold_primary import _check_d_primary_mount
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.packing_checkpoint import (
    CATALOG_SEAL_CONTRACT, bind_interrupted_catalog_seal, catalog_seal_evidence, catalog_seal_waiting,
)

CONTRACT = 'stockagent.prepared_stream_install_queue.v1'
RETRY_SECONDS = 60
OWNER_CONTENTION = {'owner_busy', 'retirement_turn', 'relief_reader_busy'}
LOCAL_WORKSPACE = Path('/srv/stockagent-workspace')


def advance_catalog_seals(workspace, cold, *, guard, wake_D_capacity=None):
    """Install closed catalog objects while another dataset owns the lifecycle."""
    from scripts.run_private_subset_reuse_queue import LIFECYCLE, _current_operation
    from stockagent.data_sync import dataset_migration as migration, retirement_turn
    from stockagent.data_sync.archive_schedule import source_write_budget
    from stockagent.data_sync.dataset_version_layout import version_policy
    from stockagent.data_sync.local_migration_window import restore_waiver
    from stockagent.data_sync.materialized_cache import process_references_many
    from stockagent.data_sync.packed_object_placement import regular_document
    from stockagent.data_sync.packing_checkpoint import SealedPackHints

    if workspace != LOCAL_WORKSPACE or cold != stream_cli.COLD:
        return
    operation, progress = _current_operation(LIFECYCLE)
    rows = {name:bind_interrupted_catalog_seal(operation, name, row) for name,row in progress['datasets'].items()}
    sealed = {}
    for directory, domain in (('private-packed', 'host_private'), ('packed', 'shared')):
        staging = workspace/'build'/directory
        if not staging.exists():
            continue
        if staging.resolve(strict=True) != staging or not staging.is_dir():
            raise SnapshotError('enrolled catalog seal staging changed')
        for path in staging.glob('*.sealed-*'):
            match = re.fullmatch(r'([a-z0-9][a-z0-9-]{0,127})-([0-9a-f]{64})\.sealed-(pack|blob|chunk)', path.name)
            if match:
                row = rows.get(match[1], {})
                if catalog_seal_waiting(row) and row['domain'] == domain:
                    if match[3] != 'pack' and row.get('pending_D_object_sha256') != match[2]:
                        continue
                    paths = sealed.setdefault(match[1], {})
                    digest = match[2]
                    if digest not in paths:
                        paths[digest] = path
                    elif paths[digest] is not None and paths[digest].suffix != '.sealed-pack' and match[3] != 'pack':
                        # Whole blobs and chunks share the same D namespace.
                        # Verify and retire each separate E name on its own turn.
                        paths[digest] = min(paths[digest], path)
                    else:
                        paths[digest] = None  # A ZIP with the same digest needs the publisher's typed binding.
    if not sealed:
        return
    plan = regular_document(operation/'plan.json', limit=4*1024**2)
    if (plan.get('contract') != migration.CONTRACT or plan.get('plan_sha256') != progress.get('plan_sha256')
            or migration._identity({'catalog':plan.get('catalog'), 'policy':plan.get('policy')}) != plan['plan_sha256']):
        raise SnapshotError('catalog seal publication plan changed')
    sources = {entry['dataset']:entry for entry in plan['catalog'] if entry['dataset'] in sealed}
    capacity_woken = False
    for dataset in sorted(sources):
        entry, row = sources[dataset], rows[dataset]
        if entry.get('publish') is not (row['domain'] == 'shared'):
            continue
        expected, pending_size = row.get('pending_D_object_sha256'), row.get('pending_D_object_bytes')
        seals, seal_sizes = {}, {}
        for digest, path in sealed[dataset].items():
            if path is None:
                continue
            try:
                info = path.lstat()
            except FileNotFoundError:
                continue
            if path.suffix != '.sealed-pack' and (type(pending_size) is not int or pending_size != info.st_size):
                continue
            # A payload-staging failure can carry a previously measured sealed
            # D object. Limit that case to its measured size and original hint.
            if (stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and info.st_nlink == 1
                    and (expected is None or digest == expected)
                    and (pending_size is None or info.st_size == pending_size
                         or row['error_type'] == 'PackedPublicationBusy' and expected is None)):
                seals[digest] = path
                seal_sizes[digest] = info.st_size
        if not seals:
            continue
        try:
            source = (ROOT/entry['source']).resolve(strict=True)
        except FileNotFoundError:
            continue
        if str(source) != row.get('source'):
            continue
        status = operation/'sealed-installs'/(dataset+'.json')
        def report(state, *, expected_digest=None, **fields):
            nonlocal capacity_woken
            atomic_write_json(status, {'contract':CATALOG_SEAL_CONTRACT, 'dataset':dataset,
                'attempt_id':row['attempt_id'], 'state':state, 'observed_at_epoch':time.time(),
                'expected_encoded_sha256':expected_digest or expected, **fields}, durable=False)
            if fields.get('reason') == 'physical_capacity' and wake_D_capacity is not None and not capacity_woken:
                capacity_woken = True
                wake_D_capacity()

        authority = (cold if entry['publish']
                     else migration.private_history_root(cold, version_policy(ROOT), initialize=False))
        if isinstance(expected, str) and expected in seals:
            blob = seals[expected].suffix != '.sealed-pack'
            target = p._object_relpath('blobs' if blob else 'packs', expected, '.blob' if blob else '.zip').as_posix()
            destination = p._path_under(authority, target, 'sealed catalog object')
            size = seal_sizes[expected]
            free = shutil.disk_usage(cold).free
            reserve = migration._source_cold_minimum(cold)
            if (not destination.exists() and size == row.get('pending_D_object_bytes')
                    and free < reserve + source_write_budget(dataset, size)):
                report('waiting', reason='physical_capacity', total_bytes=size, completed_bytes=0,
                       D_available_bytes=free, D_reserve_bytes=reserve)
                continue
        hints = SealedPackHints(operation/'sealed-pack-checkpoints'/dataset, authority, source, dataset)
        if isinstance(expected, str) and expected in seals and seals[expected].suffix != '.sealed-pack':
            candidates = [({'kind':'blob','sha256':expected,'bytes':seal_sizes[expected],'relpath':target}, expected)]
        else:
            candidates = sorted(hints.landing_objects(seals), key=lambda pair:
                                (pair[0]['bytes'] != row.get('pending_D_object_bytes'), -pair[0]['bytes']))
        locks = authority/'.local-state/locks'
        recovered = None
        recovered_signature = None
        if not candidates and restore_waiver():
            # Preserve old sealed packs whose owner stopped between making the
            # encoded name and committing the member journal. Metadata is built
            # under the dataset lock, without holding the physical D writer.
            free = shutil.disk_usage(cold).free
            reserve = migration._source_cold_minimum(cold)
            capacity_wait = None
            for digest in sorted(seals, key=lambda key: (-seal_sizes[key], key)):
                size, seal = seal_sizes[digest], seals[digest]
                destination = authority/p._object_relpath('packs', digest, '.zip')
                rejection = status.parent/(digest+'.seal-recovery-rejected.json')
                signature = stream_repack._signature(seal)
                try:
                    previous = regular_document(rejection, limit=8192)
                    if (previous.get('contract') == CATALOG_SEAL_CONTRACT+'.rejected'
                            and previous.get('dataset') == dataset and previous.get('E_signature') == signature):
                        continue
                except (OSError, ValueError, SnapshotError):
                    pass
                if not destination.exists() and free < reserve + source_write_budget(dataset, size):
                    capacity_wait = digest, size, signature
                    continue
                try:
                    with p._try_publication_lock(locks/('publish-'+dataset+'.lock')):
                        guard()
                        try:
                            signature = stream_repack._signature(seal)
                            report('reconstructing', expected_digest=digest, total_bytes=size, completed_bytes=0)
                            item, recovered = hints.recover_member_rows(seal, digest)
                        except FileNotFoundError:
                            continue
                        except (ValueError, zipfile.BadZipFile, SnapshotError) as error:
                            if seal.exists() and stream_repack._signature_matches(seal, signature):
                                atomic_write_json(rejection, {'contract':CATALOG_SEAL_CONTRACT+'.rejected',
                                    'dataset':dataset, 'E_signature':signature, 'error_type':type(error).__name__})
                                report('waiting', expected_digest=digest, total_bytes=size, completed_bytes=0,
                                       reason='integrity_retry')
                            continue
                    recovered_signature = signature
                    candidates = [(item, None)]
                    break
                except p.PackedPublicationBusy:
                    report('waiting', expected_digest=digest, total_bytes=size, completed_bytes=0, reason='owner_busy')
                    break
            if not candidates and capacity_wait is not None:
                digest, size, signature = capacity_wait
                report('waiting', expected_digest=digest, reason='physical_capacity', total_bytes=size,
                       completed_bytes=0, D_available_bytes=free, D_reserve_bytes=reserve, E_signature=signature)
                continue
        if not candidates:
            try:
                prior = json.loads(status.read_bytes()) if status.is_file() else {}
            except (OSError, ValueError):
                prior = {}
            remaining = {'unbound_pack_count':len(seals), 'unbound_pack_bytes':sum(seal_sizes.values())}
            if (isinstance(prior,dict) and prior.get('contract') == CATALOG_SEAL_CONTRACT
                    and prior.get('attempt_id') == row['attempt_id']):
                if any(prior.get(key) != value for key,value in remaining.items()):
                    atomic_write_json(status, {**prior, **remaining}, durable=False)
            else:
                report('waiting', reason='missing_seal_evidence', **remaining)
            continue
        item, hint = candidates[0]
        expected = item['sha256']
        seal = seals[item['sha256']]
        total = item['bytes']
        try:
            report('waiting', expected_digest=item['sha256'], total_bytes=total, completed_bytes=0)
            with (retirement_turn.turn(workspace/'migration/source-local-exact-repack', retirement=False),
                  p._try_publication_lock(locks/'publish-retention-global.lock', shared=True),
                  p._try_publication_lock(locks/('publish-'+dataset+'.lock'))):
                guard()
                live_operation, live = _current_operation(LIFECYCLE)
                if live_operation != operation:
                    return
                live_row = bind_interrupted_catalog_seal(live_operation, dataset, live['datasets'].get(dataset, {}))
                if (live_row.get('attempt_id') != row['attempt_id'] or live_row.get('domain') != row['domain']
                        or not catalog_seal_waiting(live_row)
                        or live_row.get('pending_D_object_sha256') != row.get('pending_D_object_sha256')
                        or live_row.get('pending_D_object_bytes') != row.get('pending_D_object_bytes')):
                    continue
                before = seal.lstat()
                if before.st_uid != os.geteuid() or before.st_nlink != 1 or before.st_size != total:
                    raise SnapshotError('catalog seal ownership changed')
                destination = p._path_under(authority, item['relpath'], 'sealed catalog object')
                source_signature = stream_repack._signature(seal)
                if recovered_signature is not None and source_signature != recovered_signature:
                    raise SnapshotError('recovered catalog seal generation changed')
                proof = catalog_seal_evidence(operation, authority, dataset, row['attempt_id'], item['sha256'], total)
                if proof and proof['hint_sha256'] == hint:
                    if not stream_repack._signature_matches(seal, proof.get('E_signature')):
                        p._check_encoded_seal(seal, item['sha256'], total)
                else:
                    report('installing', completed_bytes=0, total_bytes=total)
                    reused = hints.install(seal, item,
                        retain_source=True,
                        write_admission=lambda size: migration._publication_write_admission(size, wait_seconds=0),
                        on_copy=lambda copied: report('installing', completed_bytes=copied, total_bytes=total))
                    report('verifying', completed_bytes=total, total_bytes=total)
                    if reused:
                        # The immutable installer already verified the existing D copy.
                        p._check_encoded_seal(seal, item['sha256'], total)
                    elif p._installed_object_sha256(authority, destination) != item['sha256']:
                        raise SnapshotError('installed catalog seal failed exact D readback')
                if not stream_repack._signature_matches(seal, source_signature):
                    raise SnapshotError('catalog seal generation changed during verification')
                if recovered is not None:
                    hint = hints.record_rows(item, recovered)
                    if hint is None:
                        raise SnapshotError('could not commit recovered member hints for the exact pack')
                evidence = {'encoded_sha256':item['sha256'], 'hint_sha256':hint, 'bytes':total, 'object_kind':item['kind'],
                            'D_signature':stream_repack._signature(destination), 'E_signature':source_signature}
                proof_name = f"{dataset}-{row['attempt_id']}-{item['sha256']}.json"
                atomic_write_json(status.parent/proof_name,
                    {'contract':CATALOG_SEAL_CONTRACT+'.object', 'dataset':dataset,
                     'attempt_id':row['attempt_id'], **evidence})
                guard()
                released = 0
                if (not process_references_many([seal], immutable_regular_paths=True)
                        and p._source_stat(before) == p._source_stat(seal.lstat()) and seal.stat().st_nlink == 1):
                    seal.unlink()
                    p._fsync_directory(seal.parent)
                    released = before.st_blocks*512
                report('installed', total_bytes=total, completed_bytes=total, E_reclaimed_bytes=released,
                       independently_verified_D=True, **evidence)
        except p.PackedPublicationBusy:
            report('waiting', total_bytes=total, completed_bytes=0, reason='owner_busy')
            continue
        except migration._PublicationObjectCapacity as error:
            report('waiting', expected_digest=item['sha256'], total_bytes=total, completed_bytes=0,
                   reason='physical_capacity', D_available_bytes=error.available,
                   D_reserve_bytes=error.reserve, hint_sha256=hint, E_signature=stream_repack._signature(seal))
            continue
        except (OSError, SnapshotError) as error:
            transient = getattr(error,'errno',None) in (errno.ENOMEM,errno.EINTR,errno.EAGAIN,errno.ENOSPC)
            reason = 'owner_busy' if isinstance(error,BlockingIOError) else 'sealed_io_retry' if transient else 'integrity_retry'
            report('waiting', expected_digest=item['sha256'], total_bytes=total, completed_bytes=0,
                   reason=reason, error_type=type(error).__name__, error_errno=getattr(error,'errno',None))
            guard()  # A shared mount failure still stops all writes. A failed pack retains its own evidence.
            continue
        if released:
            return True
    return False


def relief_capacity_may_now_fit(shortage: int, previous: dict) -> bool:
    """Wake a measured capacity retry early; the child still rechecks everything."""
    if (previous.get('error') != 'insufficient_exclusive_space'
            or type(shortage) is not int or shortage < 0):
        return False
    if shortage == 0:
        return True
    exclusive = previous.get('D_exclusive_allocated_bytes')
    return (type(exclusive) is int and exclusive >= 0
            and shortage + staged_head_capacity_relief.HEADROOM <= exclusive)


def relief_priority(item: dict):
    """Prefer an old head which could release the missing D capacity.

    Encoded object lengths are only an upper-bound scheduling hint: sharing,
    hardlinks and filesystem allocation are checked by the real relief owner.
    No object becomes eligible for deletion from this estimate.
    """
    upper = item.get('D_old_object_bytes_upper_bound')
    shortage = item.get('D_shortfall_bytes')
    remaining = item.get('encoded_bytes_remaining', 0)
    if type(upper) is not int or type(shortage) is not int:
        return (1, 0, remaining, item.get('dataset', ''))
    if upper < shortage:
        return (2, 0, remaining, item.get('dataset', ''))
    return (0, -(upper-remaining), remaining, item.get('dataset', ''))


def ordered_candidates(entries: list[dict], E_only: set[tuple[str, str]], *, granted=None, relief_grant=None) -> list[dict]:
    """Use the same order for dispatch and the operator's plan."""
    if E_only:
        urgent = [item for item in entries if
                  (item.get('dataset'), item.get('expected_manifest_sha256')) in E_only
                  and item.get('state') in {'waiting', 'waiting_relief'}]
        return sorted(urgent, key=lambda item: item['dataset'])
    resume = [item for item in entries if item['state'] == 'waiting_relief' and item.get('resume_relief')]
    candidates = resume or [item for item in entries if item['state'] in {'waiting', 'waiting_relief'}]

    def priority(item):
        # A minute timer can outlast a contention cooldown on every turn.
        # Keep the last failure on the generation so another sealed job can try.
        relief = item['state'] == 'waiting_relief'
        order = (relief_priority(item) if relief and not resume
                 else (item['encoded_bytes_remaining'], item['dataset']))
        has_grant = (not relief and item.get('D_shortfall_bytes') == 0
                     and (item.get('dataset'), item.get('expected_manifest_sha256')) == granted)
        if (relief and relief_grant and item.get('E_prepared_verified') is True
                and item.get('E_temporary_authority_ready') is True
                and (item.get('dataset'), item.get('expected_manifest_sha256')) == relief_grant[:2]
                and (item.get('last_owner_contention_epoch') is None
                     or type(item['last_owner_contention_epoch']) in (int,float)
                     and item['last_owner_contention_epoch'] < relief_grant[2])):
            # The D owner yielded to this exact E-first check. Only that
            # owner's guarded reference/space transaction can release bytes.
            has_grant = True
        reclaims_E = ((item.get('retain_existing_layout') or item.get('retire_historical_E'))
                      and item.get('E_prepared_verified') is True)
        if item.get('retire_historical_E'):
            order = (item['D_read_bound_bytes']/max(1, item['E_reclaimable_bytes']), item['dataset'])
        return (not has_grant, item.get('last_owner_contention_epoch', 0), not reclaims_E, relief, order)

    return sorted(candidates, key=priority)


def choose_candidate(entries: list[dict], E_only: set[tuple[str, str]], *, granted=None) -> dict | None:
    return next(iter(ordered_candidates(entries, E_only, granted=granted)), None)


def observe_install_capacity(entry, object_root, stage, prepared, journal, available):
    name, expected = entry['dataset'], entry['expected_manifest_sha256']
    private = entry['origin'] == 'private_cold'
    relief = staged_head_capacity_relief.load(stage, name, expected, prepared)
    if relief is not None and (relief.get('private') is True) != private:
        raise SnapshotError('prepared relief journal authority differs')
    remaining, first = stream_cli.install_byte_requirements(object_root, prepared, journal, relief=relief)
    reserve = staged_head_capacity_relief.completed_turnover_reserve(
        stream_cli.install_reserve_bytes(name, expected, private=private), relief)
    batch = stream_cli.sole_E_install_batch(relief, name, first)
    if batch is not None:
        installed = {known['sha256'] for known in journal.get('installed', [])}
        objects = [*prepared['packages'], prepared['inventory']]
        entry.update(D_install_batch_bytes=batch, D_install_total_objects=len(objects), D_installed_objects=len(installed),
                     D_installed_bytes=sum(obj['bytes'] for obj in objects if obj['sha256'] in installed))
    shortage = max(0, (remaining if batch is None else batch)+reserve-available)
    entry.update(encoded_bytes_remaining=remaining, D_free_bytes=available,
                 D_reserve_bytes=reserve, D_shortfall_bytes=shortage, E_prepared_verified=True)
    return relief, shortage


def observe_owned_E_install(entry, cold, workspace, available):
    """Sample the original writer's checkpoints without taking its turn."""
    from stockagent.data_sync.packed_object_placement import regular_document
    name, expected = entry['dataset'], entry['expected_manifest_sha256']
    stage = workspace/'migration/stream-source-repack-v1'/name/expected
    try:
        prepared = stream_repack._read_prepared(stage, name, expected)
        journal_path = stage/'install.json'
        journal = regular_document(journal_path, limit=32*1024**2) if os.path.lexists(journal_path) else {}
        authority = cold/'.local-state/private-history' if entry['origin'] == 'private_cold' else cold
        observe_install_capacity(entry, authority, stage, prepared, journal, available)
    except (OSError, ValueError, TypeError, KeyError, SnapshotError) as error:
        entry['observation_error'] = type(error).__name__
        for key in ('D_installed_objects', 'D_installed_bytes'):
            entry.pop(key, None)


def committed_head_needs_cleanup(cold: Path, stage: Path, dataset: str, expected: str, journal: dict) -> bool:
    """Resume a committed head even if E cleanup already removed some packs."""
    if not isinstance(journal, dict) or journal.get('state') != 'head_pending':
        return False
    prepared = stream_repack._prepared_metadata(stage, dataset, expected)
    if (journal.get('contract') != stream_repack.CONTRACT+'.install'
            or journal.get('dataset') != dataset or journal.get('old_manifest_sha256') != expected
            or journal.get('prepared_sha256') != prepared['identity_sha256']
            or journal.get('old_snapshot_id') != prepared['old_snapshot_id']
            or not isinstance(journal.get('installed'), list)):
        raise SnapshotError('head recovery install journal differs')
    new_sha = p._validate_hash(journal.get('new_manifest_sha256'), 'new manifest SHA')
    current = p.resolve_latest_packed(cold, dataset, require_objects=False)
    if current.manifest_sha256 == expected:
        return False  # The durable intent precedes the actual head switch.
    if (current.manifest_sha256 != new_sha or current.manifest['snapshot_id'] != journal.get('snapshot_id')
            or current.manifest.get('metadata', {}).get('physical_repack_original_manifest_sha256') != expected):
        raise SnapshotError('head recovery current D generation differs')
    relief = staged_head_capacity_relief.load(stage, dataset, expected, prepared)
    if relief is not None and relief['state'] != 'completed':
        raise SnapshotError('head recovery current-head relief is incomplete')
    return True


def ensure_local_E_view(cold: Path, stage: Path, name: str, expected: str, *, guard=lambda: None) -> None:
    """Reuse a sealed E view without reacquiring the unrelated D global lock."""
    marker = stage/temporary_e_authority.MARKER
    state = (temporary_e_authority._marker(stage, name, expected).get('state')
             if marker.exists() or marker.is_symlink() else None)
    if state == 'ready':
        with temporary_e_authority.borrow(stage, name, expected):
            guard()
    elif state in (None, 'preparing'):
        if temporary_e_authority.expose(cold, stage, name, expected, guard=guard).get('state') != 'ready':
            raise SnapshotError('temporary E authority is not ready')
    else:
        raise SnapshotError('temporary E authority cannot be resumed in this state')


def run_once(workspace: Path, cold: Path, *, now=time.time, runner=q.run_observed,
             free_bytes=None, code_sha=None, enable_relief=False, guard=lambda: None,
             admit=lambda _bytes: None):
    if type(enable_relief) is not bool:
        raise SnapshotError('E-first relief must be an explicit boolean')
    workspace, cold = Path(workspace).absolute(), Path(cold).absolute()
    root = workspace/'migration/source-local-exact-repack'
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    if root.is_symlink() or root.resolve(strict=True) != root:
        raise SnapshotError('prepared install queue root redirected')
    fd = os.open(root/'prepared-install-queue-owner.lock',
                 os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise SnapshotError('prepared install queue already has an owner') from error
        path = root/'prepared-install-queue-status.json'
        upstream_path = root/'queue-status.json'
        if upstream_path.is_symlink():
            raise SnapshotError('prepared install upstream redirected')
        try:
            upstream = json.loads(upstream_path.read_text())
        except FileNotFoundError:
            upstream = {}
        if not isinstance(upstream, dict):
            raise SnapshotError('prepared install upstream status invalid')
        rows = upstream.get('entries', []) if upstream.get('contract') == q.CONTRACT+'.status' else []
        if not isinstance(rows, list) or len(rows) > 1024:
            raise SnapshotError('prepared install upstream entries invalid')
        try:
            previous = json.loads(path.read_text()) if not path.is_symlink() else {}
        except (OSError, ValueError):
            previous = {}
        if not isinstance(previous, dict):
            previous = {}
        if code_sha is None:
            code_sha = hashlib.sha256(b''.join(item.read_bytes() for item in (Path(__file__),
                ROOT/'scripts/run_stream_packed_repack.py', ROOT/'stockagent/data_sync/stream_repack.py',
                ROOT/'stockagent/data_sync/retained_source_layout.py',
                ROOT/'stockagent/data_sync/sealed_history_retirement.py',
                ROOT/'scripts/run_staged_head_capacity_relief.py',
                ROOT/'stockagent/data_sync/staged_head_capacity_relief.py',
                ROOT/'stockagent/data_sync/source_repack_bloat.py',
                ROOT/'stockagent/data_sync/private_handoff_retirement.py',
                ROOT/'stockagent/data_sync/repack_retirement.py',
                ROOT/'stockagent/data_sync/bulk_landing_alias_retirement.py',
                ROOT/'stockagent/data_sync/bulk_original_carrier_retirement.py'))).hexdigest()
        old = previous.get('entries', []) if (previous.get('contract') == CONTRACT
                                               and previous.get('implementation_sha256') == code_sha) else []
        if not isinstance(old, list) or len(old) > 1024:
            old = []
        prior = {(item.get('dataset'), item.get('expected_manifest_sha256')): item
                 for item in old if isinstance(item, dict) and isinstance(item.get('dataset'), str)
                 and isinstance(item.get('expected_manifest_sha256'), str)}
        available = shutil.disk_usage(cold).free if free_bytes is None else free_bytes
        if type(available) is not int or available < 0:
            raise SnapshotError('prepared install cold capacity unknown')
        entries = []
        completed_installs = {}
        E_only = staged_head_capacity_relief.E_only_pending_generations(workspace, committed=completed_installs)
        completed_summaries = {key: completed_install_summary(workspace, receipt)
                               for key, receipt in completed_installs.items()}
        granted = prepared_install_turn(now()) if workspace == LOCAL_WORKSPACE else None
        relief_grant = prepared_install_turn(now(), relief=True) if workspace == LOCAL_WORKSPACE and not granted else None
        dedup_held = source_repack_bloat.auto_holds(workspace)
        for row in rows:
            if not isinstance(row, dict) or row.get('origin') not in ('cold', 'private_cold'):
                continue
            history = enable_relief and sealed_history_retirement.enrolled(row)
            if not history and row.get('state') not in {'waiting', 'retrying', 'running'}:
                continue
            try:
                name = p.validate_slug(row.get('dataset'), 'dataset')
                expected = p._validate_hash(row.get('expected_manifest_sha256'), 'source manifest SHA')
                if row.get('origin') == 'private_cold' and name not in stream_repack.PRIVATE_REPACK_DATASETS:
                    raise SnapshotError('private streaming dataset is not enrolled')
            except (TypeError, ValueError, SnapshotError):
                # Isolate a malformed upstream row; do not interpolate its
                # untrusted name into any path or prevent independent work.
                entries.append({'state': 'invalid_candidate', 'error': 'invalid_dataset_or_manifest'})
                continue
            stage = workspace/'migration/stream-source-repack-v1'/name/expected
            old_item = prior.get((name, expected), {})
            if history and (name, expected) not in E_only:
                entry = {'dataset': name, 'origin': row['origin'], 'expected_manifest_sha256': expected,
                         'retire_historical_E': True, 'encoded_bytes_remaining': 0,
                         'D_reserve_bytes': 0, 'D_free_bytes': available, 'D_shortfall_bytes': 0}
                try:
                    authority = cold/'.local-state/private-history' if row['origin'] == 'private_cold' else cold
                    if sealed_history_retirement.completion(workspace, name, expected):
                        entry.update(state='completed', finished_at_epoch=old_item.get('finished_at_epoch'))
                    else:
                        entry.update(state='waiting', E_prepared_verified=True,
                                     **sealed_history_retirement.plan(authority, stage, name, expected))
                        retry = old_item.get('retry_after_epoch')
                        if type(retry) in (float, int) and now() < retry <= now()+300:
                            entry.update(state='retrying', retry_after_epoch=retry, error=old_item.get('error'))
                    contention = old_item.get('last_owner_contention_epoch')
                    if type(contention) in (float, int) and 0 < contention <= now():
                        entry['last_owner_contention_epoch'] = contention
                except (OSError, ValueError, TypeError, KeyError, SnapshotError) as error:
                    entry.update(state='waiting_historical_proof', error=type(error).__name__)
                entries.append(entry)
                continue
            retained = False
            retain_candidate = (retained_source_layout.SCOPES.get(name) == row['origin']
                                and not row.get('historical_snapshot_id') and not E_only and enable_relief)
            if retain_candidate and old_item.get('error') != 'existing_layout_unconfirmed':
                try:
                    authority = cold/'.local-state/private-history' if row['origin'] == 'private_cold' else cold
                    fixed = p.resolve_latest_packed(authority, name, require_objects=False)
                    retained = (fixed.manifest_sha256 == expected
                                and retained_source_layout.eligible(stage, name, fixed.manifest))
                except (OSError, ValueError, KeyError, SnapshotError):
                    pass  # No fast retention route for this observation.
            if row.get('E_prepared') is not True:
                # A source build can finish sealing E and then lose the
                # publication lock before the older main queue records its
                # prepared flag. Discover that exact generation directly;
                # never overtake a main owner still marked as running.
                if row.get('state') == 'running' or not retained and not (stage/'prepared.json').is_file():
                    continue
            if (name, expected) not in E_only and q.source_subset_owns_stage({**row, 'source': str(stage)}):
                continue
            entry = {'dataset': name, 'expected_manifest_sha256': expected, 'origin': row['origin']}
            if (name, expected) in E_only:
                entry['E_only_priority'] = True
            if old_item.get('error') == 'existing_layout_unconfirmed' or old_item.get('existing_layout_unconfirmed'):
                entry['existing_layout_unconfirmed'] = True
            contention = old_item.get('last_owner_contention_epoch')
            if contention is None and old_item.get('error') in OWNER_CONTENTION:
                contention = old_item.get('finished_at_epoch')
            if type(contention) in (int, float) and 0 < contention <= now():
                entry['last_owner_contention_epoch'] = contention
            try:
                upstream_retry = row.get('retry_after_epoch')
                if (row.get('reason') == 'repack_foreign_head_wait'
                        and type(upstream_retry) in (int, float) and now() < upstream_retry <= now()+86400
                        and (name, expected) not in E_only):
                    # A newly enrolled Vast handoff can follow a committed D
                    # successor. Do not keep a sealed batch in the old wait
                    # solely because the previous queue did not know this.
                    successor_ready = False
                    if row.get('E_prepared') is True and row.get('origin') == 'cold':
                        try:
                            checked = stream_repack._prepared_metadata(stage, name, expected)
                            successor_ready = stream_cli.foreign_handoff_successor_ready(
                                cold, name, expected, 'penguin', checked)
                        except (OSError, ValueError, KeyError, SnapshotError):
                            pass
                    if successor_ready:
                        upstream_retry = 0
                if (row.get('reason') == 'repack_foreign_head_wait'
                        and type(upstream_retry) in (int, float) and now() < upstream_retry <= now()+86400
                        and (name, expected) not in E_only):
                    entry.update(state='waiting_head_transition', retry_after_epoch=upstream_retry)
                    # The exact source is already sealed on E. Make its
                    # local-only dataset view available now rather than wait
                    # for another publisher's old head to be handed off.
                    # This does not redirect normal readers or delete D.
                    if row.get('E_prepared') is True and row.get('origin') == 'cold':
                        try:
                            ensure_local_E_view(cold, stage, name, expected, guard=guard)
                            entry['E_temporary_authority_ready'] = True
                            if stream_cli._source_head_nodes(cold, name) == {'lab203': expected}:
                                # Keep the same precise owner and live capacity
                                # diagnosis during the upstream retry window;
                                # this is an observation, not permission to
                                # modify the other publisher's head.
                                entry['relief_head_owner'] = 'lab203'
                                prepared = stream_repack._read_prepared(stage, name, expected)
                                journal_file = stage/'install.json'
                                if journal_file.is_symlink():
                                    raise SnapshotError('prepared install journal redirected')
                                journal = json.loads(journal_file.read_text()) if journal_file.is_file() else {}
                                remaining = stream_cli.remaining_install_bytes(cold, prepared, journal)
                                reserve = stream_cli.install_reserve_bytes(name, expected, private=False)
                                entry.update(encoded_bytes_remaining=remaining, D_free_bytes=available,
                                             D_reserve_bytes=reserve,
                                             D_shortfall_bytes=max(0, remaining+reserve-available))
                        except (OSError, ValueError, KeyError, SnapshotError) as error:
                            entry['E_temporary_authority_error'] = type(error).__name__
                    entries.append(entry)
                    continue
                if q.prior_published(root, row):
                    entry.update(state='completed', encoded_bytes_remaining=0, D_shortfall_bytes=0)
                elif row.get('state') == 'running':
                    entry.update(state='waiting_original_owner')
                    if entry.get('E_only_priority'):
                        observe_owned_E_install(entry, cold, workspace, available)
                elif retained and not entry.get('existing_layout_unconfirmed'):
                    entry.update(state='waiting', retain_existing_layout=True,
                                 E_prepared_verified=(stage/'prepared.json').is_file(),
                                 E_peak_growth_bytes=retained_source_layout.CONTROL_BYTES,
                                 encoded_bytes_remaining=0, D_free_bytes=available,
                                 D_reserve_bytes=0, D_shortfall_bytes=0)
                else:
                    if stage.is_symlink() or stage.resolve(strict=True) != stage:
                        raise SnapshotError('prepared install stage redirected')
                    journal_path = stage/'install.json'
                    if journal_path.is_symlink():
                        raise SnapshotError('prepared install journal redirected')
                    journal = json.loads(journal_path.read_text()) if journal_path.is_file() else {}
                    object_root = (cold/'.local-state/private-history'
                                   if row['origin'] == 'private_cold' else cold)
                    if committed_head_needs_cleanup(object_root, stage, name, expected, journal):
                        # Original E payloads may already have been removed by
                        # the interrupted cleanup; the canonical installer
                        # reconciles its head and cleanup journal itself.
                        stage_budget = stream_cli.stage_growth_budget(stage, name, expected, 0, 0, 0,
                                                                      already_committed=True)
                        entry.update(state='waiting', encoded_bytes_remaining=0, E_peak_growth_bytes=stage_budget,
                                     D_free_bytes=available, D_reserve_bytes=0,
                                     D_shortfall_bytes=0, recover_committed_head=True,
                                     E_prepared_verified=True)
                        entries.append(entry)
                        continue
                    prepared = stream_repack._read_prepared(stage, name, expected)
                    entry['E_peak_growth_bytes'] = stream_cli.sealed_stage_growth_budget(stage, prepared)
                    if prepared.get('packed_format') == 'content-alias-v3':
                        try:
                            stream_repack.require_content_alias_install(stage, name, expected, prepared)
                        except SnapshotError:
                            entry.update(state='waiting_v3_activation',
                                         reason='content_alias_local_reader_not_enrolled')
                            entries.append(entry)
                            continue
                    relief, shortage = observe_install_capacity(entry, object_root, stage, prepared, journal, available)
                    retry = old_item.get('retry_after_epoch', 0)
                    if type(retry) not in (int, float) or not now() <= retry <= now()+86400:
                        retry = 0
                    if retry and relief_capacity_may_now_fit(shortage, old_item):
                        # A completed unrelated retirement can make this
                        # generation viable before its old cooldown expires.
                        # This is only a scheduling hint, never unlink proof.
                        retry = 0
                    if (not shortage and (name, expected) == granted
                            and old_item.get('error') in OWNER_CONTENTION):
                        retry = 0
                    if (name, expected) in E_only:
                        retry = 0  # Retry the sole complete temporary source first.
                    pending = journal.get('pending') if isinstance(journal, dict) else None
                    has_owned_incoming = (isinstance(pending, dict)
                                          and isinstance(pending.get('incoming'), dict))
                    if (name, expected) not in E_only and relief is None:
                        # Do not expose the inflated E encoding as a temporary
                        # authority before the original dedup owner has had a
                        # chance to replace it. Existing install/relief intents
                        # are never redirected, even when capacity is tight.
                        held = (name, expected) in dedup_held
                        if shortage and not held and not journal:
                            try:
                                with p._try_publication_lock(
                                        object_root/'.local-state/locks'/f'publish-{name}.lock'):
                                    current = p.resolve_latest_packed(object_root, name, require_objects=False)
                                    if current.manifest_sha256 != expected:
                                        raise SnapshotError('dedup scheduling original head changed')
                                    held = source_repack_bloat.preflight(
                                        workspace, object_root, name, expected, current.manifest,
                                        guard=guard, admit=admit,
                                        private=row['origin'] == 'private_cold', allow_sealed=True) is not None
                            except (OSError, ValueError, KeyError, SnapshotError) as error:
                                # This optional metadata optimization grants no
                                # permission to install or remove anything. The
                                # original capacity/authority gates still run.
                                entry['dedup_planning_error'] = type(error).__name__
                        if held:
                            entry.update(state='waiting_dedup', reason='source_duplicate_bloat')
                            entries.append(entry)
                            continue
                    if (enable_relief and relief is not None
                            and relief['state'] != 'completed'):
                        # Complete an interrupted exact unlink transaction even
                        # if its partial removal already made D appear writable.
                        entry.update(state='waiting_relief', resume_relief=True)
                    elif retry:
                        entry.update(state='retrying', retry_after_epoch=retry, error=old_item.get('error'))
                        if old_item.get('error') == 'insufficient_exclusive_space':
                            entry['relief_state'] = 'insufficient_exclusive_space'
                            for key in ('D_exclusive_allocated_bytes', 'D_relief_shortfall_bytes',
                                        'relief_observed_at_epoch'):
                                value = old_item.get(key)
                                if type(value) is int and value >= 0:
                                    entry[key] = value
                            ensure_local_E_view(object_root, stage, name, expected, guard=guard)
                            entry['E_temporary_authority_ready'] = True
                    elif shortage and has_owned_incoming:
                        # Let the original installer first reconcile its exact
                        # journalled partial under the shared D write owner.
                        # Admission is measured again after that cleanup.
                        entry.update(state='waiting', interrupted_incoming_reconciliation=True)
                    elif shortage:
                        entry.update(state='waiting_capacity')
                        try:
                            current = p.resolve_latest_packed(object_root, name, require_objects=False)
                            if current.manifest_sha256 != expected:
                                raise SnapshotError('capacity scheduling original head changed')
                            # This deliberately ignores sharing and is never a
                            # capacity admission or retirement authorization.
                            entry['D_old_object_bytes_upper_bound'] = sum(
                                item['bytes'] for item in current.manifest['archive']['objects'])
                            ensure_local_E_view(object_root, stage, name, expected, guard=guard)
                            entry['E_temporary_authority_ready'] = True
                            if enable_relief and relief is None:
                                # Public relief normally needs Penguin's head.
                                # Only the fixed retired lab203 release may
                                # use its separately admitted successor path.
                                heads = stream_cli._source_head_nodes(object_root, name)
                                publisher = ('penguin' if row['origin'] == 'cold' else
                                             p.validate_slug(current.manifest.get('publisher', {}).get('node_id'),
                                                             'private source publisher'))
                                retired_lab203 = (row['origin'] == 'cold' and
                                    stream_cli._retired_lab203_successor_ready(
                                        object_root, name, expected, 'penguin', prepared))
                                if heads == {publisher: expected} or retired_lab203:
                                    entry['state'] = 'waiting_relief'
                                else:
                                    entry['state'] = 'waiting_relief_head_owner'
                                    entry['relief_head_owner'] = ('lab203' if heads == {'lab203': expected}
                                                                  else 'other')
                            elif relief is not None and relief['state'] == 'completed':
                                entry['relief_completed_but_capacity_short'] = True
                        except (OSError, ValueError, KeyError, SnapshotError) as error:
                            # An unavailable view must not prevent another
                            # dataset from using an independently free slot.
                            entry['E_temporary_authority_error'] = type(error).__name__
                    else:
                        entry.update(state='waiting')
            except (OSError, TypeError, ValueError, KeyError, SnapshotError) as error:
                entry.update(state='retrying', retry_after_epoch=now()+RETRY_SECONDS,
                             error=type(error).__name__)
            entries.append(entry)
        def save():
            backing = Path('/mnt/e')
            E_host = (shutil.disk_usage(backing).free if workspace == LOCAL_WORKSPACE and backing.is_mount() else None)
            atomic_write_json(path, {'contract': CONTRACT, 'implementation_sha256': code_sha,
                'observed_at_epoch': now(), 'owner_pid': os.getpid(), 'entries': entries,
                'E_only_priority_count': len(E_only),
                'completed_E_first_installs': sorted(completed_summaries.values(),
                    key=lambda item: item.get('completed_at_epoch') or 0, reverse=True)[:16],
                'D_available_bytes': available if free_bytes is not None else shutil.disk_usage(cold).free,
                'E_available_bytes': shutil.disk_usage(workspace).free,
                'E_host_available_bytes': E_host}, durable=True)
        ranked = ordered_candidates(entries, E_only, granted=granted, relief_grant=relief_grant)
        for rank, item in enumerate(ranked, 1):
            item['dispatch_rank'] = rank
        selected = next(iter(ranked), None)
        if selected is None:
            save()
            if workspace == LOCAL_WORKSPACE and any(
                    item.get('E_only_priority') and item.get('E_prepared_verified')
                    and (item.get('D_shortfall_bytes') or 0) > 0 for item in entries):
                # There is no installer to report a capacity exit in this
                # case. Wake the existing funder from its checked queue.
                from stockagent.data_sync.archive_capacity_recovery import wake_if_blocked
                try:
                    wake_if_blocked()
                except (OSError, ValueError, SnapshotError, subprocess.SubprocessError) as error:
                    print(f'D capacity wake deferred ({type(error).__name__})', file=sys.stderr)
            return entries
        relief_selected = selected['state'] == 'waiting_relief'
        selected.update(state='running_relief' if relief_selected else 'running', started_at_epoch=now())
        save()
        progress = workspace/'migration/stream-source-repack-v1'/('prepared-install-'+selected['dataset']+'.progress.json')
        if relief_selected:
            command = [sys.executable, str(ROOT/'scripts/run_staged_head_capacity_relief.py'),
                       '--dataset', selected['dataset'], '--old-manifest-sha256',
                       selected['expected_manifest_sha256'], '--apply']
            if selected['origin'] == 'private_cold':
                command.append('--private-source')
        else:
            command = [sys.executable, str(ROOT/'scripts/run_stream_packed_repack.py'), '--dataset', selected['dataset'],
                       '--expected-manifest-sha256', selected['expected_manifest_sha256'], '--progress-file', str(progress)]
            if selected['origin'] == 'private_cold':
                command.append('--private-source')
            if selected.get('retain_existing_layout'):
                command.append('--retain-existing-layout-only')
            if selected.get('retire_historical_E'):
                command.append('--retire-superseded-preparation')
        try:
            result = runner(command, on_heartbeat=save)
            if relief_selected and result.returncode == 0:
                value = json.loads(result.stdout)
                if (not isinstance(value, dict) or value.get('contract') != staged_head_capacity_relief.CONTRACT
                        or value.get('dataset') != selected['dataset']
                        or (value.get('private') is True) != (selected['origin'] == 'private_cold')
                        or value.get('state') not in
                        {'completed', 'not_needed', 'insufficient_exclusive_space'}):
                    raise ValueError('E-first relief result identity differs')
                selected.update(state='relief_completed' if value['state'] in {'completed', 'not_needed'} else 'retrying',
                                relief_state=value['state'])
                if value['state'] == 'insufficient_exclusive_space':
                    selected.update(error='insufficient_exclusive_space', retry_after_epoch=now()+300)
                    for source, target in (('exclusive_allocated_bytes', 'D_exclusive_allocated_bytes'),
                                           ('D_shortfall_bytes', 'D_relief_shortfall_bytes')):
                        measured = value.get(source)
                        if type(measured) is int and measured >= 0:
                            selected[target] = measured
                    selected['relief_observed_at_epoch'] = int(now())
            elif result.returncode == 0 and q.prior_published(root, selected):
                selected.update(state='completed', encoded_bytes_remaining=0, D_shortfall_bytes=0)
                key = (selected['dataset'], selected['expected_manifest_sha256'])
                if key in E_only:
                    receipt = staged_head_capacity_relief.committed_install_receipt(
                        workspace, *key, private=selected['origin'] == 'private_cold')
                    if receipt:
                        completed_summaries[key] = completed_install_summary(workspace, receipt)
            else:
                error = ('existing_layout_unconfirmed' if 'existing D physical layout cannot be confirmed' in result.stderr
                         else 'foreign_head_wait' if 'another publisher current head prevents old-source retirement' in result.stderr
                         else 'relief_pinned' if relief_selected and 'pin' in result.stderr.lower()
                         else 'relief_reader_busy' if (relief_selected or selected.get('retire_historical_E'))
                            and 'running process' in result.stderr.lower()
                         else 'capacity' if 'D needs space' in result.stderr or 'D reserve reached' in result.stderr
                         else 'workspace_capacity' if ('filesystem_headroom_exhausted' in result.stderr
                            or 'E workspace lacks physical/guest verification headroom' in result.stderr)
                         else 'trading_priority' if 'day-trade priority window' in result.stderr.lower()
                         else 'retirement_turn' if any(name in result.stderr for name in
                              ('source-local-retirement-turn.lock', 'source-local-retirement-intent.lock'))
                         else 'owner_busy' if 'busy' in result.stderr.lower() or 'lock' in result.stderr.lower()
                         else 'worker_failed' if result.returncode else 'completion_receipt_missing')
                selected.update(state='retrying', error=error,
                                retry_after_epoch=now()+(300 if error == 'foreign_head_wait'
                                                        else 30 if error == 'retirement_turn' else RETRY_SECONDS))
                if error == 'capacity':
                    try:
                        from stockagent.data_sync.packed_object_placement import regular_document
                        capacity = q.capacity_observation(regular_document(progress), selected['dataset'],
                                                          selected['expected_manifest_sha256'])
                        if capacity and 0 <= now()-capacity['D_capacity_observed_epoch'] <= 180:
                            selected.update(encoded_bytes_remaining=capacity.get('encoded_bytes_remaining', capacity['D_required_bytes']),
                                            D_free_bytes=capacity['D_observed_free_bytes'],
                                            D_reserve_bytes=capacity['D_reserve_bytes'],
                                            D_shortfall_bytes=capacity['D_shortfall_bytes'])
                            if 'D_install_batch_bytes' in capacity:
                                selected['D_install_batch_bytes'] = capacity['D_install_batch_bytes']
                                if selected.get('E_only_priority'):
                                    observe_owned_E_install(selected, cold, workspace,
                                        available if free_bytes is not None else shutil.disk_usage(cold).free)
                    except (OSError, ValueError, TypeError, SnapshotError):
                        pass  # The next turn rechecks the original exact install journal.
                if result.returncode:
                    print(result.stderr[-4096:], file=sys.stderr)
        except (OSError, ValueError, KeyError, TypeError, SnapshotError, subprocess.TimeoutExpired) as error:
            selected.update(state='retrying', error=type(error).__name__, retry_after_epoch=now()+RETRY_SECONDS)
        selected['finished_at_epoch'] = now()
        if selected.get('error') in OWNER_CONTENTION:
            selected['last_owner_contention_epoch'] = selected['finished_at_epoch']
        save()
        if (workspace == LOCAL_WORKSPACE and selected.get('error') == 'capacity'
                and selected.get('D_shortfall_bytes', 0) > 0):
            from stockagent.data_sync.archive_capacity_recovery import wake_consumer
            wake_consumer('stockagent-cold-tiers.service')
        return entries
    finally:
        os.close(fd)


def main():
    from scripts.run_bounded_storage_maintenance import TradingPriorityGuard
    from stockagent.data_sync.archive_capacity_recovery import wake_consumer

    config = workspace_volume.configuration()
    priority = TradingPriorityGuard()
    def guard():
        priority.check()
        workspace_volume.check(c=config)
        _check_d_primary_mount(stream_cli.COLD)
    # Drain sealed bytes before any work that can consume new E scratch.
    guard()
    workspace = Path(config['mount_point'])
    started = time.monotonic()
    for _ in range(4):
        reclaimed = advance_catalog_seals(workspace, stream_cli.COLD, guard=guard,
            wake_D_capacity=lambda: wake_consumer('stockagent-cold-tiers.service'))
        if not reclaimed or time.monotonic()-started >= 120:
            break
    started = time.monotonic()
    for _ in range(4):
        guard()
        entries = run_once(workspace, stream_cli.COLD, enable_relief=True,
                           guard=guard, admit=lambda count: workspace_volume.admit(count, c=config, migration=True))
        head = next((item for item in entries if item.get('dispatch_rank') == 1), {})
        if (not (head.get('retire_historical_E') and head['state'] == 'completed')
                or time.monotonic()-started >= 120):
            break
    print(json.dumps({'contract': CONTRACT, 'entries': entries}))


def completed_install_summary(workspace, receipt):
    """Keep terminal evidence independent of the live writer's last partial count."""
    from stockagent.data_sync.packed_object_placement import regular_document
    name, old = receipt['dataset'], receipt['old_manifest_sha256']
    cleanup = receipt.get('E_stage_cleanup')
    cleanup = cleanup if isinstance(cleanup, dict) else {}
    cleaned = cleanup.get('state') == 'completed'
    observed = receipt.get('observed_at_epoch')
    summary = {'dataset':name, 'expected_manifest_sha256':old,
               'completed_at_epoch':observed if type(observed) in (int,float) and 0 < observed < 2**53 else None,
               'phase':'install_cleaned' if cleaned else 'install_committed'}
    if cleaned and type(cleanup.get('bytes_removed')) is int:
        summary['E_removed_logical_bytes'] = cleanup['bytes_removed']
    stage = workspace/'migration/stream-source-repack-v1'/name/old
    try:
        journal = regular_document(stage/'install.json', limit=32*1024**2)
        installed = journal['installed']
        if (journal.get('contract') != stream_repack.CONTRACT+'.install' or journal.get('state') != 'head_pending'
                or journal.get('dataset') != name or journal.get('old_manifest_sha256') != old
                or journal.get('new_manifest_sha256') != receipt['new_manifest_sha256']
                or journal.get('snapshot_id') != receipt.get('new_snapshot_id') or journal.get('pending') is not None
                or not isinstance(installed,list) or len(installed) != receipt['new_object_count']+1
                or len({item['sha256'] for item in installed}) != len(installed)):
            return summary
        sizes = [item['D_signature'][3] for item in installed]
        if all(type(size) is int and 0 <= size < 2**63 for size in sizes):
            summary.update(D_installed_objects=len(sizes),D_install_total_objects=len(sizes),D_installed_bytes=sum(sizes))
    except (OSError, ValueError, KeyError, IndexError, TypeError, SnapshotError):
        pass  # A committed release may outlive its per-object work journal.
    return summary


if __name__ == '__main__':
    try:
        main()
    except (OSError, ValueError, SnapshotError) as error:
        print(f'{type(error).__name__}: {error}', file=sys.stderr)
        raise SystemExit(1)
