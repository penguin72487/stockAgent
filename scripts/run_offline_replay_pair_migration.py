#!/usr/bin/env python3
"""Archive the explicitly reviewed offline replay pairs to D, then retire C names."""
from __future__ import annotations

from contextlib import ExitStack, closing, contextmanager, nullcontext
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import sqlite3
import stat
import subprocess
import sys
import time
import threading

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from scripts.run_bounded_storage_maintenance import TradingPriorityGuard, OFFLINE_OWNER
from scripts.run_stream_packed_repack import COLD, D_INSTALL_RESERVE, remaining_install_bytes, stage_growth_budget
from scripts.retire_local_offline_artifacts import COMMON_OWNER
from stockagent.data_sync import (handoff_index_archive, handoff_source_repack, index_archive_publish,
    offline_candidate, offline_candidate_selection, offline_replay_pairs,
    packed_snapshots as packed, stream_repack, workspace_relocation, workspace_source_handoff, workspace_volume)
from stockagent.data_sync.artifact_consumers import artifact_service_references
from stockagent.data_sync.artifact_maintenance import artifact_process_references_many
from stockagent.data_sync.cold_primary import _check_d_primary_mount
from stockagent.data_sync.completed_forward_capacity import CapacityDeferred, reserve_capacity
from stockagent.data_sync.dataset_migration import private_history_root
from stockagent.data_sync.dataset_version_layout import version_policy
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.packed_member_stream import read_stable_bytes
from stockagent.data_sync.remote_legacy_return import active_configuration_references_many
from stockagent.data_sync.offline_replay_policy import (CONTRACT, ENROLLED, SINGLE_SOURCES,
    SOURCE_OVERRIDES, SDK_ACCEPTANCE, SDK_DATASET, completed, sdk_acceptance_matches,
    APPROVED_PAPER_REPAIR_CANDIDATES, paper_candidate_full_readback_matches)
from stockagent.data_sync import working_set_policy

SOURCE_ROOT = ROOT/'service_data/live'
MIRROR_ROOT = Path('/srv/stockagent-artifacts-hot/live')
MIGRATION_CANCEL = threading.Event()


def _check_cancelled():
    if MIGRATION_CANCEL.is_set():
        raise BlockingIOError('storage maintenance cancelled at a safe boundary; source retained')


@contextmanager
def _admit_paper_retirement_control(factory,guard,*,deadline_seconds=60):
    """Wait for a real E reservation without holding D retention or the C unlink owner."""
    deadline=time.monotonic()+deadline_seconds
    with ExitStack() as held:
        while True:
            guard()
            try:
                held.enter_context(factory())
            except (CapacityDeferred,workspace_volume.WorkspaceHeadroom) as exc:
                if isinstance(exc,CapacityDeferred) and exc.details.get('reason')!='filesystem_headroom_exhausted':
                    raise
                remaining=deadline-time.monotonic()
                if remaining<=0:raise
                time.sleep(min(1.0,remaining))
            else:break
        yield


def source_path(dataset):
    return SOURCE_OVERRIDES.get(dataset, SOURCE_ROOT/ENROLLED[dataset])


def pending_priority(dataset, value):
    """Finish committed transactions, then give SDK/cache handoffs their turn."""
    stage = (0 if value.get('D_archive_committed') else 1 if value.get('prepared_sha256') else 2)
    if dataset in {'offline-workset-self-test-copy','offline-workset-finlab-sdk',
                   'offline-workset-shioaji-sdk','offline-workset-minute-parity'} and stage==2:
        stage=1  # Do not put live reader handoffs behind every sealed historical research pack.
    working = {'offline-workset-self-test-copy':-1,'offline-workset-finlab-sdk':0, 'offline-workset-shioaji-sdk':1,
               'offline-workset-minute-parity':2, 'offline-workset-overnight-research':3,
               'offline-workset-strategy-research':4}
    return stage, working.get(dataset,5 if dataset in SOURCE_OVERRIDES else 0)


def _owner(stack: ExitStack, path: Path):
    # /run is recreated on boot. Use the same canonical lock name as the
    # existing artifact owner, which also creates it on first use. Never
    # replace an existing inode or unlink a held lock.
    descriptor = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    stream = stack.enter_context(os.fdopen(descriptor, 'r+b'))
    info = os.fstat(stream.fileno())
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_nlink != 1
            or not os.path.samestat(info, path.lstat())):
        raise SnapshotError('canonical artifact mutation owner differs')
    fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)


def _consumer_guard(source: Path, mirror: Path | None, *, resolved=None, check_references=True) -> None:
    managed = next((name for name, path in SOURCE_OVERRIDES.items() if path == source), None)
    if managed is not None:
        from stockagent.data_sync import archived_working_sets as working_sets
        queue = Path(workspace_volume.configuration()['mount_point'])/'migration/offline-replay-pairs-v1'/managed
        current = _load(queue/'status.json')
        writer_target = None
        if managed=='offline-workset-shioaji-sdk' and current.get('SDK_writer_handoff'):
            from stockagent.data_sync import shioaji_sdk_migration
            if current.get('working_set_handoff'):
                placement = shioaji_sdk_migration.prepared_placement(managed, working_sets._state_root(managed))
                writer_target = placement['target']
            else:
                shioaji_sdk_migration.require_writer()
        # The unchanged source can be archived while readers use it. Only
        # after original-path cutover may the original C names be retired.
        if current.get('working_set_handoff'):
            working_sets.require_handoff(managed, current['reader_handoff'],
                **({'writer_target':writer_target} if writer_target is not None else {}),
                **({'resolved':resolved} if resolved is not None else {}))
            if check_references:
                references=working_sets.wait_for_old_C_consumers(managed, queue/'source-index/files.sqlite',
                                                                guard=_check_cancelled)
                if references:
                    if managed == 'offline-workset-shioaji-sdk':
                        atomic_write_json(queue/'C-consumer-blocker.json', {
                            'contract':CONTRACT+'.C_consumer_diagnostic','dataset':managed,
                            'source_identity':current.get('source_identity'),'observed_at_epoch':time.time(),
                            'reference_count':len(references),'references':references[:24]}, durable=True)
                    raise BlockingIOError('archived working set has an old C inode consumer')
        elif resolved is not None:
            raise SnapshotError('C retirement requires the original working-set reader handoff')
        return
    paths = (source, mirror) if mirror is not None else (source,)
    if artifact_process_references_many(paths, SOURCE_ROOT):
        raise BlockingIOError('offline replay has an active process consumer')
    if any(active_configuration_references_many(paths, ROOT).values()):
        raise BlockingIOError('offline replay has an active research or recovery reference')
    if any(artifact_service_references(paths, ROOT).values()):
        raise BlockingIOError('offline replay has an active service reference')


def _preflight_resumed_sdk_capacity(dataset,root,workspace,config,status,*,save,guard,reservation_stack=None):
    """Reject unchanged capacity shortages before walking millions of names.

    This is admission arithmetic only. Positive admission still runs the
    complete original source census. The original caller may hold the same
    capacity lease through that census, so other work cannot take its admitted
    space before copying begins. This never reserves the already verified E bytes.
    """
    index=root/'source-index/files.sqlite'
    if (dataset not in working_set_policy.DIRECT_E_COPY or status.get('source_identity')
            or status.get('verified_E_seed')
            or not index.is_file() or not (index.parent/'intent.json').is_file()):
        return
    guard()
    capacity=workspace_relocation.remaining_copy_growth(index,
        allocation_block_bytes=os.statvfs(root).f_frsize)
    save(copy_capacity=capacity,progress={'stage':'waiting_E_working_copy_capacity'})
    controls=workspace/'migration/provider-state-temporary-20261103/capacity-leases'
    controls.mkdir(mode=0o700,parents=True,exist_ok=True)
    key=hashlib.sha256(('working-set-copy:'+dataset).encode()).hexdigest()
    reservation=reserve_capacity(controls,key=key,maximum_growth_bytes=capacity['maximum_growth_bytes'],
            capacity_bytes=2**63-1,minimum_free_bytes=config['minimum_free_bytes'])
    if reservation_stack is not None:
        lease=reservation_stack.enter_context(reservation)
        workspace_volume.admit(capacity['maximum_growth_bytes']+lease['other_reserved_growth_bytes'],c=config)
        save(capacity_deferred=None)
        return lease
    with reservation as lease:
        workspace_volume.admit(capacity['maximum_growth_bytes']+lease['other_reserved_growth_bytes'],c=config)
    save(capacity_deferred=None)


def _root_identity(path: Path) -> list[int]:
    info = path.lstat()
    if path.is_symlink() or not stat.S_ISDIR(info.st_mode) or path.resolve(strict=True) != path:
        raise SnapshotError('enrolled offline replay root is unavailable')
    return [info.st_dev, info.st_ino]


def _load(path: Path) -> dict:
    if path.is_symlink():
        raise SnapshotError('offline replay status is redirected')
    if not path.exists():
        return {}
    value = json.loads(path.read_bytes())
    if not isinstance(value, dict) or value.get('contract') != CONTRACT:
        raise SnapshotError('offline replay status contract differs')
    return value


def _minute_retirement_has_priority(workspace: Path) -> bool:
    """A scheduling hint; blocked readers/data must not starve SDK cleanup."""
    value = _load(workspace/'migration/offline-replay-pairs-v1'/
                  'offline-workset-minute-parity/status.json')
    if (value.get('D_archive_committed') is not True or value.get('C_payload_retired') is True
            or not isinstance(value.get('working_set_handoff'),dict)
            or value['working_set_handoff'].get('state')!='original_path_reads_E'):
        return False
    return (value.get('state') != 'waiting_retry'
            or value.get('error_type')=='BlockingIOError'
            and str(value.get('error','')).startswith('[Errno 11] Resource temporarily unavailable'))


def audit_candidates(workspace: Path) -> dict:
    """Read-only source admission hints; never replace the active transaction."""
    rows = []
    for dataset in ENROLLED.keys() & SINGLE_SOURCES.keys():
        source = source_path(dataset)
        root = workspace/'migration/offline-replay-pairs-v1'/dataset
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        if root.resolve(strict=True) != root or root.is_symlink():
            raise SnapshotError('offline candidate audit root redirected')
        status = _load(root/'status.json')
        if status.get('D_archive_committed'):
            continue
        row = {'contract': CONTRACT+'.admission_audit', 'dataset': dataset,
               'observed_at_epoch': time.time(), 'deletion_authorized': False}
        try:
            if dataset in APPROVED_PAPER_REPAIR_CANDIDATES:
                files, logical = _paper_candidate_application(source, dataset)
                row.update(state='queued', exact_inventory_pending=True,
                           last_reviewed_files=files, last_reviewed_logical_bytes=logical)
                atomic_write_json(root/'admission-audit.json', row, durable=True)
                rows.append(row)
                continue
            if dataset in SOURCE_OVERRIDES:
                # This is only a display/admission hint. The actual transaction
                # builds and checks its complete fixed index below; walking a
                # million SDK entries here delays every other enrolled source
                # and repeats that work without adding a retirement proof.
                from stockagent.data_sync import archived_working_sets
                archived_working_sets.ensure_source_view(dataset)
                row.update(state='queued', exact_inventory_pending=True)
                atomic_write_json(root/'admission-audit.json', row, durable=True)
                rows.append(row)
                continue
            # Namespace proof first reveals shared live inodes even without
            # an open FD under the candidate's own pathname.
            summary = (offline_candidate_selection.census(source)[2] if dataset == offline_candidate_selection.DATASET
                       else offline_candidate.check_source(source, dataset))
            _consumer_guard(source, None)
            row.update(state='queued', **summary)
        except (OSError, ValueError, SnapshotError) as error:
            row.update(state='blocked', error=str(error)[:1000], error_type=type(error).__name__)
        atomic_write_json(root/'admission-audit.json', row, durable=True)
        rows.append(row)
    return {'observations': rows}


def _fixed_publication(private: Path, stage: Path, dataset: str, identity: str,
                       prepared: dict, expected_manifest: str, *, object_check_workers=1):
    """Bind C retirement to the committed head and the installed D generations."""
    if type(object_check_workers) is not int or not 1<=object_check_workers<=8:
        raise ValueError('D object metadata concurrency must be within 1..8')
    journal_path = stage/'install.json'
    if journal_path.is_symlink() or not journal_path.is_file():
        raise SnapshotError('offline replay D installation journal is missing')
    journal = json.loads(journal_path.read_bytes())
    # The exact installed set below checks every current object generation.
    # Do not first repeat a weaker object-presence walk inside head resolution.
    current = packed.resolve_latest_packed(private, dataset,require_objects=False)
    if (journal.get('contract') != stream_repack.CONTRACT+'.install' or journal.get('state') != 'head_pending'
            or journal.get('dataset') != dataset or journal.get('old_manifest_sha256') != identity
            or journal.get('prepared_sha256') != prepared['identity_sha256']
            or journal.get('new_manifest_sha256') != expected_manifest
            or current.manifest_sha256 != expected_manifest
            or current.manifest['metadata'].get('migration_source_identity_sha256') != identity
            or journal.get('snapshot_id') != current.manifest['snapshot_id']):
        raise SnapshotError('offline replay D archive head or journal changed')
    payloads = [*prepared['packages'], prepared['inventory']]
    expected = {item['sha256'] for item in payloads}
    installed_rows = journal.get('installed')
    if not isinstance(installed_rows, list):
        raise SnapshotError('offline replay D installed objects are missing')
    installed = {item.get('sha256'): item for item in installed_rows if isinstance(item, dict)}
    refs = {item['sha256']: item['relpath'] for item in
            [*current.manifest['archive']['objects'], current.manifest['archive']['inventory']]}
    if len(installed) != len(installed_rows) or set(installed) != expected or set(refs) != expected:
        raise SnapshotError('offline replay D installed object set differs')
    def check_object(item):
        digest,row=item
        target = packed._path_under(private, refs[digest], 'offline replay D object')
        try:
            info=target.lstat()
        except OSError as error:
            raise SnapshotError('offline replay D installed object generation changed') from error
        actual=[info.st_dev,info.st_ino,info.st_mode,info.st_size,info.st_mtime_ns,info.st_ctime_ns,info.st_nlink]
        if (not stat.S_ISREG(info.st_mode) or not (
                stream_repack._generation_matches(target,row.get('D_signature'),actual)
                or stream_repack._signature_matches(target,row.get('D_signature')))):
            raise SnapshotError('offline replay D installed object generation changed')
    if object_check_workers==1:
        for item in installed.items():check_object(item)
    else:
        with ThreadPoolExecutor(max_workers=object_check_workers,thread_name_prefix='fixed-D-metadata') as checks:
            for _ in checks.map(check_object,installed.items()):pass
    return current


def _paper_candidate_application(source: Path, dataset: str) -> tuple[int, int]:
    _, inode, attempt, expected_sha, files, logical = APPROVED_PAPER_REPAIR_CANDIDATES[dataset]
    receipt_path = ROOT / 'artifacts/operations/tw_day_trade_minute_curves/postclose_recovery' / attempt / 'application.json'
    raw = read_stable_bytes(receipt_path, maximum=4*1024**2)
    receipt = json.loads(raw)
    if (_root_identity(source)[1] != inode or hashlib.sha256(raw).hexdigest() != expected_sha
            or receipt.get('successor') != str(source) or receipt.get('status') != 'blocked_not_applied'
            or receipt.get('simulation_only') is not True or receipt.get('production_order_possible') is not False
            or receipt.get('broker_orders') != 0 or receipt.get('live_ledger_replaced') is not False
            or receipt.get('rollback_directory') is not None):
        raise SnapshotError('paper repair candidate approval/retained application differs')
    return files, logical


def _verify_paper_candidate_from_d(private, fixed, status, *, guard, progress):
    # No C/E source is a decode input. Use the same independent native pack
    # reader as the earlier composite and bind the proof to this D manifest.
    def report(event):
        guard()
        progress({'stage': 'independent_D_paper_candidate_decode',
            'verify_stage': event.get('stage'), 'files_completed': event.get('completed_items'),
            'files_total': event.get('total_items'), 'logical_bytes_processed': event.get('completed_bytes'),
            'logical_bytes_total': event.get('total_bytes')})
    proof = packed.verify_packed_snapshot(private, fixed, reconstruct_all=True,
        d_primary_native_pack_reads=(private == COLD/'.local-state/private-history'), progress=report)
    if not paper_candidate_full_readback_matches({**status,
            'independent_D_readback': True, 'D_full_source_readback': proof}):
        raise SnapshotError('paper repair candidate independent D readback differs')
    return proof


def migrate(dataset: str, workspace: Path, private: Path, config: dict) -> dict:
    if dataset not in ENROLLED:
        raise SnapshotError('offline replay pair is not enrolled')
    if dataset in SOURCE_OVERRIDES:
        from stockagent.data_sync import archived_working_sets
        archived_working_sets.ensure_source_view(dataset)
    single = dataset in SINGLE_SOURCES
    partial = dataset == offline_candidate_selection.DATASET
    closed_aliases = dataset == offline_candidate_selection.PARENT
    selected = partial or closed_aliases
    source = source_path(dataset)
    approved_paper = dataset in APPROVED_PAPER_REPAIR_CANDIDATES
    from stockagent.data_sync import closed_opening_replay
    from stockagent.data_sync.offline_replay_policy import CLOSED_OPENING
    closed_opening = CLOSED_OPENING.get(dataset)
    mirror = None if single else MIRROR_ROOT/ENROLLED[dataset]
    mirror_name = None if mirror is None else str(mirror)
    def check_namespace():
        if closed_opening:
            closed_opening_replay.current_binding(ROOT, closed_opening)
            closed_opening_replay.source_matches(closed_opening,source)
        if dataset in SOURCE_OVERRIDES:
            from stockagent.data_sync import archived_working_sets
            return archived_working_sets.source_summary(dataset,progress=progress)
        if selected:
            if not status.get('source_selection'):
                return offline_candidate_selection.census(source, dataset=dataset,
                    index=root/'source-index/files.sqlite')[2]
            index = root/'source-index/files.sqlite'
            with closing(handoff_source_repack._index_connection(index)) as db:
                handoff_source_repack._check_source(source, db,
                    original_inode=status['source_root'][1], original_lock_inode=status['source_lock_inode'],
                    source_rebind=handoff_source_repack._source_index_rebind(source, index, status['source_root'][1]),
                    source_selection=status['source_selection'])
            return {key: status[key] for key in ('files', 'logical_bytes', 'allocated_bytes')}
        return (offline_candidate.check_source(source, dataset) if single
                else offline_replay_pairs.check_pair(source, mirror))
    root = workspace/'migration/offline-replay-pairs-v1'/dataset
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    if root.is_symlink() or root.resolve(strict=True) != root:
        raise SnapshotError('offline replay stage root redirected')
    status_path = root/'status.json'
    status = _load(status_path)
    if status and (status.get('dataset') != dataset or status.get('source') != str(source)
                   or status.get('mirror') != mirror_name):
        raise SnapshotError('offline replay enrollment changed')
    if status.get('state') == 'completed':
        if not completed(status, dataset):
            raise SnapshotError('offline replay completed receipt is incomplete')
        return status
    streamed_paper = False
    if approved_paper:
        from stockagent.data_sync import paper_candidate_stream as parts
        approved_files, approved_logical = _paper_candidate_application(source, dataset)
        if status.get('paper_streamed') or not (status.get('D_archive_committed') or status.get('prepared_sha256')):
            streamed_paper = parts.active(root.parent, dataset, status)
        if status.get('paper_streamed') and not streamed_paper:
            raise SnapshotError('paper stream release no longer admits this enrolled generation')
        if streamed_paper:
            workspace_volume.admit(1 << 20, c=config, migration=True)
        elif not status.get('D_archive_committed'):
            # Fast deferral before statting/hashing again. A resumable index
            # can reduce repeated reads but does not itself fund a new pack.
            identity_hint = status.get('source_identity')
            if identity_hint:
                packed._validate_hash(identity_hint, 'paper candidate source identity')
                budget = stage_growth_budget(root/'archive'/identity_hint, dataset, identity_hint,
                    approved_logical, approved_files+1, 0, already_committed=False)
            else:
                budget = approved_logical + (approved_files+1)*1024 + 1024**3
            estimate = os.statvfs(workspace)
            available = estimate.f_bavail * estimate.f_frsize
            required = workspace_volume.scratch_write_reserve(config, migration=True) + budget
            if available < required:
                raise CapacityDeferred('paper_candidate_E_stage', available_bytes=available,
                                       required_bytes=required, maximum_growth_bytes=budget)
            if not identity_hint:
                workspace_volume.admit(budget, c=config, migration=True)
            _check_d_primary_mount(COLD)
            if shutil.disk_usage(COLD).free <= D_INSTALL_RESERVE:
                raise BlockingIOError('physical D reserve reached; paper candidate retained')
    base = {'contract': CONTRACT, 'dataset': dataset, 'source': str(source), 'mirror': mirror_name,
            'independent_D_readback': False, 'NAS_accepted': False}
    status = {**base, **status}
    last = 0.0

    def save(**items):
        if items.get('state') not in (None, 'waiting_retry'):
            status.pop('error', None)
            status.pop('error_type', None)
        status.update(items, observed_at_epoch=time.time())
        atomic_write_json(status_path, status, durable=True)

    def progress(event):
        nonlocal last
        _check_cancelled()
        now = time.monotonic()
        if now-last < 2 and event.get('stage') in {'hashing_source', 'streaming_source_into_E_packs',
                                                   'streaming_D_object', 'retiring_C_pair', 'retiring_C_payload',
                                                   'preparing_E_working_copy','restoring_E_file_clocks',
                                                   'encoding_minute_image','publishing_minute_image',
                                                   'verifying_minute_compressed_reader',
                                                   'independent_D_paper_candidate_decode',
                                                   'paper_D_range_committed','independent_D_paper_originals'}:
            return
        last = now
        journal_progress = event.get('retirement_journal')
        save(state='running', progress=event,
             **({'C_retirement_progress':journal_progress} if journal_progress else {}))

    priority = TradingPriorityGuard(owner=OFFLINE_OWNER)
    guard_after = 0.0
    needs_cold = bool(status.get('D_archive_committed'))
    def guard():
        nonlocal guard_after
        _check_cancelled()
        priority.check()
        now = time.monotonic()
        if now < guard_after:
            return
        workspace_volume.check(c=config)
        # C -> E byte work depends on C stability and E identity/capacity.
        # Repeated D/9p probes cannot protect that local write and stall its
        # compression queue. Re-enable full cold authority checks before any
        # D installation or source retirement, preserving those gates.
        if needs_cold:
            _check_d_primary_mount(COLD)
            if private_history_root(COLD, version_policy(ROOT), initialize=False) != private:
                raise SnapshotError('offline replay private D authority changed')
        guard_after = now+5

    guard()
    if closed_aliases and status.get('prepared_sha256') and not status.get('D_archive_committed'):
        # The sealed package can wait for D without rewalking C or replaying
        # its source index every minute. The publisher still acquires the
        # original lock and rechecks both capacity and the fixed generation.
        with packed._try_publication_lock(workspace/'migration/cold-install-write-owner.lock'):
            pass
    if 'source_root' in status or 'mirror_root' in status:
        if single:
            offline_candidate.check_root(source, status.get('source_root'))
        else:
            offline_replay_pairs.root_rebind(source, mirror, status.get('source_root'), status.get('mirror_root'))
    else:
        _root_identity(source)
        if mirror is not None:
            _root_identity(mirror)
    with ExitStack() as stack:
        from stockagent.data_sync import research_hardlink_generation as research_alias
        if dataset in research_alias.DATASETS:
            # These five captures share original inodes. Keep one alias
            # generation stable through capture/packing/retirement while the
            # independent SDK and other source slots remain available.
            _owner(stack, workspace/'migration/offline-replay-pairs-v1/research-alias-owner.lock')
            research_alias.require_alias_turn(workspace, dataset)
        lock = stack.enter_context(workspace_source_handoff._lock_supplemental_file(source/'.download.lock'))
        if closed_aliases:
            _consumer_guard(source, offline_candidate_selection.closed_alias_root(source))
        sdk_metadata = stack.enter_context(ExitStack())
        sdk_history = stack.enter_context(ExitStack())
        if dataset=='offline-workset-shioaji-sdk' and not status.get('SDK_writer_handoff'):
            from stockagent.data_sync import shioaji_sdk_migration
            save(state='indexing',progress={'stage':'waiting_SDK_native_history_batch'})
            sdk_history.enter_context(shioaji_sdk_migration.history_boundary())
        if dataset == 'offline-workset-finlab-sdk' and not status.get('working_set_handoff'):
            # FileStorage's background reset thread atomically replaces this
            # metadata even when no cached market values change. Use its own
            # advisory lock; do not stop a provider or invent a frozen copy.
            # Acquisition is nonblocking, and every exception releases it.
            save(state='indexing',progress={'stage':'waiting_for_sdk_metadata_boundary'})
            try:
                from stockagent.data_sync import archived_working_sets
                sdk_metadata.enter_context(archived_working_sets.sdk_expiry_lock(source))
            except BlockingIOError as error:
                raise BlockingIOError('FinLab SDK expiry metadata writer active; C source retained') from error
        lock_info = os.fstat(lock.fileno())
        if approved_paper and lock_info.st_size != 0:
            raise SnapshotError('paper repair candidate lock has unexpected payload')
        lock_inode = lock_info.st_ino
        if status.get('source_lock_inode', lock_inode) != lock_inode:
            raise SnapshotError('offline replay original lock changed')
        if 'source_root' not in status:
            if single:
                offline_candidate.reject_shared_live_hint(source, dataset)
            _consumer_guard(source, mirror)
            summary = check_namespace()
            if approved_paper and (summary['files'], summary['logical_bytes']) != (approved_files, approved_logical):
                raise SnapshotError('paper repair candidate no longer matches reviewed namespace totals')
            save(state='indexing', source_root=_root_identity(source),
                 mirror_root=None if single else _root_identity(mirror),
                 source_lock_inode=lock_inode, **summary)
        evidence, destination = root/'source-index', root/'empty-destination'
        if dataset=='offline-workset-minute-parity':
            from stockagent.data_sync import minute_cache_archive
            save(capacity_deferred=None,minute_compressed_reader_planned=True,
                 minute_image_maximum_growth_bytes=minute_cache_archive.BATCH_BYTES+minute_cache_archive.SCRATCH_BYTES,
                 minute_raw_E_mirror_required_bytes=0)
        if not status.get('source_identity'):
            copy_capacity_stack=stack.enter_context(ExitStack())
            early_lease=_preflight_resumed_sdk_capacity(dataset,root,workspace,config,status,
                save=save,guard=guard,reservation_stack=copy_capacity_stack)
            _consumer_guard(source, mirror)
            resumed_shioaji=(dataset=='offline-workset-shioaji-sdk'
                and (evidence/'files.sqlite').is_file() and (evidence/'intent.json').is_file())
            if resumed_shioaji:
                # A second planning-only walk over 7.5M cached names proves
                # no source bytes. The original append reconciliation below
                # refreshes changed directories; complete C/E namespace and
                # SHA verification still run in copy, packing and retirement.
                save(state='indexing',progress={'stage':'reconciling_SDK_appended_history'})
            else:
                source_summary=check_namespace()
                if dataset in SOURCE_OVERRIDES:
                    save(**source_summary)
            if dataset in working_set_policy.DIRECT_E_COPY and not status.get('verified_E_seed'):
                from stockagent.data_sync import archived_working_sets
                archived_working_sets.replan_unfinished_sdk_inventory(dataset,evidence,destination)
                if dataset=='offline-workset-finlab-sdk' and (evidence/'intent.json').exists():
                    save(state='running',progress={'stage':'reconciling_SDK_changed_files'})
                repairs=archived_working_sets.repair_unsealed_sdk_copy(dataset,evidence,destination,
                    locks=sdk_metadata,guard=guard,progress=progress)
                if resumed_shioaji:
                    capture=json.loads((evidence/'intent.json').read_bytes())
                    save(files=capture['files']-1,logical_bytes=capture['logical_bytes'],
                         namespace_entries=capture['entries'],source_counts_from_unsealed_index=True)
                if repairs:
                    save(state='running',progress={'stage':'preserving_SDK_beforeimages'})
                    histories=[];prior_cold=needs_cold
                    try:
                        needs_cold,guard_after=True,0.0
                        def admit_delta_install(record,journal):
                            if shutil.disk_usage(COLD).free < remaining_install_bytes(private,record,journal)+D_INSTALL_RESERVE:
                                raise SnapshotError('D free space is below SDK history install and reserve')
                        def admit_delta_next(item):
                            if shutil.disk_usage(COLD).free < item['bytes']+D_INSTALL_RESERVE:
                                raise SnapshotError('D reserve reached during SDK history install')
                        for repair in repairs:
                            histories.append(archived_working_sets.publish_sdk_beforeimages(private,workspace,repair,
                                guard=guard,admit_install=admit_delta_install,admit_next=admit_delta_next))
                    finally:
                        needs_cold,guard_after=prior_cold,0.0
                    save(source_repair_histories=histories)
                offline_replay_pairs._reset_interrupted_index(source,destination,evidence)
                controls=workspace/'migration/provider-state-temporary-20261103/capacity-leases'
                controls.mkdir(mode=0o700,parents=True,exist_ok=True)
                seed_key=hashlib.sha256(('working-set-copy:'+dataset).encode()).hexdigest()
                # Both enrolled volumes are native ext4. Include the measured
                # source allocation, inode/index overhead and full remaining
                # payload; do not reserve 16 KiB for every tiny SDK file.
                if (evidence/'files.sqlite').exists() and (evidence/'intent.json').exists():
                    capacity=workspace_relocation.remaining_copy_growth(evidence/'files.sqlite',
                        allocation_block_bytes=os.statvfs(destination.parent).f_frsize)
                    budget=capacity['maximum_growth_bytes']
                    save(copy_capacity=capacity)
                else:
                    budget=max(status['logical_bytes'],status['allocated_bytes'])
                    budget+=status.get('namespace_entries',status['files'])*2048+64*1024**2
                if early_lease is not None and budget>early_lease['maximum_growth_bytes']:
                    # Changed unsealed metadata needs fresh admission; never
                    # silently grow the originally reserved upper bound.
                    copy_capacity_stack.close()
                    early_lease=None
                reservation=(nullcontext(early_lease) if early_lease is not None else
                    reserve_capacity(controls,key=seed_key,maximum_growth_bytes=budget,
                        capacity_bytes=2**63-1,minimum_free_bytes=config['minimum_free_bytes']))
                with reservation as lease:
                    workspace_volume.admit(budget+lease['other_reserved_growth_bytes'],c=config)
                    save(state='indexing',capacity_deferred=None,progress={'stage':'preparing_E_verified_copy'})
                    copy_guard=threading.Lock()
                    def copy_progress(*_args):
                        with copy_guard:
                            guard()
                    def extend_sdk_namespace():
                        # SDK history may append while its existing services
                        # read C. Reconcile only this unsealed, enrolled source
                        # under the original lock; never replace old values.
                        from stockagent.data_sync import workspace_relocation_reconcile as reconcile
                        guard()
                        result=reconcile.append_new_members(source,destination,evidence,
                            guard=guard,progress=progress)
                        if result.get('state')!='appended':
                            return False
                        growth=workspace_relocation.remaining_copy_growth(evidence/'files.sqlite',
                            allocation_block_bytes=os.statvfs(destination.parent).f_frsize)
                        extra_key=hashlib.sha256((seed_key+':append:'+result['identity_sha256']).encode()).hexdigest()
                        extra=copy_capacity_stack.enter_context(reserve_capacity(controls,key=extra_key,
                            maximum_growth_bytes=growth['maximum_growth_bytes'],capacity_bytes=2**63-1,
                            minimum_free_bytes=config['minimum_free_bytes']))
                        workspace_volume.admit(growth['maximum_growth_bytes']+extra['other_reserved_growth_bytes'],c=config)
                        capture=json.loads((evidence/'intent.json').read_bytes())
                        save(files=capture['files']-1,logical_bytes=capture['logical_bytes'],
                            namespace_entries=capture['entries'],copy_capacity=growth,
                            source_counts_from_unsealed_index=True,
                            progress={'stage':'reconciling_SDK_appended_history'})
                        atomic_write_json(evidence/'sdk-namespace-append.json',result,durable=True)
                        return True
                    workspace_relocation.copy(source,destination,evidence,workers=8,
                        progress=copy_progress,sync_batch_files=512,verify_workers=8,
                        verify_processes=dataset=='offline-workset-shioaji-sdk',
                        namespace_extension=extend_sdk_namespace if dataset=='offline-workset-shioaji-sdk' else None)
                copy_capacity_stack.close()
                save(verified_E_seed={'target':str(destination),'root_inode':destination.stat().st_ino,
                    'copy_result_sha256':workspace_relocation.digest(evidence/'copy-result.json',no_follow=True),
                    'source_index_sha256':workspace_relocation.digest(evidence/'files.sqlite',no_follow=True)})
            if dataset=='offline-workset-shioaji-sdk' and not status.get('SDK_writer_handoff'):
                from stockagent.data_sync import shioaji_sdk_migration
                save(progress={'stage':'handing_off_SDK_writer_to_E'})
                writer=shioaji_sdk_migration.place_writer(root,status,guard=guard)
                save(SDK_writer_handoff=writer)
                sdk_history.close()
            if selected:
                index, selection = offline_candidate_selection.hash_index(source, evidence, guard=guard,
                    progress=progress, dataset=dataset)
                save(state='indexing', source_selection=selection,
                     source_scope=selection.get('source_scope', 'independent_files_only'))
            else:
                index = offline_replay_pairs.hash_index(source, destination, evidence, guard=guard, progress=progress)
            check_namespace()
            identity_body = {'contract': CONTRACT+'.source', 'source': str(source), 'mirror': mirror_name,
                'source_root': status['source_root'], 'mirror_root': status['mirror_root'],
                'index_sha256': workspace_relocation.digest(index, no_follow=True)}
            identity = hashlib.sha256(json.dumps(identity_body, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
            save(state='indexed', source_identity=identity, index_sha256=identity_body['index_sha256'])
        else:
            index, identity = evidence/'files.sqlite', status['source_identity']
            packed._validate_hash(identity, 'offline replay fixed source identity')
            # A byte hash of SQLite's main file does not cover live WAL
            # changes. Reject those before reusing any sealed preparation.
            with closing(handoff_source_repack._index_connection(index)):
                pass
            if workspace_relocation.digest(index, no_follow=True) != status.get('index_sha256'):
                raise SnapshotError('offline replay fixed index changed')
        stage = root/'archive'/identity
        if streamed_paper:
            needs_cold,guard_after=True,0.0
            guard()
            parts.directory(stage)
            if not status.get('D_archive_committed'):
                _consumer_guard(source,None)
                save(state='running',paper_streamed=True,capacity_deferred=None,
                     progress={'stage':'preparing_fixed_D_paper_ranges'})
                from stockagent.data_sync import paper_candidate_recipe_reuse as saved_ranges
                reuse=saved_ranges.seed(root.parent,stage,private,dataset,status,index,workspace=workspace,
                                        config=config,guard=guard)
                if reuse.get('enabled'):save(paper_range_reuse=reuse)
                reader=parts.build(private,source,index,stage,dataset,status,workspace=workspace,
                                   config=config,guard=guard,progress=progress)
                save(state='D_archive_committed',D_archive_committed=True,
                     D_manifest_sha256=reader['manifest_sha256'],D_snapshot_id=reader['snapshot_id'],
                     reader_handoff=reader)
            reader=status['reader_handoff']
            locks=private/'.local-state/locks'
            with packed._try_publication_lock(locks/'publish-retention-global.lock',shared=True):
                offline_candidate.require_reader(private,dataset,reader)
                fence=parts.dependencies(private,reader)
                stamp=parts.fence_sha(fence)
                previous=status.get('D_full_source_readback') or {}
                if (not paper_candidate_full_readback_matches(status) or previous.get('physical_D_only') is not True or
                        previous.get('source_fence_sha256')!=stamp or previous.get('source_index_sha256')!=status['index_sha256']):
                    save(state='D_archive_committed',independent_D_readback=False,
                         progress={'stage':'starting_independent_D_paper_originals'})
                    decoded=parts.decode(private,reader,guard=guard,progress=progress)
                    parts.check_fence(fence)
                    decoded['source_fence_sha256']=stamp
                    if (decoded.get('physical_D_only') is not True or decoded['source_index_sha256']!=status['index_sha256'] or not
                            paper_candidate_full_readback_matches({**status,'independent_D_readback':True,
                                                                    'D_full_source_readback':decoded})):
                        raise SnapshotError('independent D original candidate readback differs')
                    save(state='D_archive_committed',independent_D_readback=True,D_full_source_readback=decoded)
            if not status.get('C_payload_retired'):
                # Revalidate the exact version at the destructive boundary, not just during encoding.
                if not parts.active(root.parent,dataset,status,retirement=True):
                    raise BlockingIOError('paper candidate verified; release has not enabled retirement')
                with ExitStack() as retire_stack:
                    # The rollback journal is real E storage, unlike a hypothetical full payload mirror.
                    retained=stage/'C-payload-retirement.sqlite'
                    budget=max(4<<20,3*index.stat().st_size+(8<<20)-(retained.stat().st_size if retained.is_file() else 0))
                    retire_stack.enter_context(_admit_paper_retirement_control(
                        lambda:parts.budget(workspace,config,parts.sha(str(retained).encode()),budget),guard))
                    _owner(retire_stack,COMMON_OWNER)
                    retire_stack.enter_context(packed._try_publication_lock(locks/'publish-retention-global.lock',shared=True))
                    retire_stack.enter_context(packed._try_publication_lock(locks/f'publish-{dataset}.lock'))
                    def original_guard():
                        guard()
                        offline_candidate.require_reader(private,dataset,reader)
                        parts.check_fence(fence)
                        _consumer_guard(source,None)
                    result=handoff_source_repack.retire(source,stage,dataset,identity,index,
                        original_inode=status['source_root'][1],original_lock_inode=lock_inode,
                        guard=original_guard,planning_guard=guard,progress=progress,planning_progress=progress,
                        metadata_workers=8,streamed_paper=True)
                    save(state='C_payload_retired',C_payload_retired=True,C_retirement=result)
            elif (status.get('C_retirement') or {}).get('state')!='C_payload_retired_root_and_lock_preserved':
                raise SnapshotError('paper stream lacks a validated retirement receipt')
            offline_candidate.require_reader(private,dataset,reader)
            atomic_write_json(source/'COLD_SOURCE.json',reader,durable=True)
            save(state='completed',E_archive_cleanup={'state':'completed','mode':'bounded_compressed_parts',
                                                      'full_source_temporaries_created':0})
            return status
        if dataset=='offline-workset-minute-parity':
            from stockagent.data_sync import minute_cache_archive as images, archived_working_sets as working_sets
            needs_cold,guard_after=True,0.0
            stage.mkdir(mode=0o700,parents=True,exist_ok=True)
            if not status.get('D_archive_committed'):
                reader=images.build(source,root,private,index,identity,guard=guard,progress=progress,
                                    save=save,config=config)
                save(D_archive_committed=True,D_manifest_sha256=reader['manifest_sha256'],
                     D_snapshot_id=reader['snapshot_id'],reader_handoff=reader,
                     state='D_archive_committed',compressed_minute_cache=True)
            reader=status['reader_handoff']
            if not status.get('working_set_handoff'):
                handoff=working_sets.handoff_reader(dataset,reader,guard=guard,progress=progress)
                save(working_set_handoff=handoff,state='D_archive_committed')
            if not status.get('C_payload_retired'):
                def minute_retirement_guard():
                    guard()
                    offline_candidate.require_reader(private,dataset,reader)
                    working_sets.require_handoff(dataset,reader)
                    references=working_sets.wait_for_old_C_consumers(dataset,index,guard=guard)
                    if references:
                        atomic_write_json(root/'C-consumer-blocker.json',{
                            'contract':CONTRACT+'.C_consumer_diagnostic','dataset':dataset,
                            'source_identity':identity,'observed_at_epoch':time.time(),
                            'references':references},durable=True)
                        raise BlockingIOError('compressed minute cache has an old C inode consumer')
                with ExitStack() as retirement:
                    _owner(retirement,COMMON_OWNER)
                    retirement.enter_context(packed._try_publication_lock(private/'.local-state/locks/publish-retention-global.lock',shared=True))
                    retirement.enter_context(packed._try_publication_lock(private/'.local-state/locks'/f'publish-{dataset}.lock'))
                    minute_retirement_guard()
                    result=handoff_source_repack.retire(source,stage,dataset,identity,index,
                        original_inode=status['source_root'][1],original_lock_inode=lock_inode,
                        compressed_minute_cache=True,guard=minute_retirement_guard,progress=progress,
                        planning_progress=progress,planning_guard=guard)
                save(state='C_payload_retired',C_payload_retired=True,C_retirement=result)
            save(state='completed',E_archive_cleanup={'state':'completed',
                 'mode':'bounded_images_cleaned_after_each_fixed_D_pin','raw_E_mirror_created':False})
            return status
        if not status.get('D_archive_committed'):
            _consumer_guard(source, mirror)
            # Fresh SDK packing checks every C name/signature internally.
            # A sealed retry instead validates its fixed index and complete E
            # preparation; the unused C count/size summaries add no proof to
            # D publication. C retirement still performs its full fresh source
            # census and immediate per-file checks under the original guards.
            fused_sdk_census=(dataset=='offline-workset-shioaji-sdk')
            if not fused_sdk_census:check_namespace()
            budget = stage_growth_budget(stage, dataset, identity, status['logical_bytes'],
                                         status['files']+1, 0, already_committed=False)
            controls = workspace/'migration/provider-state-temporary-20261103/capacity-leases'
            controls.mkdir(mode=0o700, parents=True, exist_ok=True)
            if controls.is_symlink() or controls.resolve(strict=True) != controls:
                raise SnapshotError('offline replay capacity control is redirected')
            # This lease covers only the E pack staged for D publication. Charge
            # simultaneous writers on both volumes before borrowing migration space.
            with reserve_capacity(controls, key=identity, maximum_growth_bytes=budget, capacity_bytes=2**63-1,
                                  minimum_free_bytes=workspace_volume.scratch_write_reserve(config, migration=True)) as lease:
                workspace_volume.admit(budget+lease['other_reserved_growth_bytes']+lease['control_bytes'],
                                       c=config, migration=True)
                workers = stream_repack._large_member_worker_budget(root, maximum_workers=8) if single else 4
                source_overrides = (research_alias.capture(source, index, dataset,
                    cache_path=root/'source-index/research-alias-proof.json', guard=guard, progress=progress)
                    if dataset in research_alias.DATASETS else {})
                source_read_options={}
                if dataset=='offline-workset-shioaji-sdk':
                    from stockagent.data_sync import shioaji_sdk_migration
                    writer=shioaji_sdk_migration.require_writer()
                    source_read_options={'small_member_read_workers':8,
                        'source_byte_cache':Path(writer['target']), 'source_metadata_workers':8}
                    save(source_read_workers=8,source_byte_cache_enabled=True)
                prepared = handoff_index_archive.prepare(source, stage, dataset, identity, index,
                    original_inode=status['source_root'][1], original_lock_inode=lock_inode,
                    preserved_paths=(list(offline_candidate_selection.PRESERVED) if partial else
                                     ['.download.lock', '.stockagent-working-set.json',*working_set_policy.FINLAB_LOCAL_CONTROLS]
                                     if dataset=='offline-workset-finlab-sdk' else
                                     ['.download.lock', '.stockagent-working-set.json'] if dataset in SOURCE_OVERRIDES
                                     else ['.download.lock']),
                    guard=guard, progress=progress, source_selection=status.get('source_selection'),
                    source_overrides=source_overrides or None,
                    large_member_deflate_workers=workers,**source_read_options)
            if not fused_sdk_census:check_namespace()
            _consumer_guard(source, mirror)
            save(state='E_archive_sealed', progress={'stage':'installing_D_objects',
                     'objects_completed':0,'objects_total':len(prepared['packages'])+1,
                     'encoded_bytes_installed':0,
                     'encoded_bytes_total':sum(item['bytes'] for item in prepared['packages'])+prepared['inventory']['bytes']},
                 prepared_sha256=prepared['identity_sha256'],
                 encoded_bytes=sum(item['bytes'] for item in prepared['packages']))
            def admit_install(record, journal):
                if shutil.disk_usage(COLD).free < remaining_install_bytes(private, record, journal)+D_INSTALL_RESERVE:
                    raise SnapshotError('D free space is below offline replay install and reserve')
            def admit_next(item):
                if shutil.disk_usage(COLD).free < item['bytes']+D_INSTALL_RESERVE:
                    raise SnapshotError('D reserve reached during offline replay install')
            needs_cold, guard_after = True, 0.0
            guard()
            result = index_archive_publish.publish(private, stage, dataset, identity, index, source.name,
                guard=guard, progress=progress, admit_install=admit_install, admit_next=admit_next,
                install_lock=workspace/'migration/cold-install-write-owner.lock')
            save(state='D_archive_committed', D_archive_committed=True,
                 D_manifest_sha256=result['new_manifest_sha256'], D_snapshot_id=result['snapshot_id'])
        prepared = (stream_repack._prepared_metadata(stage, dataset, identity)
                    if status.get('C_payload_retired') is True
                    or closed_aliases and status.get('E_archive_cleanup', {}).get('state') == 'completed'
                    or dataset in {'offline-workset-finlab-sdk','offline-workset-shioaji-sdk'}
                        and status.get('D_archive_committed') is True and (stage/'cleanup.json').exists()
                    else stream_repack._read_prepared(stage, dataset, identity))
        if prepared['identity_sha256'] != status['prepared_sha256']:
            raise SnapshotError('offline replay sealed E preparation differs')
        binding = {'source_root': status['source_root'], 'mirror_root': status['mirror_root'],
                   'prepared_sha256': prepared['identity_sha256'], 'manifest_sha256': status['D_manifest_sha256']}
        if closed_aliases:
            from stockagent.data_sync import offline_close_composite as composite
            from stockagent.data_sync.materialized_cache import process_references_many
            from stockagent.live.day_trade_maintenance import control_lease

            with ExitStack() as reader_stack:
                reader_stack.enter_context(packed._try_publication_lock(
                    private/'.local-state/locks/publish-retention-global.lock', shared=True))
                reader_stack.enter_context(packed._try_publication_lock(
                    private/'.local-state/locks'/f'publish-{dataset}.lock'))
                predecessors = status['source_selection']['predecessor_readers']
                offline_candidate.require_reader(private, offline_candidate_selection.DATASET,
                                                 predecessors['partial_reader'])
                signal = predecessors['signal_reader']
                signal_fixed = packed.resolve_packed_pin(private, offline_candidate._pin_path(signal['dataset']),
                                                         expected_dataset=signal['dataset'])
                if (signal_fixed.manifest_sha256, signal_fixed.manifest['snapshot_id']) != (
                        signal['manifest_sha256'], signal['snapshot_id']):
                    raise SnapshotError('closed ledger fixed signal predecessor differs')
                fixed = _fixed_publication(private, stage, dataset, identity, prepared, binding['manifest_sha256'])
                if status.get('independent_D_readback') is not True:
                    def decoded(event):
                        progress({'stage':'verifying_D_closed_ledger_aliases',
                            'files_completed':event.get('completed_items'), 'files_total':event.get('total_items'),
                            'logical_bytes_processed':event.get('completed_bytes'),
                            'logical_bytes_total':event.get('total_bytes')})
                    proof = packed.verify_packed_snapshot(private, fixed, reconstruct_all=True,
                        d_primary_native_pack_reads=(private == COLD/'.local-state/private-history'), progress=decoded)
                    if (proof.get('independently_reconstructed_files') != fixed.manifest['source']['files']
                            or proof.get('independently_reconstructed_bytes') != fixed.manifest['source']['logical_bytes']):
                        raise SnapshotError('closed ledger alias independent D readback differs')
                    save(state='D_archive_committed', independent_D_readback=True, alias_readback=proof)
                component = offline_candidate.bind_reader(private, dataset, binding['manifest_sha256'], source,
                                                         source_selection=status['source_selection'])
                if status.get('reader_handoff') != component:
                    save(state='D_archive_committed', reader_handoff=component)
                if status.get('E_archive_cleanup', {}).get('state') != 'completed':
                    cleanup = stream_repack.cleanup_stage(private, stage, {
                        'contract':'stockagent.source_local_exact_repack.v1',
                        'state':'new_D_head_committed_from_exact_E_source','dataset':dataset,
                        'old_manifest_sha256':identity,'new_manifest_sha256':fixed.manifest_sha256,
                        'new_snapshot_id':fixed.manifest['snapshot_id']}, guard=guard)
                    save(E_archive_cleanup=cleanup)
                if not status.get('composite_reader'):
                    verified = composite.verify(private, source, index, component, guard=guard, progress=progress)
                    # Exercise the on-demand entry point while C still exists.
                    readable = composite.restore(private, workspace, verified)
                    if readable['namespace_sha256'] != verified['namespace_sha256']:
                        raise SnapshotError('close composite reader returned a different namespace')
                    save(state='D_archive_committed', composite_reader=verified, C_composite_reader_pending=False)

            paired = offline_candidate_selection.closed_alias_root(source)
            desc = status['composite_reader']
            pair_binding = {**binding, 'mirror_root':_root_identity(paired),
                            'composite_reader_sha256':desc['identity_sha256'],
                            'source_index_sha256':status['index_sha256']}
            with ExitStack() as retirement:
                _owner(retirement, COMMON_OWNER)
                retirement.enter_context(control_lease(owner='offline-close-composite-retirement', timeout_seconds=0))
                retirement.enter_context(workspace_source_handoff._lock_supplemental_file(paired/'.download.lock'))
                retirement.enter_context(packed._try_publication_lock(
                    private/'.local-state/locks/publish-retention-global.lock', shared=True))
                parts = composite.require(private, desc, component)

                def inode_consumers(inodes):
                    if process_references_many((), inode_keys=inodes):
                        raise BlockingIOError('offline close composite has an active inode consumer')

                def ready():
                    guard()
                    composite.require(private, desc, component, parts=parts)

                journal = stage/'C-close-pair-retirement.sqlite'
                checks = {'guard':ready, 'consumer_guard':lambda: _consumer_guard(source, paired),
                          'inode_guard':inode_consumers,
                          'closed_selection':status['source_selection']}
                progress({'stage':'checking_C_retirement_dependencies'})
                if not status.get('C_composite_retirement_plan'):
                    planned = offline_replay_pairs.retire_pair(source, paired, index, journal, pair_binding,
                        plan_only=True, **checks)
                    save(C_composite_retirement_plan={**planned, 'composite_reader_sha256':desc['identity_sha256']})
                for target, payload in ((source/'COLD_SOURCE.json', desc),
                    (paired/'COLD_SOURCE_CLOSED_ALIASES.json', {'contract':composite.CONTRACT+'.alias',
                     'composite_reader_path':str(source/'COLD_SOURCE.json'),
                     'composite_reader_sha256':desc['identity_sha256'], 'relative_prefix':'ledger/'})):
                    if os.path.lexists(target):
                        if json.loads(read_stable_bytes(target, maximum=4*1024**2)) != payload:
                            raise SnapshotError('original close reader descriptor already names another source')
                    else:
                        atomic_write_json(target, payload, durable=True)
                result = offline_replay_pairs.retire_pair(source, paired, index, journal, pair_binding,
                    batch_size=512, progress=progress, **checks)
                retired = {**result, 'state':'C_payload_retired_root_and_lock_preserved',
                           'paired_names_removed':2*result['files_removed'],
                           'composite_reader_sha256':desc['identity_sha256']}
                save(state='completed', C_payload_retired=True, C_retirement=retired)
                return status
        if dataset in SOURCE_OVERRIDES and not status.get('working_set_handoff'):
            from stockagent.data_sync import archived_working_sets as working_sets
            # Bind the immutable pin under the original D locks, then release
            # them while E prepares a potentially large working reader.
            with ExitStack() as reader_stack:
                reader_stack.enter_context(packed._try_publication_lock(private/'.local-state/locks/publish-retention-global.lock', shared=True))
                reader_stack.enter_context(packed._try_publication_lock(private/'.local-state/locks'/f'publish-{dataset}.lock'))
                _fixed_publication(private, stage, dataset, identity, prepared, binding['manifest_sha256'])
                reader = offline_candidate.bind_reader(private, dataset, binding['manifest_sha256'], source)
            save(state='preparing_working_set_reader', reader_handoff=reader)
            def reader_progress(event):
                progress({'stage':('restoring_E_file_clocks' if event.get('stage')=='restore-original-file-clocks'
                                   else 'reclaiming_abandoned_E_copies' if event.get('stage')=='reclaiming_abandoned_E_copies'
                                   else 'preparing_E_working_copy'),'files_completed':event.get('completed_items'),
                          'files_total':event.get('total_items'),'logical_bytes_processed':event.get('completed_bytes'),
                          'logical_bytes_total':event.get('total_bytes'),
                          'reader_stage':event.get('stage'),
                          'cleanup_stage':event.get('cleanup_stage')})
            handoff = working_sets.handoff_reader(dataset, reader, guard=guard, progress=reader_progress)
            save(state='D_archive_committed', working_set_handoff=handoff)
        # All original pathnames now resolve to E. Release the old SDK metadata
        # lock before the fresh FD/inode retirement guard: a waiting reset
        # thread can finish at its unchanged pathname on E and close its C FD.
        sdk_metadata.close()
        sdk_retirement_resume = (dataset == 'offline-workset-shioaji-sdk'
            and status.get('E_archive_cleanup_before_C_retirement') is True
            and status.get('E_archive_cleanup', {}).get('state') == 'completed')
        if (dataset in {'offline-workset-finlab-sdk','offline-workset-shioaji-sdk'}
                and status.get('C_payload_retired') is not True and not sdk_retirement_resume):
            # These are redundant immutable transport packs, not the mutable
            # E SDK reader. Their C journal needs only the retained source index
            # and prepared/install metadata. Do not reserve them throughout a
            # million-name C retirement and starve another SDK's E admission.
            with ExitStack() as cleanup_stack:
                _owner(cleanup_stack, COMMON_OWNER)
                cleanup_stack.enter_context(packed._try_publication_lock(private/'.local-state/locks/publish-retention-global.lock', shared=True))
                cleanup_stack.enter_context(packed._try_publication_lock(private/'.local-state/locks'/f'publish-{dataset}.lock'))
                def cleanup_guard():
                    guard()
                    fixed=_fixed_publication(private,stage,dataset,identity,prepared,binding['manifest_sha256'],
                        **({'object_check_workers':4} if dataset=='offline-workset-shioaji-sdk' else {}))
                    offline_candidate.require_reader(private,dataset,status['reader_handoff'],resolved=fixed)
                cleanup_guard()
                if (not isinstance(status.get('working_set_handoff'),dict)
                        or status['working_set_handoff'].get('state')!='original_path_reads_E'):
                    raise SnapshotError('SDK E transport cleanup requires original-path reader handoff')
                progress({'stage':'releasing_E_published_packs'})
                cleanup = stream_repack.cleanup_stage(private,stage,{
                    'contract':'stockagent.source_local_exact_repack.v1',
                    'state':'new_D_head_committed_from_exact_E_source','dataset':dataset,
                    'old_manifest_sha256':identity,'new_manifest_sha256':status['D_manifest_sha256'],
                    'new_snapshot_id':status['D_snapshot_id']},guard=cleanup_guard)
                save(E_archive_cleanup=cleanup,E_archive_cleanup_before_C_retirement=True)
        if status.get('C_payload_retired') is not True:
            if dataset == 'offline-workset-shioaji-sdk':
                sdk_batch_files = (512 if status.get('external_hardlink_groups')
                                   else handoff_source_repack.SDK_RETIREMENT_BATCH_FILES)
                save(state='running', progress={'stage':'checking_C_retirement_dependencies'},
                     C_retirement_worker={'pid':os.getpid(), 'source_inode_lookup':'sqlite_rowid',
                         'pinned_replacement_mmap': True,
                                          'batch_files':sdk_batch_files,
                                          'commits_prefix_before_recheck':sdk_batch_files>512,
                                          'refreshes_mapped_inodes':True})
            with ExitStack() as retire_stack:
                _owner(retire_stack, COMMON_OWNER)
                retire_stack.enter_context(packed._try_publication_lock(private/'.local-state/locks/publish-retention-global.lock', shared=True))
                retire_stack.enter_context(packed._try_publication_lock(private/'.local-state/locks'/f'publish-{dataset}.lock'))
                if not sdk_retirement_resume:
                    fixed = _fixed_publication(private, stage, dataset, identity, prepared, binding['manifest_sha256'])
                    if closed_opening:
                        # The full original-file readback is mandatory. A sealed local
                        # stage, another month's restore or a publication waiver is not a substitute.
                        closed_opening_replay.current_binding(ROOT, closed_opening)
                        decoded = packed.verify_packed_snapshot(private, fixed, reconstruct_all=True,
                            d_primary_native_pack_reads=(private == COLD/'.local-state/private-history'))
                        if not closed_opening_replay.full_recovery({**status, "independent_D_readback":True,
                                                                   "D_full_source_readback":decoded}):
                            raise SnapshotError("opening scratch D original reconstruction is incomplete")
                        save(state="D_archive_committed",independent_D_readback=True,D_full_source_readback=decoded)
                    if approved_paper and not paper_candidate_full_readback_matches(status):
                        decoded = _verify_paper_candidate_from_d(private, fixed, status,
                                                                 guard=guard, progress=progress)
                        save(state='D_archive_committed', independent_D_readback=True,
                             D_full_source_readback=decoded)
                    if single:
                        save(state='D_archive_committed', reader_handoff=offline_candidate.bind_reader(
                            private, dataset, binding['manifest_sha256'], source,
                            **({'source_selection': status['source_selection']} if partial else {})))
                def retirement_guard(*, check_references=True):
                    guard()
                    if closed_opening:
                        closed_opening_replay.current_binding(ROOT,closed_opening)
                        if not closed_opening_replay.full_recovery(status):
                            raise SnapshotError("closed opening replay retirement requires its own full D reconstruction")
                    if approved_paper and not paper_candidate_full_readback_matches(status):
                        raise SnapshotError('paper repair candidate retirement requires its own full D decode')
                    fixed=_fixed_publication(private, stage, dataset, identity, prepared, binding['manifest_sha256'],
                        **({'object_check_workers':4} if dataset=='offline-workset-shioaji-sdk' else {}))
                    if single:
                        if dataset in SOURCE_OVERRIDES:
                            _consumer_guard(source, None, resolved=fixed, check_references=check_references)
                        else:
                            offline_candidate.require_reader(private, dataset, status['reader_handoff'], resolved=fixed)
                            _consumer_guard(source, None)
                    if dataset in {'offline-workset-finlab-sdk','offline-workset-shioaji-sdk'}:
                        if _minute_retirement_has_priority(workspace):
                            # Yield only at an existing journal boundary. The
                            # larger ready minute reclaim must not wait for a
                            # million SDK names under this same common owner.
                            raise BlockingIOError('SDK retirement yields to ready minute C handoff; source journal retained')
                if single:
                    result = handoff_source_repack.retire(source, stage, dataset, identity, index,
                        original_inode=status['source_root'][1], original_lock_inode=lock_inode,
                        guard=retirement_guard, progress=progress, planning_progress=progress,
                        **({'metadata_workers':8, 'batch_size':sdk_batch_files}
                           if dataset=='offline-workset-shioaji-sdk' else {}),
                        **({'recovery_guard':lambda:retirement_guard(check_references=False)}
                           if dataset=='offline-workset-shioaji-sdk' and sdk_batch_files>512 else {}),
                        **({'planning_guard':guard} if dataset in SOURCE_OVERRIDES else {}),
                        **({'cleaned_working_set_stage':True}
                           if status.get('E_archive_cleanup_before_C_retirement') is True else {}),
                        **({'preserve_external_hardlinks': True} if dataset in SOURCE_OVERRIDES
                           and status.get('external_hardlink_groups',0)>0 else {}))
                else:
                    result = offline_replay_pairs.retire_pair(source, mirror, index, stage/'paired-retirement.sqlite', binding,
                        guard=retirement_guard, consumer_guard=lambda: _consumer_guard(source, mirror), progress=progress)
            save(state='C_payload_retired', C_payload_retired=True, C_retirement=result)
            if dataset=='offline-workset-finlab-sdk':
                save(retained_SDK_controls={name:(source/name).stat().st_size
                    for name in working_set_policy.FINLAB_LOCAL_CONTROLS if (source/name).is_file()})
        else:
            result = status.get('C_retirement')
            wanted = 'C_payload_retired_root_and_lock_preserved' if single else 'paired_payload_retired'
            if not isinstance(result, dict) or result.get('state') != wanted:
                raise SnapshotError('offline replay C retirement receipt differs')
        if single:
            offline_candidate.require_reader(private, dataset, status['reader_handoff'])
            atomic_write_json(source/('COLD_SOURCE_PARTIAL.json' if partial else 'COLD_SOURCE.json'),
                              status['reader_handoff'], durable=True)
        receipt = {'contract': 'stockagent.source_local_exact_repack.v1',
            'state': 'new_D_head_committed_from_exact_E_source', 'dataset': dataset,
            'old_manifest_sha256': identity, 'new_manifest_sha256': status['D_manifest_sha256'],
            'new_snapshot_id': status['D_snapshot_id']}
        cleanup = stream_repack.cleanup_stage(private, stage, receipt, guard=guard)
        save(state='completed', C_retirement=result, E_archive_cleanup=cleanup)
    return status


def _verify_sdk_E_reader(queue, migration):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from stockagent.data_sync import provider_workspace

    original = working_set_policy.scope(SDK_DATASET)
    target = Path(migration['working_set_handoff']['target'])
    if not provider_workspace.exact_mount(original, target):
        raise SnapshotError('SDK original reader does not resolve to E')
    samples = []
    index = queue/'source-index/files.sqlite'
    with closing(sqlite3.connect(index.as_uri()+'?mode=ro', uri=True)) as db:
        for prefix in ('kbars/TSE/2330', 'ticks/TSE/2330'):
            candidates = db.execute("""SELECT path, sha, bytes FROM files
                WHERE path >= ? AND path < ? AND kind='file' AND path LIKE '%.parquet'
                AND bytes BETWEEN 1 AND 16777216 ORDER BY path LIMIT 16""", (prefix+'/', prefix+'0'))
            for name, digest, count in candidates:
                relative = packed._safe_relative_path(name, 'SDK reader sample')
                path = original/relative
                try:
                    before = path.lstat()
                    if (not stat.S_ISREG(before.st_mode) or before.st_size != count
                            or not os.path.samestat(before, (target/relative).lstat())):
                        continue
                    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC), 'rb') as stream:
                        data = stream.read(count+1)
                        if workspace_relocation.signature_from_stat(os.fstat(stream.fileno())) != workspace_relocation.signature_from_stat(before):
                            continue
                except FileNotFoundError:
                    continue
                if len(data) != count or hashlib.sha256(data).hexdigest() != digest:
                    continue  # The mutable E working set can contain newer files.
                table = pq.ParquetFile(pa.BufferReader(data))
                if table.metadata.num_rows <= 0 or next(table.iter_batches(batch_size=8), None) is None:
                    continue
                samples.append({'kind': prefix.split('/')[0], 'path': name, 'sha256': digest,
                                'bytes': count, 'rows': table.metadata.num_rows})
                break
            else:
                raise SnapshotError(f'SDK E reader lacks a readable unchanged {prefix.split("/")[0]} sample')
    if not provider_workspace.exact_mount(original, target):
        raise SnapshotError('SDK original E reader changed during sampling')
    return samples


def verify_completed_sdk(queue: Path, private: Path, migration: dict, *, guard):
    """Independently hash committed D objects and read original-path E samples."""
    from stockagent.data_sync import packed_object_placement as placement, windows_cold_io

    if not completed(migration, SDK_DATASET):
        raise SnapshotError('SDK C retirement proof is incomplete')
    receipt = queue/'local-acceptance.json'
    try:
        earlier = placement.regular_document(receipt)
    except FileNotFoundError:
        earlier = {}
    value = {'contract': SDK_ACCEPTANCE, 'attempt_started_at_epoch': time.time(),
             **{k: migration[k] for k in ('source_identity','D_snapshot_id','D_manifest_sha256')}}
    def save(**fields):
        value.update(fields, observed_at_epoch=time.time())
        atomic_write_json(receipt, value, durable=True)

    save(state='running', stage='D_readback', D_verified=False, E_verified=False)
    try:
        with ExitStack() as stack:
            for root in (COLD, private):
                stack.enter_context(packed._try_publication_lock(root/'.local-state/locks/publish-retention-global.lock', shared=True))
            guard()
            packed._check_native_pack_read_authority(private)
            pin = Path(migration['reader_handoff']['pin_path'])
            resolved = packed.resolve_packed_pin(private, pin, expected_dataset=SDK_DATASET, require_objects=False)
            offline_candidate.require_reader(private, SDK_DATASET, migration['reader_handoff'], resolved=resolved)
            archive = resolved.manifest['archive']
            packs, inventory = archive['objects'], archive['inventory']
            expected = {private/item['relpath']: (item['sha256'], item['bytes'])
                        for item in (*packs, inventory)}
            if not packs or len(expected) != len(packs)+1:
                raise SnapshotError('SDK committed D object set is empty or repeated')
            # Require the actual D names. Tier resolution to E cannot count as D readback.
            generations = {path: placement.signature(path) for path in expected}
            if any(signature[2] != expected[path][1] for path, signature in generations.items()):
                raise SnapshotError('SDK D object length differs from the fixed manifest')
            members = list(expected)
            prior_count = len(members) if earlier.get('D_inventory_verified') is True else len(packs)
            prior_bytes = sum(expected[path][1] for path in members[:prior_count])
            if (sdk_acceptance_matches(earlier, migration) and earlier.get('D_verified') is True
                    and earlier.get('D_objects_read') == prior_count and earlier.get('D_bytes_read') == prior_bytes):
                # A retry at E or during inventory adoption can reuse the
                # completed SHA pass only against the original installed D generations.
                identity = migration['source_identity']
                stage = queue/'archive'/identity
                prepared = stream_repack._prepared_metadata(stage, SDK_DATASET, identity)
                _fixed_publication(private, stage, SDK_DATASET, identity, prepared,
                                   migration['D_manifest_sha256'], object_check_workers=8)
            else:
                prior_count = prior_bytes = 0
            save(D_total_objects=len(expected), D_total_bytes=sum(count for _, count in expected.values()),
                 D_objects_read=prior_count, D_bytes_read=prior_bytes)
            # One sequential native reader. Bound the batch so publication
            # progress remains visible even when the HDD is heavily loaded.
            for start in range(prior_count, len(members), 16):
                guard()
                batch = members[start:start+16]
                hashes = windows_cold_io.hash_many(batch, cancel_event=MIGRATION_CANCEL)
                if any(hashes.get(path) != expected[path][0] for path in batch):
                    raise SnapshotError('SDK D object SHA differs from the fixed manifest')
                save(D_objects_read=value['D_objects_read']+len(batch),
                     D_bytes_read=value['D_bytes_read']+sum(expected[path][1] for path in batch))
            if any(placement.signature(path) != generation for path, generation in generations.items()):
                raise SnapshotError('SDK D object changed during independent readback')
            offline_candidate.require_reader(private, SDK_DATASET, migration['reader_handoff'], resolved=resolved)
            save(stage='E_readback', D_verified=True, D_inventory_verified=True)
            samples = _verify_sdk_E_reader(queue, migration)
            save(state='completed', stage='accepted', E_verified=True, E_samples=samples)
    except (OSError, ValueError, SnapshotError, sqlite3.Error, subprocess.SubprocessError) as error:
        save(state='waiting_retry', error_type=type(error).__name__, error=str(error)[:500],
             next_retry_at_epoch=time.time()+60)
        return False
    return True


def main() -> int:
    config = workspace_volume.configuration()
    workspace_volume.check(c=config)
    workspace = Path(config['mount_point'])
    queue = workspace/'migration/offline-replay-pairs-v1'
    queue.mkdir(mode=0o700, parents=True, exist_ok=True)
    if queue.is_symlink() or queue.resolve(strict=True) != queue:
        raise SnapshotError('offline replay queue is redirected')
    descriptor = os.open(queue/'owner.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        pending = [dataset for dataset in ENROLLED
                   if not completed(_load(queue/dataset/'status.json'), dataset)]
        pending.sort(key=lambda dataset:pending_priority(dataset,_load(queue/dataset/'status.json')))
        from scripts.check_offline_replay_pair_pending import expired_restore_hint, sdk_acceptance_pending
        sdk_queue = queue/SDK_DATASET
        if not pending and not sdk_acceptance_pending(queue, _load(sdk_queue/'status.json')) and not expired_restore_hint(queue):
            return 0
        _check_d_primary_mount(COLD)
        private = private_history_root(COLD, version_policy(ROOT), initialize=False)
        failures = deferred = 0
        audit_candidates(workspace)
        for dataset in ENROLLED.keys() & SINGLE_SOURCES.keys():
            value = _load(queue/dataset/'status.json')
            if completed(value, dataset) and dataset not in SOURCE_OVERRIDES:
                try:
                    offline_candidate.expire_restore(private, workspace, dataset, value['reader_handoff'])
                except (OSError, ValueError, SnapshotError) as error:
                    print(f'{dataset} E lease cleanup: {type(error).__name__}: {error}', file=sys.stderr, flush=True)
                    failures += 1
        def attempt_dataset(dataset):
            try:
                result = migrate(dataset, workspace, private, config)
                print(json.dumps({'dataset': dataset, 'state': result['state']}, ensure_ascii=False), flush=True)
                return 0,0
            except (OSError, ValueError, KeyError, TypeError, sqlite3.Error, SnapshotError, subprocess.TimeoutExpired) as error:
                path = queue/dataset/'status.json'
                value = _load(path)
                if not value:
                    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                    value = {'contract': CONTRACT, 'dataset': dataset,
                             'source': str(source_path(dataset)),
                             'mirror': None if dataset in SINGLE_SOURCES else str(MIRROR_ROOT/ENROLLED[dataset]),
                             'independent_D_readback': False, 'NAS_accepted': False}
                value.update(state='waiting_retry', error_type=type(error).__name__, error=str(error)[:1000],
                             observed_at_epoch=time.time(), next_retry_at_epoch=time.time()+60)
                if (dataset == 'offline-workset-shioaji-sdk'
                        and str(error) == 'archived working set has an old C inode consumer'):
                    value['progress'] = {'stage':'waiting_C_inode_references'}
                if isinstance(error,CapacityDeferred):
                    value['capacity_deferred']=error.details
                else:
                    value.pop('capacity_deferred',None)
                if dataset in APPROVED_PAPER_REPAIR_CANDIDATES and value.get('paper_streamed') and isinstance(error,(
                        CapacityDeferred,workspace_volume.WorkspaceHeadroom)):
                    import traceback
                    # Keep only code owners, never source lines, locals, or credentials.
                    value['capacity_call_path']=[Path(frame.filename).name+':'+frame.name
                        for frame in traceback.extract_tb(error.__traceback__)]
                atomic_write_json(path, value, durable=True)
                print(f'{dataset}: {type(error).__name__}: {error}', file=sys.stderr, flush=True)
                expected_wait = isinstance(error, (BlockingIOError,CapacityDeferred)) or any(reason in str(error) for reason in (
                    'external hardlinks retain live source names', 'lacks physical/guest verification headroom',
                    'partial archive requires composite source handoff',
                    'publication owner busy:',
                    'No verified local WSL interop bridge',
                    'staging tree is currently in use', 'staging tree changed or became referenced',
                    'free space is below', 'reserve reached'))
                # A failed native admission has not started data I/O. Keep
                # the source index/sealed E journal and retry with the next
                # original-owner cycle instead of reporting a data failure.
                if (isinstance(error, SnapshotError)
                        and str(error).startswith('native E workspace operation failed:')
                        and 'UtilAcceptVsock' in str(error) and 'failed 110' in str(error)):
                    expected_wait = True
                if isinstance(error, subprocess.TimeoutExpired):
                    command = error.cmd
                    expected_wait = (isinstance(command, (list, tuple)) and bool(command)
                                     and command[0] == workspace_volume.POWERSHELL)
                if expected_wait:
                    return 0,1
                return 1,0
        fast={'offline-workset-self-test-copy','offline-workset-finlab-sdk','offline-workset-minute-parity'}
        # The minute arrays are sequential C/E work; FinLab has a much
        # smaller metadata roster. They share the original queue owner and
        # capacity pool, while the original D/common locks serialize commits
        # and retirement. The 7.5M-file SDK scan cannot starve both handoffs.
        prepared=[name for name in pending if name not in fast
                  and _load(queue/name/'status.json').get('D_archive_committed')]
        parallel=[name for name in pending if name in fast]
        remaining=[*prepared,*[name for name in pending if name not in fast and name not in prepared]]
        with ThreadPoolExecutor(max_workers=2,thread_name_prefix='offline-source') as pool, \
                ThreadPoolExecutor(max_workers=1,thread_name_prefix='offline-sdk-source') as sdk_pool:
            futures={pool.submit(attempt_dataset,name):name for name in parallel if not MIGRATION_CANCEL.is_set()}
            lanes={future:'source' for future in futures}
            # A historical reader can verify/materialize hundreds of GiB.
            # Queue it on the SAME two source slots rather than synchronously
            # holding dispatch hostage. The SDK owns only its existing third
            # slot: at most three active jobs, with unchanged leases/locks.
            sdk='offline-workset-shioaji-sdk'
            if sdk in remaining and not MIGRATION_CANCEL.is_set():
                remaining.remove(sdk);parallel.append(sdk)
                future=sdk_pool.submit(attempt_dataset,sdk)
                futures[future]=sdk;lanes[future]='sdk'
            while futures or remaining:
                if not MIGRATION_CANCEL.is_set():
                    # A long SDK copy must not hold otherwise idle source
                    # slots for hours. Priority retries get the first free
                    # slot; other enrolled datasets use the remaining slots.
                    for name in parallel:
                        if name in futures.values():continue
                        value=_load(queue/name/'status.json')
                        retry_ready=(value.get('state')=='waiting_retry'
                            and value.get('next_retry_at_epoch',0)<=time.time()
                            and not completed(value,name))
                        lane='sdk' if name==sdk else 'source'
                        maximum=1 if lane=='sdk' else 2
                        if retry_ready and list(lanes.values()).count(lane)<maximum:
                            executor=sdk_pool if lane=='sdk' else pool
                            future=executor.submit(attempt_dataset,name)
                            futures[future]=name;lanes[future]=lane
                    while remaining and list(lanes.values()).count('source')<2:
                        name=remaining.pop(0)
                        future=pool.submit(attempt_dataset,name)
                        futures[future]=name;lanes[future]='source'
                if not futures:break
                ready,_=wait(futures,timeout=60,return_when=FIRST_COMPLETED)
                for future in ready:
                    name=futures.pop(future)
                    lanes.pop(future)
                    failed,waited=future.result();failures+=failed;deferred+=waited
                    # A transient research/capacity wait must not disappear
                    # behind a multi-hour SDK copy. Reuse these SAME slots
                    # and the recorded retry clock; source errors wait for the
                    # next original timer cycle, never a tight retry loop.
                    if waited and name not in parallel:
                        parallel.append(name)
        migration = _load(sdk_queue/'status.json')
        if not MIGRATION_CANCEL.is_set() and sdk_acceptance_pending(queue, migration):
            trading = TradingPriorityGuard(owner=OFFLINE_OWNER)
            def acceptance_guard():
                _check_cancelled()
                trading.check()
            deferred += not verify_completed_sdk(sdk_queue, private, migration, guard=acceptance_guard)
        return 75 if MIGRATION_CANCEL.is_set() else 1 if failures else 75 if deferred else 0
    finally:
        os.close(descriptor)


if __name__ == '__main__':
    try:
        # The original market-window timeout still owns the deadline. Let its
        # TERM, or an operator's INT, unwind active copies before owner exit;
        # never release the queue lock while worker threads can still write.
        for _signal in (signal.SIGTERM,signal.SIGINT):
            signal.signal(_signal,lambda _number,_frame:MIGRATION_CANCEL.set())
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument('--restore', choices=tuple(SINGLE_SOURCES), help='Restore a fixed archived candidate to E on demand')
        parser.add_argument('--member', help='Restore one exact file from the verified close composite to E')
        parser.add_argument('--verify-existing', action='store_true', help='Fully verify an already materialized E candidate')
        parser.add_argument('--audit-candidates', action='store_true', help='Refresh metadata/reference hints without migrating sources')
        parser.add_argument('--verify-paper-D',nargs=3,metavar=('DATASET','SNAPSHOT','MANIFEST_SHA'),
            help='Read-only full reconstruction from an exact physical D generation; needs neither E nor a C pin')
        args = parser.parse_args()
        if args.verify_paper_D:
            from stockagent.data_sync import paper_candidate_stream as parts
            dataset,snapshot,digest=args.verify_paper_D
            if (dataset not in APPROVED_PAPER_REPAIR_CANDIDATES or
                    args.restore or args.audit_candidates or args.member or args.verify_existing):
                parser.error('--verify-paper-D requires just one reviewed fixed candidate generation')
            _check_d_primary_mount(COLD)
            binding={'dataset':dataset,'snapshot_id':snapshot,'manifest_sha256':digest}
            # No migration status, source index, local pin lookup, E stage, or source retirement.
            proof=parts.decode(parts.PRIVATE,binding,guard=_check_cancelled,progress=lambda _:None)
            print(json.dumps(proof,ensure_ascii=False));raise SystemExit(0)
        if args.verify_existing and not args.restore:
            parser.error('--verify-existing requires --restore')
        if args.member and args.restore != offline_candidate_selection.PARENT:
            parser.error('--member requires the reviewed close composite')
        if args.audit_candidates:
            if args.restore:
                parser.error('--audit-candidates and --restore are mutually exclusive')
            config = workspace_volume.configuration()
            workspace_volume.check(c=config)
            print(json.dumps(audit_candidates(Path(config['mount_point'])), ensure_ascii=False))
            raise SystemExit(0)
        if args.restore:
            if args.restore in SOURCE_OVERRIDES:
                if args.verify_existing:
                    raise SnapshotError('mutable E working copies cannot be certified using an older D generation')
                from stockagent.data_sync.archived_working_sets import prepare_reader
                print(json.dumps(prepare_reader(args.restore), ensure_ascii=False))
                raise SystemExit(0)
            config = workspace_volume.configuration()
            workspace_volume.check(c=config)
            _check_d_primary_mount(COLD)
            workspace = Path(config['mount_point'])
            private = private_history_root(COLD, version_policy(ROOT), initialize=False)
            status = _load(workspace/'migration/offline-replay-pairs-v1'/args.restore/'status.json')
            reader = status.get('reader_handoff') or {}
            if args.restore == offline_candidate_selection.PARENT and status.get('composite_reader'):
                if args.verify_existing:
                    raise SnapshotError('close composite reads fixed D members through the on-demand reader')
                from stockagent.data_sync import offline_close_composite as composite
                description = status['composite_reader']
                composite.require(private, description, reader, check_generations=False)
                print(json.dumps(composite.restore(private, workspace, description, member=args.member),
                                 ensure_ascii=False))
                raise SystemExit(0)
            if args.member:
                raise SnapshotError('close composite verification is still pending')
            closed_component_ready = (args.restore == offline_candidate_selection.PARENT
                and reader.get('source_scope') == offline_candidate_selection.CLOSED_ALIAS_SCOPE
                and status.get('independent_D_readback') is True
                and status.get('D_manifest_sha256') == reader.get('manifest_sha256'))
            if not (completed(status, args.restore) or closed_component_ready):
                raise SnapshotError('offline candidate migration is not complete')
            print(json.dumps(offline_candidate.restore(private, workspace, args.restore, reader,
                             verify_existing=args.verify_existing),
                             ensure_ascii=False))
            raise SystemExit(0)
        raise SystemExit(main())
    except (OSError, ValueError, SnapshotError) as error:
        print(f'{type(error).__name__}: {error}', file=sys.stderr)
        raise SystemExit(1)
