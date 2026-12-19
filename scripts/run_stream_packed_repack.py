#!/usr/bin/env python3
"""Stream one fixed D release into E dataset packs, then publish them on D."""
from __future__ import annotations

import argparse
from contextlib import ExitStack
from functools import lru_cache
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from stockagent.data_sync import packed_snapshots as packed, retirement_turn, source_repack_bloat, staged_head_capacity_relief, stream_repack, workspace_volume
from stockagent.data_sync.archive_schedule import source_write_budget
from stockagent.data_sync.cold_primary import _check_d_primary_mount
from stockagent.data_sync.completed_forward_capacity import CONTROL_HEADROOM_BYTES, CapacityDeferred, reserve_capacity
from stockagent.data_sync.dataset_migration import private_history_root
from stockagent.data_sync.dataset_version_layout import version_policy
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.packed_member_stream import read_stable_bytes
from scripts.run_bounded_storage_maintenance import TradingPriorityGuard

COLD = Path('/srv/stockagent-packed')
D_INSTALL_RESERVE = 32 * 1024**3
SEALED_COMMIT_CONTROL_BYTES = 1024**2
# Temporary E staging for these exact private C/D/E migration generations.
# The D predecessor stays available through publish; cleanup returns E scratch.
# This is not permission for providers, unrelated versions or D-floor changes.
_PRIVATE_E_SCRATCH_GENERATIONS = frozenset({
    ('crypto-etf-history', '025c334ecc068e1069f6429d9cec166a44b75605367ceab730426140ef66e7fb'),
    ('dune-crypto', 'ee7b130d21cbb90677e99b9bdae3e1c358364659eccf5093167f9f482fa60a8f'),
    ('crypto-reference', 'dadfbde53ac982ac1d9b192efdb06a7bd500506ab856360482c17f207a761901'),
})


def private_E_scratch_scope(dataset, expected, *, private, historical=False):
    return private and not historical and (dataset, expected) in _PRIVATE_E_SCRATCH_GENERATIONS

def migration_scratch_admission_config(config):
    # Credit only already-protected ext4 headroom, never enable allocation
    # from ext4's reserve. The guest writes/leases still use f_bavail; native
    # NTFS must independently keep the full, possibly higher, catalog floor.
    return {**config, 'minimum_free_bytes': workspace_volume.catalog_write_reserve(config)}


def require_migration_return_headroom(cold, budget, d_reserve, report):
    available = shutil.disk_usage(cold).free
    if available < d_reserve + budget:
        report({'stage': 'waiting_D_capacity', 'encoded_bytes_remaining': budget,
                'D_free_bytes': available, 'D_reserve_bytes': d_reserve})
        raise SnapshotError('D needs space for this dataset before borrowing E migration scratch')


# The user released the old backup allocation for these exact migrations.
# Each scoped physical floor is rechecked; all other generations keep 32 GiB.
_ONE_TIME_D_RESERVE = {
    # The user released the old backup reserve for the E-first migration.
    # This exact generation has its only complete local source on E while a
    # previously started D writer finishes. Keep an 8-GiB physical floor and
    # recheck it for every native write; no other dataset inherits this value.
    ('binance', 'ce0f8747ca4da7b6f18184711a702d2a67e0fd81549f4384fc86e56aa77e28b8', False): 8 * 1024**3,
    ('binance-public-archive', '5288d22ed33fc707497278c7ce218b56b67a35b98277b7cab69542f01445cf35', False): 12 * 1024**3,
    ('local-tw-index-derivatives-ticks', '5e015fa56b850933a460a020095e837d8953e8307f9824afe1709a43fdcc0a21', True): 12 * 1024**3,
}

# A retired Syncthing peer left this exact head behind when it was removed
# from the packed folder.  Other lab203 datasets or generations are not
# covered by the historical de-enrollment receipt.
_RETIRED_LAB203_DATASET = 'stockagent-migration-core'
_RETIRED_LAB203_MANIFEST = 'd2c97c13d2b9e04a30a2f2ac119f815f6a7d5939bd83fb3e795c20346f9cce56'
_RETIRED_LAB203_PREPARED = '840c362960d470632bb20fbb4596dea25f61a930ef144993861628e77eba065e'
_RETIRED_LAB203_RECEIPT = Path('/var/lib/stockagent-peer-retirement/lab203-retirement.json')


def install_reserve_bytes(dataset: str, expected_sha: str, *, private: bool) -> int:
    return _ONE_TIME_D_RESERVE.get((dataset, expected_sha, private), D_INSTALL_RESERVE)


def _source_head_nodes(cold: Path, dataset: str) -> dict[str, str]:
    """Read the bounded, validated publisher-head namespace."""
    root = cold/'heads'/packed.validate_slug(dataset, 'dataset')
    if root.is_symlink() or not root.is_dir() or root.resolve(strict=True) != root:
        raise SnapshotError('source head namespace unavailable or redirected')
    heads = list(root.glob('*.json'))
    if not heads or len(heads) > 1024:
        raise SnapshotError('source head namespace is empty or exceeds its bound')
    result = {}
    for path in heads:
        if path.is_symlink() or not path.is_file():
            raise SnapshotError('source head is redirected')
        head = json.loads(read_stable_bytes(path, maximum=65536))
        if not isinstance(head, dict) or head.get('dataset') != dataset:
            raise SnapshotError('source head identity differs')
        node = packed.validate_slug(str(head.get('node_id', '')), 'head node')
        digest = packed._validate_hash(head.get('manifest_sha256'), 'head manifest SHA')
        if path.name != node+'.json':
            raise SnapshotError('source head filename differs from publisher')
        result[node] = digest
    return result


def foreign_source_head(cold: Path, dataset: str, expected_sha: str, publisher: str) -> bool:
    """Detect an old current head the new publisher cannot replace itself."""
    return any(digest == expected_sha and node != publisher
               for node, digest in _source_head_nodes(cold, dataset).items())


@lru_cache(maxsize=2)
def _handoff_timer_active(_time_bucket: int) -> bool:
    try:
        return subprocess.run(['systemctl', 'is-active', '--quiet', 'stockagent-foreign-head-handoff.timer'],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=2).returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


def _retired_lab203_successor_ready(cold: Path, dataset: str, expected: str,
                                    publisher: str, prepared: dict, *, with_successor=False) -> bool:
    """Allow only the fixed source-hashed successor of the retired peer.

    This observes the current sharing topology; failure or ambiguity keeps
    the original wait. It never removes the foreign head or its objects.
    """
    if (dataset != _RETIRED_LAB203_DATASET or expected != _RETIRED_LAB203_MANIFEST
            or publisher != 'penguin' or prepared.get('identity_sha256') != _RETIRED_LAB203_PREPARED
            or prepared.get('source_member_sha_streamed') is not True
            or prepared.get('packed_format') is not None):
        return False
    try:
        from scripts import retire_lab203_syncthing as retired
        receipt = json.loads(read_stable_bytes(_RETIRED_LAB203_RECEIPT, maximum=65536))
        if (not isinstance(receipt, dict) or receipt.get('action') != 'retired'
                or receipt.get('device_id') != retired.LAB203_DEVICE_ID
                or receipt.get('cold_dataset') != dataset
                or receipt.get('cold_manifest_sha256') != expected
                or receipt.get('cold_snapshot_id') != retired.LAB203_SNAPSHOT_ID
                or prepared.get('old_snapshot_id') != retired.LAB203_SNAPSHOT_ID):
            return False
        heads = _source_head_nodes(cold, dataset)
        if (not with_successor and heads != {'lab203': expected}
                or with_successor and (set(heads) != {'lab203', 'penguin'}
                                       or heads['lab203'] != expected)):
            return False
        base, headers = retired._api()
        config = retired._get(base, headers, '/rest/config', timeout=2)
        if not isinstance(config, dict):
            return False
        devices, folders = config.get('devices'), config.get('folders')
        if (not isinstance(devices, list) or not isinstance(folders, list)
                or any(not isinstance(item, dict) for item in devices + folders)):
            return False
        packed_folders = [folder for folder in folders if folder.get('id') == retired.PACKED_FOLDER_ID]
        if len(packed_folders) != 1:
            return False
        folder = packed_folders[0]
        participants = folder.get('devices')
        if (folder.get('paused') is not False or folder.get('type') != 'sendreceive'
                or not isinstance(participants, list)
                or any(not isinstance(item, dict) or not isinstance(item.get('deviceID'), str)
                       for item in participants)):
            return False
        penguins = [item.get('deviceID') for item in devices if item.get('name') == 'penguin']
        if len(penguins) != 1 or not isinstance(penguins[0], str):
            return False
        packed_ids = {item['deviceID'] for item in participants}
        lab_ids = {retired.LAB203_DEVICE_ID} | {
            item['deviceID'] for item in devices
            if item.get('name') == 'lab203' and isinstance(item.get('deviceID'), str)}
        return penguins[0] in packed_ids and not (lab_ids & packed_ids)
    except (OSError, ValueError, KeyError, TypeError, SnapshotError):
        return False


def require_retired_lab203_before_commit(cold: Path, stage: Path, dataset: str, expected: str,
                                         publisher: str, prepared: dict) -> None:
    """Never strand an already-started E-only recovery if peer topology changes."""
    if (dataset != _RETIRED_LAB203_DATASET or expected != _RETIRED_LAB203_MANIFEST
            or publisher != 'penguin' or prepared.get('identity_sha256') != _RETIRED_LAB203_PREPARED
            or prepared.get('source_member_sha_streamed') is not True
            or prepared.get('packed_format') is not None):
        raise SnapshotError('retired lab203 fixed recovery identity changed before commit')
    relief = staged_head_capacity_relief.load(stage, dataset, expected, prepared)
    started = relief is not None and (relief.get('removed_count', 0) > 0 or relief.get('pending'))
    if started:
        if relief.get('state') != 'completed' or _source_head_nodes(cold, dataset) != {'lab203': expected}:
            raise SnapshotError('retired lab203 E-only recovery head or journal changed')
        return
    if not _retired_lab203_successor_ready(cold, dataset, expected, publisher, prepared):
        raise SnapshotError('retired lab203 packed topology or fixed head changed before commit')


def foreign_handoff_successor_ready(cold: Path, dataset: str, expected: str,
                                    publisher: str, prepared: dict) -> bool:
    """Admit a fitting D successor for a specifically enrolled handoff.

    This is a scheduling gate, never permission to remove old data. The writer
    independently checks sealed input, capacity and current head under its
    owners; the separate handoff and retirement owners check the peer and pins.
    """
    if (publisher != 'penguin' or prepared.get('source_member_sha_streamed') is not True
            or prepared.get('packed_format') == 'content-alias-v3'):
        return False
    if _retired_lab203_successor_ready(cold, dataset, expected, publisher, prepared):
        return True
    return (_handoff_timer_active(int(time.monotonic() // 30))
            and _source_head_nodes(cold, dataset) == {'vastai1T': expected})


def defer_foreign_head_install(cold: Path, stage: Path, dataset: str, expected: str,
                               publisher: str, prepared: dict, journal: dict) -> bool:
    """Never interrupt an existing install or an E-only recovery transaction."""
    if journal:
        return False  # The caller already validated the exact install journal.
    relief = staged_head_capacity_relief.load(stage, dataset, expected, prepared)
    if relief is not None and (relief.get('removed_count', 0) > 0 or relief.get('pending')):
        return False
    if foreign_handoff_successor_ready(cold, dataset, expected, publisher, prepared):
        return False
    return foreign_source_head(cold, dataset, expected, publisher)


def cleanup_completed_stage(cold: Path, stage: Path, receipt: dict, *, guard=lambda: None) -> dict:
    """Withdraw a temporary E view before removing its fixed stage members."""
    from stockagent.data_sync import temporary_e_authority
    if os.path.lexists(stage/temporary_e_authority.MARKER):
        receipt['E_temporary_authority_retirement'] = temporary_e_authority.retire(
            cold, stage, receipt, guard=guard)
    else:
        recorded = temporary_e_authority.read_retirement(stage, receipt)
        if recorded is not None:
            receipt['E_temporary_authority_retirement'] = recorded
    return stream_repack.cleanup_stage(cold, stage, receipt, guard=guard)


def retain_layout(cold, workspace, stage, dataset, expected, config, *, guard, report):
    from stockagent.data_sync import retained_source_layout as retained
    from stockagent.data_sync.windows_cold_io import hash_many

    completed = retained.completion(workspace, dataset, expected)
    if completed is not None:
        return completed
    controls = workspace/'migration/provider-state-temporary-20261103/capacity-leases'
    # Both inputs are immutable: this turn verifies the existing D encoding
    # and writes bounded control records. A missing E copy needs no new pack.
    migration_floor = workspace_volume.scratch_write_reserve(config, migration=True)
    borrow = migration_floor < config['minimum_free_bytes']
    reserve = (migration_floor if borrow else workspace_volume.guest_write_reserve(config, sealed_drain=True))
    with reserve_capacity(controls, key=expected, maximum_growth_bytes=retained.CONTROL_BYTES,
                          capacity_bytes=2**63-1, minimum_free_bytes=reserve) as lease:
        workspace_volume.admit(retained.CONTROL_BYTES+lease['other_reserved_growth_bytes'],
                               c=config, sealed_drain=True, migration=borrow)
        proof = retained.prepare(cold, workspace, dataset, expected, guard=guard, progress=report,
                                 hash_batch=lambda paths: hash_many(paths, single_read_admission=True))
        if proof is None:
            raise SnapshotError('existing D physical layout cannot be confirmed')
        receipt = {'contract': retained.CONTRACT, 'state': retained.STATE, 'dataset': dataset,
                   'old_manifest_sha256': expected, 'new_manifest_sha256': expected,
                   'new_snapshot_id': proof['snapshot_id'], 'D_layout_sha256': proof['identity_sha256'],
                   'new_D_payload_bytes': 0, 'old_release_removed': False}
        if proof['prepared_sha256'] is not None:
            receipt['E_stage_cleanup'] = cleanup_completed_stage(cold, stage, receipt, guard=guard)
            root = Path('/srv/stockagent-packed-materialized')
            pin = root/'.stream-repack-pins'/dataset/stream_repack._repack_pin_name(expected, stage)
            if os.path.lexists(pin):
                stream_repack._clear_repack_pin(stream_repack._repack_pin(
                    root, dataset, expected, proof['snapshot_id'], stage))
        receipt['observed_at_epoch'] = time.time()
        atomic_write_json(stage/retained.COMPLETE, receipt, durable=True)
        return receipt


def private_publisher(cold: Path, dataset: str, latest, *, frozen_only=False) -> str:
    """Replace the same private head; never publish a second private owner."""
    if not (stream_repack.private_repack_source_allowed(dataset, latest.manifest)
            or frozen_only and stream_repack.frozen_provider_state(dataset, latest.manifest)):
        raise SnapshotError('private streaming dataset belongs to an excluded source owner')
    from stockagent.data_sync.private_handoff_retirement import check_dependency_metadata
    check_dependency_metadata(latest.manifest)
    node = packed.validate_slug(latest.manifest.get('publisher', {}).get('node_id'), 'private publisher')
    head_root = cold/'heads'/dataset
    if head_root.is_symlink() or not head_root.is_dir() or head_root.resolve(strict=True) != head_root:
        raise SnapshotError('private head namespace unavailable')
    heads = list(head_root.glob('*.json'))
    if len(heads) != 1 or heads[0].name != node+'.json' or heads[0].is_symlink():
        raise SnapshotError('private dataset does not have one fixed publisher head')
    head = json.loads(heads[0].read_text())
    if (head.get('dataset') != dataset or head.get('node_id') != node
            or head.get('snapshot_id') != latest.manifest['snapshot_id']
            or head.get('manifest_sha256') != latest.manifest_sha256):
        raise SnapshotError('private publisher head does not match the selected release')
    return node


def install_byte_requirements(cold: Path, prepared: dict, journal: dict, *, relief=None) -> tuple[int, int]:
    """Outstanding payload and the next allocation in the writer's actual order."""
    if not journal:
        items = stream_repack.install_members(prepared, journal, relief)
        return sum(item['bytes'] for item in items), next((item['bytes'] for item in items if item['bytes']), 0)
    if (journal.get('contract') != stream_repack.CONTRACT+'.install'
            or journal.get('dataset') != prepared['dataset']
            or journal.get('old_manifest_sha256') != prepared['old_manifest_sha256']
            or journal.get('prepared_sha256') != prepared['identity_sha256']
            or not isinstance(journal.get('installed'), list)):
        raise SnapshotError('streaming install journal differs from prepared stage')
    installed = {item['sha256']: item for item in journal['installed']}
    if len(installed) != len(journal['installed']):
        raise SnapshotError('streaming install journal has duplicate objects')
    remaining = 0
    next_write = 0
    for item in stream_repack.install_members(prepared, journal, relief):
        digest = item['sha256']
        suffix = '.jsonl.gz' if item is prepared['inventory'] else '.zip'
        kind = 'inventories' if item is prepared['inventory'] else 'packs'
        target = cold.joinpath(*packed._object_relpath(kind, digest, suffix).parts)
        known = installed.pop(digest, None)
        if known is not None:
            if target.is_symlink() or not target.is_file() or not stream_repack._signature_matches(target, known.get('D_signature')):
                raise SnapshotError('installed D generation changed during retry')
            continue
        pending = journal.get('pending')
        if (isinstance(pending, dict) and pending.get('sha256') == digest
                and pending.get('target_absent_before') is True and os.path.lexists(target)):
            if target.is_symlink() or not target.is_file() or target.stat().st_size != item['bytes']:
                raise SnapshotError('interrupted D install has an invalid final name')
            continue
        remaining += item['bytes']
        if not next_write:
            next_write = item['bytes']
    if installed:
        raise SnapshotError('streaming install journal includes an unknown object')
    return remaining, next_write


def remaining_install_bytes(cold: Path, prepared: dict, journal: dict) -> int:
    return install_byte_requirements(cold, prepared, journal)[0]


def sole_E_install_batch(relief: dict | None, dataset: str, next_bytes: int) -> int | None:
    # load() authenticated the completed retirement and its exact prepared
    # generation. Every installed D object is journalled. E remains complete
    # until the last object and head commit, including across restarts.
    if relief and relief['state'] == 'completed' and relief.get('removed'):
        return source_write_budget(dataset, next_bytes) if next_bytes else 0
    return None


def sealed_stage_growth_budget(stage: Path, prepared: dict, *, historical: bool = False) -> int:
    if (historical or prepared.get('packed_format') == 'historical-shared-v1'
            or os.path.lexists(stage/'temporary-authority.json')):
        return 1024**3
    controls = sum(path.stat().st_size for name in ('prepared.json','install.json','intent.json','cleanup.json')
                   for path in (stage/name,) if path.is_file())
    # Cover simultaneous old and new control files and per-object journals.
    return SEALED_COMMIT_CONTROL_BYTES + 8*controls + 32768*(len(prepared['packages'])+1)


def stage_growth_budget(stage: Path, dataset: str, expected: str, logical: int,
                        files: int, largest_old_pack: int, *, already_committed: bool,
                        historical: bool = False) -> int:
    """Reserve only future E growth; sealed checkpoint packs already occupy E."""
    if (stage/'prepared.json').is_file():
        # A sealed ordinary build only writes bounded journal/progress/cleanup
        # metadata on E. Inventory validation is a streaming D read, and native
        # object installation allocates its incoming file on D, not E. Do not
        # strand these reclaiming transactions behind an arbitrary 1-GiB E
        # request. Metadata discovery is not acceptance: repack still performs
        # every original prepared-SHA, publication, pin and generation check.
        prepared = stream_repack._prepared_metadata(stage, dataset, expected)
        return sealed_stage_growth_budget(stage, prepared, historical=historical)
    if already_committed:
        return 1024**3
    completed_bytes = completed_files = 0
    if (stage/'checkpoint.sqlite').is_file():
        checkpoint = stream_repack._Checkpoint(stage, dataset, expected)
        try:
            completed_bytes = sum(item['logical_bytes'] for item in checkpoint.packages)
            completed_files = sum(item['file_count'] for item in checkpoint.packages)
        finally:
            checkpoint.close()
        if completed_bytes > logical or completed_files > files:
            raise SnapshotError('streaming checkpoint exceeds fixed source totals')
    return (logical-completed_bytes) + largest_old_pack + (files-completed_files)*1024 + 1024**3


def _admit_repack_workspace(capacity, controls, expected, budget, optional_read_scratch, *,
                           config, sealed_drain, report, migration_scratch=False, borrow_reserve=False):
    if not sealed_drain:
        # This owner shares the E leases with catalog publication. A new
        # historical pack must also leave the enrolled migration headroom.
        config = {**config, 'minimum_free_bytes': workspace_volume.catalog_write_reserve(config)}
    guest_reserve = (workspace_volume.scratch_write_reserve(config, migration=True) if borrow_reserve
                     else workspace_volume.guest_write_reserve(config, sealed_drain=sealed_drain))
    growth_options = (budget, budget-optional_read_scratch) if optional_read_scratch else (budget,)
    for growth in growth_options:
        can_retry_without_scratch = growth != growth_options[-1]
        with ExitStack() as attempt:
            try:
                lease = attempt.enter_context(reserve_capacity(controls, key=expected, maximum_growth_bytes=growth,
                    capacity_bytes=2**63-1, minimum_free_bytes=guest_reserve))
                physical_growth = growth + lease['other_reserved_growth_bytes']
                if migration_scratch:
                    physical_growth += lease['control_bytes']
                workspace_volume.admit(physical_growth, c=config, sealed_drain=sealed_drain,
                                       **({'migration': True} if borrow_reserve else {}))
            except CapacityDeferred as error:
                details = error.details
                if details['reason'] == 'filesystem_headroom_exhausted':
                    if can_retry_without_scratch:
                        continue
                    report({'stage': 'waiting_E_capacity', 'E_available_bytes': details['available_bytes'],
                            'E_required_available_bytes': guest_reserve+details['reserved_and_requested_growth_bytes'],
                            'E_base_required_available_bytes': guest_reserve+growth+CONTROL_HEADROOM_BYTES,
                            'E_capacity_contract': stream_repack.WORKSPACE_CAPACITY_CONTRACT,
                            **({'E_migration_scratch_checked': True, 'E_migration_scratch_floor_bytes': guest_reserve}
                               if migration_scratch else {})})
                raise
            except workspace_volume.WorkspaceHeadroom as error:
                if can_retry_without_scratch:
                    continue
                available, floor = min(
                    (error.guest_available_bytes, error.guest_minimum_free_bytes),
                    (error.physical_available_bytes, error.minimum_free_bytes),
                    key=lambda space: space[0]-space[1])
                report({'stage': 'waiting_E_capacity', 'E_available_bytes': available,
                        'E_required_available_bytes': floor+error.requested_growth_bytes,
                        'E_base_required_available_bytes': floor+growth+(CONTROL_HEADROOM_BYTES if migration_scratch else 0),
                        'E_capacity_contract': stream_repack.WORKSPACE_CAPACITY_CONTRACT,
                        **({'E_migration_scratch_checked': True, 'E_migration_scratch_floor_bytes': floor}
                           if migration_scratch else {})})
                raise
            capacity.enter_context(attempt.pop_all())
            return growth == budget


def main() -> int:
    started = time.monotonic()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dataset', required=True)
    parser.add_argument('--expected-manifest-sha256', required=True)
    parser.add_argument('--progress-file', type=Path)
    parser.add_argument('--historical-snapshot-id', help='preserve a fixed source version without advancing latest')
    parser.add_argument('--historical-shared-content', action='store_true',
                        help='share equal content with fixed current and retained shared histories')
    parser.add_argument('--private-source', action='store_true',
                        help='repack an explicitly enrolled local-only private D dataset')
    parser.add_argument('--retain-existing-layout-only', action='store_true',
                        help='verify an enrolled current D layout and retire its redundant E preparation')
    parser.add_argument('--retire-superseded-preparation', action='store_true',
                        help='read back an exact retained D version and reclaim its sealed E preparation')
    args = parser.parse_args()
    dataset = packed.validate_slug(args.dataset, 'dataset')
    if args.historical_shared_content and (not args.historical_snapshot_id or args.private_source):
        raise SnapshotError('historical sharing needs an enrolled public historical version')
    if args.retain_existing_layout_only:
        from stockagent.data_sync.retained_source_layout import SCOPES

        scope = 'private_cold' if args.private_source else 'cold'
        if args.historical_snapshot_id or SCOPES.get(dataset) != scope:
            raise SnapshotError('retaining an existing layout requires its enrolled current source')
    if args.retire_superseded_preparation and (args.historical_snapshot_id or args.retain_existing_layout_only):
        raise SnapshotError('historical E retirement cannot run a publication')
    expected = packed._validate_hash(args.expected_manifest_sha256, 'original manifest SHA')
    d_reserve = install_reserve_bytes(dataset, expected, private=args.private_source)
    config = workspace_volume.configuration()
    workspace_volume.check(c=config)
    workspace = Path(config['mount_point'])
    _check_d_primary_mount(COLD)
    cold = private_history_root(COLD, version_policy(ROOT), initialize=False) if args.private_source else COLD
    frozen_provider = args.private_source and stream_repack.frozen_provider_state(dataset)
    if args.private_source and dataset not in stream_repack.PRIVATE_REPACK_DATASETS and not frozen_provider:
        raise SnapshotError('private streaming dataset is not enrolled')
    root = workspace_volume.path('migration', create=True)/'stream-source-repack-v1'
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    if root.is_symlink() or root.resolve(strict=True) != root:
        raise SnapshotError('streaming migration root is redirected')
    stage = root/dataset/expected
    resumed = stage.exists() or stage.is_symlink()
    if os.path.lexists(stage/staged_head_capacity_relief.JOURNAL):
        prepared = stream_repack._prepared_metadata(stage, dataset, expected)
        relief = staged_head_capacity_relief.load(stage, dataset, expected, prepared)
        if (relief.get('private') is True) != args.private_source:
            raise SnapshotError('streaming relief journal authority differs')
        d_reserve = staged_head_capacity_relief.completed_turnover_reserve(d_reserve, relief)
    progress_file = args.progress_file
    permitted_progress = {root/'queue-progress.json', root/('prepared-install-'+dataset+'.progress.json')}
    if progress_file is not None and progress_file.absolute() not in permitted_progress:
        raise SnapshotError('streaming progress must use its enrolled E location')

    priority_guard = TradingPriorityGuard()
    def guard():
        priority_guard.check()
        workspace_volume.check(c=config)
        _check_d_primary_mount(COLD)
        if args.private_source and private_history_root(COLD, version_policy(ROOT), initialize=False) != cold:
            raise SnapshotError('private streaming D authority changed')

    if args.retire_superseded_preparation:
        from stockagent.data_sync import sealed_history_retirement as retained_history
        from stockagent.data_sync.windows_cold_io import hash_many

        if retained_history.SCOPES.get(dataset) != ('private_cold' if args.private_source else 'cold'):
            raise SnapshotError('historical E retirement source scope differs')
        controls = workspace/'migration/provider-state-temporary-20261103/capacity-leases'
        reserve = workspace_volume.guest_write_reserve(config, sealed_drain=True)
        def report_history(event):
            if progress_file is not None:
                atomic_write_json(progress_file, {'contract': stream_repack.CONTRACT+'.progress',
                    'dataset': dataset, 'expected_manifest_sha256': expected, 'state': 'running',
                    'observed_at_epoch': time.time(), 'progress': event})
        with reserve_capacity(controls, key=expected, maximum_growth_bytes=retained_history.CONTROL_BYTES,
                              capacity_bytes=2**63-1, minimum_free_bytes=reserve) as lease:
            workspace_volume.admit(retained_history.CONTROL_BYTES+lease['other_reserved_growth_bytes'],
                                   c=config, sealed_drain=True)
            proof = retained_history.retire(cold, workspace, Path('/srv/stockagent-packed-materialized'), dataset,
                expected, guard=guard, progress=report_history,
                hash_batch=lambda paths: hash_many(paths, single_read_admission=True))
        print(json.dumps(proof))
        return 0

    latest = packed.resolve_latest_packed(cold, dataset, require_objects=False)
    historical_source_retired = False
    if args.historical_snapshot_id:
        if args.private_source:
            raise SnapshotError('historical publication is enrolled for public source versions only')
        try:
            latest = packed.resolve_packed_snapshot_id(cold, dataset, args.historical_snapshot_id, require_objects=False)
        except SnapshotError:
            journal = json.loads((stage/'install.json').read_bytes())
            if (journal.get('contract') != stream_repack.CONTRACT+'.install'
                    or journal.get('publication_mode') != 'historical' or journal.get('state') != 'history_pending'
                    or journal.get('dataset') != dataset or journal.get('old_manifest_sha256') != expected
                    or journal.get('old_snapshot_id') != args.historical_snapshot_id):
                raise SnapshotError('historical recovery lacks its committed exact successor')
            latest = packed.resolve_packed_snapshot_id(cold, dataset, journal['snapshot_id'], require_objects=False)
            if (latest.manifest_sha256 != journal['new_manifest_sha256']
                    or latest.manifest.get('metadata',{}).get('physical_repack_original_manifest_sha256') != expected):
                raise SnapshotError('historical recovery successor differs')
            historical_source_retired = True
    node_id = (private_publisher(cold, dataset, latest, **({'frozen_only': True} if frozen_provider else {}))
               if args.private_source else 'penguin')
    old_sha = latest.manifest_sha256
    meta = latest.manifest.get('metadata', {})
    sparse_head = any(packed.sparse_pack_reference(item) for item in latest.manifest['archive']['objects'])
    if (args.private_source and not resumed and not args.historical_snapshot_id
            and meta.get('role') == 'private_consistent_sqlite_state'
            and (old_sha == expected and sparse_head or meta.get('physical_repack_original_manifest_sha256') == expected)):
        from stockagent.data_sync.dataset_migration import MIGRATION_OPERATIONS, compact_frozen_head
        from stockagent.data_sync import frozen_sqlite_compaction as cohort
        selected = cohort.members().get(dataset)
        original = None
        frame_progress = None
        if selected and expected == selected['manifest_sha256']:
            original=packed.resolve_packed_snapshot_id(cold,dataset,selected['snapshot_id'],require_objects=False)
            if original.manifest_sha256 != expected:
                raise SnapshotError('SQLite cohort original differs')
            cohort.reconstruct(cold,original,guard=priority_guard.check)
            frame_progress=cohort.progress_writer(selected)
        def admit_compaction(count):
            guard()
            from stockagent.data_sync.packed_sqlite_delta import tmpfs_stage
            if tmpfs_stage(2*1024**2) is None:
                workspace_volume.admit(count, c=config)
            if shutil.disk_usage(COLD).free < d_reserve + count:
                raise SnapshotError('D capacity reserve prevents tiny-member compaction')
        with cohort.install_turn(workspace,selected if original else None,guard=priority_guard.check), \
                packed._try_publication_lock(workspace/'migration/cold-install-write-owner.lock'):
            if frame_progress:
                frame_progress('encoding',0,original.manifest['source']['logical_bytes'])
            proof = compact_frozen_head(cold, dataset, expected, operations=MIGRATION_OPERATIONS,
                                        node_id=node_id, guard=guard, admit=admit_compaction,progress=frame_progress)
            if proof:
                if original:
                    frame_progress('checking_successor',0,original.manifest['source']['logical_bytes'])
                    successor=packed.resolve_packed_snapshot_id(cold,dataset,proof['snapshot_id'],require_objects=False)
                    if successor.manifest_sha256 != proof['manifest_sha256']:
                        raise SnapshotError('SQLite compaction successor differs')
                    old_rows=packed._load_inventory(cold,original.manifest)
                    new_rows=packed._load_inventory(cold,successor.manifest)
                    from stockagent.data_sync import packed_sqlite_delta as delta
                    if delta._logical(old_rows) != delta._logical(new_rows):
                        raise SnapshotError('SQLite cohort new and old original inventories differ')
                    verified=cohort.reconstruct(cold,successor,guard=priority_guard.check)
                    archive=successor.manifest['archive']
                    proof.update(old_reconstructed_sha256=original.manifest_sha256,
                                 new_reconstructed_sha256=verified['manifest_sha256'],
                                 verified_original_files=verified['files'], verified_original_bytes=verified['logical_bytes'],
                                 committed_new_encoded_bytes=archive['new_stored_bytes'],
                                 full_frame_encoded_bytes=archive.get('frame_statistics',{}).get('full_frame_encoded_bytes'),
                                 codec_schema=successor.manifest['schema_version'])
                directory = workspace/'migration/source-local-exact-repack'/dataset
                if directory.resolve() != directory:
                    raise SnapshotError('frozen SQLite compaction receipt is redirected')
                directory.mkdir(parents=True, mode=0o700, exist_ok=True)
                receipt = {**proof, 'contract':'stockagent.frozen_sqlite_compaction.v1',
                           'dataset':dataset, 'observed_at_epoch':time.time()}
                if original:
                    atomic_write_json(cohort.STATE/(expected+'.handoff.json'),receipt,durable=True)
                atomic_write_json(directory/('compact-'+expected+'.json'), receipt, durable=True)
                print(json.dumps(receipt))
                return 0
    if frozen_provider:
        raise SnapshotError('original frozen SQLite observation unavailable for exact compaction')
    if old_sha != expected:
        # The stream owner itself reconciles its exact post-head crash; other
        # head changes must not start another bulk read or overwrite history.
        journal = stage/'install.json'
        if (not journal.is_file() or journal.is_symlink()
                or json.loads(journal.read_text()).get('new_manifest_sha256') != old_sha):
            raise SnapshotError('streaming repack fixed head changed')
    manifest = latest.manifest
    logical = int(manifest['source']['logical_bytes'])
    files = int(manifest['source']['files'])
    if args.retain_existing_layout_only:
        def report_retained(event):
            if progress_file is not None:
                atomic_write_json(progress_file, {'contract': stream_repack.CONTRACT+'.progress',
                    'dataset': dataset, 'expected_manifest_sha256': expected, 'state': 'running',
                    'files_total': files, 'logical_bytes_total': logical, 'observed_at_epoch': time.time(),
                    'progress': event})
        print(json.dumps(retain_layout(cold, workspace, stage, dataset, expected, config,
                                       guard=guard, report=report_retained)))
        return 0
    if old_sha == expected and not args.historical_snapshot_id:
        held = source_repack_bloat.auto_holds(workspace)
        if (dataset, expected) in held:
            source_repack_bloat.ensure_stream_intent(workspace, dataset, expected)
            raise SnapshotError('duplicate source content queued for E dedup candidate')
        if not resumed:
            try:
                # The existing dataset publisher lock prevents a second local
                # stream owner from creating this stage during the census.
                with packed._try_publication_lock(cold/'.local-state/locks'/f'publish-{dataset}.lock'):
                    result = source_repack_bloat.preflight(workspace, cold, dataset, expected, manifest,
                        guard=guard, admit=lambda count: workspace_volume.admit(count, c=config),
                        private=args.private_source)
            except packed.PackedPublicationBusy:
                raise
            except (OSError, ValueError, TypeError, KeyError, sqlite3.Error, SnapshotError) as error:
                # An already committed hold must never fall through to a
                # normal write after an interrupted intent creation.
                if (dataset, expected) in source_repack_bloat.auto_holds(workspace):
                    raise SnapshotError('duplicate source content queued for E dedup candidate') from error
                print('dedup metadata preflight deferred: '+type(error).__name__, file=sys.stderr)
                result = None
            if result is not None:
                raise SnapshotError('duplicate source content queued for E dedup candidate')
    largest_old_pack = max((int(item['bytes']) for item in manifest['archive']['objects']
                            if item['kind'] == 'pack'), default=0)
    already_committed = (old_sha != expected or args.historical_snapshot_id
                         and (stage/'install.json').is_file()
                         and json.loads((stage/'install.json').read_bytes()).get('state') == 'history_pending')
    # One new E archive set and at most one native read scratch. The ordinary
    # source can instead use the already SHA-checked, seekable D pack.
    # Native exact scratch reads stop at 8 GiB. For larger current packs
    # keep the existing verified, seekable D path even when E has spare room.
    # The reader still checks the whole SHA and source signature before ZIP
    # access. Only optional scratch is removed from this owner's E lease.
    direct_pack = not args.historical_snapshot_id and not already_committed and largest_old_pack > 8 * 1024**3
    decode_scratch = 0 if direct_pack else largest_old_pack
    budget = stage_growth_budget(stage, dataset, expected, logical, files, decode_scratch,
                                 already_committed=already_committed,
                                 historical=bool(args.historical_snapshot_id))
    optional_read_scratch = 0 if (args.historical_snapshot_id or already_committed
                                  or (stage/'prepared.json').is_file()) else decode_scratch
    # The sealed payload already occupies E. Do not let a lost seal trigger a rebuild
    # after admitting only bounded control writes for the install and cleanup.
    sealed_drain = (not args.historical_snapshot_id and budget <= 1024**3
                    and (stage/'prepared.json').is_file())
    borrow_reserve = (not args.historical_snapshot_id and
                      workspace_volume.scratch_write_reserve(config, migration=True) < config['minimum_free_bytes'])
    scratch_loan = (not sealed_drain and not already_committed and old_sha == expected and
                    (borrow_reserve or private_E_scratch_scope(dataset, expected, private=args.private_source,
                                                               historical=bool(args.historical_snapshot_id))))
    admit_config = config
    if scratch_loan and not borrow_reserve:
        # The older exact-generation allowance only credits protected guest
        # blocks. Use the seekable D reader within that narrower scope.
        budget -= optional_read_scratch
        optional_read_scratch = 0
        admit_config = migration_scratch_admission_config(config)
    controls = workspace/workspace_volume.CAPACITY_LEASE_DIRECTORY
    last_report = 0.0
    def report(event):
        nonlocal last_report
        priority_guard.check()
        if progress_file is None:
            return
        if (time.monotonic() - last_report < 3 and event.get('stage') in
                {'streaming_source_into_E_packs', 'loading_source_inventory', 'validating_source_inventory',
                 'indexing_source_inventory', 'writing_E_inventory', 'validating_D_inventory',
                 'comparing_historical_inventory'}):
            return
        last_report = time.monotonic()
        atomic_write_json(progress_file, {'contract': stream_repack.CONTRACT+'.progress',
            'dataset': dataset, 'expected_manifest_sha256': expected, 'state': 'running',
            'files_total': files, 'logical_bytes_total': logical, 'observed_at_epoch': time.time(),
            'progress': event})
    turn_root = workspace/'migration/source-local-exact-repack'
    turn_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    install_turn = ExitStack()
    single_object_install = False

    def admit_bytes(remaining, batch):
        available = shutil.disk_usage(COLD).free
        required = remaining if batch is None else batch
        if available < required + d_reserve:
            report({'stage': 'waiting_D_capacity', 'encoded_bytes_remaining': remaining,
                    'D_free_bytes': available, 'D_reserve_bytes': d_reserve,
                    **({'D_install_batch_bytes': batch} if batch is not None else {})})
            raise SnapshotError('D needs space for this dataset and its next physical write reserve; '
                                'completed E packs and D journal retained')

    def admit_install(prepared, journal):
        nonlocal single_object_install
        if (not args.private_source and not args.historical_snapshot_id and defer_foreign_head_install(
                cold, stage, dataset, expected, node_id, prepared, journal)):
            report({'stage': 'waiting_D_foreign_head', 'files_completed': prepared['files'],
                    'logical_bytes_processed': prepared['logical_bytes']})
            raise SnapshotError('another publisher current head prevents old-source retirement; E prepared')
        relief = staged_head_capacity_relief.load(stage, dataset, expected, prepared)
        remaining, first = install_byte_requirements(cold, prepared, journal, relief=relief)
        batch = sole_E_install_batch(relief, dataset, first)
        single_object_install = batch is not None
        reserve = install_reserve_bytes(dataset, expected, private=args.private_source)
        if staged_head_capacity_relief.completed_turnover_reserve(reserve, relief) != d_reserve:
            raise SnapshotError('streaming D repayment bound changed before install')
        if remaining and (relief is None or not (relief.get('removed_count', 0) > 0 or relief.get('pending'))):
            # The original global and physical-write locks remain the actual
            # authority. A pressured retirement owner can request a brief turn;
            # E-only recovery and an all-installed metadata commit must never
            # wait behind this payload-write scheduling hint. The original
            # publication and physical-install locks are already held in both
            # cases; D signatures and its reserve are still checked below.
            install_turn.enter_context(retirement_turn.turn(turn_root, retirement=False))
        admit_bytes(remaining, batch)
    def admit_next(item):
        remaining = item.get('install_bytes_remaining', item['bytes'])
        batch = None
        if single_object_install:
            batch = source_write_budget(dataset, item['bytes']) if item['bytes'] else 0
        admit_bytes(remaining, batch)
    with ExitStack() as capacity, install_turn, workspace_volume.migration_scratch(borrow_reserve):
        if scratch_loan and not borrow_reserve:
            require_migration_return_headroom(cold, budget, d_reserve, report)
        allow_disk_scratch = _admit_repack_workspace(capacity, controls, expected, budget, optional_read_scratch,
                                                    config=admit_config, sealed_drain=sealed_drain or scratch_loan,
                                                    report=report, migration_scratch=scratch_loan or sealed_drain and borrow_reserve,
                                                    borrow_reserve=borrow_reserve)
        allow_disk_scratch = allow_disk_scratch and not direct_pack and (borrow_reserve or not scratch_loan)
        if scratch_loan:
            # Recheck D after the native E admission. Keep the original D
            # install-lock and per-object checks for the eventual return.
            if not borrow_reserve:
                require_migration_return_headroom(cold, budget, d_reserve, report)
            guest_floor = (workspace_volume.scratch_write_reserve(admit_config, migration=True) if borrow_reserve
                           else workspace_volume.guest_write_reserve(admit_config, sealed_drain=True))
            credited_bytes = admit_config['minimum_free_bytes'] - guest_floor
            report({'stage': 'migration_scratch_loan_admitted', 'E_peak_reserved_growth_bytes': budget,
                    'E_guest_reserve_loan_limit_bytes': credited_bytes,
                    'E_native_physical_floor_bytes': guest_floor if borrow_reserve else admit_config['minimum_free_bytes']})
        comparison = None
        if args.historical_snapshot_id:
            from stockagent.data_sync import historical_repack as history
            comparison_root=workspace/'migration/historical-source-comparison-v1'/dataset/expected
            if historical_source_retired:
                comparison=json.loads((comparison_root/'historical-comparison.json').read_bytes())
                if comparison.get('bindings',{}).get('source_manifest_sha256') != expected:
                    raise SnapshotError('historical recovery comparison binding differs')
            else:
                with packed._try_publication_lock(cold/'.local-state/locks/publish-retention-global.lock', shared=True), \
                        packed._try_publication_lock(cold/'.local-state/locks'/f'publish-{dataset}.lock'):
                    comparison = history.compare(cold, latest,
                        packed.resolve_latest_packed(cold, dataset, require_objects=False),
                        comparison_root, guard=guard, progress=report)
        if (stage/'prepared.json').is_file():
            report({'stage':'checking_sealed_D_install'})
        else:
            report({'stage': 'streaming_source_into_E_packs', 'files_completed': 0, 'logical_bytes_processed': 0,
                    'input_disk_scratch_reserved': bool(allow_disk_scratch and largest_old_pack)})
        native_reserve = ({'native_write_reserve_bytes': d_reserve}
                          if d_reserve != D_INSTALL_RESERVE else {})
        def check_retired_lab203_before_commit(prepared):
            require_retired_lab203_before_commit(cold, stage, dataset, expected, node_id, prepared)
        commit_guard = ({'before_head_commit': check_retired_lab203_before_commit}
                        if not args.private_source and dataset == _RETIRED_LAB203_DATASET
                        and expected == _RETIRED_LAB203_MANIFEST else {})
        result = stream_repack.repack(cold, stage, dataset, expected, node_id=node_id,
                                      native=True, guard=guard, progress=report, admit_install=admit_install,
                                      admit_next=admit_next,
                                      sealed_only=sealed_drain,
                                      allow_disk_scratch=allow_disk_scratch,
                                      **({'adaptive_inventory_memory': True} if scratch_loan else {}),
                                      install_lock=workspace/'migration/cold-install-write-owner.lock',
                                      materialized_pin_root=(Path('/srv/stockagent-packed-materialized')
                                          if COLD == Path('/srv/stockagent-packed') else None),
                                      **({'historical_snapshot_id': args.historical_snapshot_id,
                                          'historical_retention_state': Path('/var/lib/stockagent-packed-retention'),
                                          **({'historical_shared_donors':'auto'} if args.historical_shared_content else {})}
                                         if args.historical_snapshot_id else {}),
                                      **native_reserve, **commit_guard)
        install_turn.close()  # Finish the E cleanup under its capacity lease.
        receipt_root = workspace/'migration/source-local-exact-repack'/dataset
        receipt_root.mkdir(mode=0o700, parents=True, exist_ok=True)
        receipt = {'contract': 'stockagent.source_local_exact_repack.v1',
            'state': 'new_D_head_committed_from_exact_E_source', 'dataset': dataset,
            'old_manifest_sha256': expected, 'new_snapshot_id': result['snapshot_id'],
            'new_manifest_sha256': result['new_manifest_sha256'], 'files': result['files'],
            'logical_bytes': result['logical_bytes'], 'new_object_count': result['objects'],
            'pack_layout': 'source-dataset-v1', 'old_release_removed': False,
            'independent_D_readback': False, 'NAS_accepted': False,
            'source_mode': 'D_streamed_to_E_dataset_pack', 'private': args.private_source,
            'observed_at_epoch': time.time()}
        prepared = stream_repack._prepared_metadata(stage, dataset, expected)
        if args.historical_snapshot_id:
            from stockagent.data_sync import historical_repack as history
            receipt.update(state=history.RECEIPT_STATE, moving_head_updated=False,
                           historical_protection=result['historical_protection'], comparison=comparison)
        if prepared.get('packed_format') == 'content-alias-v3':
            receipt.update(packed_format='content-alias-v3', unique_content_sha_streamed=True,
                           all_original_occurrences_reread=False,
                           candidate_sha256=prepared['candidate_identity_sha256'])
        if prepared.get('packed_format') == 'historical-shared-v1':
            shared = json.loads((stage/'shared-content.json').read_bytes())
            receipt.update(packed_format=prepared['packed_format'],shared_content={key:shared[key] for key in
                ('identity_sha256','reused_files','reused_logical_bytes','new_unique_files','new_unique_logical_bytes')},
                streaming_D_readback=json.loads((stage/'shared-readback.json').read_bytes())['identity_sha256'])
        # The E copies are temporary after D publication. Keep the exact journal
        # and receipt; the queue retries cleanup if interrupted before its receipt.
        cleanup = (stream_repack.cleanup_stage(cold, stage, receipt, guard=guard,
                       historical_retention_state=Path('/var/lib/stockagent-packed-retention'))
                   if args.historical_snapshot_id else cleanup_completed_stage(cold, stage, receipt, guard=guard))
        receipt['E_stage_cleanup'] = cleanup
        if scratch_loan:
            receipt['E_scratch_loan'] = {'reserved_peak_bytes': budget,
                                        'guest_limit_bytes': credited_bytes,
                                        'native_physical_floor_bytes': admit_config['minimum_free_bytes']}
        receipt['resumed_existing_stage'] = resumed
        receipt['single_run_duration_seconds'] = None if resumed else round(time.monotonic()-started, 3)
        atomic_write_json(receipt_root/(result['new_manifest_sha256']+'.json'), receipt, durable=True)
    print(json.dumps(receipt, ensure_ascii=False))
    return 0


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (OSError, ValueError, SnapshotError) as error:
        print(f'{type(error).__name__}: {error}', file=sys.stderr)
        raise SystemExit(1)
