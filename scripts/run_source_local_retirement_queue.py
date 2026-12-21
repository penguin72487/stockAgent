#!/usr/bin/env python3
"""Drain a small bounded batch of exact D retirements independently of E builds."""
from contextlib import ExitStack
from datetime import datetime
from pathlib import Path
import fcntl
import json
import os
import re
import shutil
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.run_source_local_repack_queue import (
    PIN_HINT_MAX_AGE_SECONDS, _retirement_publication_scopes, discover_pending_retirements,
    positive_pin_hint_applies, prepared_installer_busy,
    retirement_cooldown_active, retirement_receipt_turn, run_one_retirement,
)
from scripts import retire_staged_cold_objects, source_local_positive_hints as positive_hints
from stockagent.data_sync import (packed_retention, packed_snapshots, repack_retirement, retirement_turn,
                                  staged_head_capacity_relief, stream_repack,
                                  superseded_repack_history, workspace_volume)
from stockagent.data_sync.backup_stream import _private_catalog_generation
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json

MAX_PIN_PREFETCH_CANDIDATES = 128
MAX_PIN_PREFETCH_PREPARED_BYTES = 16 * 1024**2
MAX_PIN_PREFETCH_SINGLE_PREPARED_BYTES = 1024**2


def _foreign_head_recovery_pending(root):
    """Yield between retirements for a local head rollback or pin finalization.

    An intact moved head waiting on its peer keeps its own durable pin and
    must not stall unrelated D retirement work.
    """
    directory = Path(root).parent/'authoritative-head-handoffs'
    try:
        if not directory.exists():
            return False
        if directory.is_symlink() or directory.resolve(strict=True) != directory:
            return False
        journals = list(directory.glob('*/*/journal.json'))
        if len(journals) > 4096:
            return False
        for path in journals:
            if path.is_symlink() or not path.is_file() or path.stat().st_size > 65536:
                continue
            value = json.loads(path.read_text())
            if not isinstance(value, dict):
                continue
            request = value.get('request')
            if (value.get('contract') != 'stockagent.authoritative_head_handoff.v1'
                    or value.get('identity_sha256') != stream_repack._identity(value)
                    or not isinstance(request, dict)):
                continue
            name = request.get('dataset')
            digest = request.get('old_manifest_sha256')
            if (not isinstance(name, str) or not re.fullmatch(r'[a-z0-9][a-z0-9-]{0,127}', name)
                    or not isinstance(digest, str) or not re.fullmatch(r'[a-f0-9]{64}', digest)
                    or path.parent != directory/name/digest):
                continue
            if value.get('state') in ('planned', 'peer_confirmed'):
                return True
            if value.get('state') == 'moved' and (Path('/srv/stockagent-packed/heads')/name/'vastai1T.json').exists():
                return True
    except (OSError, ValueError, TypeError):
        return False
    return False


def _finished_census(operation, dataset, report):
    """Require the same attempt's complete checkpoint before sharing a long turn."""
    from stockagent.data_sync.packed_object_placement import regular_document

    phases = regular_document(operation/'publication'/(dataset+'.phases.json'), limit=128*1024)
    if (report.get('dataset') != dataset or report.get('acceptance') is not False
            or not isinstance(report.get('attempt_id'), str)
            or re.fullmatch('[a-f0-9]{32}', report['attempt_id']) is None
            or phases.get('contract') != 'stockagent.catalog_publication_phases.v1'
            or phases.get('dataset') != dataset or phases.get('attempt_id') != report['attempt_id']
            or phases.get('phase') != 'waiting_D_publication_turn'):
        return False
    for name in ('saving_cached_source_census', 'reading_cached_source_census',
                 'sealing_source_census_checkpoint', 'reading_source_census_checkpoint'):
        record = phases['phases'].get(name, {})
        done, size = record.get('completed_bytes'), record.get('total_bytes')
        if (type(done) is type(size) is int and 0 < done == size
                and datetime.fromisoformat(record['last_observed_at_utc']) <=
                    datetime.fromisoformat(phases['observed_at_utc']) <= datetime.fromisoformat(report['observed_at_utc'])):
            return True
    return False


def _ready_native_D_turn(cold, stamp, version_root, *, after_census=False):
    """Yield to an original, capacity-admitted writer."""
    from scripts.run_private_subset_reuse_queue import _current_operation
    from stockagent.data_sync import dataset_migration as migration
    from stockagent.data_sync.archive_schedule import PRIVATE_CENSUS_ROOTS, SOURCE_PUBLICATION_RUNWAY, source_write_budget
    from stockagent.data_sync.packed_archive_headroom import D_RESERVE_BYTES
    from stockagent.data_sync.packed_object_placement import regular_document

    try:
        operation, progress = _current_operation(version_root)
        datasets = progress['datasets']
        owner = progress.get('runtime_owner') or {}
        active = owner.get('active_dataset')
        independent = active in PRIVATE_CENSUS_ROOTS and active not in SOURCE_PUBLICATION_RUNWAY
        dataset = active if active in SOURCE_PUBLICATION_RUNWAY or independent else 'local-bybit'
        row = datasets[dataset]
        retry = row.get('retry_at_unix')
        measured = row.get('pending_D_object_bytes')
        live_wait = row.get('state') == 'processing'
        if after_census and (not live_wait or row.get('domain') != 'host_private'):
            return False
        if live_wait:
            report = regular_document(operation/'publication'/(dataset+'.json'), limit=128*1024)
            at = datetime.fromisoformat(report['observed_at_utc'])
            attempt = row.get('attempt_id')
            if (not attempt or active != dataset
                    or attempt != owner.get('active_attempt_id') or attempt != report.get('attempt_id')
                    or at.tzinfo is None or not -5 <= stamp-at.timestamp() <= 15
                    or report.get('stage') != 'waiting_D_publication_turn'
                    or not all(owner.get(k) == v for k, v in migration.migration_process_identity(owner['pid']).items())):
                return False
            if after_census and not _finished_census(operation, dataset, report):
                return False
            measured = report.get('batch_D_encoded_bytes', measured)
            if after_census and measured is not None and not (type(measured) is int and 0 < measured < 2**62):
                return False
        elif (dataset != 'local-bybit' or active not in (None, dataset) or row.get('freshness_refresh')
              or any(value.get('state') in {'processing', 'recovery', 'preparing_local_controls', 'preparing_local_sqlite'}
                     for name, value in datasets.items() if name != dataset)
              or row.get('state') != 'waiting_retry'
              or row.get('error_type') != 'PackedPublicationBusy'
              or row.get('error') not in {f'publication owner busy: {name}' for name in
                  ('publish-retention-global.lock', retirement_turn.INTENT_LOCK_NAME, retirement_turn.LOCK_NAME)}
              or type(retry) not in (int, float) or not -60 <= retry-stamp <= 60):
            return False
        if live_wait or type(measured) is int and 0 < measured < 2**62:
            planned = source_write_budget(dataset, measured)
        else:
            planned = SOURCE_PUBLICATION_RUNWAY.get(dataset, 0)
        available = shutil.disk_usage(cold).free
        if available < D_RESERVE_BYTES + planned:
            return False
        if independent:
            # A public reader can keep a reserved cross-domain turn waiting
            # while the private publication lock is idle. With ample D space,
            # let the bound source take its private turn. Its ordinary write
            # admission still checks every encoded batch.
            return (row.get('domain') == 'host_private' and available >= retirement_turn.PRESSURE_BYTES
                    and _publication_owner_busy(cold)
                    and not _publication_owner_busy(cold / '.local-state/private-history'))
        if dataset != 'local-bybit':
            # A live binding is enough for fair scheduling. The writer still
            # takes the normal lock and admits the actual encoded D allocation.
            return True
        scope = migration._source_refresh_control_root(operation, dataset, row.get('freshness_refresh'))
        prepared = regular_document(scope/'preparations/local-bybit.json', limit=8*1024**2)
        return (prepared.get('contract') == migration.CONTRACT and prepared.get('dataset') == 'local-bybit'
                and prepared.get('control_scope') == migration.CONTROL_SCOPE
                and isinstance(prepared.get('controls'), dict)
                and '1m/download_summary.json' in prepared['controls']
                and '1m/symbols.csv' in prepared['controls'])
    except (OSError, ValueError, TypeError, KeyError, IndexError, AttributeError, SnapshotError):
        return False


def _priority_handoff_pending(root, *, now=time.time):
    """Give a sealed E handoff a turn between D retirement transactions.

    Old or unrecognized observations never stop the existing retirement owner.
    This is scheduling only: the original locks and publication checks remain
    authoritative when the handoff tries to acquire them.
    """
    from stockagent.data_sync.packed_archive_headroom import priority_pending, waiting_for_retirement_turn
    from stockagent.data_sync.frozen_sqlite_compaction import turn_requested
    from stockagent.data_sync.archive_schedule import capacity_recovery_waiting_for_retirement, prepared_install_turn
    root = Path(root)
    stamp = now()
    if _sealed_writer_active(root, stamp) or turn_requested(root, now=stamp):
        return True
    workspace = root.parent.parent
    if workspace == Path('/srv/stockagent-workspace'):
        if (prepared_install_turn(stamp) or capacity_recovery_waiting_for_retirement(stamp)
                or _ready_native_D_turn(Path('/srv/stockagent-packed'), stamp,
                                        Path('/var/lib/stockagent/lakehouse-control/dataset-versions'))):
            return True
    if priority_pending(workspace, now=stamp) or waiting_for_retirement_turn(workspace, now=stamp):
        return True
    if _foreign_head_recovery_pending(root):
        return True
    queue_root = Path(root).parent/'handoff-index-archive-v1'
    path = queue_root/'D-queue-status.json'
    try:
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 128*1024:
            return False
        value = json.loads(path.read_bytes())
        observed = value.get('observed_at_epoch')
        rows = value.get('entries')
        if (value.get('contract') != 'stockagent.handoff_index_private_D_queue.v1'
                or type(observed) not in (int, float) or not -5 <= now()-observed <= 180
                or not isinstance(rows, list) or len(rows) > 64):
            return False
        for row in rows:
            if not isinstance(row, dict):
                continue
            pending = (row.get('state') in {'waiting', 'running'} or
                       row.get('state') == 'retrying' and row.get('error') == 'owner_busy'
                       and row.get('owner_lock') == 'publish_retention_global')
            name = row.get('dataset')
            if not pending or not isinstance(name, str) or re.fullmatch(r'[a-z0-9][a-z0-9-]{0,99}', name) is None:
                continue
            status = queue_root/(name+'.status.json')
            if status.is_symlink() or not status.is_file() or status.stat().st_size > 128*1024:
                continue
            proof = json.loads(status.read_bytes())
            if (proof.get('contract') == 'stockagent.handoff_index_archive.v1'
                    and proof.get('dataset') == name and proof.get('C_payload_deleted') is True
                    and proof.get('D_E_stage_cleanup_complete') is not True):
                return True
    except (OSError, ValueError, TypeError, AttributeError):
        return False
    return False


def _sealed_writer_active(root: Path, now: float) -> bool:
    """Avoid HDD retirement surveys while the sealed installer holds its own turn."""
    from stockagent.data_sync.packed_object_placement import regular_document

    try:
        status = regular_document(root/'prepared-install-queue-status.json', limit=4*1024**2)
        stamp, rows = status.get('observed_at_epoch'), status.get('entries')
        if (status.get('contract') != 'stockagent.prepared_stream_install_queue.v1'
                or type(stamp) not in (int, float) or not -5 <= now-stamp <= 90
                or not isinstance(rows, list) or len(rows) > 1024):
            return False
        return any(isinstance(row, dict) and row.get('state') in ('running', 'running_relief')
                   and row.get('E_prepared_verified') is True for row in rows) and prepared_installer_busy(root)
    except (OSError, ValueError, SnapshotError):
        return False


def _last_publication_contention(root, *, now=time.time):
    """Observe common-owner contention, including the no-child scope hint."""
    path = Path(root)/'retirement-queue-status.json'
    try:
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 4*1024*1024:
            return False
        status = json.loads(path.read_bytes())
        if not isinstance(status, dict):
            return False
        attempt = status.get('last_attempt')
        if status.get('contract') != 'stockagent.source_local_repack_queue.v1.retirement-status':
            return False
        observed, rows = status.get('observed_at_epoch'), status.get('entries')
        if observed is None:
            observed = path.stat().st_mtime  # Older atomic receipts used the file clock.
        clock = now()
        if type(observed) not in (int, float) or not -5 <= clock-observed <= 180:
            return False
        if (isinstance(attempt, dict) and attempt.get('state') == 'waiting_retry'
                and attempt.get('reason') == 'd_e_owner_busy'
                and attempt.get('owner_lock') == 'publish_retention_global'):
            return True
        if not isinstance(rows, list) or len(rows) > 4096:
            return False
        return any(isinstance(row, dict) and row.get('state') == 'waiting_retry'
                   and row.get('reason') == 'd_e_owner_busy'
                   and row.get('owner_lock') in {'publication_scope_hint', 'publish_retention_global'}
                   and type(row.get('retry_after_epoch')) in (int, float)
                   and row['retry_after_epoch'] <= clock+60 for row in rows)
    except (OSError, ValueError, TypeError):
        return False


def _publication_owner_busy(cold):
    """Probe the existing inode without creating or retaining any owner."""
    try:
        with retire_staged_cold_objects._existing_lock(
                Path(cold)/'.local-state/locks/publish-retention-global.lock'):
            return False
    except (OSError, SnapshotError):
        return True


def _ready_private_retirement(root, *, now=time.time):
    """A fresh queue hint may expose an independent owner, never permit unlink."""
    path = Path(root)/'retirement-queue-status.json'
    try:
        if path.is_symlink() or path.stat().st_size > 4*1024**2:
            return False
        value = json.loads(path.read_bytes())
        stamp = value.get('observed_at_epoch'); rows = value.get('entries')
        if (value.get('contract') != 'stockagent.source_local_repack_queue.v1.retirement-status'
                or type(stamp) not in (float, int) or not -5 <= now()-stamp <= 180
                or not isinstance(rows, list) or len(rows) > 4096):
            return False
        return any(isinstance(row, dict) and row.get('private') is True
            and row.get('mode') in {'direct', 'history'}
            and (row.get('state') == 'waiting' or row.get('state') == 'waiting_retry'
                and row.get('reason') == 'd_e_owner_busy'
                and not retirement_cooldown_active(row, now())) for row in rows)
    except (OSError, ValueError, TypeError, AttributeError):
        return False


def _ready_publication_domains_busy(root, cold):
    """Public packing must not serialize an unrelated private retirement."""
    if not _publication_owner_busy(cold):
        return False
    # Both domains are frequently occupied for hours. Probe the second
    # inode before parsing the complete queue on every one-second poll.
    return (_publication_owner_busy(Path(cold)/'.local-state/private-history')
            or not _ready_private_retirement(root))


def _E_return_can_yield_for_D_space(pid, *, proc=Path('/proc')):
    """Allow the D owner to queue behind this exact E-return transaction."""
    from stockagent.data_sync import packed_archive_headroom as reclaim, packed_object_placement as placement
    if type(pid) is not int or pid <= 0:
        return False
    try:
        groups = (proc/str(pid)/'cgroup').read_text().splitlines()
        if '0::/system.slice/stockagent-packed-object-placement.service' not in groups:
            return False
        policy = placement.load_policy()
        if policy is None:
            return False
        drain = reclaim.single_cold_volume(policy)
        request = reclaim.workspace_request(policy)
        if request is None and drain:
            request = {'available_bytes':policy['reserve_bytes'], 'requested_at_epoch':0}
        if request is None:
            return False
        value = placement.regular_document(Path(policy['state_root'])/'workspace-headroom.json')
        stamp = value.get('observed_at_epoch')
        if (value.get('contract') != reclaim.CONTRACT or value.get('state') != 'returning'
                or type(stamp) not in (int, float) or not -5 <= time.time()-stamp <= 300
                or value.get('requested_at_epoch') != request['requested_at_epoch']
                or value.get('required_available_bytes') != request['available_bytes']):
            return False
        E_free = shutil.disk_usage(policy['workspace_root']).free
        D_free = shutil.disk_usage(policy['cold_root']).free
        current = value.get('active_object_copied_bytes')
        total = value.get('active_object_bytes')
        written = current if type(current) is int and type(total) is int and 0 <= current <= total else 0
        required = max(0, request['available_bytes']-E_free)
        reserved = 0
        if drain:
            required = value.get('remaining_archive_bytes')
            reserved = value.get('prepared_D_install_reserved_bytes',0)
            if (value.get('cold_residency') != 'D' or type(required) is not int or required < 0
                    or type(reserved) is not int or reserved < 0):
                return False
        return required > reclaim.D_return_budget(D_free, reserved)+written
    except (OSError, ValueError, KeyError, TypeError, SnapshotError):
        return False


def _other_retirement_owner_busy():
    """Keep active backup work ahead of D retirement; queue after an E return."""
    from scripts.run_handoff_index_archive_queue import lock_owner_pid
    eligible = None
    for path in (Path('/var/lib/stockagent/backup-stream/cycle.lock'),
                 Path('/var/lib/stockagent/lakehouse-control/source-replication-owner.lock')):
        try:
            with retire_staged_cold_objects._existing_lock(path):
                pass
        except (OSError, SnapshotError):
            pid = lock_owner_pid(path)
            if (path.name == 'source-replication-owner.lock' and pid is not None
                    and _capacity_encoder_can_yield(pid)):
                continue
            if pid is None or (pid != eligible and not _E_return_can_yield_for_D_space(pid)):
                return True
            eligible = pid
    return False


def _capacity_encoder_can_yield(pid, *, proc=Path('/proc')):
    try:
        groups = (proc/str(pid)/'cgroup').read_text().splitlines()
    except OSError:
        return False
    return '0::/system.slice/stockagent-cold-tiers.service' in groups


def _last_external_owner_contention(root):
    path = Path(root)/'retirement-queue-status.json'
    try:
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 4*1024*1024:
            return False
        status = json.loads(path.read_bytes())
        attempt = status.get('last_attempt')
        return (status.get('contract') == 'stockagent.source_local_repack_queue.v1.retirement-status'
                and isinstance(attempt, dict) and attempt.get('state') == 'waiting_retry'
                and attempt.get('reason') in {'retirement_source_replication_busy', 'retirement_backup_cycle_busy'})
    except (OSError, ValueError, TypeError, AttributeError):
        return False


def run_batch(root, *, run=run_one_retirement, monotonic=time.monotonic,
              priority_pending=_priority_handoff_pending, publication_busy=None, sleep=time.sleep,
              max_attempts=16, max_seconds=180):
    """Reuse the existing owner and per-item admission without an idle minute per item."""
    start = monotonic()
    attempted = 0
    while attempted < max_attempts and (not attempted or monotonic()-start < max_seconds):
        if priority_pending(root):
            break
        if not run(root):
            break
        attempted += 1
        if _last_external_owner_contention(root):
            # Every candidate needs that same external owner. One observed
            # failure is sufficient until the next timer, and does not block
            # independent E builds or D publishers for a fruitless batch.
            break
        if publication_busy is not None and _last_publication_contention(root):
            # All retirements need this same lock. Give its actual owner a
            # short chance to finish instead of spawning many identical failed
            # children. No lock is retained; each child still reacquires it.
            for _ in range(5):
                if priority_pending(root) or monotonic()-start >= max_seconds:
                    return attempted
                if not publication_busy():
                    break
                sleep(1)
            else:
                break
    return attempted


def _retirement_work_pending(root, *, now=time.time, fixed_only=False, domain=None):
    """Only reserve a turn for a recent queue with actionable candidates."""
    path = Path(root)/'retirement-queue-status.json'
    try:
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 4*1024*1024:
            return False
        value = json.loads(path.read_bytes())
        observed, rows = value.get('observed_at_epoch'), value.get('entries')
        if (value.get('contract') != 'stockagent.source_local_repack_queue.v1.retirement-status'
                or type(observed) not in (int, float) or not -5 <= now()-observed <= 180
                or not isinstance(rows, list) or len(rows) > 4096):
            return False
        return any(isinstance(row, dict)
            and (not fixed_only or row.get('mode') in {'latest', 'dedup', 'semantic', 'direct'})
            and (domain is None or _retirement_publication_scopes(row) == {domain})
            and (row.get('state') == 'waiting'
            or row.get('state') == 'waiting_retry' and row.get('reason') == 'd_e_owner_busy'
            and type(row.get('retry_after_epoch')) in (int, float)
            and row['retry_after_epoch'] <= now()+60) for row in rows)
    except (OSError, ValueError, TypeError, AttributeError):
        return False


class _HistoryTurn:
    """Lend the scheduling slot once, without cancelling the comparison."""
    def __init__(self, cold, versions):
        self.cold = Path(cold)
        self.versions = Path(versions)
        self.released = False
        self.offer = None
        self.report = None

    def heartbeat(self):
        if self.released or self.offer is None:
            return
        with ExitStack() as held:
            try:
                if not _ready_native_D_turn(self.cold, time.time(), self.versions, after_census=True):
                    return
                private = self.cold/'.local-state/private-history/.local-state/locks'
                if private.resolve(strict=True) != private:
                    return
                # This existing exclusive inode is required by the private child
                # for the initial census and every removal. Skip a busy boundary.
                held.enter_context(retire_staged_cold_objects._existing_lock(
                    private/'publish-retention-global.lock'))
            except (OSError, ValueError, OverflowError, SnapshotError):
                return
            self.released = True
            self.offer()
        self.report('released')


def run_pressure_turn(root, cold, workspace, *, run=run_batch, busy=None, other_busy=None, guard=lambda: None,
                      monotonic=time.monotonic, sleep=time.sleep, free_bytes=None, wait_seconds=600,
                      observe=lambda _state: None, history_turn=None):
    """Give ready retirement a bounded turn after current D owners finish.

    This only coordinates scheduling. Every child still independently obtains
    its original publication locks and checks pins, references and identities.
    A sole E recovery and a higher-priority handoff always get precedence.
    """
    free = shutil.disk_usage(cold).free if free_bytes is None else free_bytes
    if type(free) is not int or free < 0 or type(wait_seconds) not in (int, float) or wait_seconds < 0:
        raise ValueError('invalid retirement turn capacity or wait')
    other_busy = _other_retirement_owner_busy if other_busy is None else other_busy
    # E-only recovery must not wait for a reserved retirement turn. It can
    # nevertheless hold the common publication lock for minutes while it
    # streams back to D; keep the ordinary bounded contention probe active
    # on this path as well so one timer does not launch 16 doomed children.
    probe = busy if busy is not None else lambda: _ready_publication_domains_busy(root, Path(cold))
    # Shared metadata readers and publishers can starve an exclusive retirement
    # owner even with ample capacity. Reuse the original fair turn after an
    # actual common-owner failure; fresh actionable work is still required.
    needs_turn = free < retirement_turn.PRESSURE_BYTES or _last_publication_contention(root)
    if (not needs_turn or not _retirement_work_pending(root)
            or staged_head_capacity_relief.E_only_pending_generations(workspace) or other_busy()):
        return run(root, publication_busy=probe)
    # Once retirement can actually start it keeps its normal owner locks.
    # Waiting for another owner cannot reclaim bytes. Release the idle
    # reservation before a prepared writer loses its publication turn, also
    # under D pressure. The original timer will offer retirement another turn.
    wait_seconds = min(wait_seconds, 45 if free >= retirement_turn.PRESSURE_BYTES
                       else retirement_turn.WRITER_WAIT_SECONDS - 60)
    independent = ({domain for domain in ('public', 'private')
                    if _retirement_work_pending(root, domain=domain)} if busy is None else set())

    def independent_ready():
        if not independent:
            return False
        public_busy = _publication_owner_busy(cold)
        private_busy = _publication_owner_busy(Path(cold)/'.local-state/private-history')
        return public_busy != private_busy and ('private' if public_busy else 'public') in independent

    if independent_ready():
        return run(root, publication_busy=probe)
    def report(state):
        try:
            observe(state)
        except (OSError, ValueError, TypeError, SnapshotError):
            pass  # Observability cannot authorize or stop the canonical owner.
    try:
        with ExitStack() as reservation:
            reservation.enter_context(retirement_turn.reservation(root))
            start = monotonic()
            next_scope_check = start + 5
            priority_checks = 0
            priority_pending = False
            def higher_priority(*, force=False):
                nonlocal priority_checks, priority_pending
                priority_checks += 1
                if force or priority_checks == 1 or priority_checks % 5 == 0:
                    priority_pending = _priority_handoff_pending(root)
                return priority_pending
            try:
                while True:
                    guard()
                    if higher_priority():
                        return 0
                    owner = ExitStack()
                    try:
                        owner.enter_context(retirement_turn.turn(root, retirement=True))
                    except packed_snapshots.PackedPublicationBusy:
                        owner.close()
                        report('waiting_writer')
                        now = monotonic()
                        if now >= next_scope_check:
                            if independent_ready():
                                break
                            next_scope_check = now + 5
                        if now-start >= wait_seconds:
                            return 0
                        sleep(1)
                        continue
                    with owner:
                        while probe() and monotonic()-start < wait_seconds:
                            report('waiting_writer')
                            guard()
                            if higher_priority():
                                return 0
                            now = monotonic()
                            if now >= next_scope_check:
                                if independent_ready():
                                    break
                                next_scope_check = now + 5
                            sleep(1)
                        else:
                            guard()
                            if probe() or higher_priority(force=True):
                                return 0
                            report('retiring')
                            if history_turn is None:
                                return run(root, publication_busy=probe)

                            # Only drop the two fairness locks. The child
                            # keeps its queue owner, deadline, comparisons,
                            # publication checks and original final locks.
                            def offer():
                                owner.close()
                                reservation.close()

                            history_turn.offer = offer
                            history_turn.report = report
                            try:
                                return run(root, publication_busy=probe)
                            finally:
                                history_turn.offer = None
                                history_turn.report = None
                        break
            finally:
                if history_turn is None or not history_turn.released:
                    report('released')
    except packed_snapshots.PackedPublicationBusy:
        return 0
    # End the reservation before letting the independent queue run. Its own
    # authority probes decide whether the observed opening is still usable.
    return run(root, publication_busy=probe)


def _ready_public_rows(root, mode, *, now=None):
    """Avoid pre-scanning items the same queue cannot yet execute."""
    now = time.time() if now is None else now
    prior = {}
    path = Path(root)/'retirement-queue-status.json'
    try:
        if not path.is_symlink() and path.is_file() and path.stat().st_size <= 4*1024*1024:
            value = json.loads(path.read_bytes())
            entries = value.get('entries') if isinstance(value, dict) else None
            if (isinstance(value, dict)
                    and value.get('contract') == 'stockagent.source_local_repack_queue.v1.retirement-status'
                    and isinstance(entries, list) and len(entries) <= 4096):
                prior = {(item.get('dataset'), item.get('old_manifest_sha256'), item.get('mode', 'direct')): item
                         for item in entries if isinstance(item, dict)
                         and isinstance(item.get('dataset'), str)
                         and isinstance(item.get('old_manifest_sha256'), str)
                         and isinstance(item.get('mode', 'direct'), str)}
    except (OSError, ValueError, TypeError):
        pass  # A missing or invalid hint never suppresses the real queue.
    candidates = discover_pending_retirements(root)
    return [row for row in candidates
            if row['mode'] == mode and row.get('private') is not True
            and not retirement_cooldown_active(prior.get((row['dataset'], row['old_manifest_sha256'],
                                                           row['mode']), {}), now)][:64]


def _ready_public_direct_rows(root, *, now=None):
    return _ready_public_rows(root, 'direct', now=now)


def prefetch_positive_pins(root, workspace, *,
                           materialized=Path('/srv/stockagent-packed-materialized'),
                           retention_state=Path('/var/lib/stockagent-packed-retention'), now=time.time,
                           private_only=False):
    """Check ready and previously pinned exact releases once per batch.

    A positive can only defer its exact candidate for a short retry. A missing,
    invalid, changed or unobservable hint falls back to the canonical child;
    it never proves that a release is unpinned or authorizes an unlink.
    """
    root, workspace = Path(root).absolute(), Path(workspace).absolute()
    path = root/'retirement-queue-status.json'
    try:
        if (root != workspace/'migration/source-local-exact-repack'
                or root.is_symlink() or root.resolve(strict=True) != root
                or path.is_symlink() or not path.is_file() or path.stat().st_size > 4*1024*1024):
            return None
        index = os.environ.get(positive_hints.ENV)
        status_id = positive_hints.generation(path) if index else None
        prepared_ids = {}
        status = json.loads(path.read_bytes())
        entries = status.get('entries') if isinstance(status, dict) else None
        if (not isinstance(status, dict)
                or status.get('contract') != 'stockagent.source_local_repack_queue.v1.retirement-status'
                or not isinstance(entries, list) or len(entries) > 4096):
            return None
        observed = now()
        candidates = {}
        prepared_bytes = 0
        # A scope may reopen during the D census. A previous owner wait or
        # completed handoff can also wake a pin before its old retry clock.
        # Give currently runnable rows first use of the bounded metadata budget.
        direct = [row for row in entries if isinstance(row, dict) and row.get('mode') == 'direct'
                  and (not private_only or row.get('private') is True)
                  and (row.get('state') == 'waiting' or row.get('state') == 'waiting_retry'
                       and row.get('reason') in {'retirement_pinned', 'd_e_owner_busy'})]
        for row in sorted(direct, key=lambda item: retirement_cooldown_active(item, observed)):
            if len(candidates) >= MAX_PIN_PREFETCH_CANDIDATES:
                break
            try:
                if not isinstance(row.get('dataset'), str) or not isinstance(row.get('old_manifest_sha256'), str):
                    continue
                name = packed_snapshots.validate_slug(row.get('dataset'), 'dataset')
                digest = packed_snapshots._validate_hash(row.get('old_manifest_sha256'), 'old manifest SHA')
                stage = workspace/'migration/stream-source-repack-v1'/name/digest
                if stage.is_symlink() or stage.resolve(strict=True) != stage:
                    continue
                # A journal can represent a partial transaction requiring
                # reconciliation, even if a new pin was subsequently written.
                if os.path.lexists(stage/('private-D-retirement.json' if row.get('private') is True
                                          else 'retirement.json')):
                    continue
                prepared_path = stage/'prepared.json'
                if prepared_path.is_symlink() or not prepared_path.is_file():
                    continue
                size = prepared_path.stat().st_size
                if (size > MAX_PIN_PREFETCH_SINGLE_PREPARED_BYTES
                        or prepared_bytes+size > MAX_PIN_PREFETCH_PREPARED_BYTES):
                    continue
                prepared_bytes += size
                if index:
                    if type(row.get('private', False)) is not bool or positive_hints._pending(stage):
                        continue
                    stamp = positive_hints.generation(prepared_path)
                prepared = stream_repack._prepared_metadata(stage, name, digest)
                if not isinstance(prepared.get('old_snapshot_id'), str):
                    continue
                snapshot_id = packed_snapshots.validate_slug(prepared.get('old_snapshot_id'), 'old snapshot')
                key = (name, digest, row.get('private') is True)
                if index:
                    if (name != row['dataset'] or digest != row['old_manifest_sha256']
                            or snapshot_id != prepared['old_snapshot_id']
                            or stamp != positive_hints.generation(prepared_path)):
                        continue
                    prepared_ids[key] = stamp
                candidates[key] = snapshot_id
            except (OSError, ValueError, KeyError, TypeError, SnapshotError):
                continue
        if len(candidates) < 2:
            return None  # One child cannot amortize a separate pin census.
        if index:
            hints = positive_hints.observe(
                candidates, prepared_ids, index=index, workspace=workspace,
                materialized=Path(materialized), retention=Path(retention_state), now=now,
                max_age=PIN_HINT_MAX_AGE_SECONDS)
            if positive_hints.generation(path) != status_id:
                return None
            if hints:
                return hints
        protected, _, _ = packed_retention._local_protected_snapshot_ids(
            Path(materialized), set(candidates.values()),
            research_pin_root=Path(retention_state)/'research-pins',
            research_pin_marker=Path(retention_state)/packed_retention.RESEARCH_PIN_MARKER)
        return {'observed_at_epoch': now(),
                'keys': frozenset((name, digest) for (name, digest, private), snapshot in candidates.items()
                                  if not private and snapshot in protected),
                'private_keys': frozenset((name, digest) for (name, digest, private), snapshot in candidates.items()
                                          if private and snapshot in protected)}
    except (OSError, ValueError, KeyError, TypeError, SnapshotError):
        return None


def _batch_pin_reader(root, workspace):
    """Share one bounded positive census until it expires or a scope opens."""
    observed, coverage, hints = None, set(), None

    def read(busy):
        nonlocal observed, coverage, hints
        scopes = {'public', 'private'} - busy
        if not scopes:
            return None
        if (observed is None or not scopes <= coverage
                or not 0 <= time.monotonic() - observed <= PIN_HINT_MAX_AGE_SECONDS):
            observed = time.monotonic()
            if 'public' in scopes:
                hints = prefetch_positive_pins(root, workspace)
                coverage = {'public', 'private'}
            else:
                hints = prefetch_positive_pins(root, workspace, private_only=True)
                coverage = {'private'}
        if hints and '_recheck_positive_controls' in hints:
            # Check both retirement journals and the exact prepared and pin
            # generations on reuse. Never give an old observation a new time.
            narrowed = hints['_recheck_positive_controls']()
            if narrowed and 'public' in busy:
                narrowed['keys'] = frozenset()
            if narrowed and 'private' in busy:
                narrowed['private_keys'] = frozenset()
            return narrowed
        return hints

    return read


def _history_lookahead_groups(paths, protected, load_refs, *, max_versions=32):
    """Predict bounded graph targets; a cache miss always falls back to the owner.

    Match the history owner's batch and positive-witness selection. This is
    merely a hint for a generation-bound catalog scan, never deletion proof.
    A changed pin, head or manifest can only cause the real owner to miss the
    hint and run its normal complete scan and final locked checks.
    """
    remaining = iter(path for path in paths if path.stem not in protected)
    groups, selected, pending = [], 0, None
    while selected < max_versions:
        candidates, targets, occurrences = [], set(), 0
        while selected < max_versions:
            path = pending or next(remaining, None)
            pending = None
            if path is None:
                break
            refs, count = load_refs(path)
            if candidates and occurrences + count > superseded_repack_history.MAX_REFERENCE_OCCURRENCES:
                pending = path
                break
            candidates.append(path)
            targets.update(refs)
            occurrences += count
            selected += 1
            if len(candidates) >= superseded_repack_history.MAX_VERSIONS:
                break
        if not candidates:
            break
        excluded, witnessed, witnesses, inspected = set(candidates), set(), 0, 0
        for path in paths:
            if path in excluded:
                continue
            inspected += 1
            if inspected > superseded_repack_history.MAX_WITNESS_CANDIDATES:
                break
            refs, _ = load_refs(path)
            covered = (targets-witnessed) & refs
            if covered:
                witnesses += 1
                witnessed.update(covered)
                if len(witnessed) == len(targets) or witnesses >= superseded_repack_history.MAX_WITNESS_MANIFESTS:
                    break
        groups.append(targets-witnessed)
        if pending is None and path is None:
            break
    return groups


def _history_may_need_catalog(cold, row):
    """Skip only cache preparation when a bounded name probe sees <=1 manifest.

    The child still takes its ordinary locks and diagnoses every state; this
    inexpensive hint never completes, skips or authorizes a retirement.
    """
    try:
        name = packed_snapshots.validate_slug(row['dataset'], 'dataset')
        directory = Path(cold)/'manifests'/name
        if directory.is_symlink() or not directory.is_dir():
            return False
        count = 0
        with os.scandir(directory) as entries:
            for entry in entries:
                if entry.name.endswith('.json'):
                    count += 1
                    if count > 1:
                        return True
    except (OSError, ValueError, KeyError, TypeError, SnapshotError):
        pass
    return False


def _history_prefetch_groups(root, workspace, cold, row, metadata, *,
                             materialized=Path('/srv/stockagent-packed-materialized'),
                             retention_state=Path('/var/lib/stockagent-packed-retention')):
    """Read a small upcoming window, with bounded source bytes and memory."""
    name, old = row['dataset'], row['old_manifest_sha256']
    stage = workspace/'migration/stream-source-repack-v1'/name/old
    if stage.is_symlink() or stage.resolve(strict=True) != stage:
        raise SnapshotError('history prefetch stage redirected')
    install = stage/'install.json'
    if install.is_symlink() or not install.is_file() or install.stat().st_size > 128*1024:
        raise SnapshotError('history prefetch install unavailable')
    install_data = json.loads(install.read_bytes())
    new_sha = packed_snapshots._validate_hash(install_data.get('new_manifest_sha256'), 'new manifest SHA')
    receipt_path = root/name/(new_sha+'.json')
    if receipt_path.is_symlink() or not receipt_path.is_file() or receipt_path.stat().st_size > 1024*1024:
        raise SnapshotError('history prefetch receipt unavailable')
    receipt = json.loads(receipt_path.read_bytes())
    if (receipt.get('contract') != 'stockagent.source_local_exact_repack.v1'
            or receipt.get('dataset') != name or receipt.get('old_manifest_sha256') != old
            or receipt.get('new_manifest_sha256') != new_sha or receipt.get('old_release_removed') is not True):
        raise SnapshotError('history prefetch receipt identity differs')
    new_id = packed_snapshots.validate_slug(receipt.get('new_snapshot_id'), 'new snapshot')
    directory = cold/'manifests'/name
    if directory.is_symlink() or not directory.is_dir() or directory.resolve(strict=True) != directory:
        raise SnapshotError('history prefetch manifest namespace unavailable')
    paths = sorted(path for path in directory.glob('*.json') if path.stem != new_id)
    if len(paths) > 10000:
        raise SnapshotError('history prefetch exceeds manifest bound')
    known = {Path(relative).stem for relative in metadata} | {path.stem for path in paths} | {new_id}
    protected = (superseded_repack_history._protect(materialized, retention_state, known, cold=cold)
                 | superseded_repack_history._heads(cold, name) | {new_id})
    cache, read_bytes = {}, 0
    deadline = time.monotonic()+45
    def load_refs(path):
        nonlocal read_bytes
        if path not in cache:
            if len(cache) >= 48 or time.monotonic() >= deadline:
                raise SnapshotError('history prefetch bounded work exhausted')
            size = path.lstat().st_size
            if size <= 0 or size > 8*1024**2 or read_bytes+size > 128*1024**2:
                raise SnapshotError('history prefetch manifest bytes exceed bound')
            manifest = repack_retirement._read_manifest(cold, path.relative_to(cold).as_posix())
            refs = [manifest['archive']['inventory'], *manifest['archive']['objects']]
            cache[path] = ({item['relpath'] for item in refs}, len(refs))
            read_bytes += size
        return cache[path]
    return _history_lookahead_groups(paths, protected, load_refs)


def prepare_batch_reference_cache(root, workspace, cold, config, *,
                                  catalog=Path('/var/lib/stockagent/backup-stream/catalog.json'),
                                  observation=Path('/var/lib/stockagent/backup-stream/catalog-observation.json'),
                                  selected_history=None, positive_pin_hints=None):
    """Share one fixed catalog pass among ready public source retirements."""
    pending = [row for row in _ready_public_direct_rows(root)
               if not positive_pin_hint_applies(positive_pin_hints, row, time.time())]
    history = ([selected_history] if isinstance(selected_history, dict)
               and selected_history.get('mode') == 'history'
               and selected_history.get('private') is not True else [])
    if history and not _history_may_need_catalog(cold, history[0]):
        history = []
    if len(pending) < 2 and not history:
        return {'state': 'not_needed'}
    owner = os.open(root/'catalog-target-cache-owner.lock',
                    os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        try:
            fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {'state': 'builder_busy'}
        targets = set()
        covered = 0
        for row in pending:
            try:
                stage = workspace/'migration/stream-source-repack-v1'/row['dataset']/row['old_manifest_sha256']
                if stage.is_symlink() or stage.resolve(strict=True) != stage:
                    continue
                prepared = stream_repack._prepared_metadata(stage, row['dataset'], row['old_manifest_sha256'])
                fixed = packed_snapshots.resolve_packed_snapshot_id(cold, row['dataset'],
                    prepared['old_snapshot_id'], require_objects=False)
                if fixed.manifest_sha256 != row['old_manifest_sha256']:
                    continue
                # A foreign publisher's current head cannot be retired yet.
                # Do not repeatedly scan a multi-GiB catalog for those known
                # blockers; the child still checks again under its own lock.
                repack_retirement._require_not_current_head(cold, row['dataset'],
                    row['old_manifest_sha256'], prepared['old_snapshot_id'])
                targets.update(repack_retirement._refs(fixed.manifest))
                covered += 1
            except (OSError, ValueError, KeyError, TypeError, SnapshotError):
                continue  # The exact child owner still diagnoses this source.
        if covered < 2 and not history:
            return {'state': 'insufficient_candidates'}
        base = workspace/'migration/d-cold-object-staging-v1'
        if base.is_symlink() or base.resolve(strict=True) != base:
            raise SnapshotError('retirement catalog metadata root is redirected')
        metadata, _, identity = retire_staged_cold_objects.catalog_index(
            catalog, observation, set(), cache_path=base/'catalog-index-cache.json')
        generation = _private_catalog_generation(catalog)
        path = base/'catalog-target-reference-cache-v1.json'
        groups = []
        if history:
            try:
                groups = _history_prefetch_groups(root, workspace, cold, history[0], metadata)
                print({'history_prefetch': 'observed', 'dataset': history[0]['dataset'],
                       'groups': len(groups), 'immediate_targets': len(groups[0]) if groups else 0},
                      flush=True)
            except (OSError, ValueError, TypeError, KeyError, SnapshotError) as error:
                # Keep the type observable while the normal owner continues;
                # do not expose private paths from the exception text.
                print({'history_prefetch': 'fallback', 'error_type': type(error).__name__}, flush=True)
        if covered < 2 and len(groups) < 2:
            # A single imminent scan cannot amortize its own preparation and
            # must not evict a useful multi-batch target cache from E.
            return {'state': 'not_needed'}
        immediate = targets | (groups[0] if groups else set())
        if not immediate and not groups:
            return {'state': 'insufficient_candidates'}
        cached = repack_retirement.cached_catalog_references(path, catalog, metadata, immediate, generation, identity)
        if cached is not None:
            result = {'state': 'reused', 'candidate_count': covered, 'targets': len(immediate)}
            if history:
                result['history_groups'] = len(groups)
            return result
        for group in groups:
            if len(targets | group) > 100000:
                break
            targets.update(group)
        if not targets or len(targets) > 100000:
            return {'state': 'insufficient_candidates'}
        workspace_volume.admit(2*repack_retirement.MAX_TARGET_CACHE_BYTES, c=config, migration=True)
        result = repack_retirement.build_catalog_reference_cache(
            catalog, cold, metadata, targets, generation, identity, path)
        result = {'state': 'built', 'candidate_count': covered, **result}
        if history:
            result['history_groups'] = len(groups)
        return result
    finally:
        os.close(owner)


@retirement_receipt_turn()
def main():
    config = workspace_volume.configuration()
    workspace_volume.check(c=config)
    root = workspace_volume.path('migration', create=True)/'source-local-exact-repack'
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    if Path(config['cold_root'])==Path('/srv/stockagent-packed'):
        from stockagent.data_sync import frozen_sqlite_retirement as frozen
        try:
            frozen.reconcile(Path(config['cold_root'])/'.local-state/private-history')
        except (OSError,ValueError,KeyError,SnapshotError) as error:
            print('Fixed SQLite reachability pending: '+str(error)[:180],file=sys.stderr)
    if _priority_handoff_pending(root):
        print({'state': 'yielding_to_sealed_handoff', 'retirement_attempts': 0}, flush=True)
        return
    # A public writer rules out public catalog work, but private candidates
    # can still share their own early protection census.
    cold = Path(config['cold_root'])
    def publication_scopes():
        return {scope for scope, authority in (('public', cold), ('private', cold/'.local-state/private-history'))
                if _publication_owner_busy(authority)}

    read_pins = _batch_pin_reader(root, Path(config['mount_point']))
    busy = publication_scopes()
    pin_hints = read_pins(busy)
    if 'public' in busy:
        cache = {'state': 'deferred_public_owner_busy'}
    else:
        try:
            cache = prepare_batch_reference_cache(root, Path(config['mount_point']),
                                                  Path(config['cold_root']), config,
                                                  positive_pin_hints=pin_hints)
        except (OSError, ValueError, KeyError, TypeError, SnapshotError) as error:
            # The existing full reference scan remains the authority on cache
            # failure; one optimization must never prevent ordinary retirement.
            cache = {'state': 'fallback_full_scan', 'error_type': type(error).__name__}
    print({'catalog_reference_cache': cache,
           'pinned_direct_candidates': sum(len((pin_hints or {}).get(key, ()))
                                           for key in ('keys', 'private_keys'))}, flush=True)
    def prepare_selected_history(row):
        # The retirement owner has already picked the exact ready generation;
        # queue order and round-robin cursor need not be guessed in advance.
        if row.get('mode') != 'history' or row.get('private') is True:
            return
        try:
            result = prepare_batch_reference_cache(root, Path(config['mount_point']),
                Path(config['cold_root']), config, selected_history=row, positive_pin_hints=pin_hints)
        except (OSError, ValueError, KeyError, TypeError, SnapshotError) as error:
            result = {'state': 'fallback_full_scan', 'error_type': type(error).__name__}
        if result.get('state') != 'not_needed':
            print({'catalog_reference_cache_selected_history': result, 'dataset': row['dataset']}, flush=True)
    ordinary_attempted = False
    # A newly reserved contention turn is for the waiting fixed retirements.
    # Preparing an unrelated million-path ordinary index here would keep new
    # installers outside the turn for its entire build. Leave that original
    # owner for the next uncontended invocation instead.
    ordinary_deferred = (_last_publication_contention(root)
                         or _publication_owner_busy(Path(config['cold_root'])))
    if not ordinary_deferred and _retirement_work_pending(root, fixed_only=True):
        from stockagent.data_sync import packed_archive_headroom as reclaim, packed_object_placement as placement
        policy = placement.load_policy()
        if policy is not None and (policy['workspace_root'], policy['cold_root']) == (
                config['mount_point'], config['cold_root']):
            request = reclaim.workspace_request(policy)
            if request is not None and not reclaim.D_returns_drained(policy, request, now=time.time()):
                E_available = shutil.disk_usage(policy['workspace_root']).free
                D_available = shutil.disk_usage(policy['cold_root']).free
                ordinary_deferred = E_available + reclaim.D_return_budget(D_available) < request['available_bytes']
    # Nothing is persisted or carried into another timer invocation.
    batch_heads = {}
    history_turn = _HistoryTurn(cold, Path('/var/lib/stockagent/lakehouse-control/dataset-versions'))

    def run_selected(_root):
        nonlocal ordinary_attempted
        from stockagent.data_sync.ordinary_archive import step as ordinary_archive_step
        if not ordinary_attempted:
            # One ordinary inventory may contain millions of paths. Do not
            # scan sixteen different roots while holding a single fair turn;
            # subsequent calls retain the original bounded repack retirements.
            ordinary_attempted = True
            ordinary = (None if ordinary_deferred else
                        ordinary_archive_step(Path(__file__).resolve().parents[1], guard=guard.check))
            if ordinary:
                return True
        return run_one_retirement(_root, on_selected=prepare_selected_history, positive_pin_hints=pin_hints,
                                  observe_publication_scopes=publication_scopes, batch_heads=batch_heads,
                                  refresh_positive_pins=read_pins, private_history_heartbeat=history_turn.heartbeat)
    from scripts.run_bounded_storage_maintenance import TradingPriorityGuard
    from stockagent.data_sync.dataset_migration import migration_process_identity
    guard = TradingPriorityGuard()
    try:
        identity = migration_process_identity()
    except (OSError, ValueError, IndexError):
        identity = None  # A missing display identity must not stop retirement.
    last_observation = {'state': None, 'at': 0.0}
    def observe_turn(state):
        if identity is None:
            return
        now = time.monotonic()
        if state == last_observation['state'] and now-last_observation['at'] < 20:
            return
        workspace_volume.check(c=config)
        atomic_write_json(root/'retirement-turn-observation.json', {
            'contract': 'stockagent.source_local_retirement_turn_observation.v1',
            'state': state, 'observed_at_epoch': time.time(), 'owner_identity': identity,
            'completion_proved': False}, durable=False)
        last_observation.update(state=state, at=now)
    print({'retirement_attempts': run_pressure_turn(root, Path(config['cold_root']),
          Path(config['mount_point']), guard=guard.check, observe=observe_turn, history_turn=history_turn,
          run=lambda path, publication_busy: run_batch(path, run=run_selected,
                                                       priority_pending=lambda p: history_turn.released or _priority_handoff_pending(p),
                                                       publication_busy=publication_busy))}, flush=True)


if __name__ == '__main__':
    try:
        main()
    except (OSError, ValueError, SnapshotError) as error:
        print(f'{type(error).__name__}: {error}', file=sys.stderr)
        raise SystemExit(1)
