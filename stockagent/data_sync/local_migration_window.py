"""Penguin's durable migration schedule, separate from storage admission."""
from __future__ import annotations

import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import stat
import time


STATE = Path('/var/lib/stockagent/ordinary-archive')
VERSION_STATE = Path('/var/lib/stockagent/lakehouse-control/dataset-versions')
REQUEST = 'continuous-migration.json'
STATUS = 'continuous-migration-status.json'
CONTRACT = 'stockagent.local_migration_window.v1'
RESTORE_WAIVER = 'continuous-migration-restore-waiver.json'
WAIVER_CONTRACT = CONTRACT + '.restore_waiver'
COMMITTED_STATES = frozenset({'verified', 'migration_committed'})
# Existing local migration owners. Acquisition, live trading and off-host
# backup units continue to use their respective clocks.
UNITS = frozenset({
    'stockagent-d-cold-e-handoff.service', 'stockagent-dedup-candidate.service',
    'stockagent-fred-exact-pin-recovery.service', 'stockagent-handoff-index-archive.service',
    'stockagent-handoff-index-coverage.service', 'stockagent-handoff-index-d.service',
    'stockagent-handoff-index-integration.service', 'stockagent-handoff-index-prepack.service',
    'stockagent-handoff-private-d.service', 'stockagent-handoff-private-retirement.service',
    'stockagent-handoff-source-repack.service', 'stockagent-offline-repair-c-handoff.service',
    'stockagent-offline-repair-e-archive.service', 'stockagent-offline-replay-pair-migration.service',
    'stockagent-packed-object-placement.service', 'stockagent-prepared-stream-install.service',
    'stockagent-private-subset-reuse.service', 'stockagent-source-local-repack.service',
    'stockagent-source-local-retirement.service', 'stockagent-staged-cold-attribution.service',
    'stockagent-v3-reader-activation.service',
})
LANES = ('catalog', 'D_residency', 'repacking', 'old_generations', 'C_retirement', 'daily_baseline')


def _private_document(path, *, limit=8192):
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK)
        with os.fdopen(fd, 'rb') as stream:
            info = os.fstat(stream.fileno())
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_nlink != 1
                    or stat.S_IMODE(info.st_mode) != 0o600 or not 0 < info.st_size <= limit):
                return {}, None
            raw = stream.read(limit + 1)
        value = json.loads(raw) if len(raw) == info.st_size else None
        return (value, hashlib.sha256(raw).hexdigest()) if isinstance(value, dict) else ({}, None)
    except (OSError, ValueError, TypeError):
        return {}, None


def policy(state=None):
    """Read a root-owned authorization and its acceptance, surviving reboot."""
    state = STATE if state is None else Path(state)
    if state.resolve() != state:
        return {'mode':'scheduled'}
    request, identity = _private_document(state/REQUEST)
    started = request.get('requested_at_epoch')
    if (request.get('contract') != CONTRACT or request.get('mode') != 'continuous'
            or type(started) not in (int, float) or not math.isfinite(started) or not 0 < started <= time.time()+120):
        return {'mode':'scheduled'}
    status, _ = _private_document(state/STATUS)
    if status.get('contract') != CONTRACT or status.get('request_sha256') != identity:
        status = {}
    observed = status.get('observed_at_epoch')
    lanes = status.get('pending', {})
    if not isinstance(lanes, dict) or set(lanes) != set(LANES):
        lanes = {lane:None for lane in LANES}
    complete = (status.get('state') == 'accepted' and type(observed) in (int,float)
                and math.isfinite(observed) and started <= observed <= time.time()+120
                and all(type(count) is int and count == 0 for count in lanes.values()))
    return {'mode':'incremental_only' if complete else 'continuous', 'request_sha256':identity,
            'requested_at_epoch':started, 'observed_at_epoch':observed, 'pending':lanes,
            **({'drive_return_only':True,'drive_pending_returns':status.get('drive_pending_returns'),
                'carrier_pending_returns':status.get('carrier_pending_returns')}
               if status.get('state') == 'finishing_D_returns' else {})}


def active() -> bool:
    return policy()['mode'] == 'continuous'


def restore_waiver(state=None):
    """A separate control keeps the original request and its journals stable."""
    state = STATE if state is None else Path(state)
    current = policy(state)
    if current['mode'] != 'continuous':
        return None
    waiver, _ = _private_document(state/RESTORE_WAIVER)
    if (waiver.get('contract') == WAIVER_CONTRACT
            and waiver.get('request_sha256') == current['request_sha256']
            and waiver.get('defer_independent_restore') is True):
        return current['request_sha256']
    return None


def enrolled_unit() -> str | None:
    """Scope shared ExecCondition calls by the actual systemd process group."""
    try:
        groups = Path('/proc/self/cgroup').read_text().splitlines()
    except OSError:
        return None
    for row in groups:
        fields = row.split(':', 2)
        if len(fields) != 3:
            continue
        unit = next((unit for unit in fields[2].split('/') if unit in UNITS), None)
        if unit is not None:
            return unit
    return None


def _observed_entries(value, contract, now, *, freshness=900):
    stamp, entries = value.get('observed_at_epoch'), value.get('entries')
    if (value.get('contract') == contract and type(stamp) in (float,int) and -120 <= now-stamp <= freshness
            and isinstance(entries, list) and len(entries) <= 4096 and all(isinstance(row, dict) for row in entries)):
        return entries
    return None


def _original_accounted_for(workspace, row):
    """Recognise terminal owner receipts which have no further retirement row."""
    from stockagent.data_sync import repack_retirement, retained_source_layout, stream_repack
    from stockagent.data_sync.desync_snapshots import SnapshotError
    from stockagent.data_sync.packed_object_placement import regular_document

    if row.get('state') != 'published':
        return False
    name, old = row['dataset'], row['expected_manifest_sha256']
    try:
        history = row.get('historical_snapshot_id')
        if not history:
            if retained_source_layout.SCOPES.get(name) != row.get('origin'):
                return False
            receipt = retained_source_layout.completion(workspace, name, old)
            return (receipt is not None and receipt.get('old_release_removed') is False
                    and type(receipt.get('new_D_payload_bytes')) is int and receipt['new_D_payload_bytes'] == 0)
        stage = retained_source_layout.stage_path(workspace, name, old)
        path = stage/'retirement.json'
        if path.resolve(strict=True) != path:
            return False
        journal = repack_retirement.load_journal(path)
        plan = journal['plan']
        new = journal['new_manifest_sha256']
        if (journal.get('contract') != repack_retirement.CONTRACT or journal.get('state') != 'completed'
                or journal.get('dataset') != name or journal.get('old_manifest_sha256') != old
                or not re.fullmatch('[a-f0-9]{64}', new) or old == new
                or plan.get('old_snapshot_id') != history or stream_repack._identity(plan) != journal.get('plan_sha256')
                or journal.get('removed') != [item['relative'] for item in plan['items']]):
            return False
        publication = regular_document(workspace/'migration/source-local-exact-repack'/name/(new+'.json'))
        protection = publication['historical_protection']
        return (publication.get('contract') == 'stockagent.source_local_exact_repack.v1'
                and publication.get('state') == 'historical_D_version_committed_from_exact_E_source'
                and publication.get('dataset') == name and publication.get('old_manifest_sha256') == old
                and publication.get('new_manifest_sha256') == new and publication.get('old_release_removed') is True
                and publication.get('moving_head_updated') is False and protection.get('moving_head_updated') is False
                and protection.get('contract') == 'stockagent.historical_source_repack.v1'
                and protection.get('manifest_sha256') == new
                and protection.get('snapshot_id') == publication['new_snapshot_id'] == plan['new_snapshot_id'])
    except (OSError, ValueError, TypeError, KeyError, AttributeError, SnapshotError):
        return False


def _receipt_document(path, limit=4*1024**2):
    from stockagent.data_sync.desync_snapshots import SnapshotError
    from stockagent.data_sync.packed_object_placement import regular_document

    try:
        return regular_document(path, limit=limit)
    except (OSError, ValueError, SnapshotError):
        return {}


def catalog_baseline_coverage(operation, datasets):
    """Fixed current releases and accepted predecessors still being refreshed, counted once per source."""
    from stockagent.data_sync.archive_schedule import MIGRATION_COMMIT_CONTRACT, refresh_previous_record

    def catalog_committed(name, row, *, receipt=None):
        if (not isinstance(row, dict) or row.get('state') not in COMMITTED_STATES
                or not isinstance(row.get('snapshot_id'), str)
                or not re.fullmatch('[a-f0-9]{64}', str(row.get('manifest_sha256')))):
            return False
        if row['state'] == 'verified':
            return True
        receipt_path = Path(str(row.get('migration_commit_receipt', '')))
        if not receipt_path.is_relative_to(operation) or receipt_path.resolve() != receipt_path:
            return False
        if receipt is None:
            receipt = _receipt_document(receipt_path)
        return (receipt.get('contract') == MIGRATION_COMMIT_CONTRACT and receipt.get('dataset') == name
                and receipt.get('manifest_sha256') == row['manifest_sha256']
                and receipt.get('snapshot_id') == row['snapshot_id']
                and receipt.get('encoded_members_present_at_expected_size') is True
                and receipt.get('full_original_file_reconstruction_verified') is False)

    def daily_baseline_committed(name, row):
        if not isinstance(row, dict):
            return False
        record = refresh_previous_record(operation, name, row)
        if record is None:
            return False
        path, previous = record
        accepted = None
        if previous.get('state') == 'recovery_deferred_user_migration':
            receipt_path = path.with_suffix('.migration-commit.json')
            accepted = _receipt_document(receipt_path)
            proof = accepted.get('refresh_predecessor')
            if (isinstance(proof, dict) and proof.get('contract') in {
                    'stockagent.refresh_exact_repack_binding.v1',
                    'stockagent.refresh_exact_repack_chain_binding.v1'}
                    and proof.get('previous_snapshot_id') == previous.get('snapshot_id')
                    and proof.get('previous_manifest_sha256') == previous.get('manifest_sha256')
                    and proof.get('snapshot_id') == accepted.get('snapshot_id')
                    and proof.get('manifest_sha256') == accepted.get('manifest_sha256')):
                previous = {**previous, 'snapshot_id':proof['snapshot_id'],
                            'manifest_sha256':proof['manifest_sha256']}
            previous = {**previous, 'state':'migration_committed',
                        'migration_commit_receipt':str(receipt_path)}
        return catalog_committed(name, previous, receipt=accepted)

    current = {name for name, row in datasets.items() if catalog_committed(name, row)}
    daily = {name for name in datasets.keys() - current if daily_baseline_committed(name, datasets[name])}
    return current, daily


_US = 'us-shioaji-history'
_US_INDEX = Path('/root/.local/share/stockagent/architecture-migration-20261212/positive-references-143/positive.sqlite')
_US_MATERIAL = Path('/srv/stockagent-packed-materialized')
_US_RETENTION = Path('/var/lib/stockagent-packed-retention/research-pins')
_US_DRIVE = Path('/var/lib/stockagent/drive-migration/daily-index/current.json')


def _catalog_key(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def _policy_only_us(repo, now):
    from datetime import datetime

    item, _ = _private_document(repo/'artifacts/data_repair/shioaji_us_history/scheduler.json')
    proof = item.get('provenance') or {}
    observed = datetime.fromisoformat(item['observed_at_utc'])
    return (observed.tzinfo is not None and -120 <= now-observed.timestamp() <= 7200
            and item.get('source') == 'shioaji_us_equity_all_sessions_v1'
            and item.get('scheduler') == 'stockagent-shioaji-us-history.timer'
            and item.get('state') == 'deferred' and item.get('reason') == 'production_route_not_authorized'
            and item['next_eligible_timer_at_utc'] is None
            and type(item['provider_calls']) is int and not item['provider_calls']
            and item.get('market_data_response_verified') is False
            and proof.get('stage') == 'route_admission' and proof['environment'] is None
            and proof['simulation'] is None and proof.get('login_attempted') is False
            and proof.get('query_attempted') is False)


def _us_control_marker(path):
    info = path.lstat()
    if path.resolve(strict=True) != path or info.st_uid != 0 or info.st_mode & 0o022:
        raise ValueError('untrusted control')
    return [info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns, info.st_size]


def _us_references_clear(repo, now):
    """Classify a scheduling gap only. An empty reference lookup never authorizes retirement."""
    from contextlib import closing

    path = _US_INDEX
    folder = repo/'artifacts/operations/architecture-migration-20261212/one-cut'
    report, _ = _private_document(folder/'single-ops-143/status.json', limit=16384)
    if (report.get('contract') != 'stockagent.references.143' or report.get('failures') != {}
            or report.get('retirement_authority') is not False or report.get('production_cutover') is not False):
        return False

    def generation():
        if any(os.path.lexists(str(path)+suffix) for suffix in ('-wal', '-shm', '-journal')):
            raise ValueError('index transaction')
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError('indirect index')
        pins = [_us_control_marker(p) for p in (_US_MATERIAL/'.training-pins', _US_MATERIAL/'research-pins',
                                              _US_MATERIAL/'deployment_pins', _US_RETENTION)]
        return (_us_control_marker(path),
                _catalog_key([pins, _us_control_marker(folder/'single-edges-143/retention_adapter.py')]),
                _catalog_key(_us_control_marker(_US_DRIVE)))
    before = generation()
    if (report['feeds']['pins']['signal'] != before[1] or report['feeds']['drive']['signal'] != before[2]):
        return False
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro&immutable=1', uri=True, timeout=0)) as db:
        db.executescript('PRAGMA trusted_schema=OFF; PRAGMA query_only=ON;')
        if db.execute('PRAGMA application_id').fetchone() != (0x53415249,):
            return False
        for name in ('head','committed','pins','drive'):
            feed = report['feeds'][name]
            checkpoint = db.execute('SELECT token, descriptor_count, missing FROM checkpoints WHERE feed=?',
                                    (name,)).fetchone()
            if (not checkpoint or feed['feed'] != name or feed['retirement_authority'] is not False
                    or not -120 <= now - feed['observed_ns']/1e9 <= 7200
                    or (bytes.fromhex(feed['token']), feed['scopes'], feed['missing']) != checkpoint
                    or (name in ('pins','drive') and (checkpoint[2] or feed.get('gaps') != {}))
                    or not checkpoint[1] or checkpoint[1:] != db.execute(
                        'SELECT count(seen),count(*)-count(seen) FROM current WHERE feed=?', (name,)).fetchone()):
                return False
        # A pin, backup or consumer is a positive dependency. Demand exactly
        # the two known negative observations and keep both visible as gaps.
        needle = '/'+_US+'/'
        found = db.execute('SELECT c.feed,c.scope,c.last_good,f.quality,f.gaps,f.edge_count FROM current c '
                           'JOIN frames f ON f.id=c.seen AND f.scope=c.scope WHERE instr(c.scope,?)',
                           (needle,)).fetchall()
        expected = {'head': ('head/unknown/', 'no_head'), 'committed': ('commit/private/', 'no_committed_version')}
        if len(found) != 2 or {x[0] for x in found} != set(expected):
            return False
        for feed, scope, previous, quality, gaps, edges in found:
            prefix, gap = expected[feed]
            if (previous is not None or edges or quality != 'partial' or json.loads(gaps) != [gap]
                    or not re.fullmatch(prefix+_US+'/gap-[a-f0-9]{64}', scope)):
                return False
        if db.execute("SELECT 1 FROM frames WHERE instr(scope,?) AND (quality!='partial' OR edge_count!=0 "
                      "OR role NOT IN ('head','commit')) LIMIT 1", (needle,)).fetchone():
            return False
    return generation() == before


def _unissued_us(repo, operation, row, *, cold, now, plan_id):
    """Require the exact private source, no predecessor, and no actual local release."""
    source = repo/'data_us_shioaji/parts'
    pub = row.get('publication') or {}
    item = pub.get('source_status') or {}
    if (row.get('domain') != 'host_private' or row.get('state') != 'waiting_source_owner'
            or row.get('source') != str(source) or pub.get('state') != 'waiting_source_directory'
            or item.get('dataset') != _US or item.get('source') != str(source)
            or item.get('publish') is not False or item.get('source_exists') is not False
            or item.get('publish_ready') is not False or item.get('active_blockers') != []
            or item.get('latest_cold_freshness') is not None or item.get('source_freshness') is not None
            or set(row) - {'attempt_id','attempts','domain','owner_activity_id','publication',
                           'retry_at_unix','source','started_at_utc','state'}
            or not _policy_only_us(repo, now)):
        return False
    plan = _receipt_document(operation/'plan.json')
    actual = _receipt_document(repo/'configs/data_sync/packed_datasets.json')
    entries = [x for x in plan['catalog'] if x['dataset'] == _US]
    if (plan.get('contract') != 'all_catalog_incremental_migration_v1' or plan.get('plan_sha256') != plan_id
            or _catalog_key({'catalog':plan['catalog'], 'policy':plan['policy']}) != plan_id
            or len(entries) != 1 or [x for x in actual['datasets'] if x['dataset'] == _US] != entries
            or entries[0].get('publish') is not False or entries[0].get('source') != 'data_us_shioaji/parts'
            or entries[0].get('role') != 'training-and-source-audit'):
        return False
    watched = [source.parent, operation, operation.parent.parent]
    watched.extend(base/sub for base in (cold, cold/'.local-state/private-history') for sub in ('heads','manifests'))
    def bindings():
        times = [_us_control_marker(path) for path in watched]
        return times + [_us_control_marker(operation/'progress.json'), _us_control_marker(operation.parent.parent/'current.json')]
    before = bindings()
    with os.scandir(source.parent) as items:
        if any(it.name not in ('README.md','acquisition_capacity.json') or not it.is_file(follow_symlinks=False)
               for it in items):
            return False
    for path in [*(p/_US for p in watched[3:]), operation/'migration-commits'/(_US+'.json'),
                 operation/'sealed-installs'/(_US+'.json'), operation/'freshness-history'/_US]:
        try:
            path.lstat()
        except FileNotFoundError:
            continue
        return False
    return _us_references_clear(repo, now) and bindings() == before


def catalog_work_scope(repo, operation, progress, accepted, refreshes, *, now, cold=Path('/srv/stockagent-packed')):
    """Split eligible work from coverage. Never alter the full inventory, gaps, or release authority."""
    rows = progress['datasets']
    covered = len(accepted) + len(refreshes)
    unseen = rows.keys() - accepted - refreshes
    deferred = []
    if _US in unseen and (progress.get('runtime_owner') or {}).get('active_dataset') != _US:
        try:
            if _unissued_us(repo, operation, rows[_US], cold=cold, now=now, plan_id=progress['plan_sha256']):
                deferred = [_US]
        except (OSError, KeyError, TypeError, ValueError, AttributeError, sqlite3.Error, OverflowError, RecursionError):
            pass  # Missing, changing or stale evidence leaves every original blocker intact.
    return {'covered':covered, 'total':len(rows), 'committed':len(accepted), 'refreshing':len(refreshes),
            'deferred':deferred, 'eligible_total':len(rows)-len(deferred), 'eligible_pending':len(unseen)-len(deferred),
            'retirement_authority':False}


def pending_requirements(repo, workspace, ordinary, *, version_state=VERSION_STATE, now, catalog_scope=None):
    """Read the original local receipts, without scanning payloads or granting cleanup."""
    from stockagent.data_sync.offline_replay_policy import (
        ENROLLED, SDK_DATASET, completed as workset_completed, sdk_acceptance_matches,
    )

    document = _receipt_document

    counts = dict.fromkeys(LANES)
    current = document(version_state/'current.json')
    operation = Path(str(current.get('operation_directory', '')))
    if operation.parent == version_state/'operations' and operation.resolve() == operation:
        progress = document(operation/'progress.json')
        datasets = progress.get('datasets')
        if (progress.get('contract') == 'all_catalog_incremental_migration_v1'
                and progress.get('plan_sha256') == current.get('plan_sha256')
                and isinstance(datasets, dict) and 0 < len(datasets) == progress.get('source_count') <= 256):
            accepted, refreshes = catalog_baseline_coverage(operation, datasets)
            if catalog_scope is not None:
                catalog_scope.update(catalog_work_scope(repo, operation, progress, accepted, refreshes, now=now))
            counts['catalog'] = len(datasets) - len(accepted) - len(refreshes)
            if counts['catalog'] == 0 and not refreshes and current.get('state') not in COMMITTED_STATES:
                counts['catalog'] = None

    location = document(Path('/var/lib/stockagent/packed-object-placement/workspace-headroom.json'))
    stamp = location.get('observed_at_epoch')
    if (location.get('contract') == 'stockagent.packed_archive_headroom.v1' and location.get('apply') is True
            and location.get('cold_residency') == 'D' and type(stamp) in (float,int) and -120 <= now-stamp <= 300):
        remaining = location.get('remaining_archive_objects')
        if type(remaining) is int and remaining >= 0:
            counts['D_residency'] = remaining if remaining else (
                0 if location.get('state') == 'cold_resident' and location.get('pending_returns') == 0 else None)

    repack = workspace/'migration/source-local-exact-repack'
    queue = document(repack/'queue-status.json')
    entries = _observed_entries(queue, 'stockagent.source_local_repack_queue.v1.status', now)
    sealed = _observed_entries(document(repack/'prepared-install-queue-status.json'),
                               'stockagent.prepared_stream_install_queue.v1', now)
    retired = _observed_entries(document(repack/'retirement-queue-status.json'),
                                'stockagent.source_local_repack_queue.v1.retirement-status', now)
    if entries and sealed is not None and not queue.get('private_discovery_errors'):
        def key(row):
            return row.get('dataset'), row.get('expected_manifest_sha256')

        if all(isinstance(name, str) and isinstance(digest, str)
               for name, digest in map(key, [*entries, *sealed])):
            completed = {key(row) for row in sealed if row.get('state') == 'completed'}
            discovered = {key(row) for row in entries if row.get('state') != 'published'}
            installing = {key(row) for row in sealed if row.get('state') != 'completed'}
            counts['repacking'] = len((discovered - completed) | installing)
    if retired is not None and entries:
        if (all(isinstance(row.get('dataset'), str) and isinstance(row.get('expected_manifest_sha256'), str)
                for row in entries) and all(isinstance(row.get('dataset'), str)
                and isinstance(row.get('old_manifest_sha256'), str) for row in retired)):
            retired_keys = {(row['dataset'], row['old_manifest_sha256']) for row in retired}
            missing = {(row['dataset'], row['expected_manifest_sha256']) for row in entries
                       if (row['dataset'], row['expected_manifest_sha256']) not in retired_keys
                       and not _original_accounted_for(workspace, row)}
            counts['old_generations'] = sum(row.get('state') != 'completed' for row in retired) + len(missing)

    frozen = document(repo/'service_data/storage-retirement/status.json')
    frozen_config = document(repo/'configs/data_sync/wsl_retirement_queue.json')
    enrollment = frozen.get('enrolled_cohort_ids')
    cohorts = frozen_config.get('cohorts')
    if (frozen.get('contract') == frozen_config.get('contract') == 'stockagent.frozen_retirement_queue.v1'
            and frozen.get('all_enrolled_accepted') is True and isinstance(enrollment, list)
            and all(isinstance(name,str) for name in enrollment) and isinstance(cohorts,list) and cohorts
            and all(isinstance(row,dict) and isinstance(row.get('id'),str) for row in cohorts)
            and set(enrollment) == {row.get('id') for row in cohorts}):
        worksets = workspace/'migration/offline-replay-pairs-v1'
        work = {name:document(worksets/name/'status.json') for name in ENROLLED}
        outstanding = sum(not workset_completed(row, name) for name,row in work.items())
        if outstanding == 0 and SDK_DATASET in work:
            proof = document(worksets/SDK_DATASET/'local-acceptance.json')
            if (not sdk_acceptance_matches(proof,work[SDK_DATASET]) or proof.get('state') != 'completed'
                    or not all(proof.get(field) is True for field in ('D_verified','D_inventory_verified','E_verified'))):
                outstanding += 1
        counts['C_retirement'] = outstanding

    owners, done = ordinary.get('owners'), ordinary.get('completed')
    history = document(workspace/'migration/finmind-us-minute-cold-history-v1/progress.json', limit=64*1024)
    if (type(counts['C_retirement']) is int
            and history.get('contract') == 'finmind-us-minute-cold-history-v1'
            and not (history.get('reader_activated') is True
                     and history.get('phase') == 'C_history_retired'
                     and history.get('retirement_complete') is True)):
        # The SDK/offline workset gate has a different owner. Its completion
        # cannot close the migration window while the enrolled FinMind C
        # comparison is still waiting for a production reader cutover.
        counts['C_retirement'] += 1
    if (ordinary.get('contract') == 'stockagent.ordinary_archive_cycle.v1'
            and not ordinary.get('ambiguous_roots') and isinstance(owners,list) and owners and isinstance(done,dict)
            and all(isinstance(row,dict) and row.get('authority') in ('public','private')
                    and isinstance(row.get('dataset'),str) for row in owners)):
        keys = {row['authority']+'/'+row['dataset'] for row in owners}
        accepted = {name for name,row in done.items() if isinstance(row,dict) and row.get('state') in {
            'no_unpinned_history', 'retained_unique_history'}}
        counts['daily_baseline'] = len(keys-accepted)
        pending = ordinary.get('pending_current_generations')
        stamp = ordinary.get('generations_observed_at_epoch')
        if (type(pending) is int and 0 <= pending <= len(keys) and type(stamp) in (int,float)
                and -5 <= now-stamp <= 300):
            counts['daily_baseline'] = max(counts['daily_baseline'], pending)
        elif version_state == VERSION_STATE and len(owners) <= 256:
            from stockagent.data_sync import ordinary_archive
            from stockagent.data_sync.cold_primary import _pin_mount_generation
            from stockagent.data_sync.desync_snapshots import SnapshotError
            cold = Path('/srv/stockagent-packed')
            try:
                before = _pin_mount_generation(cold)
                pending = ordinary_archive.pending_head_owners(cold, owners, done)
                if before == _pin_mount_generation(cold):
                    # A current mismatch is actionable. A metadata observation
                    # cannot close the campaign on an expired acceptance.
                    counts['daily_baseline'] = max(counts['daily_baseline'], len(pending)) or None
                elif counts['daily_baseline'] == 0:
                    counts['daily_baseline'] = None
            except (OSError, SnapshotError, ValueError, KeyError, TypeError):
                if counts['daily_baseline'] == 0:
                    counts['daily_baseline'] = None
        if counts['daily_baseline'] == 0 and ordinary.get('state') not in ('completed','partial'):
            counts['daily_baseline'] = None
    return counts


def _pending_drive_returns(workspace):
    from stockagent.data_sync.drive_cold_handoff import CONTRACT as HANDOFF
    from stockagent.data_sync.drive_migration_spool import document
    from stockagent.data_sync.desync_snapshots import SnapshotError
    from stockagent.data_sync.repack_retirement import load_journal

    spool = Path(workspace)/'migration/drive-archive-spool'
    if not spool.exists():
        return 0
    if spool.resolve() != spool:
        return None
    pending = 0
    try:
        for path in spool.glob('*/D-retirement.json'):
            parked = load_journal(path)
            if (parked.get('contract') != HANDOFF+'.retirement'
                    or parked.get('plan', {}).get('binding', {}).get('plan_sha256') != path.parent.name):
                return None
            if parked.get('state') not in {'removing', 'completed'}:
                continue
            returned = path.with_name('D-return.json')
            if not returned.is_file():
                pending += 1
                continue
            receipt = document(returned)
            if (receipt.get('state') != 'completed' or receipt.get('binding') != parked['plan']['binding']
                    or receipt.get('E_cleanup_completed') is not True):
                pending += 1
    except (OSError, SnapshotError, ValueError, TypeError):
        return None
    return pending


def reconcile(repo, workspace, ordinary, *, state, now):
    """The existing ordinary-retirement owner may close this one admission."""
    from downloader.artifact_io import atomic_write_bytes
    from stockagent.data_sync.interrupted_carrier_placement import pending_return, wake_return_if_ready

    current = policy(state)
    if current['mode'] != 'continuous':
        return
    scope = {}
    counts = pending_requirements(repo, workspace, ordinary, now=now, catalog_scope=scope)
    local_done = all(type(count) is int and count == 0 for count in counts.values())
    only_deferred = (scope.get('deferred') == [_US] and scope.get('eligible_pending') == 0
                     and counts.get('catalog') == 1 and not scope.get('refreshing')
                     and all(type(counts.get(k)) is int and counts[k] == 0 for k in LANES[1:]))
    # A deferred first issue must not hide outstanding D returns. Observe
    # them without turning off daily backups or authorizing a new retirement.
    inspect_returns = local_done or only_deferred
    drive_returns = _pending_drive_returns(workspace) if inspect_returns else None
    carrier_returns = pending_return() if inspect_returns and state == STATE else 0
    returns_done = drive_returns == 0 and carrier_returns == 0
    outcome = ('accepted' if returns_done else 'finishing_D_returns') if local_done else 'pending'
    if only_deferred:
        outcome = 'eligible_drained' if returns_done else 'eligible_waiting_D_returns'
    if policy(state).get('request_sha256') != current['request_sha256']:
        return
    receipt = {'contract':CONTRACT, 'request_sha256':current['request_sha256'],
               'observed_at_epoch':now, 'pending':counts, 'state':outcome}
    if scope:
        receipt['catalog_scope'] = scope
    if inspect_returns:
        receipt['drive_pending_returns'] = drive_returns
        receipt['carrier_pending_returns'] = carrier_returns
    atomic_write_bytes(state/STATUS, (json.dumps(receipt, sort_keys=True)+'\n').encode(), mode=0o600, durable=True)
    if local_done and carrier_returns:
        wake_return_if_ready()
