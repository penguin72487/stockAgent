"""Calendar scheduling for ordinary archive merges, separate from research pins."""
from datetime import datetime, timedelta
import hashlib
import json
import math
from pathlib import Path
import re
from zoneinfo import ZoneInfo


MIGRATION_COMMIT_CONTRACT = 'stockagent.dataset_migration_commit.v1'


def interrupted_finmind_object_read(row, publication):
    """Identify a failed native read from its own FinMind loose-object phase."""
    if not isinstance(row, dict) or not isinstance(publication, dict):
        return False
    error = row.get('error')
    before_request = row.get('error_type') == 'SnapshotError' and error in (
        'Native batch failed (startup-eof, output_bytes=0); no metadata sent',
        'Native batch failed (startup-timeout, output_bytes=0); no metadata sent',
    )
    attempt = row.get('attempt_id')
    return (bool(before_request or row.get('error_type') == 'NativeReadStartupUnavailable')
            and isinstance(attempt, str) and re.fullmatch('[a-f0-9]{32}', attempt) is not None
            and publication.get('dataset') == 'finmind-free' and publication.get('attempt_id') == attempt
            and publication.get('stage') == 'packing_changed_loose_files' and publication.get('acceptance') is False)


def migration_identity(document):
    return hashlib.sha256(json.dumps(document, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def refresh_previous_record(directory, dataset, row):
    """Read the immutable predecessor of one daily refresh."""
    from stockagent.data_sync.desync_snapshots import SnapshotError
    from stockagent.data_sync.packed_object_placement import regular_document

    refresh = row.get('freshness_refresh')
    if not isinstance(refresh, dict) or refresh.get('contract') != 'stockagent.whole_root_refresh.v1':
        return None
    path = Path(str(refresh.get('previous_receipt', '')))
    if (path.parent != directory/'freshness-history'/dataset
            or not re.fullmatch(r'[a-f0-9]{64}\.json', path.name) or path.resolve() != path):
        return None
    try:
        record = regular_document(path, limit=4*1024**2)
    except (OSError, ValueError, SnapshotError):
        return None
    previous = record.get('previous')
    if (record.get('contract') != 'stockagent.whole_root_refresh_previous.v1'
            or record.get('dataset') != dataset or record.get('source_root') != refresh.get('source_root')
            or migration_identity(record) != path.stem or not isinstance(previous, dict)
            or previous.get('domain') != row.get('domain') or previous.get('source') != row.get('source')):
        return None
    return path, previous


def source_refresh_control_root(operation: Path, dataset: str, refresh: dict | None) -> Path:
    """Select current write journals from an immutable prior-cycle identity."""
    if not refresh:
        return operation
    from stockagent.data_sync.desync_snapshots import SnapshotError, validate_slug

    if not isinstance(refresh, dict):
        raise SnapshotError('refresh cohort is not a document')
    previous = refresh.get('previous_receipt')
    if refresh.get('contract') != 'stockagent.whole_root_refresh.v1' or not isinstance(previous, str):
        raise SnapshotError('refresh has no original cohort receipt')
    previous = Path(previous)
    dataset = validate_slug(dataset, 'refresh dataset')
    origin = previous.parent.parent.parent
    if (origin != operation and (origin.parent != operation.parent
            or not re.fullmatch(r'[a-f0-9]{16}-[a-f0-9]{32}', origin.name))):
        raise SnapshotError('refresh receipt escaped its original catalog operations')
    # A catalog transition can retain an unfinished refresh from a sibling
    # operation. Read its original receipt, but never write in that operation.
    control = operation / 'freshness-history' / dataset / previous.stem
    if (previous.parent != origin / 'freshness-history' / dataset
            or not re.fullmatch(r'[a-f0-9]{64}\.json', previous.name)
            or previous.resolve() != previous or not previous.is_file() or control.resolve() != control):
        raise SnapshotError('refresh control cohort differs from the original operation')
    return control


def pending_local_preparation(row):
    # _run_local_snapshot returns this existing attempt to pending only after
    # persisting its native backup or its frozen controls. This is a scheduling
    # hint; the next publisher still checks the full private preparation.
    return (row.get('state') == 'pending' and row.get('domain') == 'host_private'
            and not row.get('freshness_refresh') and not row.get('snapshot_id')
            and type(row.get('attempts')) is int and row['attempts'] > 0
            and bool(re.fullmatch('[a-f0-9]{32}', str(row.get('attempt_id'))))
            and row.get('retry_at_unix') == 0)


# Initial physical write runway before the exact encoded objects exist.
# TAIFEX's prior whole source was under 4 GiB; larger source owners use one
# full 8 GiB capacity recovery wave. The real object size is checked at write.
SOURCE_PUBLICATION_RUNWAY = {
    'local-taifex-public-history': 4 * 1024**3,
    'local-bybit': 8 * 1024**3,
    'finmind-free': 8 * 1024**3,
}
# These whole-source private cohorts already freeze mutable controls and
# recheck every selected member before a head commit. They need no adapter
# for partitioned market-data heads to checkpoint their directory census.
PRIVATE_CENSUS_ROOTS = {
    'finlab-research': 'data_finlab',
    'local-openbb': 'data_openBB',
    'news-fulltext-local': 'data_news_fulltext',
    'local-tw-index-futures': 'data_tw_index_futures',
    'local-tw-futures': 'data_tw_futures',
    'local-tw-index-derivatives-ticks': 'data_tw_index_derivatives_ticks',
    'local-tw-minute': 'data_tw_minute',
    'local-tw-public': 'data_tw_public',
    'local-free-public': 'data_free_public',
    'taifex-rule-history': 'rules',
    'tej-research': 'data_tej',
}
RESUMABLE_SOURCE_PUBLICATIONS = frozenset({
    'finmind-free', 'local-bybit', 'local-taifex-public-history', *PRIVATE_CENSUS_ROOTS,
})


def source_write_budget(dataset, encoded_bytes=None):
    """An existing seal needs its actual next allocation, plus filesystem rounding."""
    initial = SOURCE_PUBLICATION_RUNWAY.get(dataset, 0)
    if type(encoded_bytes) is int and 0 < encoded_bytes < 2**62:
        return (encoded_bytes + 65535) // 65536 * 65536
    return 0 if dataset in RESUMABLE_SOURCE_PUBLICATIONS else initial


def prepared_install_turn(now, *, path=None, relief=False):
    """Read a short, exact handoff from the original D capacity owner."""
    from stockagent.data_sync.desync_snapshots import SnapshotError
    from stockagent.data_sync.packed_object_placement import regular_document

    try:
        row = regular_document(path or Path('/var/lib/stockagent-cold-tiers/return-capacity.json'))
    except (OSError, ValueError, SnapshotError):
        return None
    stamp = row.get('observed_at_epoch')
    dataset, digest = row.get('prepared_dataset'), row.get('prepared_manifest_sha256')
    free, target = row.get('D_free_bytes'), row.get('prepared_required_free_bytes')
    if (row.get('contract') != 'stockagent.archive_return_capacity_recovery.v1'
            or type(stamp) not in (int, float) or not -5 <= now-stamp <= 90
            or type(free) is not int or type(target) is not int or min(free,target) < 0
            or not isinstance(dataset, str) or re.fullmatch(r'[a-z0-9][a-z0-9._-]{0,127}', dataset) is None
            or not isinstance(digest, str) or re.fullmatch(r'[a-f0-9]{64}', digest) is None):
        return None
    if relief:
        if (row.get('state') == 'verified' and row.get('prepared_relief_turn') is True
                and row.get('prepared_install_ready') is False and free < target
                and type(row.get('prepared_shortfall_bytes')) is int and row['prepared_shortfall_bytes'] == target-free):
            return dataset, digest, stamp
        return None
    if row.get('state') != 'runway_funded' or row.get('prepared_install_ready') is not True or target > free:
        return None
    return dataset, digest


def return_capacity_turn(now, *, path=None):
    """Return a short lease delay and the measured workspace needed by the registered return queue."""
    from stockagent.data_sync.desync_snapshots import SnapshotError
    from stockagent.data_sync.packed_object_placement import regular_document
    try:
        row = regular_document(path or Path('/var/lib/stockagent-cold-tiers/return-capacity.json'))
    except (OSError, ValueError, SnapshotError):
        return 0, 0
    stamp, gap = row.get('observed_at_epoch'), row.get('runway_shortfall_bytes')
    if (row.get('contract') != 'stockagent.archive_return_capacity_recovery.v1'
            or row.get('source_objects_deleted') != 0 or type(stamp) not in (float,int)
            or not 0 <= now-stamp <= 180 or type(gap) is not int or gap <= 0):
        return 0, 0
    delay = (15 if row.get('state') == 'waiting_owner' and row.get('blocker') == 'dataset_versions'
             and now-stamp <= 45 and now % 90 < 45 else 0)
    proof, remaining = row.get('last_verified_epoch'), row.get('return_remaining_bytes')
    # A long catalog lock can outlive the previous grant. The original
    # capacity worker still has a specific eligible object and a live waiter.
    # Letting fresh captures consume its runway here would perpetuate the wait.
    proposed = row.get('eligible_D_object_bytes')
    waiting_on_this_owner = (row.get('state') == 'waiting_owner' and row.get('blocker') == 'dataset_versions'
        and now-stamp <= 45 and type(proposed) is int and proposed > 0
        and type(row.get('verified_objects')) is int and row['verified_objects'] > 0)
    recent_grant = type(proof) in (int,float) and 0 <= now-proof <= 900
    if (not (recent_grant or waiting_on_this_owner)
            or type(remaining) is not int or remaining <= 0 or row.get('state') in
            {'queue_drained','awaiting_eligible_object','waiting_return_observation'}):
        return delay, 0
    # Give already registered copies one physical wave. Other returns,
    # existing-version readbacks, deduplication and service data remain eligible.
    prepared = row.get("D_prepared_reservation_bytes", 0)
    if type(prepared) is not int or not 0 <= prepared < 2**63:
        return delay, 0
    return delay, min(8*1024**3, remaining) + prepared


def capacity_recovery_waiting_for_retirement(now, *, path=None):
    """A live codec waiter with a specific object can take the next D turn."""
    from stockagent.data_sync.desync_snapshots import SnapshotError
    from stockagent.data_sync.packed_object_placement import regular_document

    try:
        row = regular_document(path or Path('/var/lib/stockagent-cold-tiers/return-capacity.json'))
    except (OSError, ValueError, SnapshotError):
        return False
    stamp = row.get('observed_at_epoch')
    return (row.get('contract') == 'stockagent.archive_return_capacity_recovery.v1'
            and row.get('state') == 'waiting_owner' and row.get('blocker') == 'retirement_turn'
            and type(row.get('source_objects_deleted')) is int and row['source_objects_deleted'] == 0
            and type(stamp) in (int, float) and -5 <= now-stamp <= 15
            and all(type(row.get(key)) is int and 0 < row[key] < 2**62
                    for key in ('eligible_D_object_bytes', 'runway_shortfall_bytes')))


SERVICE_INCREMENT_ROOTS = {
    'tw-paper-financial-commits': 'service_data/live/tw_day_trade_simulation/financial_commits',
    'tw-paper-mode-objects': 'service_data/live/tw_day_trade_simulation/mode_snapshots',
    'tw-paper-journal-objects': 'service_data/live/tw_day_trade_simulation/journal_objects',
}


def service_increment_root(entry):
    """Only the paper writer's closed object/receipt directories are enrolled."""
    source = SERVICE_INCREMENT_ROOTS.get(entry.get('dataset'))
    if source is None and entry.get('role') != 'private-daily-service-increment':
        return None
    if (source is None or entry.get('role') != 'private-daily-service-increment'
            or entry.get('source') != source or entry.get('publish') is not False
            or entry.get('excluded_subtrees') or entry.get('included_root_files')):
        raise ValueError('daily service increment requires its exact private source')
    return source


def validate_window(value):
    if value is None:
        return None
    if (not isinstance(value, dict) or set(value) != {'timezone', 'start_hour', 'end_hour'}
            or not isinstance(value['timezone'], str)
            or type(value['start_hour']) is not int or type(value['end_hour']) is not int
            or not 0 <= value['start_hour'] < value['end_hour'] <= 24):
        raise ValueError('daily archive window needs a bounded timezone/start/end')
    ZoneInfo(value['timezone'])
    return dict(value)


def bounds(now, window):
    window = validate_window(window)
    local = datetime.fromtimestamp(now, ZoneInfo(window['timezone']))
    midnight = local.replace(hour=0, minute=0, second=0, microsecond=0)
    return midnight+timedelta(hours=window['start_hour']), midnight+timedelta(hours=window['end_hour'])


def allows_start(now, window):
    if window is None:
        return True
    start, end = bounds(now, window)
    return start.timestamp() <= now < end.timestamp()


def next_due(last_completed, now, window):
    """Merge once per local day; a late finish never shifts tomorrow's slot."""
    start, end = bounds(now, window)
    if now < start.timestamp():
        return start.timestamp()
    if now >= end.timestamp():
        return (start+timedelta(days=1)).timestamp()
    return ((start+timedelta(days=1)).timestamp()
            if last_completed is not None and last_completed >= start.timestamp() else start.timestamp())


def observe_prepared_dispatch(workspace: Path, now: float) -> dict:
    """Observe the canonical prepared queue and its completed retirement receipts."""
    from stockagent.data_sync import sealed_history_retirement as history
    from stockagent.data_sync.desync_snapshots import SnapshotError
    from stockagent.data_sync.packed_archive_headroom import D_RESERVE_BYTES
    from stockagent.data_sync.storage_progress import clock, metadata, number, source_subject

    root = workspace/'migration/stream-source-repack-v1'
    queue = metadata(workspace/'migration/source-local-exact-repack/prepared-install-queue-status.json')
    if queue.get('contract') != 'stockagent.prepared_stream_install_queue.v1':
        return {}
    stamp = clock(queue)
    rows = queue.get('entries')
    if stamp is None or not isinstance(rows, list) or len(rows) > 1024:
        return {}
    terminal = {}
    installs = queue.get('completed_E_first_installs', [])
    if isinstance(installs, list) and len(installs) <= 16:
        for item in installs:
            if (isinstance(item, dict) and source_subject(item.get('dataset')) is not None
                    and isinstance(item.get('expected_manifest_sha256'), str)
                    and item.get('phase') in {'install_committed', 'install_cleaned'}
                    and isinstance(item.get('completed_at_epoch'), (int,float))):
                terminal[(item['dataset'], item['expected_manifest_sha256'])] = item
    completed = {}
    for name in sorted(history.SCOPES):
        for path in sorted((root/name).glob('*/'+history.RECEIPT))[:128]:
            try:
                result = history.completion(workspace, name, path.parent.name)
                if result is not None:
                    completed[(name, path.parent.name)] = result
            except (OSError, ValueError, TypeError, KeyError, SnapshotError):
                continue
    recent = sorted(completed.items(), key=lambda pair: -pair[1]['completed_at_epoch'])
    samples = [row for _, row in recent[:8] if now-86400 <= row['completed_at_epoch'] <= now+60
               and number(row.get('D_independent_SHA_bytes')) and 1 <= row.get('D_read_elapsed_seconds', 0) <= 3600]
    rate = (sum(row['D_independent_SHA_bytes'] for row in samples)/sum(row['D_read_elapsed_seconds'] for row in samples)
            if samples else None)
    observed = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        dataset = source_subject(row.get('dataset'))
        key = (row.get('dataset'), row.get('expected_manifest_sha256'))
        if dataset is None or key in completed or key in terminal:
            continue
        state = row.get('state')
        mode = ('historical_retirement' if row.get('retire_historical_E') else
                'retain_existing' if row.get('retain_existing_layout') else
                'reclaim_D' if state in {'waiting_relief', 'running_relief', 'relief_completed'} else 'install')
        work = number(row.get('D_read_bound_bytes'))
        checked = None
        phase = 'queued'
        if state == 'running' and mode == 'historical_retirement':
            name, digest = key
            progress = metadata(root/('prepared-install-'+name+'.progress.json'))
            recorded = progress.get('progress')
            if (progress.get('dataset') == name and progress.get('expected_manifest_sha256') == digest
                    and clock(progress) is not None and clock(progress) >= row.get('started_at_epoch', now)
                    and isinstance(recorded, dict)):
                phase = 'unlink_E' if recorded.get('stage') == 'retiring_historical_E' else 'read_D'
                if phase == 'read_D':
                    work, checked = number(recorded.get('encoded_bytes_total')), number(recorded.get('encoded_bytes_validated'))
        rank = number(row.get('dispatch_rank')) if state in {'waiting','waiting_relief','running','running_relief'} else None
        observed.append({'dataset': dataset, 'state': state, 'mode': mode, 'rank': rank,
            'D_growth_bytes': number(row.get('D_peak_growth_bytes', row.get('encoded_bytes_remaining'))),
            'E_only_priority': row.get('E_only_priority') is True,
            'D_install_batch_bytes': number(row.get('D_install_batch_bytes')),
            'D_install_total_objects': number(row.get('D_install_total_objects')),
            'D_installed_objects': number(row.get('D_installed_objects')),
            'D_installed_bytes': number(row.get('D_installed_bytes')),
            'E_growth_bytes': number(row.get('E_peak_growth_bytes')),
            'D_gap_bytes': number(row.get('D_shortfall_bytes')),
            'E_reclaimable_bytes': number(row.get('E_reclaimable_bytes')),
            'D_read_bytes': work, 'D_checked_bytes': checked, 'phase': phase,
            'retry_at_epoch': row.get('retry_after_epoch'), 'error': row.get('error')})
    observed.sort(key=lambda row: (not row['E_only_priority'], row['state'] not in {'running','running_relief'},
                                   row['rank'] or 2**53, row['dataset']))
    # A serial queue can estimate later readbacks only after each earlier
    # ranked job has a cost. Lock/capacity holds carry a retry clock instead.
    cursor = now if rate and -5 <= now-stamp <= 180 else None
    for row in observed:
        if row['rank'] is None or row['state'] not in {'waiting','running','waiting_relief','running_relief'}:
            continue
        work = row['D_read_bytes']
        if cursor is not None and row['mode'] == 'historical_retirement' and work is not None:
            cursor += max(0, work-(row['D_checked_bytes'] or 0))/rate
            row['estimated_at_epoch'] = cursor
        else:
            cursor = None
    for (name, _), item in terminal.items():
        observed.append({'dataset':source_subject(name), 'state':'completed', 'mode':'install',
                         'phase':item['phase'], 'completed_at_epoch':item['completed_at_epoch'],
                         'D_growth_bytes':0, 'E_growth_bytes':0, 'D_gap_bytes':0, 'D_install_batch_bytes':0,
                         **{k:number(item.get(k)) for k in ('D_install_total_objects','D_installed_objects',
                                                            'D_installed_bytes','E_removed_logical_bytes')}})
    for _, done in recent[:16]:
        observed.append({'dataset': done['dataset'], 'state':'completed', 'mode':'historical_retirement',
            'D_growth_bytes':0, 'E_growth_bytes':history.CONTROL_BYTES, 'D_gap_bytes':0,
            'E_reclaimed_bytes':done['E_reclaimable_allocated_bytes'], 'completed_at_epoch':done['completed_at_epoch'],
            'D_checked_bytes':done['D_independent_SHA_bytes'], 'phase':'complete'})
    return {'observed_at_epoch':stamp, 'D_available_bytes':number(queue.get('D_available_bytes')),
            'E_available_bytes':number(queue.get('E_available_bytes')), 'D_floor_bytes':D_RESERVE_BYTES,
            'E_host_available_bytes':number(queue.get('E_host_available_bytes')),
            'ranked_count':sum(row.get('rank') is not None for row in observed),
            'completed_history_count':len(completed), 'rows':observed[:64]}


def public_prepared_dispatch(value, now):
    """Expose only dataset labels, fixed enums, counts, bytes and clocks."""
    from stockagent.data_sync.storage_progress import SUBJECTS, choice, iso, number, source_subject, timestamp

    if not isinstance(value, dict) or not isinstance(value.get('rows'), list):
        return None
    observed = timestamp(value.get('observed_at_epoch'))
    stale = observed is None or not -5 <= now-observed <= 180
    states = {'waiting', 'waiting_relief', 'running', 'running_relief', 'retrying', 'completed',
              'waiting_capacity', 'waiting_original_owner', 'waiting_historical_proof', 'waiting_head_transition',
              'waiting_relief_head_owner', 'waiting_dedup', 'waiting_v3_activation', 'relief_completed'}
    phases = {'queued','read_D','unlink_E','complete','install_committed','install_cleaned'}
    errors = {'capacity','workspace_capacity','owner_busy','retirement_turn','relief_reader_busy',
              'insufficient_exclusive_space','foreign_head_wait','worker_failed','trading_priority'}
    modes = {'historical_retirement','retain_existing','reclaim_D','install'}
    metrics = ('D_growth_bytes','E_growth_bytes','E_reclaimable_bytes','E_reclaimed_bytes','E_removed_logical_bytes',
               'D_gap_bytes','D_read_bytes','D_checked_bytes','D_install_batch_bytes',
               'D_installed_objects','D_install_total_objects','D_installed_bytes')
    rows = []
    for row in value['rows'][:64]:
        if not isinstance(row, dict) or source_subject(row.get('dataset')) is None:
            continue
        when = timestamp(row.get('estimated_at_epoch'))
        eta = when if not stale and when is not None and math.isfinite(when) and now-60 <= when <= now+86400 else None
        dataset = source_subject(row['dataset'])
        rows.append({'dataset':dataset, 'label':SUBJECTS.get(dataset, '已登錄資料集'), 'rank':number(row.get('rank')) if not stale else None,
            'E_only_priority':row.get('E_only_priority') is True,
            'state':choice(row.get('state'),states,'unknown'), 'mode':choice(row.get('mode'),modes,'install'),
            'phase':choice(row.get('phase'),phases,'queued'), 'error':choice(row.get('error'),errors),
            'eta_at_utc':iso(eta), 'completed_at_utc':iso(timestamp(row.get('completed_at_epoch'))),
            'retry_at_utc':iso(timestamp(row.get('retry_at_epoch'))) if not stale else None,
            **{key:number(row.get(key)) for key in metrics}})
    next_check = timestamp(value.get('next_check_at_utc'))
    return {'observed_at_utc':iso(observed), 'stale':stale, 'rows':rows,
            'next_check_at_utc':iso(next_check) if not stale and next_check is not None and now <= next_check else None,
            **{key:number(value.get(key)) for key in ('D_available_bytes','E_available_bytes','E_host_available_bytes','D_floor_bytes',
                                                       'ranked_count','completed_history_count')}}
