"""Export a local C/E/D capacity inventory from existing owners and their receipts."""
from __future__ import annotations

import argparse
from collections import defaultdict
from contextlib import closing
import csv
from datetime import UTC, datetime, timedelta
import io
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from scripts.publish_data_releases import _load_catalog
from stockagent.data.source_working_inventory import SOURCES
from stockagent.data_sync.archive_footprint import DAILY_METRICS, TAIPEI, previous_complete_model, publication_time
from stockagent.data_sync.dataset_migration import migration_entries
from stockagent.data_sync.desync_snapshots import atomic_write_bytes
from stockagent.service_layout import service_path


def csv_file(output, name, rows, *, fields=None):
    rows = list(rows)
    if not rows and not fields:
        raise ValueError('empty inventory: ' + name)
    buf = io.StringIO(newline='')
    writer = csv.DictWriter(buf, fieldnames=fields or list(dict.fromkeys(k for row in rows for k in row)))
    writer.writeheader()
    writer.writerows(rows)
    atomic_write_bytes(output/name, buf.getvalue().encode('utf-8'), mode=0o600)


def original_daily_merges(operations):
    """Every refresh saves its prior row before arming the next one. Never charge a no-op twice."""
    changed, unchanged = {}, {}

    def observe(name, row):
        refresh = row.get('freshness_refresh') or {}
        start = refresh.get('requested_at_epoch')
        end = row.get('freshness_completed_at_epoch')
        digest = row.get('manifest_sha256')
        previous = refresh.get('previous_manifest_sha256')
        if (refresh.get('contract') != 'stockagent.whole_root_refresh.v1'
                or refresh.get('source_freshness_checked') is not True
                or row.get('state') not in ('verified', 'recovery_deferred_user_migration')
                or not all(type(t) in (int, float) and math.isfinite(t) for t in (start, end))
                or not 0 <= start <= end
                or not all(isinstance(h, str) and re.fullmatch('[0-9a-f]{64}', h) for h in (digest, previous))
                or not row.get('snapshot_id')):
            return
        if digest == previous:
            try:
                day = datetime.fromtimestamp(end, TAIPEI).date().isoformat()
            except (OverflowError, OSError, ValueError):
                return
            unchanged[name, start, digest] = day
            return
        size = row.get('new_payload_bytes')
        stamp = publication_time(row['snapshot_id'])
        # The ID includes subseconds; this parser rounds down to a UTC second.
        if stamp is None or not start-1 <= stamp.timestamp() <= end or type(size) is not int or size < 0:
            return
        fact = stamp.astimezone(TAIPEI).date().isoformat(), size
        if changed.setdefault((name,digest), fact) != fact:
            raise ValueError('conflicting daily publication evidence')
    for path in operations.glob('*/progress.json'):
        for name, row in json.loads(path.read_bytes())['datasets'].items():
            observe(name, row)
    for path in operations.glob('*/freshness-history/*/*.json'):
        old = json.loads(path.read_bytes())
        if old.get('contract') == 'stockagent.whole_root_refresh_previous.v1':
            observe(old['dataset'], old['previous'])
    days = defaultdict(lambda: {'observed_new_encoded_bytes':0,'changed_manifests':0,'sources':set(),'unchanged_refreshes':0})
    for (name,_), (day,size) in changed.items():
        days[day]['observed_new_encoded_bytes'] += size
        days[day]['changed_manifests'] += 1
        days[day]['sources'].add(name)
    for (name,_,_), day in unchanged.items():
        days[day]['unchanged_refreshes'] += 1
        days[day]['sources'].add(name)
    return {day:{**row, 'sources':'|'.join(sorted(row['sources'])), 'distinct_sources':len(row['sources'])}
            for day,row in sorted(days.items())}


def daily_activity(root, layout, days, *, now, merges=None):
    """Metrics with unlike grains stay in separate columns, even on the same date."""
    today = now.astimezone(TAIPEI).replace(hour=0, minute=0, second=0, microsecond=0)
    start = today-timedelta(days=days)
    rows = {(start+timedelta(days=i)).date().isoformat(): {} for i in range(days)}
    if merges is None:
        merges = original_daily_merges(Path('/var/lib/stockagent/lakehouse-control/dataset-versions/operations'))
    for day, data in merges.items():
        if day in rows:
            rows[day].update(observed_daily_merge_encoded_bytes=data['observed_new_encoded_bytes'],
                             observed_daily_merge_sources=data['distinct_sources'])
    monitor = service_path('data_monitor', root=root)
    capacities = json.loads((monitor/'storage_capacity_daily_history.json').read_bytes())
    for key, label in [('penguin-wsl', 'C_WSL'), ('penguin-workspace', 'E_ext4'), ('penguin-d', 'D')]:
        series = {r['date']: r for r in capacities['volumes'].get(key, [])}
        for day, row in rows.items():
            following = (datetime.fromisoformat(day)+timedelta(days=1)).date().isoformat()
            if day in series and following in series:
                row[label+'_net_volume_bytes'] = series[following]['used_bytes']-series[day]['used_bytes']
    shioaji = json.loads(service_path('shioaji_storage/summary.json', root=root).read_bytes())
    for r in shioaji['daily_growth']:
        if r['date'] in rows:
            rows[r['date']]['shioaji_last_modified_file_bytes'] = r['bytes']
    cutoff = tuple(t.astimezone(UTC).strftime('%Y-%m-%dT%H:%M:%S') for t in (start, today))
    for lane in ('complement', 'sponsor'):
        p = root/'data_finmind'/lane/'queue.sqlite3'
        if not p.is_file():
            continue
        with closing(sqlite3.connect(p.resolve().as_uri()+'?mode=ro', uri=True, timeout=1)) as c:
            # The covering last_attempt_at index contains every selected field.
            # A task is represented by its current receipt, even if attempted twice.
            for day, count, size in c.execute("""
                SELECT date(last_attempt_at_utc,'+8 hours'), count(*), sum(bytes)
                FROM tasks WHERE last_attempt_at_utc >= ? AND last_attempt_at_utc < ?
                AND state IN ('complete','partial') GROUP BY 1""", cutoff):
                if day in rows:
                    rows[day]['finmind_'+lane+'_current_task_bytes'] = size
                    rows[day]['finmind_'+lane+'_current_tasks'] = count
    quota = service_path('finlab/quota_history.sqlite3', root=root)
    if quota.is_file():
        with closing(sqlite3.connect(quota.resolve().as_uri()+'?mode=ro', uri=True, timeout=1)) as c:
            # 08:00 Taipei = 00:00 UTC. Only use completed quota windows.
            for day, used in c.execute("""
                SELECT substr(observed_at_utc,1,10), max(used_mb) FROM quota_samples
                WHERE observed_at_utc >= ? AND observed_at_utc < ? GROUP BY 1""",
                (start.date().isoformat(), today.date().isoformat())):
                if day in rows and day < now.astimezone(UTC).date().isoformat():
                    rows[day]['finlab_quota_window_peak_sample_bytes'] = round(used*1024**2)
    footprint = layout.get('encoded_footprint') or {}
    if footprint.get('incomplete_datasets'):
        footprint = previous_complete_model(footprint, footprint.get('previous_complete')) or {}
    if footprint and not footprint['incomplete_datasets']:
        end = datetime.fromisoformat(footprint['observed_at_utc']).astimezone(TAIPEI).date().isoformat()
        for day, row in rows.items():
            if day < end:
                row['first_surviving_encoded_reference_bytes'] = footprint['first_retained_reference_by_day'].get(day, 0)
                for k, n in footprint.get('observed_incremental_publications_by_day', {}).get(day, {}).items():
                    row['observed_incremental_'+k] = n
    return [{'taipei_date': day, **r} for day, r in rows.items()]


def refresh_daily_indicators(root, output, *, now):
    """Update the compact public inputs once per local date outside the HTTP path."""
    day = now.astimezone(TAIPEI).date().isoformat()
    if output.is_file():
        try:
            previous = json.loads(output.read_bytes())
            if (previous.get('contract') == 'stockagent.source_storage_activity.v1'
                    and previous.get('as_of_day') == day and previous.get('metric_revision') == 2):
                return
        except (ValueError, OSError):
            pass
    rows = daily_activity(root, {}, 30, now=now)
    indicators = {}
    for key in DAILY_METRICS:
        window = rows[-7:] if key.endswith('_net_volume_bytes') or key == 'observed_daily_merge_encoded_bytes' else rows
        values = [r[key] for r in window if key in r]
        if values:
            # FinMind's current task index is a complete range query; zero
            # matching receipts on a day contributes zero to that cohort.
            denominator = len(window) if key.startswith('finmind_') else len(values)
            indicators[key] = {'mean_bytes': round(sum(values)/denominator),
                'days_with_records': len(values), 'calendar_days': len(window), 'peak_bytes': max(values)}
    info = {'contract':'stockagent.source_storage_activity.v1','metric_revision':2,'as_of_day':day,
            'observed_at_utc':now.isoformat(), 'metrics':indicators}
    atomic_write_bytes(output, json.dumps(info, separators=(',',':')).encode(), mode=0o600)


def source_inventory(root, layout, *, landing_rows=None):
    from scripts.audit_wsl_storage_usage import _mount_targets
    policy = json.loads((root/'configs/columnar_storage.json').read_bytes())['source_versioning']
    entries = migration_entries(root, _load_catalog(root/'configs/data_sync/packed_datasets.json'), policy)
    root_paths = {k: (root/k).resolve() for k in policy['roots']}
    archives = {(r['authority'], r['dataset']): r for r in layout['dataset_inventory']}
    state = Path('/var/lib/stockagent/lakehouse-control/dataset-versions/current.json')
    scheduled = {}
    if state.is_file():
        current = json.loads(state.read_bytes())
        op = Path(current['operation_directory'])
        if op.is_relative_to(state.parent/'operations') and op.resolve() == op:
            progress = json.loads((op/'progress.json').read_bytes())
            if progress.get('plan_sha256') == current.get('plan_sha256'):
                scheduled = progress.get('datasets', {})
    rows = []
    touched = set()
    devices = {os.stat(p).st_dev: tier for p, tier in
               [('/', 'C_WSL'), ('/srv/stockagent-workspace', 'E'), ('/srv/stockagent-packed', 'D')]}
    e_device = os.stat('/srv/stockagent-workspace').st_dev
    nested = set()
    for path in _mount_targets():
        if path.is_relative_to(root) or path.is_relative_to('/srv/stockagent-live'):
            try:
                if path.stat().st_dev == e_device:
                    nested.add(path.resolve())
            except OSError:
                continue
    if landing_rows is not None:
        for name, physical in root_paths.items():
            try:
                tier = devices.get(physical.stat().st_dev, 'other')
            except OSError:
                tier = 'unavailable'
            if tier == 'C_WSL':
                tier = 'C+E' if any(p != physical and p.is_relative_to(physical) for p in nested) else 'C'
            spec = SOURCES.get(name)
            landing_rows.append({'registered_root': name, 'root_and_registered_mount_placement': tier,
                                 'native_grain': spec.immutable_grain if spec else '',
                                 'archive_target_grain': policy['roots'][name].get('target_grain', '')})
    def add(path, *, dataset='', authority='', scope=''):
        absolute = root/path
        resolved = absolute.resolve()
        try:
            device = devices.get(absolute.stat().st_dev, 'other')
        except OSError:
            device = 'unavailable'
        name = absolute.relative_to(root).parts[0] if absolute.is_relative_to(root) else ''
        if name not in root_paths:
            name = next((n for n, physical in root_paths.items() if resolved.is_relative_to(physical)), '')
        spec = SOURCES.get(name)
        observed = archives.get((authority, dataset), {})
        job = scheduled.get(dataset, {})
        rows.append({'source': str(path), 'registered_data_root': name if name in root_paths else '',
            'dataset': dataset, 'scope': scope,
            'root_device_only': device, 'symlink': absolute.is_symlink(),
            'E_descendant_mounts': sum(p != resolved and p.is_relative_to(resolved) for p in nested),
            'native_writer': spec.writer if spec else '', 'native_grain': spec.immutable_grain if spec else '',
            'authority': authority, 'observed_layout': observed.get('current_layout', ''),
            'original_schedule_state': job.get('state'), 'schedule_error_type': job.get('error_type'),
            'archive_reason': observed.get('remaining_reason'),
            'observed_current_encoded_bytes': observed.get('current_encoded_bytes')})
        if name.startswith('data_'):
            touched.add(name)
    for e in entries:
        path = Path(e['source'])
        if path.is_absolute() and path.is_relative_to(root):
            path = path.relative_to(root)
        add(path, dataset=e['dataset'], authority='public' if e['publish'] else 'private', scope=e['role'])
    for path in sorted(root.glob('data_*')):
        if path.name not in touched and (path.is_dir() or path.is_symlink()):
            add(Path(path.name), scope='local_directory_without_direct_catalog_entry')
    return rows


def tier_budget(footprint, volumes, *, cold_reserve, workspace_target):
    """Bytes for the same retained encoding at one site; never count guest and host twice."""
    budget = {'planned_local_cold_copies': 1, 'cold_volume': 'D', 'cold_reserve_bytes': cold_reserve,
              'D_available_above_reserve_bytes': max(0, volumes['D']['available_bytes'] - cold_reserve),
              'E_requested_available_bytes': workspace_target,
              'E_shortfall_to_target_bytes': None if workspace_target is None else
                  max(0, workspace_target - volumes['E_ext4']['available_bytes']),
              'all_source_content_minimum_bytes': None}
    baseline = previous_complete_model(footprint, (footprint or {}).get('previous_complete'))
    if baseline is not None:
        footprint = baseline
    if not footprint or footprint.get('incomplete_datasets') != 0:
        return budget
    retained = footprint['retained_encoded_bytes']
    budget.update(basis='previous_complete_census' if baseline else 'complete_census',
                  archive_observed_at_utc=footprint.get('observed_at_utc'),
                  current_heads_one_copy_bytes=footprint['current_encoded_bytes'],
                  all_retained_one_copy_bytes=retained,
                  D_one_copy_plus_reserve_bytes=retained + cold_reserve,
                  D_capacity_minus_one_copy_and_reserve_bytes=volumes['D']['total_bytes'] - retained - cold_reserve)
    return budget


def directory_inventory(folder, parents):
    """Roll up a completed scan already on disk, without walking the source tree."""
    if not (folder/'result.json').is_file():
        return []
    scan = json.loads((folder/'result.json').read_bytes())
    plan = json.loads((folder/'plan.json').read_bytes())
    if scan.get('contract') != plan.get('contract') or scan.get('created_at_utc') != plan.get('created_at_utc'):
        raise ValueError('directory census and plan differ')
    known = {r['path'] for r in plan['roots'] if r['directory']}
    known.update(r['path'] for r in plan['expanded_directories'])
    incomplete = {parent for name in scan['unresolved_roots'] for parent in (Path(name), *Path(name).parents)}
    rows = []
    for name, size in sorted(scan['directory_totals'].items()):
        path = Path(name)
        if name in known and path != path.parent and path.parent in parents:
            rows.append({'parent_group': str(path.parent), 'directory': name, 'allocated_bytes': size,
                         'unresolved_root_below': path in incomplete, 'scan_state': scan['state'],
                         'observed_at_utc': scan['observed_at_utc']})
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--version-costs', action='store_true',
                        help='Attribute historical bytes from individual SSD namespace receipts, counting shared objects once')
    parser.add_argument('--days', type=int, default=30, choices=range(1, 91), metavar='1..90')
    args = parser.parse_args()
    now = datetime.now(UTC)
    layout = json.loads(service_path('data_monitor/d_pack_layout.json', root=ROOT).read_bytes())
    model = layout.get('encoded_footprint') or {}
    if model.get('incomplete_datasets') and 'previous_complete' not in model:
        last = service_path('data_monitor/last_complete_archive_footprint.json', root=ROOT)
        if last.is_file():
            older = previous_complete_model(model, json.loads(last.read_bytes()))
            if older is not None:
                model['previous_complete'] = older
    if 'encoded_footprint' not in layout:
        from stockagent.data_sync.d_pack_layout_inventory import cached_encoded_footprint
        details = {}
        value = cached_encoded_footprint(layout, Path('/srv/stockagent-workspace/verify/d-pack-layout-metadata-v1'),
                                         Path('/srv/stockagent-packed'), now=now.timestamp(), dataset_output=details)
        if value is None:
            parser.error('no verified archive observations available')
        layout['encoded_footprint'] = value
        for r in layout['dataset_inventory']:
            r.update(details.get((r['authority'],r['dataset']), {}))
    output = args.output
    output.mkdir(mode=0o700, parents=True, exist_ok=True)
    if args.version_costs:
        from stockagent.data_sync.d_pack_layout_inventory import cached_encoded_footprint
        costs = {}
        sparse = []
        detail = cached_encoded_footprint(layout, Path('/srv/stockagent-workspace/verify/d-pack-layout-metadata-v1'),
                                          Path('/srv/stockagent-packed'), now=now.timestamp(),
                                          history_output=costs, sparse_output=sparse)
        if detail is None:
            parser.error('no dated namespace observations are available for version costs')
        rows = []
        for owner, amounts in sorted(costs.items(), key=lambda item:-sum(item[1].values())):
            authority, dataset = owner or ('shared','multiple namespaces')
            rows.append(dict(authority=authority, dataset=dataset, history_only_bytes=sum(amounts.values()),
                             zip_bytes=amounts['pack'], blob_bytes=amounts['blob'], inventory_bytes=amounts['inventory']))
        if sum(r['history_only_bytes'] for r in rows) != detail['history_only_encoded_bytes']:
            raise ValueError('history attribution does not reconcile to the global encoded union')
        csv_file(output, 'version_history_costs.csv', rows,
                 fields=['authority','dataset','history_only_bytes','zip_bytes','blob_bytes','inventory_bytes'])
        csv_file(output, 'head_sparse_packs.csv', sorted(sparse,key=lambda r:-r['encoded_bytes']),
                 fields=['authority','dataset','sha256','encoded_bytes','referenced_logical_bytes','file_references'])
        atomic_write_bytes(output/'version_cost_observation.json', json.dumps(detail, indent=2).encode(), mode=0o600)
    csv_file(output, 'archive_datasets.csv', layout['dataset_inventory'])
    landings = []
    csv_file(output, 'source_roots.csv', source_inventory(ROOT, layout, landing_rows=landings))
    csv_file(output, 'landing_volumes.csv', landings)
    workspace = Path('/srv/stockagent-workspace')
    parents = {'c': {Path('/'), Path('/root'), ROOT, ROOT/'artifacts', ROOT/'service_data',
                     Path('/srv'), Path('/var'), Path('/var/lib')},
               'e': {workspace, workspace/'downloads', workspace/'migration'}}
    for tier, groups in parents.items():
        directories = directory_inventory(output/(tier+'-census'), groups)
        if directories:
            csv_file(output, tier+'_directory_usage.csv', directories)
    merges = original_daily_merges(Path('/var/lib/stockagent/lakehouse-control/dataset-versions/operations'))
    if merges:
        csv_file(output,'observed_daily_merges.csv', ({'taipei_date':d,**v} for d,v in merges.items()))
    csv_file(output, 'daily_activity.csv', daily_activity(ROOT, layout, args.days, now=now, merges=merges))
    volumes = {}
    for key, path in [('C_host','/mnt/c'), ('C_WSL','/'), ('E_host','/mnt/e'),
                      ('E_ext4','/srv/stockagent-workspace'), ('D','/mnt/d')]:
        v = os.statvfs(path)
        volumes[key] = dict(total_bytes=v.f_blocks*v.f_frsize, used_bytes=(v.f_blocks-v.f_bfree)*v.f_frsize,
                            available_bytes=v.f_bavail*v.f_frsize)
    summary = {'observed_at_utc': now.isoformat(), 'volumes': volumes, 'presence_observed_at_utc':layout['observed_at_utc'],
        'archive': layout['encoded_footprint'], 'layout_groups': layout['groups'],
        'D_allocated_payload_bytes': layout['present_allocated_bytes_hardlinks_once'],
        'E_allocated_archive_bytes': layout['placed_E_allocated_bytes_hardlinks_once'],
        'source_input_bytes_all_providers_per_day': None, 'deletion_authorized': False}
    from stockagent.data_sync import packed_archive_headroom as headroom, packed_object_placement as placement
    request = headroom.workspace_request(placement.load_policy() or {})
    summary['tier_budget'] = tier_budget(layout['encoded_footprint'], volumes, cold_reserve=headroom.D_RESERVE_BYTES,
                                        workspace_target=request['available_bytes'] if request else None)
    atomic_write_bytes(output/'capacity.json', json.dumps(summary, indent=2).encode()+b'\n', mode=0o600)
    print(json.dumps({'archive_namespaces':len(layout['dataset_inventory']), 'output':str(output)}))


if __name__ == '__main__':
    main()
