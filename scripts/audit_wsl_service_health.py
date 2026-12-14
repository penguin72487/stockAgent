#!/usr/bin/env python3
"""Read-only WSL service, schedule, business receipt and volume census."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.sample_workflow_resources import property_blocks  # noqa: E402
from stockagent.data_sync.storage_automation import bounded_receipt  # noqa: E402


KINDS = 'service,timer,path,socket,mount,automount'
SCHEDULED = ('.timer', '.path', '.socket', '.automount')
ARMED = {'enabled', 'enabled-runtime'}
RUNTIME_ATTEMPT_UNITS = frozenset({
    'stockagent-boot-recovery-audit.service', 'stockagent-downloader-function-audit.service',
    'stockagent-public-nightly-acceptance.service', 'stockagent-remote-cold-artifact-ingress.service',
    'stockagent-shioaji-sdk-maintenance.service', 'stockagent-tw-public-release-archives.service',
})
DETAILS = ('Id', 'ActiveState', 'SubState', 'Result', 'ExecMainStatus', 'ExecMainCode',
           'ExecMainExitTimestamp', 'ExecMainExitTimestampMonotonic', 'NRestarts', 'TriggeredBy')
VOLUMES = {
    'C_guest': ('/', 'ext4'),
    'E_guest': ('/srv/stockagent-workspace', 'ext4'),
    'D_cold': ('/srv/stockagent-packed', '9p'),
    'C_windows': ('/mnt/c', '9p'),
    'D_windows': ('/mnt/d', '9p'),
    'E_windows': ('/mnt/e', '9p'),
}
# Source clocks, not mtime, decide freshness. Long interval receipts keep their
# actual business date; their own semantic gates still decide completeness.
EVIDENCE = {
    'boot': ('/var/lib/stockagent/boot-recovery/latest.json', 'observed_at_utc', 900,
             ('startup', 'boot_recovery')),
    'tw_paper': ('artifacts/operations/tw_day_trade_guardian/latest.json', 'observed_at_taipei', 300,
                 ('status', 'ready', 'session_state', 'session_date', 'components')),
    'public_acceptance': ('artifacts/operations/tw_public_nightly_acceptance/latest.json', 'started_at', 4*86400,
                          ('status', 'session', 'source_verified', 'ui_verified', 'business', 'futures_0845')),
    'downloader_acceptance': ('artifacts/data_quality/downloader_functions_shioaji_finlab_finmind/scheduled/latest.json',
                              'completed_at_utc', 4*86400, ('exit_code', 'active_blocked', 'registered_items')),
    'sdk_release': ('artifacts/operations/shioaji_sdk/status.json', 'observed_at_utc', 4*86400,
                    ('state', 'installed_version', 'available_version')),
    'sdk_schedule': ('artifacts/operations/shioaji_sdk/schedule.json', 'observed_at_utc', 4500,
                     ('state', 'installed_version')),
    'cold_return': ('/var/lib/stockagent-cold-artifacts/remote-ingress-status.json', 'observed_at_epoch', 900,
                    ('state', 'phase', 'remote_exit_code')),
    'security_retention': ('/var/lib/crowdsec-caddy/retention-status.json', 'time', 8*3600,
                          ('capacity_ok', 'log_bytes', 'limit_bytes')),
    'security_projection': ('/mnt/wsl/soc-enforcement-health/ubuntu.json', 'observed_at', 90,
                            ('healthy', 'reason', 'packet_path_verified')),
    'wazuh_holder': ('/mnt/c/SecurityServices/Wazuh/keepalive-status.json', 'Time', 180,
                     ('Phase', 'ContinuousHolder')),
}


def run_local(args):
    # Read installed definitions in the caller's verified mount namespace.
    # A long unit-file walk through PID 1 also stalls unrelated live queries
    # (including the timers this audit reads concurrently). Runtime state
    # must still come from the manager, never from the files on disk.
    if args[:2] == ['systemctl', 'list-unit-files'] and os.geteuid() == 0 and (
            os.readlink('/proc/self/ns/mnt') == os.readlink('/proc/1/ns/mnt')):
        return subprocess.run([*args, '--root=/'], check=True, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, text=True, timeout=60).stdout
    return subprocess.run(args, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          text=True, timeout=20).stdout


def systemd_list(run, subcommand, *args):
    rows = json.loads(run(['systemctl', subcommand, *args, '--no-pager', '--output=json']))
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise ValueError('invalid systemd list')
    return rows


def index(rows, key):
    result = {}
    for row in rows:
        unit = row.get(key)
        if not isinstance(unit, str) or not unit or unit in result:
            raise ValueError(f'invalid or duplicate {key}')
        result[unit] = row
    return result


def number(value):
    try:
        return int(value) if value else 0
    except (TypeError, ValueError):
        return 0


def classify(name, unit, installed, detail, triggers):
    state, sub = unit.get('active'), unit.get('sub')
    if detail.get('ActiveState') and detail['ActiveState'] != state:
        return 'changed_during_sample'
    if state == 'failed':
        return 'failed'
    if state in {'activating', 'deactivating', 'reloading', 'refreshing'}:
        return 'transitioning'
    if name.endswith(SCHEDULED):
        if state == 'active':
            return 'armed'
        if installed in ARMED:
            return 'enabled_not_armed'
    if state == 'active':
        return 'active_exited' if sub == 'exited' else 'active'
    if unit.get('load') == 'not-found':
        return 'definition_missing'
    if detail.get('Result') == 'exec-condition' and state == 'inactive':
        return 'condition_skipped'
    if detail.get('Result') not in (None, '', 'success'):
        return 'failed_last_attempt'
    if (number(detail.get('ExecMainExitTimestampMonotonic')) > 0
            and detail.get('ExecMainCode') == '1'):
        if detail.get('ExecMainStatus') == '75' or (
            name == 'stockagent-tw-public-release-archives.service' and detail.get('ExecMainStatus') == '76'
        ):
            return 'deferred_last_attempt'
        if detail.get('Result') == 'success' and detail.get('ExecMainStatus') == '0':
            return 'last_process_success'
        return 'nonzero_accepted_exit'
    if triggers:
        return 'scheduled_no_attempt_evidence'
    if installed in {'disabled', 'masked', 'masked-runtime'}:
        return 'not_enrolled'
    if installed in ARMED:
        return 'enabled_inactive_unverified'
    return 'definition_only' if not unit else 'inactive_unverified'


def manager_inventory(run=run_local, *, catalog=True):
    """Three inventory queries, one batch for attempts; never start a unit."""
    errors = {}
    started = time.monotonic()
    queries = {
        'loaded': ('list-units', '--all', '--plain', '--type=' + KINDS),
        'timers': ('list-timers', '--all'),
    }
    if catalog:
        queries['installed'] = ('list-unit-files', '--type=' + KINDS)
    timings = {}

    def timed(key, args):
        began = time.monotonic()
        try:
            return systemd_list(run, *args)
        finally:
            timings[key] = round((time.monotonic() - began)*1000, 2)

    with ThreadPoolExecutor(max_workers=len(queries)) as pool:
        pending = {key: pool.submit(timed, key, args) for key, args in queries.items()}
        data = {'installed': {}}
        for key, task in pending.items():
            try:
                rows = task.result()
                data[key] = index(rows, 'unit_file' if key == 'installed' else 'unit')
                if not data[key] and key in {'loaded', 'installed'}:
                    errors[key] = 'empty_inventory'
            except (OSError, ValueError, subprocess.SubprocessError) as error:
                data[key], errors[key] = {}, type(error).__name__
    loaded, definitions, timers = (data[key] for key in ('loaded', 'installed', 'timers'))
    triggers = defaultdict(list)
    for timer, item in timers.items():
        target = item.get('activates')
        if isinstance(target, str) and target.endswith('.service'):
            triggers[target].append(timer)
    def attempt_needed(name, row):
        if row.get('active') == 'failed' or name in RUNTIME_ATTEMPT_UNITS:
            return True
        return catalog and (row.get('active') != 'inactive' or name in triggers
                            or definitions.get(name, {}).get('state') in ARMED)

    services = {name for name, row in loaded.items() if name.endswith('.service')
                and row.get('load') == 'loaded' and attempt_needed(name, row)}
    details = {}
    if services:
        began = time.monotonic()
        try:
            raw = run(['systemctl', 'show', '--no-pager', '--property=' + ','.join(DETAILS), '--', *sorted(services)])
            details = {row['Id']: row for row in property_blocks(raw) if row['Id'] in services}
            if missing := set(services) - details.keys():
                errors['attempts'] = f'{len(missing)} services missing show evidence'
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            errors['attempts'] = type(error).__name__
        finally:
            timings['attempts'] = round((time.monotonic() - began)*1000, 2)
    rows = []
    for name in sorted(loaded.keys() | definitions.keys()):
        unit, definition = loaded.get(name, {}), definitions.get(name, {})
        detail, timer = details.get(name, {}), timers.get(name, {})
        related = sorted(set(triggers.get(name, ())) | set(detail.get('TriggeredBy', '').split()))
        state = classify(name, unit, definition.get('state'), detail, related)
        if name.endswith('.timer') and state == 'armed' and not number(timer.get('next')):
            # Elapsed boot-once and a timer whose target is still running are
            # legitimate. The canonical boot audit interprets recurring rules.
            state = 'armed_no_next_observed'
        description = unit.get('description')
        if definition.get('state') == 'transient' or (description or '').startswith('[systemd-run]'):
            description = None  # Do not copy caller command lines into reports.
        rows.append({'id': name, 'description': description,
                     'load': unit.get('load'), 'active': unit.get('active'), 'sub': unit.get('sub'),
                     'install': definition.get('state'), 'observation': state,
                     'result': detail.get('Result'), 'last_exit': detail.get('ExecMainStatus')
                     if number(detail.get('ExecMainExitTimestampMonotonic')) else None,
                     'last_exit_at': detail.get('ExecMainExitTimestamp') or None,
                     'restarts': detail.get('NRestarts') or None, 'triggers': related,
                     'timer_target': timer.get('activates'), 'next_epoch_us': timer.get('next'),
                     'last_trigger_epoch_us': timer.get('last')})
    return {'state': 'partial' if errors else 'observed', 'observation_errors': errors,
            'loaded_services': sum(n.endswith('.service') and v.get('load') == 'loaded' for n, v in loaded.items()),
            'installed_service_definitions': sum(n.endswith('.service') for n in definitions) if catalog else None,
            'catalog_requested': catalog, 'attempt_details_requested': len(services),
            'attempt_details_read': len(details), 'phase_ms': timings,
            'observation_counts': dict(Counter(row['observation'] for row in rows)),
            'elapsed_ms': round((time.monotonic() - started)*1000, 2), 'units': rows}


def mount_inventory(raw):
    rows = {}
    unescape = lambda s: re.sub(r'\\([0-7]{3})', lambda m: chr(int(m[1], 8)), s)
    for line in raw.splitlines():
        left, right = line.split(' - ', 1)
        fields, source = left.split(), right.split()
        rows[unescape(fields[4])] = {'device': fields[2], 'root': unescape(fields[3]),
                                      'fs': source[0], 'source': unescape(source[1])}
    return rows


def volume_inventory(mounts, volumes=VOLUMES, statvfs=os.statvfs):
    result = {}
    for role, (path, fs) in volumes.items():
        mount = mounts.get(path)
        # In particular, never take an E/D fallback directory on C as an
        # available work/cold volume or follow another filesystem's numbers.
        if not mount or mount['fs'] != fs:
            result[role] = {'path': path, 'state': 'mount_unverified'}
            continue
        try:
            usage = statvfs(path)
        except OSError as error:
            result[role] = {'path': path, 'state': 'unreadable', 'error_type': type(error).__name__}
            continue
        size, used = usage.f_blocks*usage.f_frsize, (usage.f_blocks-usage.f_bfree)*usage.f_frsize
        result[role] = {'path': path, 'state': 'measured', 'mount': mount,
                        'total_bytes': size, 'used_bytes': used, 'available_bytes': usage.f_bavail*usage.f_frsize,
                        'used_percent_of_total': round(100*used/size, 4) if size else None}
    return result


def clock_epoch(value):
    if type(value) in (float, int) and 0 < value < 2**40:
        return value
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value)
            return parsed.timestamp() if parsed.tzinfo else None
        except (ValueError, OverflowError):
            pass
    return None


def observed(path, clock, max_age, fields, now):
    evidence = bounded_receipt(path, (clock, *fields), now=now)
    values = evidence.pop('values', {})
    epoch = clock_epoch(values.get(clock))
    age = now - epoch if epoch else None
    evidence.update(observation_at=values.get(clock), age_seconds=round(age, 2) if age is not None else None,
                    evidence='fresh' if age is not None and -1 <= age <= max_age else 'unverified')
    return evidence, values


def selected(values, keys):
    return {key: values[key] for key in keys if key in values and type(values[key]) in (bool, str, int, float)}


def object_at(values, *path):
    for name in path:
        values = values.get(name) if isinstance(values, dict) else None
    return values if isinstance(values, dict) else {}


def business_evidence(now, boot_id):
    result = {}
    for domain, (path, clock, max_age, fields) in EVIDENCE.items():
        evidence, values = observed(ROOT/path, clock, max_age, fields, now)
        summary = selected(values, fields)
        if domain == 'boot':
            startup = object_at(values, 'startup')
            if startup.get('wsl_boot_id') != boot_id or not boot_id:
                evidence['evidence'] = 'unverified'
            summary.update(selected(object_at(values, 'boot_recovery'),
                                    ('local_infrastructure_ready', 'postgres_contract_read_verified')))
            summary.update(selected(startup, ('gateway_health_http', 'wsl_userspace_at_utc')))
            summary['lakehouse'] = selected(object_at(values, 'boot_recovery', 'lakehouse_control'),
                                            ('local_ready', 'ready', 'source_pause_confirmed'))
            summary['windows_holder_count'] = len(object_at(startup, 'windows_wsl_runtime').get('holders') or ())
        if domain == 'tw_paper':
            summary['components'] = {name: selected(row, ('state', 'status', 'ready'))
                                     for name, row in object_at(values, 'components').items() if isinstance(row, dict)}
        if domain == 'public_acceptance':
            summary['business'] = selected(object_at(values, 'business'), ('status', 'session'))
            summary['futures_0845'] = selected(object_at(values, 'futures_0845'), ('ready',))
        result[domain] = {**evidence, 'reported': summary}
    from stockagent.data_sync.storage_migration_health import public_status

    evidence, values = observed(ROOT/'artifacts/live/data_monitor/storage_status.json',
                                'generated_at_utc', 300, ('operations',), now)
    health = object_at(values, 'operations', 'migration_health')
    rendered = public_status(health, now=now) or {}
    observed_at = health.get('observed_at_utc')
    epoch = clock_epoch(observed_at)
    result['storage_migration'] = {**evidence, 'observation_at': observed_at,
        'age_seconds': round(now-epoch, 2) if epoch else None,
        'evidence': 'fresh' if epoch and -1 <= now-epoch <= 300 else 'unverified',
        'reported': selected(rendered, ('state', 'reason', 'E_available_bytes', 'E_target_bytes', 'E_next_batch_target_bytes',
                                      'D_available_bytes', 'D_target_bytes', 'D_next_batch_target_bytes',
                                      'catalog_completed', 'catalog_total')),
        'service_states': [selected(row, ('id', 'state', 'reason')) for row in rendered.get('services', ())
                           if isinstance(row, dict)]}
    return result


def census_read(path):
    """Summarize a previously performed census; do not rewalk or total aliases."""
    receipt = bounded_receipt(path, ('contract', 'state', 'observed_at_utc', 'scope',
                                    'planned_roots', 'completed_records', 'included_allocated_bytes'), now=time.time())
    values = receipt.pop('values', {})
    if values.get('contract') != 'stockagent.wsl_allocated_space_census.v1':
        values = {}
    return {**receipt, 'reported': values}


def run_wsl_windows(*, catalog=True):
    """Use the enrolled read-only interop path; never query a stopped distro."""
    from stockagent.data_sync.windows_cold_io import _windows_process_environment
    from stockagent.data_sync.desync_snapshots import SnapshotError

    wsl = '/mnt/c/Windows/System32/wsl.exe'
    try:
        env = _windows_process_environment()
        if not env:
            return {'state': 'unavailable'}

        def run(args):
            raw = subprocess.run([wsl, *args], check=True, capture_output=True, env=env, timeout=20).stdout
            if b'\0' in raw:
                return raw.decode('utf-16le').lstrip('\ufeff')
            return raw.decode('utf-8-sig')

        # Machine names in Lxss are outside the Linux unit inventory. Keep all
        # names from the canonical list, then inspect only enrolled running roles.
        def names(raw):
            return {line.strip() for line in raw.splitlines() if line.strip()}

        installed = names(run(['--list', '--quiet']))
        running = names(run(['--list', '--running', '--quiet']))
        if not installed or not running <= installed:
            return {'state': 'changed_or_unverified'}
        rows = {name: {'state': 'running' if name in running else 'stopped'} for name in sorted(installed)}
        if 'Wazuh-Security' in running:
            def wazuh(args):
                return run(['--distribution', 'Wazuh-Security', '--user', 'root', '--cd', '/', '--exec',
                            '/usr/bin/' + args[0], *args[1:]])

            rows['Wazuh-Security']['manager'] = manager_inventory(wazuh, catalog=catalog)
        return {'state': 'observed', 'distributions': rows}
    except (OSError, ValueError, SnapshotError, subprocess.SubprocessError) as error:
        return {'state': 'unverified', 'error_type': type(error).__name__}


def audit(*, windows=False, local_http=False, census=(), catalog=True):
    began = time.monotonic()
    owner_namespace = (Path('/proc/1/ns/mnt').readlink() == Path('/proc/self/ns/mnt').readlink())
    boot_id = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    now = time.time()
    volumes = volume_inventory(mount_inventory(Path('/proc/self/mountinfo').read_text())) if owner_namespace else {}
    business = business_evidence(now, boot_id)
    local = manager_inventory(catalog=catalog)
    windows_result = run_wsl_windows(catalog=catalog) if windows else {'state': 'not_requested'}
    products = {'state': 'not_requested'}
    auxiliary = {'state': 'not_requested'}
    if local_http:
        from scripts.audit_service_latency_coverage import product_probe_snapshot
        products = product_probe_snapshot()
    if catalog:
        from scripts.audit_service_latency_coverage import auxiliary_schedule_snapshot
        auxiliary = auxiliary_schedule_snapshot()
    return {'schema_version': 1, 'observed_at_utc': datetime.fromtimestamp(now, UTC).isoformat(),
            'boot_id': boot_id, 'pid1_mount_namespace': owner_namespace,
            'coverage': ('Manager inventory and selected existing function receipts; no orders, downloads, restarts, '
                         'data scans or deletions. No unlisted business proof is inferred from a running service.'),
            'local_manager': local, 'auxiliary_schedules': auxiliary, 'windows_wsl': windows_result, 'storage': volumes,
            'business_evidence': business, 'product_probes': products, 'historical_census': [census_read(p) for p in census],
            'elapsed_ms': round((time.monotonic() - began)*1000, 2)}


def attention(report):
    managers = {'local': report['local_manager']}
    windows = report['windows_wsl']
    managers.update({name: row['manager'] for name, row in windows.get('distributions', {}).items() if 'manager' in row})
    issues = []
    for name, manager in managers.items():
        if manager['state'] != 'observed':
            issues.append(f'{name}: incomplete manager observation')
        for row in manager['units']:
            if (row['observation'] in {'failed', 'failed_last_attempt'} or
                    row['observation'] == 'enabled_not_armed' and row['id'].startswith('stockagent-')):
                issues.append(f'{name}: {row["id"]}: {row["observation"]} ({row["result"] or "not reported"})')
    if not report['pid1_mount_namespace']:
        issues.append('storage: not in PID 1 mount namespace')
    issues.extend(f'{role}: {row["state"]}' for role, row in report['storage'].items() if row['state'] != 'measured')
    if windows['state'] not in {'observed', 'not_requested'}:
        issues.append('Windows: '+ windows['state'])
    if windows.get('distributions', {}).get('Wazuh-Security', {}).get('state') == 'stopped':
        issues.append('Wazuh-Security: stopped; collector/manager coverage not verified')
    for domain, row in report['business_evidence'].items():
        if row['evidence'] != 'fresh':
            issues.append(f'{domain}: receipt missing/stale/unverified')
        values = row['reported']
        if (any(values.get(key) is False for key in ('ready', 'healthy', 'capacity_ok', 'local_infrastructure_ready',
                                                      'ui_verified', 'source_verified'))
                or {'failed', 'not_verified', 'blocked', 'critical', 'cycle_failed', 'degraded'}
                & {values.get('state'), values.get('status')}):
            issues.append(f'{domain}: canonical function receipt reports a problem')
        if domain == 'downloader_acceptance' and values.get('exit_code') not in {None, 0}:
            issues.append(f'{domain}: canonical audit exit={values["exit_code"]}; not complete')
        if domain == 'wazuh_holder' and values.get('Phase') not in {None, 'holding'}:
            issues.append(f'{domain}: {values["Phase"]}')
        if domain == 'storage_migration':
            for volume in ('E', 'D'):
                available, wanted = (values.get(volume + key) for key in ('_available_bytes', '_target_bytes'))
                if type(available) is int and type(wanted) is int and available < wanted:
                    issues.append(f'{volume}: below enrolled reserve in storage receipt')
    for row in report['product_probes'].get('probes', ()):
        if row.get('http_status') in {401, 403}:
            issues.append(f'{row["path"]}: access restricted; functionality not observed')
        elif row.get('http_status') != 200 or row.get('response_valid') is not True:
            issues.append(f'{row["path"]}: failed local HTTP/schema probe')
        elif row.get('health') in {'blocked', 'degraded', 'critical', 'failed'}:
            issues.append(f'{row["path"]}: HTTP reachable; health {row["health"]}')
    return issues


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--windows', action='store_true', help='also inspect known running WSL security distribution')
    parser.add_argument('--runtime-only', action='store_true',
                        help='skip installed/auxiliary catalogs and inspect exit details for failures and key owners only')
    parser.add_argument('--local-http', action='store_true', help='run existing six local read-only product probes')
    parser.add_argument('--census', type=Path, action='append', default=[], help='read an already completed census JSON')
    parser.add_argument('--json', action='store_true', help='print the complete report including every discovered unit')
    parser.add_argument('--output', type=Path, help='write a new private receipt without replacing old evidence')
    args = parser.parse_args(argv)
    report = audit(windows=args.windows, local_http=args.local_http, census=args.census, catalog=not args.runtime_only)
    report['attention'] = issues = attention(report)
    if args.output:
        from scripts.sample_workflow_resources import write_receipt
        write_receipt(args.output, report)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False))
    else:
        manager = report['local_manager']
        count = manager['installed_service_definitions']
        print(f"已載入服務 {manager['loaded_services']}；服務定義 {count if count is not None else '本輪未掃描'}；"
              f"共 {len(manager['units'])} 個服務／觸發器／掛載項。耗時 {report['elapsed_ms']:.1f} ms。")
        for role, row in report['storage'].items():
            if row['state'] == 'measured':
                print(f"{role:<10} 已用 {row['used_bytes']/2**30:9.2f} GiB ({row['used_percent_of_total']:.2f}%)；"
                      f"可用 {row['available_bytes']/2**30:8.2f} GiB")
        for issue in issues:
            print(f'注意：{issue}')
        if args.output:
            print(f'完整私有收據：{args.output}')
    return 75 if issues else 0


if __name__ == '__main__':
    raise SystemExit(main())
