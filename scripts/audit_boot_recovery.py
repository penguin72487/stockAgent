#!/usr/bin/env python3
"""Keep automatic boot observations using the canonical service audit."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import uuid


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.audit_service_latency_coverage import gateway_health_sample, schedule_snapshot, startup_snapshot, timer_schedule_findings
from scripts.install_boot_recovery_policies import PROFILES, snapshot
from stockagent.control._schema import SCHEMA_VERSION
from stockagent.data_sync.storage_automation import bounded_receipt, systemd_observations, lakehouse_readiness


# The existing finite-priority scheduler replaces these continuous provider
# lanes when they are explicitly disabled. Observing that selection must not
# start a duplicate downloader merely to satisfy a boot audit. Trading, gateway
# and storage owners remain required even if their enablement was changed.
OPTIONAL_DISABLED_PROVIDER_LANES = frozenset({
    'stockagent-finmind-free.service', 'stockagent-finmind-sponsor.service',
    'stockagent-finmind-complement.service',
})


def prepare_windows_observer_environment() -> dict:
    """Select a verified bridge before starting any audit probes.

    A leftover /run/WSL/1_interop socket can exist but fail native queries.
    Selection is only transport admission: the real holder/readiness probes
    below still have to succeed, and no service environment is changed.
    """
    from stockagent.data_sync.desync_snapshots import SnapshotError
    from stockagent.data_sync.windows_cold_io import _windows_process_environment
    try:
        environment = _windows_process_environment()
    except (OSError, SnapshotError, subprocess.SubprocessError) as error:
        return {'state': 'unavailable', 'error_type': type(error).__name__}
    if environment is None:
        return {'state': 'not_applicable'}
    bridge = environment.get('WSL_INTEROP')
    if not isinstance(bridge, str) or not bridge:
        return {'state': 'unavailable', 'error_type': 'MissingVerifiedBridge'}
    os.environ['WSL_INTEROP'] = bridge
    return {'state': 'verified'}


def inactive_disabled_provider_lanes(units: dict) -> list[str]:
    return [name for name, row in units.items() if name in OPTIONAL_DISABLED_PROVIDER_LANES
            and row.get('LoadState') == 'loaded' and row.get('UnitFileState') == 'disabled'
            and row.get('ActiveState') == 'inactive' and row.get('Result') == 'success']


def acquisition_storage_readiness() -> dict:
    from stockagent.data_sync.workspace_volume import ENROLLMENT

    unit = Path('/etc/systemd/system/stockagent-e-workspace-mount.service')
    if not (ENROLLMENT.exists() or ENROLLMENT.is_symlink() or unit.is_file()):
        return {'required': False, 'ready': True}
    from scripts.check_downloader_functions import workspace_checks

    checks, rows, error = workspace_checks()
    issues = [row for row in rows if row['state'] != 'passed']
    return {'required': True, 'ready': checks['workspace_mount'] == 'passed' and not issues,
            'checks': checks, 'error': error, 'journalled_aliases': len(rows), 'alias_issues': issues}


def control_verification_readiness(
    timers: dict, *,
    policy: Path = Path('/etc/stockagent/control-release-verification.json'),
    status: Path = Path('/var/lib/stockagent/control-release-verification/status.json'),
    now: datetime | None = None,
    service: dict | None = None,
) -> dict:
    """Admit the selected role from a fresh semantic result, not timer activity."""
    if not policy.exists() and not policy.is_symlink():
        return {'required': False, 'ready': True}
    observed = now or datetime.now(UTC)
    receipt = bounded_receipt(status, ('state', 'observed_at_utc', 'registered_release_count',
                                      'verified_release_count', 'errors'), now=observed.timestamp())
    value = receipt.get('values', {})
    try:
        info = policy.lstat()
        policy_valid = (stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid()
                        and not info.st_mode & 0o077)
        timestamp = datetime.fromisoformat(value.get('observed_at_utc', ''))
        age = (observed - timestamp).total_seconds()
        fresh = timestamp.tzinfo is not None and 0 <= age <= 300
    except (OSError, ValueError, TypeError):
        policy_valid, fresh = False, False
    timer = timers.get('stockagent-control-release-verification.timer', {})
    scheduler_ready = timer.get('UnitFileState') == 'enabled' and timer.get('ActiveState') == 'active'
    if service is None:
        service = systemd_observations({'code': 'stockagent-control-release-verification'})['code']['service']
    service_ready = (service.get('LoadState') == 'loaded' and service.get('Result') == 'success'
                     and service.get('ExecMainStatus') == '0')
    registered, verified = value.get('registered_release_count'), value.get('verified_release_count')
    result_ready = (type(registered) is int and registered > 0 and type(verified) is int
                    and verified == registered and value.get('state') == 'ready' and value.get('errors') == [])
    return {'required': True, 'ready': policy_valid and scheduler_ready and service_ready and fresh and result_ready,
            'policy_valid': policy_valid, 'scheduler_ready': scheduler_ready,
            'last_service_success': service_ready,
            'receipt_fresh': fresh, 'receipt': receipt}


def atomic_json(path: Path, value: dict) -> None:
    temporary = path.with_name(path.name + '.' + uuid.uuid4().hex + '.tmp')
    try:
        temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')
        temporary.chmod(0o600)
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def first_json(path: Path, value: dict) -> None:
    temporary = path.with_name(path.name + '.' + uuid.uuid4().hex + '.tmp')
    try:
        temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')
        temporary.chmod(0o600)
        try:
            os.link(temporary, path)  # Publish complete JSON without replacing history.
        except FileExistsError:
            pass
    finally:
        temporary.unlink(missing_ok=True)


def probe_guard(command, *, timeout, expected_stdout=None):
    try:
        result = subprocess.run(command, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return {'ready': False, 'state': 'timed_out'}
    except OSError:
        return {'ready': False, 'state': 'unavailable'}
    ready = result.returncode == 0 and (expected_stdout is None or result.stdout.strip() == expected_stdout)
    return {'ready': ready, 'state': 'verified' if ready else 'rejected', 'exit_code': result.returncode}


def probe_database():
    command = ['runuser', '-u', 'postgres', '--', 'psql', '-X', '-At', '-q',
               '-v', 'ON_ERROR_STOP=1', '-d', 'stockagent_control',
               '-c', 'BEGIN READ ONLY; SELECT version FROM stockagent_control.contract_version; COMMIT;']
    result = probe_guard(command, timeout=10, expected_stdout=str(SCHEMA_VERSION))
    if result['state'] == 'timed_out':
        # One bounded end-to-end recheck for a transient busy host. A rejected
        # query or wrong schema remains a failure on the first observation.
        result = {**probe_guard(command, timeout=10, expected_stdout=str(SCHEMA_VERSION)),
                  'previous_state': 'timed_out'}
    return result


def build_recovery_report():
    """Collect the current boot gates. Performance profiling has its own owner."""
    errors = {}
    try:
        timers = schedule_snapshot()['timers']
        if not timers:
            errors['timers'] = 'MissingTimerObservation'
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        timers = {}
        errors['timers'] = type(error).__name__
    candidates = timer_schedule_findings(timers, [])
    names = {row['target'] for row in candidates if row['target'].endswith('.service')}
    owners = systemd_observations({unit: unit.removesuffix('.service') for unit in names}) if names else {}
    service_rows = [{'unit': unit, 'active_state': value['service'].get('ActiveState', 'unknown')}
                    for unit, value in owners.items()]
    startup = startup_snapshot(recovery_only=True)
    return {'schema_version': 1, 'observed_at_utc': datetime.now(UTC).isoformat(),
            'coverage_boundary': 'current_boot_owner_mount_timer_and_database_evidence',
            'startup': startup, 'timers': timers, 'observation_errors': errors,
            'timer_schedule_findings': timer_schedule_findings(timers, service_rows)}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-root', type=Path, default=Path('/var/lib/stockagent/boot-recovery'))
    args = parser.parse_args()
    args.state_root.mkdir(parents=True, mode=0o700, exist_ok=True)
    observer_environment = prepare_windows_observer_environment()
    report = build_recovery_report()
    try:
        units = snapshot()
    except (OSError, subprocess.SubprocessError) as error:
        units = {}
        report.setdefault('observation_errors', {})['critical_owners'] = type(error).__name__
    disabled_provider_lanes = inactive_disabled_provider_lanes(units)
    unavailable = [name for name in PROFILES if units.get(name, {}).get('ActiveState') != 'active'
                   and name not in disabled_provider_lanes]
    mounts = {'mount_packed_d_cold.sh': '--check', 'mount_backup_transport.sh': '--check-mount'}
    # The workflow query and PostgreSQL readback do not consume mount
    # results. Overlap these independent probes within the unit deadline.
    with ThreadPoolExecutor(max_workers=2) as observer:
        database = observer.submit(probe_database)
        workflow = observer.submit(lakehouse_readiness, repo_root=ROOT)
        mount_probes = {name: probe_guard(['bash', str(ROOT/'scripts'/name), command], timeout=30)
                        for name, command in mounts.items()}
        database_probe = database.result()
        lakehouse = workflow.result()
    guards = {name: result['ready'] for name, result in mount_probes.items()}
    database_ready = database_probe['ready']
    startup = report['startup']
    runtime = startup.get('windows_wsl_runtime') or {}
    observed_namespace = os.readlink('/proc/self/ns/mnt')
    owner_namespace = os.readlink('/proc/1/ns/mnt')
    inactive_timers = [name for name, row in report['timers'].items()
                       if row.get('UnitFileState') == 'enabled' and row.get('ActiveState') != 'active']
    control_verification = control_verification_readiness(report['timers'])
    acquisition_storage = acquisition_storage_readiness()
    gateway = {key:startup[key] for key in ('gateway_health_http','gateway_health_error') if key in startup}
    gateway_ready = gateway.get('gateway_health_http') == 200
    if (gateway.get('gateway_health_http') is None and gateway.get('gateway_health_error') in
            {'URLError', 'TimeoutError', 'ConnectionRefusedError', 'ConnectionResetError'}):
        # The public reader may be starting while mount/database probes run.
        # Keep the first failure and require one real response after those probes.
        gateway['rechecked_at_utc'] = datetime.now(UTC).isoformat()
        gateway['recheck'] = gateway_health_sample()
        gateway_ready = gateway['recheck'].get('gateway_health_http') == 200
    local_ready = (not unavailable and all(guards.values()) and database_ready
                   and gateway_ready
                   and len(runtime.get('holders', [])) == 1
                   and observed_namespace == owner_namespace
                   and not inactive_timers and not report['timer_schedule_findings'] and not report.get('observation_errors')
                   and control_verification['ready'] and lakehouse.get('local_ready', lakehouse['ready'])
                   and acquisition_storage['ready'])
    report['boot_recovery'] = {
        'local_infrastructure_ready': local_ready,
        'gateway_health_probe': gateway,
        'windows_observer_transport': observer_environment,
        'unavailable_critical_owners': unavailable,
        'inactive_disabled_provider_lanes': disabled_provider_lanes,
        'inactive_enabled_timers': inactive_timers,
        'mount_guards': guards,
        'mount_probes': mount_probes,
        'transport_probe_scope': 'active_enrolled_mount',
        'postgres_contract_read_verified': database_ready,
        'postgres_probe': database_probe,
        'control_release_verification': control_verification,
        'lakehouse_control': lakehouse,
        'acquisition_storage': acquisition_storage,
        'observed_mount_namespace': observed_namespace,
        'owner_mount_namespace': owner_namespace,
        'production_owner_states': units,
        'claim_boundary': (
            'Current local infrastructure and canonical service/data projections. '
            'Closed markets, source gaps and blocked settlement remain visible. '
            'Collection success is not cold-boot, broker-fill or full-history backup acceptance.'
        ),
    }
    identity = startup.get('wsl_boot_id', 'unknown')
    userspace = startup.get('wsl_userspace_at_utc')
    stamp = datetime.fromisoformat(userspace).strftime('%Y%m%dT%H%M%S%fZ') if userspace else 'userspace-unknown'
    first = args.state_root / f'first-{identity}-{stamp}.json'
    # Keep the first observation for each userspace lifetime. WSL can restart
    # systemd repeatedly without changing its kernel boot_id.
    first_json(first, report)
    atomic_json(args.state_root / 'latest.json', report)
    print(json.dumps({'local_infrastructure_ready': local_ready, 'receipt': str(args.state_root / 'latest.json'),
                      'unavailable_critical_owners': unavailable, 'collection_completed': True}))
    raise SystemExit(0 if local_ready else 75)


if __name__ == '__main__':
    main()
