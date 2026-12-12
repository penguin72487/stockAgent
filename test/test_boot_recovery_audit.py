"""Boot readiness needs matching owner scope and all infrastructure gates."""
from copy import deepcopy
from datetime import UTC, datetime, timedelta
import json
from types import SimpleNamespace

import pytest

from scripts import audit_boot_recovery as audit


@pytest.fixture
def scene(tmp_path, monkeypatch):
    report = {'startup': {'gateway_health_http': 200,
                         'windows_wsl_runtime': {'holders': [{'pid': 7}]},
                         'wsl_boot_id': 'same-kernel', 'wsl_userspace_at_utc': '2026-10-04T17:41:05+00:00'},
              'timers': {'a.timer': {'UnitFileState': 'enabled', 'ActiveState': 'active'}},
              'timer_schedule_findings': [], 'product_probes': {'health': 'blocked'}}
    units = {unit: {'ActiveState': 'active'} for unit in audit.PROFILES}
    failures = set()
    monkeypatch.setattr(audit, 'prepare_windows_observer_environment', lambda: {'state': 'verified'})
    monkeypatch.setattr(audit, 'build_recovery_report', lambda: deepcopy(report))
    monkeypatch.setattr(audit, 'snapshot', lambda: deepcopy(units))
    monkeypatch.setattr(audit, 'control_verification_readiness', lambda _: {'required': False, 'ready': True})
    monkeypatch.setattr(audit, 'lakehouse_readiness', lambda **_: {'required': False, 'ready': True})
    monkeypatch.setattr(audit, 'acquisition_storage_readiness', lambda: {'required': True, 'ready': True})
    monkeypatch.setattr(audit.os, 'readlink', lambda _: 'owner-namespace')

    def run(args, **_):
        if args[0] == 'runuser':
            return SimpleNamespace(returncode=0, stdout='2' if 'database' in failures else str(audit.SCHEMA_VERSION))
        return SimpleNamespace(returncode=2 if 'mount' in failures else 0)

    monkeypatch.setattr(audit.subprocess, 'run', run)
    monkeypatch.setattr(audit.sys, 'argv', ['audit', '--state-root', str(tmp_path)])
    return report, units, failures, tmp_path


def execute(scene):
    with pytest.raises(SystemExit) as exit:
        audit.main()
    return exit.value.code, json.loads((scene[3] / 'latest.json').read_text())


@pytest.mark.parametrize('recovered', [True, False])
def test_transient_gateway_startup_rechecked_once_without_losing_first_observation(scene, monkeypatch, recovered):
    scene[0]['startup'].update(gateway_health_http=None, gateway_health_error='URLError')
    second = {'gateway_health_http':200} if recovered else {'gateway_health_http':None,'gateway_health_error':'TimeoutError'}
    attempts = []
    def probe():
        attempts.append(True)
        return second
    monkeypatch.setattr(audit, 'gateway_health_sample', probe)
    code, report = execute(scene)
    assert code == (0 if recovered else 75) and attempts == [True]
    assert report['startup']['gateway_health_error'] == 'URLError'
    check = report['boot_recovery']['gateway_health_probe']
    assert check['gateway_health_http'] is None and check['recheck'] == second and check['rechecked_at_utc']


def test_audit_uses_verified_bridge_without_copying_other_environment(monkeypatch):
    from stockagent.data_sync import windows_cold_io
    monkeypatch.setenv('WSL_INTEROP', '/run/WSL/1_interop')
    monkeypatch.setenv('STOCKAGENT_AUDIT_TEST', 'original')
    monkeypatch.setattr(windows_cold_io, '_windows_process_environment',
        lambda: {'WSL_INTEROP': '/run/WSL/42_interop', 'STOCKAGENT_AUDIT_TEST': 'unrelated'})
    assert audit.prepare_windows_observer_environment() == {'state': 'verified'}
    assert audit.os.environ['WSL_INTEROP'] == '/run/WSL/42_interop'
    assert audit.os.environ['STOCKAGENT_AUDIT_TEST'] == 'original'


def test_failed_bridge_admission_preserves_failure_and_caller_environment(monkeypatch):
    from stockagent.data_sync import windows_cold_io
    from stockagent.data_sync.desync_snapshots import SnapshotError
    monkeypatch.setenv('WSL_INTEROP', '/run/WSL/1_interop')
    def unavailable():
        raise SnapshotError('no verified bridge')
    monkeypatch.setattr(windows_cold_io, '_windows_process_environment', unavailable)
    assert audit.prepare_windows_observer_environment() == {'state': 'unavailable', 'error_type': 'SnapshotError'}
    assert audit.os.environ['WSL_INTEROP'] == '/run/WSL/1_interop'


def test_closed_market_or_blocked_settlement_does_not_hide_infrastructure(scene):
    code, result = execute(scene)
    assert code == 0
    assert result['boot_recovery']['local_infrastructure_ready'] is True
    assert result['product_probes']['health'] == 'blocked'


@pytest.mark.parametrize('gate', ['mount', 'database', 'holder', 'http', 'owner', 'timer', 'timer_schedule',
                                'namespace', 'control', 'lakehouse', 'acquisition_storage'])
def test_http_200_alone_is_not_boot_acceptance(scene, monkeypatch, gate):
    report, units, failures, _ = scene
    if gate in {'mount', 'database'}:
        failures.add(gate)
    elif gate == 'holder':
        report['startup']['windows_wsl_runtime']['holders'] = []
    elif gate == 'http':
        report['startup']['gateway_health_http'] = 503
    elif gate == 'owner':
        units['syncthing@root.service']['ActiveState'] = 'failed'
    elif gate == 'timer':
        report['timers']['a.timer']['ActiveState'] = 'inactive'
    elif gate == 'timer_schedule':
        report['timer_schedule_findings'] = [{'finding': 'no_next_trigger'}]
    elif gate == 'control':
        monkeypatch.setattr(audit, 'control_verification_readiness', lambda _: {'required': True, 'ready': False})
    elif gate == 'lakehouse':
        monkeypatch.setattr(audit, 'lakehouse_readiness', lambda **_: {'required': True, 'ready': False})
    elif gate == 'acquisition_storage':
        monkeypatch.setattr(audit, 'acquisition_storage_readiness',
                            lambda: {'required': True, 'ready': False, 'alias_issues': [{'source': 'fixture'}]})
    else:
        monkeypatch.setattr(audit.os, 'readlink', lambda path: 'interactive' if '/self/' in path else 'owner')
    code, result = execute(scene)
    assert code == 75
    assert result['boot_recovery']['local_infrastructure_ready'] is False


def test_first_observation_is_preserved_per_userspace_lifetime(scene):
    execute(scene)
    first = next(scene[3].glob('first-*.json'))
    original = first.read_bytes()
    scene[2].add('mount')
    assert execute(scene)[0] == 75
    assert first.read_bytes() == original
    scene[0]['startup']['wsl_userspace_at_utc'] = '2026-10-04T17:42:05+00:00'
    execute(scene)
    assert len(list(scene[3].glob('first-*.json'))) == 2
    assert not list(scene[3].glob('*.tmp'))


def test_timed_out_mount_writes_the_rest_of_the_recovery_receipt(scene, monkeypatch):
    original = audit.subprocess.run

    def timed_out(command, **kwargs):
        if command[0] == 'bash' and command[1].endswith('mount_backup_transport.sh'):
            raise audit.subprocess.TimeoutExpired(command, kwargs['timeout'])
        return original(command, **kwargs)

    monkeypatch.setattr(audit.subprocess, 'run', timed_out)
    code, result = execute(scene)
    boot = result['boot_recovery']
    assert code == 75 and boot['local_infrastructure_ready'] is False
    assert boot['mount_probes']['mount_backup_transport.sh'] == {'ready': False, 'state': 'timed_out'}
    assert boot['postgres_contract_read_verified'] is True


@pytest.mark.parametrize('recovered', [True, False])
def test_database_timeout_rechecks_once_and_requires_exact_schema(scene, monkeypatch, recovered):
    original = audit.subprocess.run
    attempts = []

    def transient(command, **kwargs):
        if command[0] == 'runuser':
            attempts.append(command)
            if len(attempts) == 1 or not recovered:
                raise audit.subprocess.TimeoutExpired(command, kwargs['timeout'])
        return original(command, **kwargs)

    monkeypatch.setattr(audit.subprocess, 'run', transient)
    code, result = execute(scene)
    boot = result['boot_recovery']
    assert len(attempts) == 2 and attempts[0] == attempts[1]
    assert code == (0 if recovered else 75)
    assert boot['postgres_probe']['previous_state'] == 'timed_out'
    assert boot['postgres_contract_read_verified'] is recovered


def test_timed_out_timer_snapshot_cannot_certify_a_healthy_boot(monkeypatch):
    def timed_out():
        raise audit.subprocess.TimeoutExpired(['systemctl', 'show'], 15)

    monkeypatch.setattr(audit, 'schedule_snapshot', timed_out)
    monkeypatch.setattr(audit, 'startup_snapshot', lambda *, recovery_only: {'gateway_health_http': 200})
    report = audit.build_recovery_report()
    assert report['observation_errors'] == {'timers': 'TimeoutExpired'}
    assert report['timers'] == {} and report['startup']['gateway_health_http'] == 200


def test_timed_out_critical_owner_snapshot_remains_visible(scene, monkeypatch):
    def timed_out():
        raise audit.subprocess.TimeoutExpired(['systemctl', 'show'], 30)

    monkeypatch.setattr(audit, 'snapshot', timed_out)
    code, result = execute(scene)
    assert code == 75 and result['observation_errors'] == {'critical_owners': 'TimeoutExpired'}
    assert set(result['boot_recovery']['unavailable_critical_owners']) == set(audit.PROFILES)


def test_explicitly_disabled_continuous_provider_lane_does_not_require_duplicate_owner(scene):
    unit = 'stockagent-finmind-complement.service'
    scene[1][unit] = {'LoadState': 'loaded', 'UnitFileState': 'disabled',
                     'ActiveState': 'inactive', 'Result': 'success'}
    code, result = execute(scene)
    assert code == 0
    assert result['boot_recovery']['inactive_disabled_provider_lanes'] == [unit]
    assert result['boot_recovery']['production_owner_states'][unit]['ActiveState'] == 'inactive'


@pytest.mark.parametrize('unit,state', [
    ('stockagent-discord-bot.service', 'inactive'),
    ('stockagent-finmind-complement.service', 'failed'),
])
def test_disabled_gateway_or_failed_provider_remains_a_boot_failure(scene, unit, state):
    scene[1][unit] = {'LoadState': 'loaded', 'UnitFileState': 'disabled',
                     'ActiveState': state, 'Result': 'exit-code' if state == 'failed' else 'success'}
    code, result = execute(scene)
    assert code == 75
    assert unit in result['boot_recovery']['unavailable_critical_owners']


@pytest.mark.parametrize('failure', [None, 'stale', 'future', 'degraded', 'no_registration', 'incomplete', 'disabled', 'public_policy', 'last_failed', 'last_deferred'])
def test_selected_control_role_requires_fresh_success(tmp_path, failure):
    now = datetime.now(UTC)
    policy = tmp_path / 'policy.json'
    policy.write_text('{}')
    policy.chmod(0o644 if failure == 'public_policy' else 0o600)
    status = tmp_path / 'status.json'
    value = {'state': 'ready', 'observed_at_utc': now.isoformat(),
             'registered_release_count': 1, 'verified_release_count': 1, 'errors': []}
    if failure == 'stale':
        value['observed_at_utc'] = (now - timedelta(minutes=6)).isoformat()
    elif failure == 'future':
        value['observed_at_utc'] = (now + timedelta(minutes=1)).isoformat()
    elif failure == 'degraded':
        value['state'] = 'degraded'
    elif failure == 'no_registration':
        value.update(registered_release_count=0, verified_release_count=0)
    elif failure == 'incomplete':
        value['verified_release_count'] = 0
    status.write_text(json.dumps(value))
    timer = {'UnitFileState': 'disabled' if failure == 'disabled' else 'enabled', 'ActiveState': 'active'}
    service = {'LoadState': 'loaded', 'Result': 'success', 'ExecMainStatus': '0'}
    if failure == 'last_failed':
        service.update(Result='exit-code', ExecMainStatus='1')
    elif failure == 'last_deferred':
        service['ExecMainStatus'] = '75'
    result = audit.control_verification_readiness(
        {'stockagent-control-release-verification.timer': timer}, policy=policy, status=status, now=now, service=service)
    assert result['required'] is True and result['ready'] is (failure is None)


def test_unselected_control_role_does_not_become_a_boot_requirement(tmp_path):
    assert audit.control_verification_readiness({}, policy=tmp_path / 'absent') == {'required': False, 'ready': True}
