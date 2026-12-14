import json
from types import SimpleNamespace

import pytest

from scripts import audit_wsl_service_health as audit


@pytest.mark.parametrize(('state', 'result', 'code', 'expected'), [
    ('active', 'success', '0', 'active'),
    ('failed', 'timeout', '15', 'failed'),
    ('inactive', 'exec-condition', '0', 'condition_skipped'),
    ('inactive', 'success', '75', 'deferred_last_attempt'),
    ('inactive', 'success', '0', 'last_process_success'),
    ('inactive', 'success', '2', 'nonzero_accepted_exit'),
])
def test_distinguish_manager_state_from_exit_semantics(state, result, code, expected):
    detail = {'ActiveState': state, 'Result': result, 'ExecMainStatus': code, 'ExecMainCode': '1',
              'ExecMainExitTimestampMonotonic': '1000'}
    assert audit.classify('unit.service', {'active': state}, None, detail, []) == expected


def test_no_attempt_and_inconsistent_observations_are_not_passes():
    assert audit.classify('a.service', {'active': 'inactive'}, 'static', {}, ['a.timer']) == 'scheduled_no_attempt_evidence'
    assert audit.classify('a.service', {'active': 'failed'}, 'static', {'ActiveState': 'activating'}, []) == 'changed_during_sample'
    assert audit.classify('a.timer', {}, 'enabled', {}, []) == 'enabled_not_armed'


def test_inventory_batches_disjoint_control_lists_and_keeps_last_trigger():
    calls = []
    loaded = [{'unit': 'job.service', 'load': 'loaded', 'active': 'inactive', 'sub': 'dead'},
              {'unit': 'clock.timer', 'load': 'loaded', 'active': 'active', 'sub': 'waiting'}]
    replies = {'list-units': loaded, 'list-unit-files': [
        {'unit_file': 'orphan.service', 'state': 'disabled'}, {'unit_file': 'clock.timer', 'state': 'enabled'}],
        'list-timers': [{'unit': 'clock.timer', 'activates': 'job.service', 'next': 111, 'last': 99}]}

    def run(args):
        calls.append(args[1])
        if args[1] == 'show':
            assert args[-2:] == ['--', 'job.service']
            return 'Id=job.service\nActiveState=inactive\nResult=success\nExecMainStatus=75\n' \
                   'ExecMainCode=1\nExecMainExitTimestampMonotonic=1000\n'
        return json.dumps(replies[args[1]])

    result = audit.manager_inventory(run)
    rows = {row['id']: row for row in result['units']}
    assert sorted(calls) == ['list-timers', 'list-unit-files', 'list-units', 'show']
    assert result['state'] == 'observed'
    assert rows['clock.timer']['last_trigger_epoch_us'] == 99
    assert rows['clock.timer']['next_epoch_us'] == 111
    assert rows['job.service']['observation'] == 'deferred_last_attempt'
    assert rows['job.service']['triggers'] == ['clock.timer']
    assert rows['orphan.service']['observation'] == 'not_enrolled'
    calls.clear()
    result = audit.manager_inventory(run, catalog=False)
    assert 'list-unit-files' not in calls
    assert result['installed_service_definitions'] is None
    assert result['attempt_details_requested'] == 0
    assert 'show' not in calls
    assert result['loaded_services'] == 1


def test_only_local_installed_inventory_can_bypass_manager_in_its_mount_namespace(monkeypatch):
    from types import SimpleNamespace
    seen = []
    monkeypatch.setattr(audit.subprocess, 'run', lambda args, **kw:
                        seen.append((args,kw['timeout'])) or SimpleNamespace(stdout='[]'))
    monkeypatch.setattr(audit.os, 'geteuid', lambda: 0)
    monkeypatch.setattr(audit.os, 'readlink', lambda _: 'mnt:[10]')
    for cmd in ('list-unit-files','list-units','list-timers','show'):
        audit.run_local(['systemctl',cmd])
    assert seen[0]==(['systemctl','list-unit-files','--root=/'],60)
    assert all('--root=/' not in args and timeout==20 for args,timeout in seen[1:])
    monkeypatch.setattr(audit.os, 'readlink', lambda path: path)
    audit.run_local(['systemctl','list-unit-files'])
    assert '--root=/' not in seen[-1][0]


def test_partial_lookup_not_empty_success():
    def run(args):
        if args[1] == 'list-units':
            raise OSError('manager unavailable')
        return '[]'

    result = audit.manager_inventory(run)
    assert result['state'] == 'partial'
    assert result['observation_errors']['loaded'] == 'OSError'


def test_volume_observations_are_exact_mounts_not_c_fallback():
    mounts = audit.mount_inventory('1 0 8:1 / / rw - ext4 /dev/disk rw\n'
                                    '2 1 0:66 /data /a\\040b rw - 9p D: rw\n')
    paths = []

    def usage(path):
        paths.append(path)
        return SimpleNamespace(f_blocks=100, f_frsize=4096, f_bfree=22, f_bavail=10)

    report = audit.volume_inventory(mounts, {'C': ('/', 'ext4'), 'D': ('/a b', '9p'),
                                            'E': ('/missing', 'ext4')}, statvfs=usage)
    assert paths == ['/', '/a b']
    assert report['D']['mount']['root'] == '/data'
    assert report['C']['used_bytes'] == 78*4096
    assert report['C']['available_bytes'] == 10*4096
    assert report['E']['state'] == 'mount_unverified'


def test_source_clock_not_touch_time_controls_acceptance(tmp_path):
    path = tmp_path/'receipt.json'
    path.write_text('{"clock":"2026-12-01T00:00:00+08:00","ready":true,"private":"not exported"}')
    stamp = audit.clock_epoch('2026-12-01T00:00:00+08:00')
    evidence, values = audit.observed(path, 'clock', 10, ('ready',), stamp+11)
    assert evidence['evidence'] == 'unverified'
    assert evidence['age_seconds'] == 11
    assert values['ready'] is True and 'private' not in values
    assert audit.observed(path, 'clock', 10, (), stamp+2)[0]['evidence'] == 'fresh'
    assert audit.observed(path, 'clock', 10, (), stamp-2)[0]['evidence'] == 'unverified'
