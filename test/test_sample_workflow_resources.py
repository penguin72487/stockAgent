import json
import stat

import pytest

from scripts import sample_workflow_resources as resources


def _service(*, invocation='same', identity=(2, 100), block='8:64 rbytes=10 wbytes=5'):
    return {
        'Id': 'example.service', 'InvocationID': invocation,
        'ExecMainStartTimestampMonotonic': 0,
        'CPUUsageNSec': 100, 'IOReadBytes': None, 'IOWriteBytes': None,
        'cgroup_v2': {'identity': list(identity), 'io': resources.parse_cgroup_io(block)},
    }


def test_fallback_io_counts_physical_devices_once():
    before = _service()
    after = _service(block='8:64 rbytes=15 wbytes=9\n8:80 rbytes=8 wbytes=4')
    delta = resources.interval({'example.service': before}, after, 1)
    assert (delta['read_bytes'], delta['write_bytes'], delta['io_source']) == (13, 8, 'cgroup_v2')
    assert delta['io_by_device']['8:64'] == {'read_bytes': 5, 'write_bytes': 4}
    before.update(IOReadBytes=10, IOWriteBytes=5)
    after.update(IOReadBytes=23, IOWriteBytes=13)
    delta = resources.interval({'example.service': before}, after, 1)
    assert (delta['read_bytes'], delta['write_bytes'], delta['io_source']) == (13, 8, 'systemd')


def test_missing_or_replaced_cgroup_is_not_zero_io():
    before = _service()
    for invalid in (_service(identity=(2, 101)), _service(block=''), _service(block='8:64 rbytes=9 wbytes=5')):
        delta = resources.interval({'example.service': before}, invalid, 1)
        assert delta['io_source'] is None and delta['read_bytes'] is None
    restarted = _service(invocation='other', block='8:64 rbytes=20 wbytes=8')
    restarted['ExecMainStartTimestampMonotonic'] = 2
    delta = resources.interval({'example.service': before}, restarted, 1)
    assert delta['coverage'] == 'new_invocation_born_in_window' and delta['io_source'] is None


def test_cgroup_memory_keeps_anon_file_and_swap_separate(tmp_path):
    directory = tmp_path / 'system.slice' / 'example.service'
    directory.mkdir(parents=True)
    (directory / 'memory.stat').write_text('anon 12\nfile 80\nshmem 4\nkernel 7\n')
    (directory / 'memory.swap.current').write_text('17\n')
    (directory / 'io.stat').write_text('8:64 rbytes=10 wbytes=5\n')
    result = resources.read_cgroup('/system.slice/example.service', tmp_path)
    assert result['memory'] == {'anon': 12, 'file': 80, 'shmem': 4, 'kernel': 7, 'inactive_file': None, 'swap': 17}
    assert result['io']['8:64'] == {'read_bytes': 10, 'write_bytes': 5}
    assert resources.read_cgroup('/system.slice/../example.service', tmp_path) is None


def test_service_layout_includes_loaded_unloaded_definitions_and_timers(monkeypatch):
    def command(args, *, text):
        if args[1] == 'list-units':
            return json.dumps([{'unit': 'live.service', 'active': 'active', 'sub': 'running'}])
        if args[1] == 'show':
            assert 'live.service' in args
            assert 'Environment' not in args[-1] and 'ExecStart' not in args[-1]
            return 'Id=live.service\nReadWritePaths=/shared /var/lib/private-cache\n'
        if args[1] == 'list-unit-files':
            return json.dumps([{'unit_file': 'archived.service', 'state': 'disabled'}])
        assert args[1] == 'list-timers'
        return json.dumps([{'unit': 'maintain.timer', 'activates': 'live.service'}])

    monkeypatch.setattr(resources.subprocess, 'check_output', command)
    result = resources.service_layout()
    assert result['service_states'] == {'active/running': 1}
    assert result['loaded_services'] == [
        {'Id': 'live.service', 'ReadWritePaths': '/shared /var/lib/private-cache'},
    ]
    assert result['unit_files'][0]['unit_file'] == 'archived.service'
    assert result['timers'][0]['activates'] == 'live.service'


def test_receipt_is_private_and_never_overwrites(tmp_path):
    path = tmp_path / "sample.json"
    resources.write_receipt(path, {"count": 3})
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    with pytest.raises(FileExistsError):
        resources.write_receipt(path, {"count": 10})
    assert json.loads(path.read_text()) == {"count": 3}
