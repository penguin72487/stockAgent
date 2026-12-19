"""Active C/E handoff observations keep the original per-namespace checks."""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

import pytest

from scripts import workspace_source_handoff_namespace as observer
from stockagent.data_sync import workspace_source_handoff as handoff


@pytest.mark.parametrize('size', [0, 1, 65535, 262144, 262145, 8 * 1024**2 + 1])
def test_digest_matches_entire_marker_and_never_follows_links(tmp_path, size):
    path = tmp_path / 'marker'
    payload = b'X' * size
    path.write_bytes(payload)
    assert observer._marker_sha256(path) == hashlib.sha256(payload).hexdigest()
    link = tmp_path / 'link'
    link.symlink_to(path)
    with pytest.raises(OSError):
        observer._marker_sha256(link)


@pytest.mark.parametrize('readonly,observe,preload', [
    (False, False, True), (False, True, False), (True, False, False)])
def test_only_repair_loads_transport_before_entering_namespace(readonly, observe, preload):
    fd = os.open('/proc/self/ns/mnt', os.O_RDONLY)
    try:
        req = dict(namespace_fd=fd, namespace_inode=os.fstat(fd).st_ino,
                   mounted_only=observe, verify_only=readonly)
        program = """
import scripts.workspace_source_handoff_namespace as h
import sys
def enter(request):
    print('stockagent.data_sync.transport_namespace_handoff' in sys.modules)
    print('stockagent.data_sync.packed_snapshots' in sys.modules)
h.common.enter = enter
h.attach = lambda request: {}
h.main()
"""
        result = subprocess.run([sys.executable, '-S', '-c', program], pass_fds=(fd,),
            cwd=Path.cwd(), check=True, text=True, input=json.dumps(req), capture_output=True, timeout=15)
        entered, packed, observed = result.stdout.splitlines()
        assert entered == str(preload) and observed == '{}'
        if not preload:
            assert packed == 'False'
    finally:
        os.close(fd)


@pytest.mark.parametrize('state,readonly,signal,expected', [
    ('active', False, 'mounted', [True]),
    ('active', False, 'absent', [True, False]),
    ('active', False, 'extra_text', [True]),
    ('active', False, 'wrong_exit', [True]),
    ('active', False, 'stdout', [True]),
    ('active', False, 'twice', [True, False]),
    ('active', True, 'mounted', [False]),
    ('active', True, 'absent', [False]),
    ('exchanged', False, 'mounted', [False]),
    ('exchanged', False, 'absent', [False]),
])
def test_one_locked_repair_requires_exact_absent_signal(
        tmp_path, monkeypatch, state, readonly, signal, expected):
    from scripts import relocate_provider_workspace as owner
    from stockagent.data_sync import transport_namespace_handoff as transport

    target = tmp_path / 'data_crypto_etf'
    target.mkdir()
    (target / 'download_summary.json').write_bytes(b'{}')
    uid = os.stat('/proc/self/ns/mnt').st_ino
    identity = handoff.inode(target)
    calls, independent, opened = [], [], []
    monkeypatch.setattr(handoff, 'ROOT', tmp_path)
    monkeypatch.setattr(handoff, 'SOURCE', target)
    monkeypatch.setattr(handoff, '_assert_retained', lambda _: target)
    monkeypatch.setattr(handoff, 'enrolled', lambda: ({},))
    monkeypatch.setattr(handoff.volume, 'check', lambda: True)

    def census(*, with_roots):
        assert with_roots
        fds = (os.open('/proc/self/ns/mnt', os.O_RDONLY), os.open('/', os.O_RDONLY | os.O_DIRECTORY))
        opened.extend(fds)
        return {uid: fds}

    @contextmanager
    def tree(*args):
        assert not readonly
        fd = os.open(target, os.O_RDONLY | os.O_DIRECTORY)
        opened.append(fd)
        try:
            yield fd
        finally:
            os.close(fd)

    def child(argv, **kwargs):
        data = json.loads(kwargs['input'])
        if 'path' in data:
            independent.append(True)
            assert kwargs['check'] and kwargs['timeout'] == 15
            return SimpleNamespace(stdout=':'.join(map(str, identity)))
        assert 0 < kwargs['timeout'] <= 90 and data['verify_only'] == readonly
        calls.append((data, kwargs))
        if signal == 'mounted' or signal == 'absent' and len(calls) == 2:
            return SimpleNamespace(returncode=0, stderr='', stdout=json.dumps(dict(
                verified=True, namespace_inode=uid, destination_identity=identity)))
        return SimpleNamespace(returncode=1 if signal == 'wrong_exit' else 75,
            stderr='source mount absent\n' + ('extra' if signal == 'extra_text' else ''),
            stdout='extra' if signal == 'stdout' else '')

    monkeypatch.setattr(owner, 'namespaces', census)
    monkeypatch.setattr(transport, 'prepared_tree', tree)
    monkeypatch.setattr(handoff.subprocess, 'run', child)
    journal = dict(state=state, placeholder_inode=1, original_lock_inode=2)
    if signal == 'mounted' or signal == 'absent' and len(expected) == 2:
        observed = handoff.mount_everywhere(journal, verify_only=readonly)
        assert len(observed) == len(independent) == 1
    else:
        with pytest.raises(RuntimeError, match='source namespace handoff failed'):
            handoff.mount_everywhere(journal, verify_only=readonly)
        assert independent == []
    assert [request['mounted_only'] for request, _ in calls] == expected
    if len(calls) == 2:
        original, repair = calls
        assert {**original[0], 'mounted_only': False} == repair[0]
        assert original[1]['pass_fds'] == repair[1]['pass_fds']
        assert original[1]['timeout'] >= repair[1]['timeout']
    for fd in opened:
        with pytest.raises(OSError):
            os.fstat(fd)
