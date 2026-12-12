import hashlib
import io
import json
from pathlib import Path
import subprocess
import sys
import threading
from types import SimpleNamespace

import pytest

from stockagent.data_sync import windows_cold_io as native
from stockagent.data_sync.desync_snapshots import SnapshotError


@pytest.mark.parametrize('member,allowed', [
    ('objects\\packs\\ab\\' + 'ab'*32 + '.zip', True),
    ('.local-state\\private-history\\objects\\packs\\ab\\' + 'ab'*32 + '.zip', True),
    ('objects\\packs\\00\\' + 'ab'*32 + '.zip', False),
    ('objects\\inventory\\ab\\' + 'ab'*32 + '.json.zst', False),
])
def test_large_native_hash_uses_only_the_exact_immutable_pack_namespace(monkeypatch, member, allowed):
    monkeypatch.setattr(native, 'windows_path', lambda _: 'D:\\stockagent-cold-primary\\packed\\' + member)
    path = Path('/srv/stockagent-packed') / member.replace('\\', '/')
    size = 13_653_057_165
    if allowed:
        assert native._configuration_on_checked_mount(path, mode='hash', expected_bytes=size)['expected_bytes'] == size
    else:
        with pytest.raises(SnapshotError, match='exact member bound'):
            native._configuration_on_checked_mount(path, mode='hash', expected_bytes=size)
    with pytest.raises(SnapshotError, match='exact read exceeds'):
        native._configuration_on_checked_mount(path, mode='read', expected_bytes=size)
    with pytest.raises(SnapshotError, match='exact member bound'):
        native._configuration_on_checked_mount(path, mode='hash', expected_bytes=native.MAX_HASH_BATCH_BYTES+1)


@pytest.mark.parametrize('initial,denied,expanded', [(65536, False, True),
                                                   (1048576, False, False),
                                                   (2097152, False, False),
                                                   (65536, True, True)])
def test_native_stdout_pipe_expansion_is_best_effort_and_never_shrinks(monkeypatch, initial, denied, expanded):
    calls = []
    def control(fd, operation, *args):
        calls.append((fd, operation, args))
        if operation == native.fcntl.F_GETPIPE_SZ:
            return initial
        if denied:
            raise PermissionError('pipe size not available')
        return args[0]
    monkeypatch.setattr(native.fcntl, 'fcntl', control)
    native._expand_native_stdout_pipe(SimpleNamespace(fileno=lambda: 12))
    assert calls[0][1] == native.fcntl.F_GETPIPE_SZ
    assert (len(calls) == 2) is expanded
    if expanded:
        assert calls[1] == (12, native.fcntl.F_SETPIPE_SZ, (1024*1024,))
    native._expand_native_stdout_pipe(None)


def test_native_launch_pipe_hint_preserves_all_stream_bytes(monkeypatch):
    import os
    popen = subprocess.Popen
    monkeypatch.setattr(native, '_native_command', lambda *_args, **_kwargs: 'synthetic')
    monkeypatch.setattr(native, '_windows_process_environment', lambda: dict(os.environ))
    monkeypatch.setattr(native.subprocess, 'Popen', lambda _args, **kwargs: popen(
        [sys.executable, '-c', 'import sys;sys.stdout.buffer.write(sys.stdin.buffer.read())'], **kwargs))
    process, errors = native._launch([{}])
    try:
        payload = bytes(range(256))*128
        result, _ = process.communicate(payload, timeout=10)
        assert process.returncode == 0 and result == payload
    finally:
        errors.close()


@pytest.mark.parametrize('linux_free,physical_free,required,accepted', [
    (293 * 1024**3, 30 * 1024**3, 32 * 1024**3, False),
    (293 * 1024**3, 32 * 1024**3, 32 * 1024**3, True),
    (30 * 1024**3, 293 * 1024**3, 32 * 1024**3, False),
])
def test_workspace_admission_distinguishes_verified_capacity_refusal(
        tmp_path, monkeypatch, linux_free, physical_free, required, accepted):
    from stockagent.data_sync import recovery_queue
    original_read_text = Path.read_text
    monkeypatch.setattr(Path, 'read_text', lambda path, *a, **kw:
                        'fixture-microsoft' if str(path) == '/proc/sys/kernel/osrelease'
                        else original_read_text(path, *a, **kw))
    monkeypatch.setattr(native.subprocess, 'run', lambda *_a, **_kw: SimpleNamespace(stdout='ext4\n'))
    monkeypatch.setattr(native.os, 'statvfs', lambda *_: SimpleNamespace(f_bavail=linux_free, f_frsize=1))
    probes = []
    def physical(config):
        probes.append(config)
        return physical_free
    monkeypatch.setattr(recovery_queue, 'physical_free_bytes', physical)
    if accepted:
        result = native.admit_workspace(tmp_path, required, windows_distribution='fixture')
        assert result == {'filesystem': 'ext4', 'physical_free_bytes': min(linux_free, physical_free),
                          'required_bytes': required}
    else:
        with pytest.raises(native.WorkspaceCapacityDeferred, match='real physical free space') as caught:
            native.admit_workspace(tmp_path, required, windows_distribution='fixture')
        assert isinstance(caught.value, SnapshotError)  # Existing callers remain compatible.
        assert caught.value.physical_free_bytes == min(linux_free, physical_free)
        assert caught.value.required_bytes == required
    assert probes == [{'windows_distribution': 'fixture', 'powershell': native.POWERSHELL}]


def test_non_d_read_and_hash_use_exact_regular_bytes(tmp_path):
    path = tmp_path / 'bytes.bin'
    value = bytes(range(256)) * 4097
    path.write_bytes(value)
    assert native.windows_path(path) is None
    assert native.hash_file(path) == hashlib.sha256(value).hexdigest()


def test_immutable_lake_hash_uses_native_hash_without_opening_stream(tmp_path, monkeypatch):
    path = tmp_path/'member.parquet'
    path.write_bytes(b'fixture')
    expected = hashlib.sha256(b'fixture').hexdigest()
    monkeypatch.setattr(native, 'windows_path',
                        lambda selected: 'D:\\stockagent-immutable-lake\\member.parquet')
    monkeypatch.setattr(native, 'binary_reader', lambda *_a, **_k: pytest.fail('forbidden read mode'))
    calls = []
    def hash_many(paths, **_kwargs):
        calls.append(paths)
        return {path: expected}
    monkeypatch.setattr(native, 'hash_many', hash_many)
    assert native.hash_file(path) == expected
    assert calls == [[path]]


@pytest.mark.parametrize('failure',['startup-once','startup-exhausted','nonempty-failure','other-error','empty-file'])
def test_read_retry_only_accepts_empty_known_interop_startup_and_preserves_first_byte(monkeypatch,failure):
    value=b'\x00\xffevery byte matters'
    launched=[]
    class Process:
        def __init__(self,data,code):
            self.stdin=io.BytesIO();self.stdout=io.BufferedReader(io.BytesIO(data));self.code=code
        def wait(self,**kwargs):return self.code
        def poll(self):return self.code
    def launch(*args,**kwargs):
        index=len(launched)
        fail=failure=='startup-exhausted' or index==0 and failure not in {'empty-file'}
        data=(value if failure=='nonempty-failure' else b'') if fail else (b'' if failure=='empty-file' else value)
        error=b'<3>WSL (123) ERROR: UtilAcceptVsock:273: accept4 failed 110' if failure!='other-error' else b'file is unavailable'
        process=Process(data,1 if fail else 0);launched.append(process)
        return process,io.BytesIO(error if fail else b'')
    monkeypatch.setattr(native,'windows_path',lambda p:'D:\\stockagent-cold-primary\\fixed')
    monkeypatch.setattr(native,'_process',launch)
    monkeypatch.setattr(native.time,'sleep',lambda n:None)
    if failure in {'startup-exhausted','nonempty-failure','other-error'}:
        with pytest.raises(SnapshotError):
            with native.binary_reader(Path('/srv/stockagent-packed/fixed')) as stream:stream.read()
        assert len(launched)==(3 if failure=='startup-exhausted' else 1)
    else:
        with native.binary_reader(Path('/srv/stockagent-packed/fixed')) as stream:
            assert stream.read()==(b'' if failure=='empty-file' else value)
        assert len(launched)==(2 if failure=='startup-once' else 1)
    assert all(p.stdout.closed for p in launched)


@pytest.mark.parametrize('failure',['once','exhausted','different'])
def test_read_retries_empty_admission_before_any_native_file_process(monkeypatch,failure):
    attempts=[];payload=b'\x00\xfforiginal native bytes'
    class Process:
        def __init__(self):
            self.stdin=io.BytesIO();self.stdout=io.BufferedReader(io.BytesIO(payload))
        def wait(self,**_kwargs):return 0
        def poll(self):return 0
    def launch(*_args,**_kwargs):
        attempts.append(True)
        if failure!='once' or len(attempts)==1:
            raise SnapshotError(native._NO_INTEROP_MESSAGE if failure!='different' else 'source missing')
        return Process(),io.BytesIO()
    monkeypatch.setattr(native,'windows_path',lambda _path:'D:\\stockagent-cold-primary\\fixed')
    monkeypatch.setattr(native,'_process',launch)
    monkeypatch.setattr(native.time,'sleep',lambda _n:None)
    if failure=='once':
        with native.binary_reader(Path('/fixed')) as stream:assert stream.read()==payload
        assert len(attempts)==2
    else:
        with pytest.raises(SnapshotError):
            with native.binary_reader(Path('/fixed')):pytest.fail('no native file process was started')
        assert len(attempts)==(3 if failure=='exhausted' else 1)


@pytest.mark.parametrize('failure', ['startup', 'midstream', 'none'])
def test_opted_in_native_read_bounds_idle_and_preserves_every_byte(monkeypatch, failure):
    import os
    payload = b'\x00\xffevery byte matters'
    read_fd, write_fd = os.pipe()
    writer = os.fdopen(write_fd, 'wb', buffering=0)
    class Process:
        def __init__(self):
            self.stdin = io.BytesIO()
            self.stdout = os.fdopen(read_fd, 'rb')
            self.code = 0 if failure == 'none' else None
            self.terminated = False
        def wait(self, **kwargs): return self.code
        def poll(self): return self.code
        def terminate(self):
            self.terminated, self.code = True, -15
            writer.close()
    process = Process()
    launches = []
    def launch(*args, **kwargs):
        launches.append(True)
        return process, io.BytesIO()
    monkeypatch.setattr(native, 'windows_path', lambda p: 'D:\\stockagent-cold-primary\\fixed')
    monkeypatch.setattr(native, '_process', launch)
    if failure != 'startup': writer.write(payload)
    if failure == 'none': writer.close()
    try:
        if failure == 'none':
            with native.binary_reader(Path('/fixed'), read_idle_timeout=0.02) as stream:
                assert stream.read() == payload
        else:
            with pytest.raises(SnapshotError, match='inactivity timeout'):
                with native.binary_reader(Path('/fixed'), read_idle_timeout=0.02) as stream:
                    assert failure == 'midstream'
                    assert stream.read(1) + stream.read(65536) == payload
                    stream.read(1)
        assert len(launches) == 1  # Unknown idle failures are never silently retried.
        assert process.terminated == (failure != 'none')
        assert process.stdout.closed
    finally:
        writer.close()
        process.stdout.close()


def test_d_mapping_cannot_silently_normalize_parent_traversal(monkeypatch):
    monkeypatch.setattr(Path, 'resolve', lambda self: self)
    monkeypatch.setattr(Path, 'is_symlink', lambda self: False)
    assert native.windows_path(Path('/mnt/d/stockagent-cold-primary/packed/objects/a.blob')) == (
        'D:\\stockagent-cold-primary\\packed\\objects\\a.blob')
    with pytest.raises(SnapshotError, match='Unsafe'):
        native.windows_path(Path('/mnt/d/stockagent-cold-primary/packed/../outside.bin'))


def test_d_redirect_rejected_before_native_process_launch(monkeypatch):
    monkeypatch.setattr(Path, 'resolve', lambda self: Path('/redirected'))
    with pytest.raises(SnapshotError, match='Redirected'):
        native.windows_path(Path('/srv/stockagent-packed/objects/a.blob'))


def test_partial_append_needs_exact_sha_before_native_process():
    with pytest.raises(SnapshotError, match='prefix'):
        native.BinaryWriter(Path('/mnt/d/stockagent-cold-primary/incoming/a'), offset=1)


@pytest.mark.parametrize('offset,prefix', [(True, 'a'*64), (0, 'g'*64), (0, ''), (-1, 'a'*64)])
def test_native_resume_identity_rejected_before_process(offset, prefix):
    with pytest.raises(SnapshotError, match='prefix'):
        native.BinaryWriter(Path('/mnt/d/stockagent-cold-primary/incoming/a'),
                            offset=offset, prefix_sha256=prefix)


@pytest.mark.parametrize('failure', ['startup-once', 'startup-exhausted', 'quiet-once', 'quiet-exhausted',
                                    'quiet-partial', 'created-partial', 'nonempty', 'json-null', 'existing', 'append', 'other-error'])
def test_writer_retry_requires_empty_startup_no_input_and_absent_fresh_destination(tmp_path, monkeypatch, failure):
    path=tmp_path/'fresh.partial';launched=[];retry_endpoints=[]
    if failure in ('existing','append'):path.write_bytes(b'fixed-prefix')
    offset=12 if failure=='append' else 0
    class Process:
        def __init__(self, output, code):
            self.stdin=io.BytesIO();self.stdout=io.BytesIO(output);self.code=code
        def wait(self,**kwargs):return self.code
        def poll(self):return self.code
    def launch(*args,**kwargs):
        retry_endpoints.append(kwargs.get('retry_after'))
        fail=failure not in ('startup-once','quiet-once') or not launched
        ready=({'nonempty':b'nonempty invalid readiness','json-null':b'null'}.get(failure,b'')) if fail else (
            json.dumps({'state':'native_writer_ready','offset':offset}).encode()+b'\n')
        if failure in ('created-partial','quiet-partial'):path.write_bytes(b'partial to retain')
        p=Process(ready,1 if fail else 0)
        p.stockagent_interop_endpoint=f'/run/WSL/{len(launched)+10}_interop'
        launched.append(p)
        stderr=(b'file access denied' if failure=='other-error' else
                b'<3>WSL ERROR: UtilAcceptVsock:273: accept4 failed 110')
        return p,io.BytesIO(stderr if fail and not failure.startswith('quiet') else b'')
    monkeypatch.setattr(native,'_process',launch)
    monkeypatch.setattr(native, '_writer_readiness_line', lambda process, **_: process.stdout.readline(4096))
    monkeypatch.setattr(native.time,'sleep',lambda *a:None)
    if failure in ('startup-once','quiet-once'):
        writer=native.BinaryWriter(path);assert len(launched)==2 and writer.appended==0
        assert writer.process.stdin.getvalue()==b''
        writer.close();writer.process.stdin.close()
    else:
        with pytest.raises(SnapshotError,match='writer not ready'):
            native.BinaryWriter(path,offset=offset,prefix_sha256=('a'*64 if offset else None))
        assert len(launched)==(3 if failure in ('startup-exhausted','quiet-exhausted') else 1)
    assert retry_endpoints == [None]+[p.stockagent_interop_endpoint for p in launched[:-1]]
    assert all(p.stdout.closed for p in launched)
    if failure in ('existing','append'):assert path.read_bytes()==b'fixed-prefix'
    if failure in ('created-partial','quiet-partial'):assert path.read_bytes()==b'partial to retain'


@pytest.mark.parametrize('silent', [False, True])
def test_native_writer_finish_bounds_silent_process_and_preserves_partial(tmp_path, monkeypatch, silent):
    import tempfile
    target = tmp_path/'incoming.partial'
    payload = b'original observed bytes\x00\xff'
    script = '''
import hashlib, json, pathlib, sys, time
print(json.dumps({'state':'native_writer_ready','offset':0}), flush=True)
data = sys.stdin.buffer.read()
pathlib.Path(sys.argv[1]).write_bytes(data)
if sys.argv[2] == 'silent':
    time.sleep(60)
print(json.dumps({'flushed':True,'bytes':len(data),'sha256':hashlib.sha256(data).hexdigest()}), flush=True)
'''
    launched = []
    def launch(*_a, **_kw):
        errors = tempfile.TemporaryFile()
        process = subprocess.Popen([sys.executable, '-u', '-c', script, str(target),
                                    'silent' if silent else 'complete'],
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors)
        launched.append(process)
        return process, errors
    monkeypatch.setattr(native, '_process', launch)
    writer = native.BinaryWriter(target)
    try:
        writer.write(payload)
        if silent:
            with pytest.raises(SnapshotError, match='finish timeout'):
                writer.finish(timeout=0.1)
            with pytest.raises(SnapshotError, match='already failed'):
                writer.finish(timeout=0.1)
        else:
            result = writer.finish(timeout=5)
            assert result['sha256'] == hashlib.sha256(payload).hexdigest()
            assert writer.finish() == result
    finally:
        writer.close()
    assert len(launched) == 1 and launched[0].poll() is not None
    assert target.read_bytes() == payload


@pytest.mark.parametrize('partial,response,can_fall_back',[
    (False,b'',True),(True,b'',False),(False,b'partial',False)])
def test_silent_timeout_qualifies_only_fresh_absent_file_for_mounted_copy(
        tmp_path,monkeypatch,partial,response,can_fall_back):
    import io
    from types import SimpleNamespace
    target = tmp_path/'incoming.partial'
    def launch(path,**kw):
        if partial:
            path.write_bytes(b'keep')
        return SimpleNamespace(poll=lambda:1,wait=lambda **kw:1,stdin=io.BytesIO(),stdout=io.BytesIO()),io.BytesIO()
    def timeout(*args,**kw):
        raise native._BatchNotReady('writer-readiness-timeout',response)
    monkeypatch.setattr(native,'_process',launch)
    monkeypatch.setattr(native,'_writer_readiness_line',timeout)
    with pytest.raises(SnapshotError) as failure:
        native.BinaryWriter(target)
    assert isinstance(failure.value,native.NativeWriterNotStarted) is can_fall_back
    if partial:
        assert target.read_bytes()==b'keep'


@pytest.mark.parametrize('prefix', [b'', b'partial startup output'])
def test_native_writer_silent_startup_has_deadline_and_never_sends_input(tmp_path, monkeypatch, prefix):
    import tempfile
    processes = []
    errors = []
    def launch(*_a, **_kw):
        stderr = tempfile.TemporaryFile()
        script = ('import sys,time; sys.stdout.buffer.write('+repr(prefix)+'); sys.stdout.flush(); '
                  'sys.stderr.write("<3>WSL ERROR: UtilAcceptVsock:273: accept4 failed 110"); '
                  'sys.stderr.flush(); time.sleep(60)')
        process = subprocess.Popen([sys.executable, '-c', script],
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=stderr)
        processes.append(process)
        errors.append(stderr)
        return process, stderr
    monkeypatch.setattr(native, '_process', launch)
    with pytest.raises(SnapshotError, match='writer not ready'):
        native.BinaryWriter(tmp_path/'untouched.partial', startup_timeout=0.1)
    assert len(processes) == 1 and processes[0].poll() is not None
    assert processes[0].stdin.closed and processes[0].stdout.closed and errors[0].closed
    assert not (tmp_path/'untouched.partial').exists()


def test_native_io_uses_binary_filestream_not_9p_copy():
    code = native.SCRIPT.read_text()
    assert 'OpenStandardInput' in code and 'OpenStandardOutput' in code
    assert '[IO.FileMode]::CreateNew' in code and '$stream.Flush($true)' in code
    assert 'Retained prefix SHA differs' in code and 'AvailableFreeSpace' in code
    assert 'Copy-Item' not in code and 'Set-Content' not in code
    # Prefixes exceed 2 GiB: avoid PowerShell choosing Math.Min(Int32,Int32).
    assert '[Math]::Min([long]$buffer.Length, [long]($offset - $total))' in code


def test_nested_batch_metadata_does_not_pass_through_windows_environment():
    # A legitimate 160-extent original needs over 32,767 characters when its
    # metadata is base64 encoded. Pass the parsed object into a fresh scope;
    # command length stays fixed and no nested fields are serialized again.
    chunks = [{'path': 'D:\\stockagent-cold-primary\\' + 'a' * 150,
               'sha256': 'b' * 64, 'bytes': 1} for _ in range(160)]
    configs = [{'path': chunks[0]['path'], 'mode': 'hash-chunks',
                'expected_bytes': 160, 'chunks': chunks}]
    import base64
    assert len(base64.b64encode(json.dumps(configs[0]).encode())) > 32767
    command = native._native_command(configs, batched=True)
    assert command == native._native_command([], batched=True)
    assert '& { param($stockagentBinaryBatchConfig)' in command
    assert '$config = $stockagentBinaryBatchConfig' in command
    assert '$env:STOCKAGENT_BINARY_IO_CONFIG =' not in command
    assert 'ConvertTo-Json -Compress -Depth' not in command
    standalone = native._native_command([{'path': 'D:\\stockagent-cold-primary\\one', 'mode': 'hash'}])
    assert "$env:STOCKAGENT_BINARY_IO_CONFIG='" in standalone


@pytest.mark.parametrize('on_e', [False, True])
def test_only_enrolled_backup_transport_maps_to_windows(monkeypatch, on_e):
    from stockagent.data_sync import transport_placement
    monkeypatch.setattr(Path, 'resolve', lambda self: self)
    monkeypatch.setattr(Path, 'is_symlink', lambda self: False)
    monkeypatch.setattr(transport_placement, 'on_e', lambda: on_e)
    expected = None if on_e else 'D:\\stockagent-backup-ingress-lab203\\.staging\\fixed\\member'
    assert native.windows_path(Path('/srv/stockagent-backup-ingress-lab203/.staging/fixed/member')) == expected
    assert native.windows_path(Path('/srv/unrelated-backup/member')) is None


@pytest.mark.parametrize('damage',['none','overlay','write'])
def test_enrolled_lake_allows_only_native_hash_on_its_actual_d_volume(monkeypatch,damage):
    from stockagent.data_sync import cold_primary,packed_backup
    path=Path('/srv/stockagent-d-volume/stockagent-immutable-lake/releases/fixed/data.parquet')
    monkeypatch.setattr(Path,'resolve',lambda self:self)
    monkeypatch.setattr(Path,'is_symlink',lambda self:False)
    monkeypatch.setattr(Path,'stat',lambda self:SimpleNamespace(st_dev=9 if self==path and damage=='overlay' else 7))
    monkeypatch.setattr(cold_primary,'_check_d_primary_mount',lambda root:None)
    monkeypatch.setattr(packed_backup,'mounted_volume',lambda root:(None,None,'D:'))
    assert native.windows_path(path)=='D:\\stockagent-immutable-lake\\releases\\fixed\\data.parquet'
    if damage=='none':
        assert native._configuration(path,mode='hash',expected_bytes=9*1024**2)['mode']=='hash'
    else:
        with pytest.raises(SnapshotError,match='read-only'):
            native._configuration(path,mode='write' if damage=='write' else 'hash',expected_bytes=9*1024**2)


@pytest.mark.parametrize('mode,namespace,allowed', [
    ('hash', 'stockagent-immutable-lake', True),
    ('read', 'stockagent-immutable-lake', False),
    ('write', 'stockagent-immutable-lake', False),
    ('copy', 'stockagent-immutable-lake', False),
    ('hash-chunks', 'stockagent-immutable-lake', False),
    ('hash', 'stockagent-immutable-lake-unrelated', False),
    ('hash', 'stockagent-cold-primary\\stockagent-immutable-lake', True),
    ('read', 'stockagent-cold-primary\\stockagent-immutable-lake', False),
    ('write', 'stockagent-cold-primary\\stockagent-immutable-lake', False),
    ('read', 'stockagent-cold-primary\\stockagent-completed-benchmark-scratch', True),
    ('read', 'stockagent-cold-primary\\stockagent-completed-offline-scratch', True),
    ('hash', 'stockagent-cold-primary\\stockagent-completed-offline-scratch', False),
    ('copy', 'stockagent-cold-primary\\stockagent-completed-benchmark-scratch', False),
    ('hash', 'stockagent-cold-primary\\stockagent-legacy-archive-stage', True),
    ('write', 'stockagent-cold-primary\\stockagent-legacy-archive-stage', False),
    ('read', 'stockagent-cold-primary\\stockagent-backup', False),
])
def test_windows_script_enforces_auxiliary_read_only_scope(mode, namespace, allowed):
    """Exercise the actual native guard, not just Python's path admission."""
    import os
    if not Path(native.POWERSHELL).is_file():
        pytest.skip('Windows native bridge is unavailable')
    try:
        native._windows_process_environment()
    except SnapshotError:
        pytest.skip('No verified Windows interop bridge')
    # The parent is deliberately absent, so even a broken guard cannot write
    # to an existing production file. A permitted hash reaches the normal
    # FileStream error; a rejected mode never reaches file I/O.
    path = f'D:\\{namespace}\\__stockagent_scope_test_{os.urandom(16).hex()}__\\member'
    config = {'mode': mode, 'path': path, 'expected_bytes': 0}
    token = os.urandom(16).hex()
    process, errors = native._launch([config], batched=True, startup_token=token)
    try:
        native._await_batch_ready(process, token)
        output, _ = process.communicate(json.dumps([config]).encode() + b'\n', timeout=60)
        errors.seek(0)
        failure = errors.read(4096)
        assert process.returncode != 0 and not output
        if allowed:
            assert b'STOCKAGENT_WINDOWS_BINARY_IO_FAILED' in failure
            assert b'Fixed D cold namespace required' not in failure
        else:
            assert b'Fixed D cold namespace required' in failure
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=15)
        if process.stdin is not None:
            process.stdin.close()
        process.stdout.close()
        errors.close()


@pytest.mark.parametrize('namespace', ['stockagent-completed-benchmark-scratch', 'stockagent-completed-offline-scratch'])
@pytest.mark.parametrize('damage', ['none', 'overlay', 'wrong-drive', 'write', 'copy', 'hash'])
def test_completed_encoding_native_access_is_read_only_on_its_actual_d_volume(monkeypatch, namespace, damage):
    from stockagent.data_sync import cold_primary, packed_backup
    path = Path('/srv/stockagent-d-volume')/namespace/'fixed/archive/payload/aa/encoding.zst'
    monkeypatch.setattr(Path, 'resolve', lambda self:self)
    monkeypatch.setattr(Path, 'is_symlink', lambda self:False)
    monkeypatch.setattr(Path, 'stat', lambda self:SimpleNamespace(st_dev=9 if self==path and damage=='overlay' else 7))
    checked=[]
    monkeypatch.setattr(cold_primary, '_check_d_primary_mount', lambda root:checked.append(root))
    monkeypatch.setattr(packed_backup, 'mounted_volume', lambda root:(None, None, 'C:' if damage=='wrong-drive' else 'D:'))
    mode = damage if damage in {'write', 'copy', 'hash'} else 'read'
    if damage == 'none':
        config = native._configuration(path, mode=mode, expected_bytes=9*1024**2)
        assert config['path'] == str(native.PureWindowsPath('D:/')/namespace/'fixed/archive/payload/aa/encoding.zst')
        assert config['mode'] == 'read' and config['expected_bytes'] == 9*1024**2
    else:
        with pytest.raises(SnapshotError, match='actual D volume and read-only'):
            native._configuration(path, mode=mode, expected_bytes=9*1024**2)
    assert checked == [Path('/srv/stockagent-packed')]


@pytest.mark.parametrize('admitted', [False, True])
@pytest.mark.parametrize('mode', ['read', 'write', 'hash'])
def test_native_legacy_encoding_requires_reviewed_dataset_and_read_only_mode(monkeypatch, admitted, mode):
    from stockagent.data_sync import cold_primary, packed_backup, legacy_artifact_archive as archive
    path = Path('/srv/stockagent-d-volume/stockagent-legacy-archive-stage/fixed/archive/payload/test.gz')
    monkeypatch.setattr(Path, 'resolve', lambda self: self)
    monkeypatch.setattr(Path, 'is_symlink', lambda self: False)
    monkeypatch.setattr(Path, 'stat', lambda self: SimpleNamespace(st_dev=7))
    monkeypatch.setattr(cold_primary, '_check_d_primary_mount', lambda root: None)
    monkeypatch.setattr(packed_backup, 'mounted_volume', lambda root: (None, None, 'D:'))
    monkeypatch.setattr(archive, 'reviewed_retired_stage_path', lambda p: admitted)
    if admitted and mode in {'read', 'hash'}:
        assert native._configuration(path, mode=mode, expected_bytes=5)['mode'] == mode
    else:
        with pytest.raises(SnapshotError, match='read-only|exact reviewed'):
            native._configuration(path, mode=mode, expected_bytes=5)


@pytest.mark.parametrize('count',[1,2])
def test_measured_mid_size_copy_uses_native_batch_or_single_tail_without_changing_bytes(tmp_path,monkeypatch,count):
    from stockagent.data_sync import offhost_backup
    data=b'x'*(9*1024**2);sha=hashlib.sha256(data).hexdigest();sources=[];members=[];calls=[]
    for i in range(count):
        p=tmp_path/('source'+str(i));p.write_bytes(data);sources.append(p)
        members.append((p,tmp_path/'target'/str(i),sha,len(data)))
    monkeypatch.setattr(native,'windows_path',lambda p: 'D:\\stockagent-cold-primary\\fixed' if p in sources
                        else 'D:\\stockagent-backup-ingress-lab203\\.staging\\fixed')
    def single(p,d,**options):
        calls.append(('single',1));d.parent.mkdir(parents=True,exist_ok=True);d.write_bytes(p.read_bytes())
    def batch(values):
        calls.append(('batch',len(values)))
        for p,d,s,n in values:d.parent.mkdir(parents=True,exist_ok=True);d.write_bytes(p.read_bytes())
    monkeypatch.setattr(native,'copy_verified',single);monkeypatch.setattr(native,'copy_many',batch)
    offhost_backup.copy_verified_many(members)
    assert calls==[('single',1)] if count==1 else calls==[('batch',2)]
    for p,d,s,n in members:
        assert p.read_bytes()==d.read_bytes()==data and hashlib.sha256(d.read_bytes()).hexdigest()==sha


@pytest.mark.parametrize('reserve', [True, '34359738368', 0, 32*1024**3-1, 65*1024**3])
def test_native_backup_copy_rejects_invalid_reserve_before_any_io(monkeypatch, reserve):
    monkeypatch.setattr(native, '_batch', lambda *a, **k: pytest.fail('must not start native process'))
    with pytest.raises(SnapshotError, match='32 GiB writer floor'):
        native.copy_many([], reserve_bytes=reserve)
    with pytest.raises(SnapshotError, match='32 GiB writer floor'):
        native.copy_verified(Path('/missing'), Path('/target'), expected_sha256='a'*64,
                             expected_bytes=1, reserve_bytes=reserve)


@pytest.mark.parametrize('reserve', [None, 32*1024**3])
def test_closed_private_export_forwards_exact_copy_reserve_without_changing_bytes(tmp_path, monkeypatch, reserve):
    from stockagent.data_sync import offhost_backup
    source, destination = tmp_path/'source', tmp_path/'target'
    value = b'original cold bytes -3.5'
    source.write_bytes(value)
    sha = hashlib.sha256(value).hexdigest()
    monkeypatch.setattr(native, 'windows_path', lambda p: 'D:\\stockagent-cold-primary\\fixed'
        if p == source else 'D:\\stockagent-backup-ingress-lab203\\.staging\\fixed')
    calls = []
    def copy(members, **kwargs):
        calls.append(kwargs)
        for s, d, digest, count in members:
            assert hashlib.sha256(s.read_bytes()).hexdigest() == digest and s.stat().st_size == count
            d.write_bytes(s.read_bytes())
    monkeypatch.setattr(native, 'copy_many', copy)
    offhost_backup.copy_verified_many([(source, destination, sha, len(value))],
        native_windows_io=True, **({} if reserve is None else {'native_reserve_bytes': reserve}))
    assert calls == ([{}] if reserve is None else [{'reserve_bytes': reserve}])
    assert source.read_bytes() == destination.read_bytes() == value


@pytest.mark.parametrize('damage', ['changed_source', 'wrong_sha', 'copy_failure'])
def test_native_copy_retains_partial_and_rejects_changed_source_or_wrong_proof(tmp_path, monkeypatch, damage):
    source, destination = tmp_path / 'source', tmp_path / 'staging/member.partial'
    value = b'fixed authoritative input'
    source.write_bytes(value)
    sha = hashlib.sha256(value).hexdigest()
    class Process:
        def __init__(self):
            self.stdin = io.BytesIO()
            self.stdout = io.BytesIO(json.dumps({'bytes': len(value), 'sha256': sha if damage != 'wrong_sha' else '0' * 64,
                                                'flushed': True}).encode())
        def wait(self, **kwargs): return 2 if damage == 'copy_failure' else 0
        def poll(self): return self.wait()
    def run(*args, **kwargs):
        destination.write_bytes(value)
        if damage == 'changed_source':source.write_bytes(b'changed primary')
        return Process(), io.BytesIO()
    monkeypatch.setattr(native, '_process', run)
    with pytest.raises(SnapshotError):
        native.copy_verified(source, destination, expected_sha256=sha, expected_bytes=len(value))
    assert destination.exists()


def test_native_copy_requires_regular_exact_source_before_process(tmp_path, monkeypatch):
    source = tmp_path / 'source';source.write_bytes(b'real bytes')
    monkeypatch.setattr(native, '_process', lambda *a, **k: pytest.fail('launched without an exact source'))
    with pytest.raises(SnapshotError, match='exact regular'):
        native.copy_verified(source, tmp_path / 'target', expected_sha256='a' * 64, expected_bytes=99)


def test_native_copy_is_exclusive_flushes_and_verifies_exact_source():
    code = native.SCRIPT.read_text()
    assert "mode -eq 'copy'" in code
    assert 'expected_sha256' in code and 'expected_bytes' in code and '.staging\\' in code
    assert '[IO.FileMode]::CreateNew' in code and '$stream.Flush($true)' in code


@pytest.mark.parametrize('damage', ['source_change', 'wrong_size'])
def test_native_hash_batch_cannot_accept_mutation_or_truncated_member(tmp_path, monkeypatch, damage):
    from stockagent.data_sync import cold_primary
    paths = [tmp_path / str(i) for i in range(2)]
    for p in paths:p.write_bytes(b'original exact bytes')
    monkeypatch.setattr(cold_primary, '_check_d_primary_mount', lambda root: None)
    monkeypatch.setattr(native, '_configuration_on_checked_mount', lambda p, **k: k)
    def batch(configs):
        if damage == 'source_change':paths[1].write_bytes(b'mutated bytes')
        return [{'bytes': c['expected_bytes'] - (damage == 'wrong_size'), 'sha256': 'a' * 64} for c in configs]
    monkeypatch.setattr(native, '_batch', batch)
    with pytest.raises(SnapshotError, match='changed'):
        native.hash_many(paths)


@pytest.mark.parametrize('failure', [None, 'before', 'after'])
def test_native_hash_batch_checks_authority_before_and_after_not_per_member(tmp_path, monkeypatch, failure):
    from stockagent.data_sync import cold_primary
    paths = [tmp_path/str(i) for i in range(16)]
    for path in paths:
        path.write_bytes(b'exact immutable member')
    events = []
    def guard(root):
        assert root == Path('/srv/stockagent-packed')
        events.append('guard')
        if failure == ('before' if len(events) == 1 else 'after'):
            raise SnapshotError('enrolled authority unavailable')
    def config(path, **options):
        events.append('member')
        return options
    def batch(configs):
        events.append('batch')
        return [{'bytes': c['expected_bytes'], 'sha256': 'a'*64} for c in configs]
    monkeypatch.setattr(cold_primary, '_check_d_primary_mount', guard)
    monkeypatch.setattr(native, '_configuration_on_checked_mount', config)
    monkeypatch.setattr(native, '_batch', batch)
    if failure:
        with pytest.raises(SnapshotError, match='authority unavailable'):
            native.hash_many(paths)
        if failure == 'before':
            assert events == ['guard']
    else:
        assert native.hash_many(paths) == {path: 'a'*64 for path in paths}
        assert events == ['guard']+['member']*16+['batch', 'guard']
    assert all(path.read_bytes() == b'exact immutable member' for path in paths)


@pytest.mark.parametrize('reject_member', [False, True])
def test_hash_metadata_can_overlap_but_every_path_must_join_before_payload(tmp_path, monkeypatch, reject_member):
    import threading
    from stockagent.data_sync import cold_primary
    paths = [tmp_path / str(index) for index in range(3)]
    for path in paths:
        path.write_bytes(b'exact source')
    barrier = threading.Barrier(3, timeout=5)
    checked = []
    def config(path, **options):
        barrier.wait()
        if reject_member and path == paths[1]:
            raise SnapshotError('redirected original member')
        checked.append(path)
        return options
    def batch(configs):
        assert set(checked) == set(paths)
        assert not reject_member
        return [{'bytes': item['expected_bytes'], 'sha256': 'a' * 64} for item in configs]
    monkeypatch.setattr(cold_primary, '_check_d_primary_mount', lambda *_: None)
    monkeypatch.setattr(native, '_configuration_on_checked_mount', config)
    monkeypatch.setattr(native, '_batch', batch)
    if reject_member:
        with pytest.raises(SnapshotError, match='redirected original member'):
            native.hash_many(paths)
    else:
        assert native.hash_many(paths) == {path: 'a' * 64 for path in paths}


@pytest.mark.parametrize('failure', [None, 'before', 'after', 'changed', 'short', 'excess',
                                    'unconsumed', 'partial_failure', 'startup-once',
                                    'startup-exhausted', 'other-error', 'consumer-error'])
def test_exact_native_stream_batch_keeps_order_bounds_and_all_lifecycle_guards(tmp_path, monkeypatch, failure):
    from stockagent.data_sync import cold_primary
    paths = [tmp_path / str(i) for i in range(2)]
    values = [b'\x00first', b'\xffsecond']
    for path, value in zip(paths, values, strict=True):
        path.write_bytes(value)
    # The same object can occur twice in one original, and must not deduplicate.
    members = [(paths[0], len(values[0])), (paths[1], len(values[1])), (paths[0], len(values[0]))]
    expected = values[0] + values[1] + values[0]
    launches, events = [], []
    def guard(root):
        events.append('guard')
        if failure == 'before' and not launches or failure == 'after' and launches:
            raise SnapshotError('authority unavailable')
    class Process:
        def __init__(self, output, code):
            self.stdin = io.BytesIO()
            self.stdout = io.BufferedReader(io.BytesIO(output))
            self.code = code
        def wait(self, **kwargs):return self.code
        def poll(self):return self.code
    def launch(configs, **options):
        assert options == {'batched': True}
        assert [c['expected_bytes'] for c in configs] == [n for _, n in members]
        startup = failure in {'startup-exhausted', 'other-error'} or failure == 'startup-once' and not launches
        output = b'' if startup else expected[:-1] if failure == 'short' else expected
        if failure == 'excess':output += b'!'
        p = Process(output, 1 if startup or failure == 'partial_failure' else 0)
        launches.append(p)
        stderr = (b'permission denied' if failure == 'other-error' else
                  b'<3>WSL ERROR: UtilAcceptVsock:273: accept4 failed 110')
        return p, io.BytesIO(stderr)
    monkeypatch.setattr(cold_primary, '_check_d_primary_mount', guard)
    monkeypatch.setattr(native, '_configuration_on_checked_mount', lambda path, **k: k)
    monkeypatch.setattr(native, '_launch', launch)
    monkeypatch.setattr(native.time, 'sleep', lambda n: None)
    def consume():
        with native.binary_reader_many(members) as stream:
            if failure == 'consumer-error':raise SnapshotError('consumer SHA mismatch')
            if failure == 'unconsumed':return
            actual = stream.read(len(expected))
            if actual != expected:raise SnapshotError('truncated exact member')
            if failure == 'changed':paths[1].write_bytes(b'changed')
    if failure in {None, 'startup-once'}:
        consume()
        assert len(launches) == (2 if failure else 1)
        assert events == ['guard'] * (3 if failure else 2)
    else:
        with pytest.raises(SnapshotError):consume()
        assert len(launches) == (0 if failure == 'before' else 3 if failure == 'startup-exhausted' else 1)
    assert all(p.stdin.closed and p.stdout.closed for p in launches)


@pytest.mark.parametrize('members', [[], [(Path('/fixed'), True)], [(Path('/fixed'), -1)],
                                    [(Path('/fixed'), 8 * 1024**3 + 1)],
                                    [(Path('/fixed'), 1)] * 17,
                                    [(Path('/fixed'), 8 * 1024**3)] * 3])
def test_native_stream_batch_rejects_unbounded_inputs_before_authority_or_process(members, monkeypatch):
    monkeypatch.setattr(native, '_launch', lambda *a, **k: pytest.fail('unbounded process'))
    with pytest.raises(SnapshotError, match='bounds'):
        with native.binary_reader_many(members):pass


def test_native_exact_stream_checks_each_filestream_size_before_and_after():
    script = native.SCRIPT.read_text()
    assert "Exact read member size differs" in script
    assert "Truncated exact read member" in script


def test_native_copy_batch_failure_keeps_every_partial(tmp_path, monkeypatch):
    members = []
    for i in range(2):
        source, dest = tmp_path / f'source-{i}', tmp_path / f'partial-{i}'
        source.write_bytes(b'preserved immutable bytes')
        members.append((source, dest, hashlib.sha256(source.read_bytes()).hexdigest(), source.stat().st_size))
    monkeypatch.setattr(native, '_configuration', lambda p, **k: k)
    def batch(configs):
        for source, dest, _, _ in members:dest.write_bytes(source.read_bytes())
        raise SnapshotError('batch stopped after writing partials')
    monkeypatch.setattr(native, '_batch', batch)
    with pytest.raises(SnapshotError):native.copy_many(members)
    assert all(source.exists() and dest.exists() for source, dest, _, _ in members)


def test_native_batch_requires_one_result_for_every_member(monkeypatch):
    class Process:
        returncode = 0
        stdout = io.BytesIO()
        stdin = io.BytesIO()
        def communicate(self, *args, **kwargs):return b'{"bytes": 1, "sha256": "a"}\n', None
        def poll(self):return 0
    monkeypatch.setattr(native, '_launch', lambda *a, **k: (Process(), io.BytesIO()))
    monkeypatch.setattr(native, '_await_batch_ready', lambda *a, **k: None)
    with pytest.raises(SnapshotError, match='omitted'):
        native._batch([{'mode': 'hash', 'expected_bytes': 1}] * 2)


@pytest.mark.parametrize('mode,count,total_excess,allowed', [
    ('hash', 128, False, True), ('hash', 129, False, False),
    ('copy', 17, False, False), ('copy', 16, False, True),
    ('hash', 128, True, False),
])
def test_larger_read_only_batches_keep_write_and_total_byte_bounds(monkeypatch, mode, count, total_excess, allowed):
    class ReachedProcess(Exception):
        pass
    def launch(*_args, **_kwargs):
        raise ReachedProcess
    monkeypatch.setattr(native, '_launch', launch)
    configs = [{'mode': mode, 'expected_bytes': 1024**3 if total_excess else 1}] * count
    with pytest.raises(ReachedProcess if allowed else SnapshotError):
        native._batch(configs)


def test_full_128_member_result_set_survives_exact_output_count_gate(monkeypatch):
    row = {'bytes': 1, 'sha256': 'a' * 64, 'io': 'windows-filestream-v1'}
    class Process:
        def __init__(self):
            self.stdout, self.stdin, self.returncode = io.BytesIO(), io.BytesIO(), 0
        def communicate(self, payload, **_kwargs):
            assert len(json.loads(payload)) == 128
            return (json.dumps(row).encode() + b'\n') * 128, None
        def poll(self):
            return self.returncode
    monkeypatch.setattr(native, '_launch', lambda *_args, **_kwargs: (Process(), io.BytesIO()))
    monkeypatch.setattr(native, '_await_batch_ready', lambda *_args, **_kwargs: None)
    assert native._batch([{'mode': 'hash', 'expected_bytes': 1}] * 128) == [row] * 128


def test_read_only_native_batch_stops_when_failed_peer_cancels(monkeypatch):
    cancel = threading.Event()
    class Process:
        def __init__(self):
            self.stdout = io.BytesIO()
            self.stdin = io.BytesIO()
            self.returncode = None
            self.terminated = False
            self.inputs = []
        def communicate(self, payload, *, timeout):
            self.inputs.append(payload)
            cancel.set()
            raise subprocess.TimeoutExpired('hash-process', timeout)
        def poll(self):
            return self.returncode
        def terminate(self):
            self.terminated = True
            self.returncode = -15
        def wait(self, **kwargs):
            return self.returncode
    process = Process()
    monkeypatch.setattr(native, '_launch', lambda *a, **k: (process, io.BytesIO()))
    monkeypatch.setattr(native, '_await_batch_ready', lambda *a, **k: None)
    with pytest.raises(SnapshotError, match='cancelled after peer'):
        native._batch([{'mode': 'hash', 'expected_bytes': 1}], cancel_event=cancel)
    assert process.terminated and len(process.inputs) == 1
    assert process.stdin.closed and process.stdout.closed


def test_cancellable_hash_retries_communicate_without_resending_input():
    process = subprocess.Popen(
        [sys.executable, '-c',
         'import sys,time; data=sys.stdin.buffer.readline(); time.sleep(1.1); sys.stdout.buffer.write(data)'],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        output, _ = native._communicate_cancellable_hash(process, b'one payload\n', threading.Event())
        assert output == b'one payload\n'
        assert process.returncode == 0
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()
        process.stdin.close()
        process.stdout.close()
        process.stderr.close()


def test_cancellation_is_never_applied_to_native_writes(monkeypatch):
    monkeypatch.setattr(native, '_launch', lambda *a, **k: pytest.fail('write must not launch'))
    with pytest.raises(SnapshotError, match='only for read-only'):
        native._batch([{'mode': 'copy', 'expected_bytes': 1}], cancel_event=threading.Event())


@pytest.mark.parametrize('failure',['startup-once','startup-exhausted','nonempty-failure','copy-startup','other-error'])
def test_native_batch_retries_only_an_empty_read_only_startup(monkeypatch,failure):
    launched=[]
    row=json.dumps({'bytes':5,'sha256':'a'*64}).encode()+b'\n'
    class Process:
        def __init__(self,output,code):
            self.stdout=io.BytesIO();self.stdin=io.BytesIO();self.output=output;self.returncode=code
        def communicate(self,*args,**kwargs):return self.output,None
        def poll(self):return self.returncode
    def launch(*args,**kwargs):
        fail=failure=='startup-exhausted' or not launched
        output=(row if failure=='nonempty-failure' else b'') if fail else row*2
        assert kwargs.get('retry_after') == (launched[-1].stockagent_interop_endpoint if launched else None)
        process=Process(output,1 if fail else 0)
        process.stockagent_interop_endpoint=f'/run/WSL/{len(launched)+10}_interop'
        launched.append(process)
        error=(b'file unavailable' if failure=='other-error' else
               b'<3>WSL ERROR: UtilAcceptVsock:273: accept4 failed 110')
        return process,io.BytesIO(error if fail else b'')
    monkeypatch.setattr(native,'_launch',launch)
    monkeypatch.setattr(native, '_await_batch_ready', lambda *a, **k: None)
    monkeypatch.setattr(native.time,'sleep',lambda n:None)
    configs=[{'mode':'copy' if failure=='copy-startup' else 'hash','expected_bytes':5}]*2
    if failure=='startup-once':
        assert native._batch(configs)==[json.loads(row),json.loads(row)]
        assert len(launched)==2
    else:
        with pytest.raises(SnapshotError,match='Native batch failed'):
            native._batch(configs)
        assert len(launched)==(3 if failure=='startup-exhausted' else 1)
    assert all(p.stdout.closed for p in launched)


@pytest.mark.parametrize('mode,expected_calls',[('hash',3),('copy',1)])
def test_missing_handshake_is_bounded_before_any_batch_submission(monkeypatch,mode,expected_calls):
    calls = []
    def unavailable(*args, **kwargs):
        calls.append(kwargs['startup_token'])
        raise SnapshotError(native._NO_INTEROP_MESSAGE)
    monkeypatch.setattr(native,'_launch',unavailable)
    monkeypatch.setattr(native.time,'sleep',lambda _: None)
    with pytest.raises(SnapshotError,match='No verified local WSL interop bridge'):
        native._batch([{'mode':mode,'expected_bytes':5}])
    assert len(set(calls)) == len(calls) == expected_calls
