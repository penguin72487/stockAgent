from contextlib import contextmanager
import fcntl

import pytest

from stockagent.data_sync import bybit_workspace_guard as guard, workspace_source_handoff as handoff
from stockagent.data_sync.desync_snapshots import SnapshotError


def test_unenrolled_source_and_custom_root_are_unchanged(tmp_path, monkeypatch):
    source, destination, custom = tmp_path / 'source', tmp_path / 'E', tmp_path / 'custom'
    source.mkdir()
    alias = tmp_path / 'data_bybit'
    alias.symlink_to(source, target_is_directory=True)
    monkeypatch.setattr(guard, 'SOURCE', source)
    monkeypatch.setattr(guard, 'DESTINATION', destination)
    monkeypatch.setattr(handoff, 'registered_names', lambda: ())
    with guard.writer_guard(alias / '1m'), guard.writer_guard(custom):
        pass
    assert not (source / '.download.lock').exists() and not custom.exists()
    with pytest.raises(SnapshotError, match='not an active writer workspace'):
        with guard.writer_guard(destination / '1m'):
            pass


def test_registered_alias_shares_handoff_lock_and_releases_on_error(tmp_path, monkeypatch):
    source, destination = tmp_path / 'source', tmp_path / 'E'
    source.mkdir()
    alias = tmp_path / 'data_bybit'
    alias.symlink_to(source, target_is_directory=True)
    monkeypatch.setattr(guard, 'SOURCE', source)
    monkeypatch.setattr(guard, 'DESTINATION', destination)
    monkeypatch.setattr(handoff, 'registered_names', lambda: (handoff.BYBIT_NAME,))
    monkeypatch.setattr(handoff, 'guard_path', lambda _path: None)
    with pytest.raises(RuntimeError, match='test error'):
        with guard.writer_guard(alias / 'funding'):
            with (source / '.download.lock').open('r+b') as other, pytest.raises(BlockingIOError):
                fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
            raise RuntimeError('test error')
    with (source / '.download.lock').open('r+b') as other:
        fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)


def test_registered_redirected_canonical_alias_is_not_treated_as_a_custom_path(tmp_path, monkeypatch):
    source, destination, other = tmp_path / 'source', tmp_path / 'E', tmp_path / 'other'
    source.mkdir(); other.mkdir()
    alias = tmp_path / 'data_bybit'
    alias.symlink_to(other, target_is_directory=True)
    monkeypatch.setattr(guard, 'SOURCE', source)
    monkeypatch.setattr(guard, 'DESTINATION', destination)
    monkeypatch.setattr(guard, 'ALIASES', (alias,))
    monkeypatch.setattr(handoff, 'registered_names', lambda: (handoff.BYBIT_NAME,))
    with pytest.raises(SnapshotError, match='alias no longer identifies'):
        with guard.writer_guard(alias / '1m'):
            pass
    alias.unlink()
    with pytest.raises(SnapshotError, match='alias is unavailable'):
        with guard.writer_guard(alias / '1m'):
            pass


def test_alias_changed_while_waiting_for_the_lock_is_rejected(tmp_path, monkeypatch):
    source, destination, other = tmp_path / 'source', tmp_path / 'E', tmp_path / 'other'
    source.mkdir(); other.mkdir()
    alias = tmp_path / 'data_bybit'
    alias.symlink_to(source, target_is_directory=True)
    monkeypatch.setattr(guard, 'SOURCE', source)
    monkeypatch.setattr(guard, 'DESTINATION', destination)
    monkeypatch.setattr(guard, 'ALIASES', (alias,))
    monkeypatch.setattr(handoff, 'registered_names', lambda: (handoff.BYBIT_NAME,))
    @contextmanager
    def waited(_source, _timeout):
        alias.unlink()
        alias.symlink_to(other, target_is_directory=True)
        yield
    monkeypatch.setattr(guard, '_writer_guard', waited)
    with pytest.raises(SnapshotError, match='alias no longer identifies'):
        with guard.writer_guard(alias / '1m'):
            pass


def test_direct_e_path_requires_the_active_exact_mount(tmp_path, monkeypatch):
    source, destination = tmp_path / 'source', tmp_path / 'E'
    source.mkdir()
    destination.mkdir()
    monkeypatch.setattr(guard, 'SOURCE', source)
    monkeypatch.setattr(guard, 'DESTINATION', destination)
    monkeypatch.setattr(handoff, 'registered_names', lambda: (handoff.BYBIT_NAME,))
    monkeypatch.setattr(handoff, 'guard_path', lambda _path: None)
    monkeypatch.setattr(handoff, 'selected_source', lambda _name: __import__('contextlib').nullcontext())
    monkeypatch.setattr(handoff, 'read_journal', lambda: None)
    with pytest.raises(SnapshotError, match='not an active writer workspace'):
        with guard.writer_guard(destination / 'daily'):
            pass
    monkeypatch.setattr(handoff, 'read_journal', lambda: {'state': 'active', 'destination': str(destination)})
    monkeypatch.setattr(handoff.provider_workspace, 'exact_mount', lambda *_: False)
    with pytest.raises(SnapshotError, match='not an active writer workspace'):
        with guard.writer_guard(destination / 'daily'):
            pass
    monkeypatch.setattr(handoff.provider_workspace, 'exact_mount', lambda *_: True)
    with guard.writer_guard(destination / 'daily'):
        pass


@pytest.mark.parametrize('timeout', [-1, float('inf'), float('nan')])
def test_invalid_timeout_is_rejected(timeout):
    with pytest.raises(ValueError, match='timeout'):
        with guard.writer_guard('/custom', timeout_seconds=timeout):
            pass


def enrolled_outputs(tmp_path,monkeypatch):
    source=tmp_path/'bybit';source.mkdir();(source/'.download.lock').touch()
    for part in ('1m','funding','perpetual_daily','public_features'):(source/part).mkdir()
    monkeypatch.setattr(guard,'SOURCE',source)
    monkeypatch.setattr(guard,'ALIASES',(source,))
    monkeypatch.setattr(handoff,'registered_names',lambda:(handoff.BYBIT_NAME,))
    monkeypatch.setattr(handoff,'guard_path',lambda _path:None)
    monkeypatch.setattr(handoff,'guard_locked_path',lambda *_a,**_k:None)
    return source


def test_finer_locks_require_legacy_writer_to_drain_and_preserve_original_lock_inode(tmp_path,monkeypatch):
    from downloader.dataset_lock import DatasetLockTimeout
    root=enrolled_outputs(tmp_path,monkeypatch);inode=(root/'.download.lock').stat().st_ino
    with (root/'.download.lock').open('r+') as legacy:
        fcntl.flock(legacy,fcntl.LOCK_SH)
        with pytest.raises(DatasetLockTimeout):guard.ensure_dataset_locks('funding',timeout_seconds=0)
        assert not (root/guard.DATASET_LOCK_MARKER).exists()
        assert not (root/'funding/.download.lock').exists()
    guard.ensure_dataset_locks('funding',timeout_seconds=0)
    assert (root/'.download.lock').stat().st_ino==inode
    assert guard._enrollment('funding')['legacy_shared_writers_drained'] is True


def test_disjoint_outputs_run_concurrently_but_same_output_and_handoff_still_exclude(tmp_path,monkeypatch):
    from downloader.dataset_lock import DatasetLockTimeout
    root=enrolled_outputs(tmp_path,monkeypatch);guard.ensure_dataset_locks()
    with guard.dataset_writer_guard(root/'1m',timeout_seconds=0):
        with pytest.raises(DatasetLockTimeout):
            with guard.dataset_writer_guard(root/'1m',timeout_seconds=0):pytest.fail('same output admitted twice')
        for scope in ('','funding','perpetual_daily','public_features'):
            with guard.dataset_writer_guard(root/scope,timeout_seconds=0):pass
        with (root/'.download.lock').open('r+') as handoff_owner,pytest.raises(BlockingIOError):
            fcntl.flock(handoff_owner,fcntl.LOCK_EX|fcntl.LOCK_NB)


def test_dataset_guard_rejects_changed_output_inode_before_any_write(tmp_path,monkeypatch):
    root=enrolled_outputs(tmp_path,monkeypatch);guard.ensure_dataset_locks('funding')
    path=root/'funding/.download.lock';path.unlink();path.symlink_to(root/'.download.lock')
    with pytest.raises(SnapshotError,match='redirected'):
        with guard.dataset_writer_guard(root/'funding',timeout_seconds=0):pytest.fail('redirected output admitted')


def test_kernel_waiter_catches_a_short_native_writer_release(tmp_path,monkeypatch):
    import threading
    from downloader import dataset_lock
    root=enrolled_outputs(tmp_path,monkeypatch);guard.ensure_dataset_locks()
    original=dataset_lock.fcntl.flock;attempted=threading.Event();entered=threading.Event();errors=[]
    def observed(fd,flags):
        if flags==fcntl.LOCK_EX|fcntl.LOCK_NB:attempted.set()
        return original(fd,flags)
    monkeypatch.setattr(dataset_lock.fcntl,'flock',observed)
    def maintain():
        try:
            with guard.dataset_writer_guard(root/'1m',timeout_seconds=3,kernel_wait=True):entered.set()
        except Exception as error:errors.append(error)
    with (root/'1m/.download.lock').open('r+') as writer:
        original(writer,fcntl.LOCK_EX)
        thread=threading.Thread(target=maintain);thread.start()
        assert attempted.wait(2) and not entered.is_set()
        original(writer,fcntl.LOCK_UN)
    thread.join(timeout=4)
    assert not thread.is_alive() and not errors and entered.is_set()
