import hashlib
import os
from pathlib import Path
import tempfile
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest


@pytest.mark.parametrize('workers',[2,4,8])
def test_parallel_metadata_preserves_exact_scandir_order_and_every_signature(tmp_path,workers):
    from stockagent.data_sync import workspace_relocation as relocation
    source=tmp_path/'source';source.mkdir()
    for branch in ('first','second'):
        folder=source/branch;folder.mkdir()
        for i in range(260):(folder/f'file-{i:04d}').write_bytes(bytes([i%256]))
    (source/'first/alias').symlink_to('file-0000')
    serial=list(relocation.walk(source,preserve_symlinks=True,excluded_subtrees=('second',)))
    parallel=list(relocation.walk(source,preserve_symlinks=True,excluded_subtrees=('second',),metadata_workers=workers))
    assert parallel==serial
    with pytest.raises(ValueError,match='redirected/special'):
        list(relocation.walk(source,metadata_workers=workers))


@pytest.mark.parametrize('workers',[0,-1,True,17,1.5])
def test_namespace_metadata_worker_budget_rejects_invalid_values(tmp_path,workers):
    from stockagent.data_sync import workspace_relocation as relocation
    with pytest.raises(ValueError,match='metadata workers'):
        list(relocation.walk(tmp_path,metadata_workers=workers))

from stockagent.data_sync import workspace_relocation as relocation
from stockagent.data_sync import packed_snapshots as packed


@pytest.mark.parametrize('corrupt',[False,True])
def test_spawn_verification_preserves_complete_SHA_and_originals(tmp_path,corrupt):
    source=tmp_path/'source';source.mkdir()
    for n in range(197):(source/f'f{n:03}').write_bytes(f'original {n}'.encode())
    destination,evidence=tmp_path/'dest',tmp_path/'proof'
    relocation.copy(source,destination,evidence,workers=2)
    (evidence/'copy-result.json').unlink()  # Simulate an interrupted namespace stage.
    if corrupt:
        path=destination/'f001';before=path.stat();path.write_bytes(b'corrupt! 1')
        os.utime(path,ns=(before.st_atime_ns,before.st_mtime_ns))
        with pytest.raises(ValueError,match='previously verified E member changed'):
            relocation.copy(source,destination,evidence,verify_workers=2,verify_processes=True)
        assert not (evidence/'copy-result.json').exists()
    else:
        result=relocation.copy(source,destination,evidence,verify_workers=2,verify_processes=True)
        assert result['files']==197 and result['all_source_sha256_and_destination_readback_verified']
    assert (source/'f001').read_bytes()==b'original 1'


def _copy_growth_fixture(tmp_path):
    path=tmp_path/'capacity.sqlite'
    with sqlite3.connect(path) as db:
        db.execute('CREATE TABLE files(kind TEXT,state TEXT,bytes INTEGER)')
        db.executemany('INSERT INTO files VALUES(?,?,?)',[
            ('file','pending',5000),('file','verified',10000),('directory','verified',0)])
    return path


def test_unchanged_copy_capacity_is_cached_but_new_committed_rows_are_not(tmp_path,monkeypatch):
    index=_copy_growth_fixture(tmp_path);connect=sqlite3.connect;calls=[]
    def counted(*args,**kwargs):
        calls.append(1)
        return connect(*args,**kwargs)
    monkeypatch.setattr(relocation.sqlite3,'connect',counted)
    first=relocation.remaining_copy_growth(index)
    assert first['remaining_files']==1 and first['remaining_payload_allocation_bytes']==8192
    first['remaining_files']=999  # A caller cannot mutate the shared cache.
    assert relocation.remaining_copy_growth(index)['remaining_files']==1 and len(calls)==1
    with connect(index) as db:
        db.execute("UPDATE files SET state='verified' WHERE state='pending'")
    assert relocation.remaining_copy_growth(index)['remaining_files']==0 and len(calls)==2


def test_copy_capacity_observes_wal_changes_without_main_database_changes(tmp_path):
    index=_copy_growth_fixture(tmp_path)
    with sqlite3.connect(index) as writer:
        writer.execute('PRAGMA journal_mode=WAL')
        first=relocation.remaining_copy_growth(index)
        before=index.stat()
        writer.execute("UPDATE files SET state='verified' WHERE state='pending'")
        writer.commit()
        assert (before.st_ino,before.st_mtime_ns)==(index.stat().st_ino,index.stat().st_mtime_ns)
        assert first['remaining_files']==1
        assert relocation.remaining_copy_growth(index)['remaining_files']==0


def test_copy_capacity_revalidates_replaced_and_invalid_indexes(tmp_path):
    index=_copy_growth_fixture(tmp_path)
    relocation.remaining_copy_growth(index)
    replacement=tmp_path/'replacement.sqlite'
    with sqlite3.connect(replacement) as db:
        db.execute('CREATE TABLE files(kind TEXT,state TEXT,bytes INTEGER)')
        db.execute("INSERT INTO files VALUES('symlink','verified',0)")
    os.replace(replacement,index)
    with pytest.raises(ValueError,match='unsupported members'):
        relocation.remaining_copy_growth(index)


def test_copy_capacity_rejects_redirected_journal_even_on_a_cached_plan(tmp_path):
    index=_copy_growth_fixture(tmp_path)
    relocation.remaining_copy_growth(index)
    unknown=tmp_path/'unrelated';unknown.write_bytes(b'unique')
    Path(str(index)+'-wal').symlink_to(unknown)
    with pytest.raises(ValueError,match='redirected'):
        relocation.remaining_copy_growth(index)
    assert unknown.read_bytes()==b'unique'


def test_empty_WAL_permission_refresh_does_not_invalidate_unchanged_capacity(tmp_path,monkeypatch):
    index=_copy_growth_fixture(tmp_path);connect=sqlite3.connect
    with connect(index) as writer:
        writer.execute('PRAGMA journal_mode=WAL')
        writer.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        wal=Path(str(index)+'-wal')
        assert wal.stat().st_size==0
        first=relocation.remaining_copy_growth(index)
        before=wal.stat();wal.chmod(before.st_mode & 0o777)
        assert wal.stat().st_mtime_ns==before.st_mtime_ns
        monkeypatch.setattr(relocation.sqlite3,'connect',
            lambda *_a,**_kw:pytest.fail('empty WAL ctime alone triggered a full index scan'))
        assert relocation.remaining_copy_growth(index)==first


@pytest.mark.parametrize('change_source',[False,True])
@pytest.mark.parametrize('phase',['copy','readback'])
def test_cooperative_copy_cancel_only_clears_its_own_recoverable_temporary(tmp_path,change_source,phase):
    source=tmp_path/'C';source.mkdir()
    original=b'x'*(9*1024**2)
    (source/'raw').write_bytes(original)
    destination=tmp_path/'E';evidence=tmp_path/'index'
    def cancelled(_name,observed_phase,done,_total):
        if done and observed_phase==phase:
            if change_source:
                (source/'raw').write_bytes(b'new source generation')
            raise BlockingIOError('cooperative stop')
    with pytest.raises(BlockingIOError,match='cooperative stop'):
        relocation.copy(source,destination,evidence,workers=1,progress=cancelled)
    partials=list(destination.glob('raw.relocating-*'))
    assert bool(partials)==change_source
    assert not (destination/'raw').exists()
    if not change_source:
        assert (source/'raw').read_bytes()==original
        result=relocation.copy(source,destination,evidence,workers=1)
        assert result['state']=='exact_destination_readback_verified'
        assert (destination/'raw').read_bytes()==original


def test_exact_copy_preserves_payload_modes_empty_dirs_and_source(tmp_path):
    source = tmp_path / 'source'
    source.mkdir()
    (source/'empty').mkdir()
    p = source/'nested'/'bytes'
    p.parent.mkdir()
    p.write_bytes(bytes(range(256))*1024)
    p.chmod(0o640)
    os.utime(p, ns=(1234567890123456789,1234567890123456789))
    destination = tmp_path/'dest'
    result = relocation.copy(source, destination, tmp_path/'evidence', workers=2)
    assert result['source_files_deleted'] == 0
    assert result['files'] == 1
    assert (destination/'empty').is_dir()
    q = destination/'nested'/'bytes'
    assert q.read_bytes() == p.read_bytes()
    assert q.stat().st_mtime_ns == p.stat().st_mtime_ns
    assert q.stat().st_mode == p.stat().st_mode
    q.write_bytes(b'corrupt')
    with pytest.raises(ValueError, match='verified E member changed'):
        relocation.copy(source, destination, tmp_path/'evidence')
    assert p.exists()
    q.write_bytes(p.read_bytes())
    os.utime(q, ns=(p.stat().st_mtime_ns, p.stat().st_mtime_ns))
    q.chmod(0o600)
    with pytest.raises(ValueError, match='verified E member changed'):
        relocation.copy(source, destination, tmp_path/'evidence')
    q.chmod(0o640)
    resumed = relocation.copy(source, destination, tmp_path/'evidence')
    assert resumed['state'] == 'exact_destination_readback_verified'


def test_source_changes_fail_without_deleting_anything(tmp_path):
    source = tmp_path/'source';source.mkdir()
    p = source/'file';p.write_bytes(b'original')
    destination = tmp_path/'dest'
    evidence = tmp_path/'evidence'
    db = relocation.index(source,destination,evidence);db.close()
    p.write_bytes(b'changed')
    with pytest.raises(ValueError,match='changed after inventory'):
        relocation.copy(source,destination,evidence)
    assert p.read_bytes() == b'changed'


def test_slow_file_does_not_block_later_files_or_exact_readback(tmp_path, monkeypatch):
    source = tmp_path / 'source'
    source.mkdir()
    for i in range(12):
        (source / f'{i:02d}').write_bytes(f'source-{i}'.encode())
    release_slow, later_started = Event(), Event()
    real_copy = relocation._copy

    def controlled_copy(row, *args, **kwargs):
        if row[0] == '00':
            assert release_slow.wait(10)
        if row[0] == '08':
            later_started.set()
        return real_copy(row, *args, **kwargs)

    monkeypatch.setattr(relocation, '_copy', controlled_copy)
    destination = tmp_path / 'destination'
    with ThreadPoolExecutor(max_workers=1) as pool:
        result = pool.submit(relocation.copy, source, destination, tmp_path / 'evidence', workers=2)
        try:
            # Eight later files must be dispatched before the first is released;
            # the old fixed-batch pool.map waits for that first file instead.
            assert later_started.wait(8)
        finally:
            release_slow.set()
        receipt = result.result(timeout=15)
    assert receipt['state'] == 'exact_destination_readback_verified'
    assert receipt['files'] == 12 and receipt['source_files_deleted'] == 0
    assert all((destination / f'{i:02d}').read_bytes() == (source / f'{i:02d}').read_bytes()
               for i in range(12))


def test_resume_rechecks_all_files_without_one_slow_hash_blocking_others(tmp_path, monkeypatch):
    source = tmp_path/'source'; source.mkdir()
    for i in range(140):
        (source/f'{i:03d}').write_bytes(f'original-{i}'.encode())
    destination, evidence = tmp_path/'destination', tmp_path/'evidence'
    relocation.copy(source, destination, evidence, workers=2)
    with sqlite3.connect(evidence/'files.sqlite') as db:
        names = [row[0] for row in db.execute("SELECT path FROM files WHERE kind='file' AND state='verified'")]
    blocked_name, later_name = names[0], names[64]
    slow, later = Event(), Event()
    original = relocation.digest
    def controlled(path, **kwargs):
        if path == destination/blocked_name:
            assert slow.wait(10)
        if path == destination/later_name:
            later.set()
        return original(path, **kwargs)
    monkeypatch.setattr(relocation, 'digest', controlled)
    with ThreadPoolExecutor(max_workers=1) as pool:
        job = pool.submit(relocation.copy, source, destination, evidence, workers=2, verify_workers=2)
        try:
            assert later.wait(8)
        finally:
            slow.set()
        assert job.result(timeout=15)['state'] == 'exact_destination_readback_verified'


def test_relocation_rejects_zero_workers_without_creating_destination(tmp_path):
    source = tmp_path / 'source'
    source.mkdir()
    with pytest.raises(ValueError, match='at least one worker'):
        relocation.copy(source, tmp_path / 'destination', tmp_path / 'evidence', workers=0)
    assert not (tmp_path / 'destination').exists()


def test_resumed_readback_obeys_cooperative_stop_without_losing_verified_proofs(tmp_path):
    source=tmp_path/'C';source.mkdir()
    for n in range(130):
        (source/f'{n:03d}').write_bytes(f'original-{n}'.encode())
    destination,evidence=tmp_path/'E',tmp_path/'proof'
    relocation.copy(source,destination,evidence,workers=2)
    seen=[]
    def stop(_name,phase,done,total):
        if phase=='verify_retained':
            seen.append((done,total))
            raise BlockingIOError('stop at retained readback boundary')
    with pytest.raises(BlockingIOError,match='retained readback boundary'):
        relocation.copy(source,destination,evidence,workers=2,verify_workers=2,progress=stop)
    assert seen and 0<seen[0][0]<=130 and seen[0][1]==130
    with sqlite3.connect(evidence/'files.sqlite') as db:
        assert db.execute("SELECT count(*) FROM files WHERE kind='file' AND state='verified'").fetchone()==(130,)
    assert relocation.copy(source,destination,evidence,workers=2)['files']==130
    assert all((source/f'{n:03d}').read_bytes()==(destination/f'{n:03d}').read_bytes() for n in range(130))


def test_copy_reports_namespace_verification_as_distinct_phases(tmp_path, monkeypatch):
    source = tmp_path/'source'; source.mkdir()
    (source/'directory').mkdir()
    (source/'value').write_bytes(b'original')
    states, directory_progress, write = [], [], relocation.atomic_write_json
    def capture(path, value, *args, **kwargs):
        if Path(path).name == 'progress.json':
            states.append(value.get('state'))
            if value.get('state') == 'applying_destination_directory_metadata':
                directory_progress.append(value)
        return write(path, value, *args, **kwargs)
    monkeypatch.setattr(relocation, 'atomic_write_json', capture)
    relocation.copy(source, tmp_path/'dest', tmp_path/'proof')
    assert 'verifying_source_namespace' in states
    assert directory_progress[-1]['entries_completed'] == directory_progress[-1]['entries_total'] == 1
    assert directory_progress[-1]['source_files_deleted'] == 0
    assert 'verifying_destination_namespace' in states
    assert states[-1] == 'exact_destination_readback_verified'


def test_namespace_batch_obeys_reduced_sqlite_variable_limit(tmp_path, monkeypatch):
    source = tmp_path/'source'; source.mkdir()
    for i in range(11):
        (source/f'{i:02d}').write_bytes(bytes([i]))
    index = relocation.index
    def limited_index(*args, **kwargs):
        db = index(*args, **kwargs)
        db.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 4)
        return db
    monkeypatch.setattr(relocation, 'index', limited_index)
    result = relocation.copy(source, tmp_path/'dest', tmp_path/'proof', workers=2)
    assert result['files'] == 11 and result['source_namespace_unchanged'] is True


def test_shared_inode_proof_preserves_full_sha_and_rechecks_each_generation(tmp_path, monkeypatch):
    import os
    import shutil
    source = tmp_path/'source'; source.mkdir()
    (source/'first').write_bytes(b'original shared financial evidence')
    os.link(source/'first', source/'second')
    destination, evidence = tmp_path/'destination', tmp_path/'proof'
    db = relocation.index(source, destination, evidence)
    db.close()
    shutil.copy2(source/'first', destination/'first')
    os.link(destination/'first', destination/'second')
    original_digest, calls = relocation.digest, []
    def counted(path, **kwargs):
        calls.append(path)
        return original_digest(path, **kwargs)
    monkeypatch.setattr(relocation, 'digest', counted)
    result = relocation.copy(source, destination, evidence, workers=1,
                             deduplicate_hardlink_verification=True)
    assert result['hardlink_generation_proof_cache_hits'] == 1
    assert len(calls) == 2  # One full source SHA and one independent E SHA.
    assert (destination/'first').samefile(destination/'second')
    calls.clear()
    result = relocation.copy(source, destination, evidence, workers=1, verify_workers=1,
                             deduplicate_hardlink_verification=True)
    assert result['hardlink_generation_proof_cache_hits'] == 1
    assert len(calls) == 1  # Resume still checks the retained inode's full SHA.
    (destination/'second').write_bytes(b'changed')
    with pytest.raises(ValueError, match='previously verified E member changed'):
        relocation.copy(source, destination, evidence, workers=1,
                        deduplicate_hardlink_verification=True)


def test_out_of_order_copy_failure_can_resume_without_losing_sources(tmp_path, monkeypatch):
    source, destination, evidence = tmp_path / 'source', tmp_path / 'destination', tmp_path / 'evidence'
    source.mkdir()
    for i in range(12):
        (source / f'{i:02d}').write_bytes(f'payload-{i}'.encode())
    real_copy = relocation._copy

    def fail_one(row, *args, **kwargs):
        if row[0] == '05':
            raise OSError('simulated interrupted worker')
        return real_copy(row, *args, **kwargs)

    monkeypatch.setattr(relocation, '_copy', fail_one)
    with pytest.raises(OSError, match='simulated interrupted worker'):
        relocation.copy(source, destination, evidence, workers=2)
    assert len(list(source.iterdir())) == 12
    monkeypatch.setattr(relocation, '_copy', real_copy)
    result = relocation.copy(source, destination, evidence, workers=2)
    assert result['files'] == 12 and result['source_files_deleted'] == 0
    assert all((destination / f'{i:02d}').read_bytes() == (source / f'{i:02d}').read_bytes()
               for i in range(12))


def test_redirected_source_is_never_followed(tmp_path):
    source=tmp_path/'source';source.mkdir()
    (source/'link').symlink_to('/etc/passwd')
    with pytest.raises(ValueError,match='redirected/special'):
        relocation.copy(source,tmp_path/'dest',tmp_path/'proof')
    assert (source/'link').is_symlink()


def test_scoped_copy_preserves_link_text_without_reading_excluded_payload(tmp_path):
    source = tmp_path/'source'; source.mkdir()
    (source/'unused').mkdir()
    (source/'unused'/'not-a-file').symlink_to('/does/not/exist')
    (source/'payload').write_bytes(b'needed futures source')
    (source/'alias').symlink_to('payload')
    dest, evidence = tmp_path/'dest', tmp_path/'proof'
    result = relocation.copy(source, dest, evidence, excluded_subtrees=('unused',),
                             preserve_symlinks=True)
    assert (dest/'payload').read_bytes() == b'needed futures source'
    assert os.readlink(dest/'alias') == 'payload'
    assert list((dest/'unused').iterdir()) == []
    assert result['selected_source_sha256_and_destination_readback_verified'] is True
    assert result['all_source_sha256_and_destination_readback_verified'] is False
    with pytest.raises(ValueError, match='scope changed'):
        relocation.copy(source, dest, evidence, preserve_symlinks=True)
    relocation.copy(source, dest, evidence, excluded_subtrees=('unused',), preserve_symlinks=True)


@pytest.mark.parametrize('exclusions', [('absent',), ('payload',), ('../escape',), ('a', 'a/b')])
def test_scoped_copy_rejects_unproven_exclusion(tmp_path, exclusions):
    source = tmp_path/'source'; source.mkdir()
    (source/'payload').write_bytes(b'preserve')
    with pytest.raises(ValueError):
        relocation.copy(source, tmp_path/'dest', tmp_path/'proof', excluded_subtrees=exclusions)
    assert (source/'payload').read_bytes() == b'preserve'


@pytest.mark.parametrize(('batch','interval'),[(8,1),(4096,5)])
def test_batched_sync_failure_commits_no_unflushed_completion_and_can_resume(tmp_path, monkeypatch,batch,interval):
    source = tmp_path/'source'; source.mkdir()
    for i in range(15):
        (source/str(i)).write_bytes(('source-'+str(i)).encode())
    dest, proof = tmp_path/'dest', tmp_path/'proof'
    real_sync = relocation.sync_filesystem
    def failed_sync(path):
        raise OSError('simulated E flush failure')
    monkeypatch.setattr(relocation, 'sync_filesystem', failed_sync)
    with pytest.raises(OSError, match='flush failure'):
        relocation.copy(source, dest, proof, workers=2, sync_batch_files=batch,sync_interval_seconds=interval)
    with sqlite3.connect(proof/'files.sqlite') as db:
        assert db.execute("SELECT count(*) FROM files WHERE state='verified'").fetchone() == (0,)
    monkeypatch.setattr(relocation, 'sync_filesystem', real_sync)
    result = relocation.copy(source, dest, proof, workers=2, sync_batch_files=batch,sync_interval_seconds=interval)
    assert result['files'] == 15 and result['source_files_deleted'] == 0
    assert result['durability'] == 'filesystem_barrier_before_verified_commit'
    assert result['sync_interval_seconds']==interval
    assert all((source/str(i)).read_bytes() == (dest/str(i)).read_bytes() for i in range(15))


def test_pending_rows_release_sqlite_snapshot_before_completion_commits(tmp_path):
    db = sqlite3.connect(tmp_path/'proof.sqlite')
    try:
        db.execute('PRAGMA journal_mode=WAL')
        db.execute('CREATE TABLE files(path TEXT, sig TEXT, bytes INTEGER, kind TEXT, state TEXT)')
        db.executemany('INSERT INTO files VALUES(?,?,?,?,?)',
                       [(str(i), '[]', 1, 'file', 'pending') for i in range(17)])
        db.commit()
        rows = relocation.pending_rows(db, size=3)
        seen = []
        for row in rows:
            seen.append(row[0])
            db.execute("UPDATE files SET state='verified' WHERE path=?", (row[0],))
            db.commit()
            # An open full-inventory cursor keeps this checkpoint locked.
            assert db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()[0] == 0
        assert seen == [str(i) for i in range(17)]
    finally:
        db.close()


@pytest.mark.parametrize('corrupt', [False,True])
def test_cross_volume_cas_never_replaces_winner_or_loses_original(tmp_path,monkeypatch,corrupt):
    if not Path('/dev/shm').is_dir() or Path('/dev/shm').stat().st_dev == tmp_path.stat().st_dev:
        pytest.skip('requires two temporary filesystems')
    cold=tmp_path/'cold';packed.initialize_packed_layout(cold,node_id='test')
    with tempfile.TemporaryDirectory(dir='/dev/shm',prefix='stockagent-crossfs-test-') as td:
        temporary=Path(td)/'closed';temporary.write_bytes(b'exact sealed pack')
        target=cold/'objects/blobs/aa'/('f'*64)
        target.parent.mkdir()
        expected=hashlib.sha256(temporary.read_bytes()).hexdigest()
        if corrupt:
            monkeypatch.setattr(packed,'_copy_and_hash',lambda *a:'0'*64)
            with pytest.raises(packed.SnapshotError,match='copy differs'):
                packed._install_immutable_object(cold,temporary,target,expected_sha256=expected)
            assert temporary.exists() and not target.exists()
        else:
            assert packed._install_immutable_object(cold,temporary,target,expected_sha256=expected) is False
            assert target.read_bytes() == b'exact sealed pack' and not temporary.exists()
