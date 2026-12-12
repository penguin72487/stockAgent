import hashlib

import pytest

from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync import windows_cold_io as native
from stockagent.data_sync.desync_snapshots import SnapshotError


@pytest.mark.parametrize('problem', [None, 'corrupt', 'changed-during-read'])
@pytest.mark.parametrize('members', [2, 67])
def test_bounded_small_pack_keeps_complete_sha_and_final_generation(tmp_path, monkeypatch, problem, members):
    import os
    path=tmp_path/'pack.zip';payload=b'small exact encoded members'*100
    path.write_bytes(payload)
    item={'bytes':len(payload),'sha256':hashlib.sha256(payload).hexdigest(),'file_count':members}
    if problem == 'corrupt':
        path.write_bytes(b'X'*len(payload))
    monkeypatch.setattr(native,'binary_reader',lambda *a:pytest.fail('bounded small pack launched native reader'))
    if problem:
        with pytest.raises(SnapshotError,match='checksum|changed during'):
            with packed._native_pack_source(path,item,enabled=True) as source:
                assert source.read()==payload
                before=path.stat();path.write_bytes(b'X'*len(payload))
                os.utime(path,ns=(before.st_atime_ns,before.st_mtime_ns))
    else:
        with packed._native_pack_source(path,item,enabled=True) as source:
            assert source.read()==payload


@pytest.mark.parametrize('bytes_count,members,stored', [
    (1024**2+1,2,None), (1024,129,None), (1024,2,500)])
def test_explicit_ssd_path_keeps_physical_admission_for_all_pack_sizes(tmp_path, monkeypatch, bytes_count, members, stored):
    from contextlib import contextmanager
    from types import SimpleNamespace
    from stockagent.data_sync import workspace_volume

    monkeypatch.setattr(workspace_volume, 'ENROLLMENT', tmp_path/'absent-workspace-enrollment.json')
    path=tmp_path/'pack.zip';payload=b'X'*bytes_count;path.write_bytes(payload)
    item={'bytes':bytes_count,'sha256':hashlib.sha256(payload).hexdigest(),'file_count':members}
    if stored is not None:item['stored_file_count']=stored
    calls=[]
    @contextmanager
    def reader(path, *, expected_bytes):
        assert expected_bytes == bytes_count
        calls.append('native')
        with path.open('rb') as source:yield source
    monkeypatch.setattr(native,'binary_reader',reader)
    monkeypatch.setattr(packed.shutil,'disk_usage',lambda path:SimpleNamespace(free=64*1024**3))
    monkeypatch.setattr(native,'admit_workspace',lambda *a:calls.append('physical-admission'))
    # Force the SSD path whose physical admission this fixture verifies.
    # Bounded native RAM and its independent resource/failure gates are covered
    # in test_native_pack_buffer.py; no real host headroom decides this test.
    with packed._native_pack_source(path,item,enabled=True,prefer_memory=False) as source:
        assert source.read()==payload
    assert calls==['physical-admission','native']


@pytest.mark.parametrize('corrupt', [False, True])
def test_native_durable_copy_requires_both_full_checksums_and_closes_writer(tmp_path, monkeypatch, corrupt):
    source = tmp_path / 'unique-original'
    payload = b'original research output' * 1000
    source.write_bytes(payload)
    destination = tmp_path / 'exact-private-copy'
    writers = []

    class Writer:
        def __init__(self, path):
            self.stream = path.open('xb')
            self.digest = hashlib.sha256()
            writers.append(self)

        def write(self, block):
            self.stream.write(block)
            self.digest.update(block)

        def finish(self):
            self.stream.flush()
            return {'sha256': '0' * 64 if corrupt else self.digest.hexdigest()}

        def close(self):
            self.stream.close()

    monkeypatch.setattr(native, 'BinaryWriter', Writer)
    if corrupt:
        with pytest.raises(SnapshotError, match='checksum differs'):
            packed._native_copy_and_hash(source, destination)
    else:
        assert packed._native_copy_and_hash(source, destination) == hashlib.sha256(payload).hexdigest()
        assert destination.read_bytes() == payload
    assert source.read_bytes() == payload and writers[0].stream.closed


def test_scoped_native_write_floor_reaches_windows_writer_without_changing_default(tmp_path, monkeypatch):
    source = tmp_path/'original'
    source.write_bytes(b'fixed source content')
    seen = []
    class Writer:
        def __init__(self, path, **kwargs):
            self.stream = path.open('xb')
            self.digest = hashlib.sha256()
            seen.append(kwargs)
        def write(self, block):
            self.stream.write(block)
            self.digest.update(block)
        def finish(self):
            self.stream.flush()
            return {'sha256': self.digest.hexdigest()}
        def close(self):
            self.stream.close()
    monkeypatch.setattr(native, 'BinaryWriter', Writer)
    expected = hashlib.sha256(source.read_bytes()).hexdigest()
    assert packed._native_copy_and_hash(source, tmp_path/'default') == expected
    floor = 12 * 1024**3
    assert packed._native_copy_and_hash(source, tmp_path/'scoped', reserve_bytes=floor) == expected
    assert seen == [{}, {'reserve_bytes': floor}]
    with pytest.raises(SnapshotError, match='reserve'):
        packed._native_copy_and_hash(source, tmp_path/'invalid', reserve_bytes=floor-1)
    assert not (tmp_path/'invalid').exists()


def test_eight_GiB_native_floor_is_restricted_to_exact_enrolled_E_stage(tmp_path, monkeypatch):
    from stockagent.data_sync import workspace_volume
    stage = tmp_path/'enrolled-stage'
    stage.mkdir()
    source = stage/('pack-'+'a'*64+'.zip')
    source.write_bytes(b'exact sealed payload')
    seen = []
    class Writer:
        def __init__(self, path, **kwargs):
            self.stream, self.digest = path.open('xb'), hashlib.sha256()
            seen.append(kwargs)
        def write(self, block):
            self.stream.write(block)
            self.digest.update(block)
        def finish(self):
            self.stream.flush()
            return {'sha256': self.digest.hexdigest()}
        def close(self):
            self.stream.close()
    monkeypatch.setattr(native, 'BinaryWriter', Writer)
    monkeypatch.setattr(packed, '_E_FIRST_8G_SOURCE_DIR', stage)
    checked = []
    monkeypatch.setattr(workspace_volume, 'check', lambda **_kw: checked.append(True))
    floor = 8 * 1024**3
    assert packed._native_copy_and_hash(source, tmp_path/'accepted', reserve_bytes=floor) == hashlib.sha256(source.read_bytes()).hexdigest()
    assert seen == [{'reserve_bytes': floor}] and checked == [True]
    outside = tmp_path/('pack-'+'b'*64+'.zip')
    outside.write_bytes(b'other')
    with pytest.raises(SnapshotError, match='exact E-first scope'):
        packed._native_copy_and_hash(outside, tmp_path/'rejected', reserve_bytes=floor)
    with pytest.raises(SnapshotError, match='bounded migration range'):
        packed._native_copy_and_hash(source, tmp_path/'too-small', reserve_bytes=floor-1)


def test_native_creation_callback_binds_the_empty_inode_before_source_bytes(tmp_path, monkeypatch):
    source = tmp_path/'source'
    source.write_bytes(b'source bytes')
    events = []
    class Writer:
        def __init__(self, path):
            self.stream = path.open('xb')
            self.digest = hashlib.sha256()
        def write(self, block):
            events.append('write')
            self.stream.write(block)
            self.digest.update(block)
        def finish(self):
            self.stream.flush()
            return {'sha256': self.digest.hexdigest()}
        def close(self):
            self.stream.close()
    monkeypatch.setattr(native, 'BinaryWriter', Writer)
    def created(path):
        assert path.stat().st_size == 0
        events.append('created')
    packed._native_copy_and_hash(source, tmp_path/'incoming', on_created=created)
    assert events == ['created', 'write']


@pytest.mark.parametrize('flag', [True, 1, 'true', None])
def test_native_write_cannot_use_an_unenrolled_cold_namespace(tmp_path, flag):
    with pytest.raises(SnapshotError, match='native D blob writes|explicit boolean'):
        packed.publish_packed_snapshot(tmp_path / 'cold', 'example', tmp_path / 'source',
                                       d_primary_native_blob_writes=flag)


def test_four_bucket_publication_keeps_every_original_recoverable(tmp_path):
    import json
    import os
    import time
    from stockagent.data_sync.legacy_artifact_archive import (
        LegacyArchiveSpec, MANUAL_WSL_CAPTURE_CONTRACT, publish_archive, verify_cold_archive,
    )
    artifacts = tmp_path / 'repo/artifacts'
    source = artifacts / 'replays/example'
    source.mkdir(parents=True)
    for n in range(40):
        file = source / f'output-{n}.json'
        file.write_text(json.dumps({'value': n}))
        stamp = time.time() - 2 * 86400
        os.utime(file, (stamp, stamp))
    spec = LegacyArchiveSpec('legacy-four-pack-example', 'replays/example', 7, tmp_path / 'stage',
                             12, False, capture_contract=MANUAL_WSL_CAPTURE_CONTRACT)
    release = publish_archive(spec, artifacts, tmp_path / 'cold', repo_root=artifacts.parent,
                              manual_capture=True, pack_buckets=4)
    proof = verify_cold_archive(spec, tmp_path / 'cold')
    assert proof['snapshot_id'] == release['snapshot_id'] and proof['files'] == 40
    assert proof['cold_verified'] and proof['decoded_originals_verified']


@pytest.mark.parametrize('failure',[None,'hash','mutation','byte-bound','oversized-corrupt'])
@pytest.mark.parametrize('batch_limit', [16, 128])
def test_native_batch_verification_keeps_all_blob_integrity_and_generation_gates(tmp_path,monkeypatch,failure,batch_limit):
    monkeypatch.setattr(native, 'MAX_HASH_BATCH_MEMBERS', batch_limit)
    source=tmp_path/'source';source.mkdir()
    for index in range(batch_limit + 3):
        (source/f'blob-{index}').write_bytes(str(index).encode()*300)
    cold=tmp_path/'cold'
    resolved=packed.publish_packed_snapshot(cold,'batch-example',source,loose_file_threshold_bytes=1)
    root_resolve=packed.Path.resolve
    monkeypatch.setattr(packed.Path,'resolve',lambda path,*a,**kw:
        packed.Path('/srv/stockagent-packed') if path==cold else root_resolve(path,*a,**kw))
    original_path_under=packed._path_under
    monkeypatch.setattr(packed,'_path_under',lambda root,*a,**kw:
        original_path_under(cold if str(root)=='/srv/stockagent-packed' else root,*a,**kw))
    original_inventory=packed._load_inventory
    monkeypatch.setattr(packed,'_load_inventory',lambda root,*a:
        original_inventory(cold if str(root)=='/srv/stockagent-packed' else root,*a))
    # Inventory and blob readers now consult the physical location resolver.
    # Keep this simulated D namespace inside the temporary fixture on an
    # enrolled production host too; every real file hash still runs below.
    from stockagent.data_sync import packed_object_placement as placement
    resolve=placement.resolve_read
    monkeypatch.setattr(placement,'resolve_read',lambda root,relative:
        resolve(cold if str(root)=='/srv/stockagent-packed' else root,relative))
    monkeypatch.setattr(packed,'_validate_object_presence',lambda *a:None)
    if failure in {'byte-bound','oversized-corrupt'}:
        monkeypatch.setattr(packed,'MAX_NATIVE_HASH_MEMBER_BYTES',400)
        monkeypatch.setattr(packed,'MAX_NATIVE_HASH_BATCH_BYTES',1000)
    if failure=='oversized-corrupt':
        member=next(item for item in resolved.manifest['archive']['objects'] if item['bytes']>400)
        (cold/member['relpath']).write_bytes(b'X'*member['bytes'])
    batches=[]
    def full_hash(paths):
        batches.append(list(paths))
        if failure in {'byte-bound','oversized-corrupt'}:
            assert sum(path.stat().st_size for path in paths)<=1000
            assert all(path.stat().st_size<=400 for path in paths)
        value={path:hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}
        if failure=='hash': value[paths[0]]='0'*64
        if failure=='mutation' and len(batches)==2:
            first=batches[0][0];info=first.stat();first.write_bytes(b'X'*info.st_size)
        return value
    monkeypatch.setattr(native,'hash_many',full_hash)
    if failure and failure!='byte-bound':
        with pytest.raises(SnapshotError,match='checksum mismatch|changed after full batch'):
            packed.verify_packed_snapshot(cold,resolved,d_primary_native_blob_reads=True)
    else:
        result=packed.verify_packed_snapshot(cold,resolved,d_primary_native_blob_reads=True)
        assert result['objects']==batch_limit + 3
        if failure=='byte-bound':
            assert sum(map(len,batches))==10  # larger members still get a full streaming SHA
        else:
            assert sorted(map(len,batches))==[3,batch_limit]
