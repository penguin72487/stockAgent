import json
import os
import sqlite3
from contextlib import closing

import pytest

from stockagent.data_sync import (minute_cache_archive as images, offline_replay_pairs as pairs,
    workspace_relocation as relocation, packed_snapshots as packed, offline_candidate)
from stockagent.data_sync.desync_snapshots import SnapshotError


def test_remounted_immutable_image_is_hashed_once_and_never_rebinds_another_inode(tmp_path,monkeypatch):
    import hashlib
    raw=b"original encoded D image";image=tmp_path/(hashlib.sha256(raw).hexdigest()+".blob")
    image.write_bytes(raw);actual=relocation.signature(image);previous=list(actual);previous[0]+=1;previous[5]-=1
    monkeypatch.setattr(images,"_MEDIA_PROOFS",tmp_path/"boot-proofs")
    calls=[];digest=relocation.digest
    def measured(path,**kw):calls.append(path);return digest(path,**kw)
    monkeypatch.setattr(relocation,"digest",measured)
    assert images._verified_image_signature(image,previous)==actual
    assert images._verified_image_signature(image,previous)==actual and calls==[image]
    other=list(previous);other[1]+=1
    with pytest.raises(SnapshotError,match="identity changed"):images._verified_image_signature(image,other)
    for p in (tmp_path/"boot-proofs").glob("*.json"):p.write_text("{}")
    with pytest.raises(SnapshotError,match="receipt differs"):images._verified_image_signature(image,previous)
    image.write_bytes(b"x"*len(raw));prev=relocation.signature(image);prev[0]+=1
    with pytest.raises(SnapshotError,match="content"):images._verified_image_signature(image,prev)
    assert calls==[image,image]


def indexed(tmp_path):
    source=tmp_path/'source';source.mkdir()
    (source/'a').mkdir();(source/'b').mkdir();(source/'c').mkdir()
    (source/'a/data.npy').write_bytes(b'original shared bytes'*20)
    os.link(source/'a/data.npy',source/'b/alias.npy')
    # Equal values at independent inodes must not acquire write-through links.
    (source/'c/same.npy').write_bytes((source/'a/data.npy').read_bytes())
    for path in (source/'a/data.npy',source/'c/same.npy'):
        os.utime(path,ns=(1600000000123456789,1600000000123456789))
    (source/'.download.lock').touch()
    (source/'.stockagent-working-set.json').write_bytes(b'fixed test marker')
    index=pairs.hash_index(source,tmp_path/'destination',tmp_path/'index')
    return source,index


def test_batches_preserve_cross_directory_hardlinks_and_bound_unique_allocation(tmp_path):
    source,index=indexed(tmp_path)
    result=images.plan(index,maximum_bytes=500)
    group=next(row for row in result['batches'] if 'a' in row['names'])
    assert 'b' in group['names']
    assert result['hardlink_aliases']==1
    assert result['raw_E_mirror_required_bytes']==0
    assert result['unique_bytes']==sum(path.stat().st_size for path in (
        source/'a/data.npy',source/'c/same.npy',source/'.download.lock',source/'.stockagent-working-set.json'))
    assert all(row['unique_bytes']<=500 for row in result['batches'])
    assert sum(len(row['names']) for row in result['batches'])==5


def test_external_links_and_oversized_components_never_authorize_a_batch(tmp_path):
    source,index=indexed(tmp_path)
    with pytest.raises(SnapshotError,match='exceeds'):
        images.plan(index,maximum_bytes=1)
    os.link(source/'a/data.npy',tmp_path/'external')
    with sqlite3.connect(index) as db:
        for name in ('a/data.npy','b/alias.npy'):
            value=json.loads(db.execute('SELECT sig FROM files WHERE path=?',(name,)).fetchone()[0])
            value[8]=3;db.execute('UPDATE files SET sig=? WHERE path=?',(json.dumps(value),name))
    with pytest.raises(SnapshotError,match='external hardlinks'):
        images.plan(index)


def test_hashing_reads_a_hardlinked_generation_once_and_rejects_alias_changes(tmp_path,monkeypatch):
    source,index=indexed(tmp_path)
    original=relocation.digest;reads=[]
    def record(path,**kwargs):
        reads.append(path);return original(path,**kwargs)
    monkeypatch.setattr(relocation,'digest',record)
    with sqlite3.connect(index) as db:
        db.execute("UPDATE files SET sha=NULL,state='pending' WHERE kind='file'")
        pairs.hash_index_rows(source,db)
    assert len([p for p in reads if p.name in {'data.npy','alias.npy'}])==1
    assert (source/'a/data.npy').stat().st_ino==(source/'b/alias.npy').stat().st_ino


def test_full_reader_proof_requires_metadata_hash_and_original_link_identity(tmp_path):
    source,index=indexed(tmp_path)
    proof=images.verify_view(index,source)
    assert proof['hardlink_aliases']==1 and proof['all_original_SHA_verified']
    assert proof['raw_extraction_bytes']==0
    alias=source/'b/alias.npy';raw=alias.read_bytes();stamp=alias.stat().st_mtime_ns
    alias.unlink();alias.write_bytes(raw);os.utime(alias,ns=(stamp,stamp))
    with pytest.raises(SnapshotError,match='hardlink group was split'):
        images.verify_view(index,source)


def test_whole_blob_publication_pins_its_real_image_and_reuses_fixed_heads(tmp_path,monkeypatch):
    private=tmp_path/'private';packed.initialize_packed_layout(private,node_id='engineering')
    retention=tmp_path/'retention';retention.mkdir()
    (retention/offline_candidate.RESEARCH_PIN_MARKER).write_text(json.dumps({
        'contract':offline_candidate.RESEARCH_PIN_CONTRACT,'schema_version':1}))
    monkeypatch.setattr(offline_candidate,'RETENTION',retention)
    bundle=tmp_path/'bundle';bundle.mkdir();(bundle/'image.sqfs').write_bytes(b'engineering image bytes')
    reader=images._publish(private,bundle,'minute-engineering',{'storage_contract':images.CONTRACT},
                          guard=lambda:None,progress=lambda _:None)
    fixed=images._batch_fixed(private,reader)
    assert images._snapshot_file(private,fixed,'image.sqfs').read_bytes()==b'engineering image bytes'
    assert images._publish(private,bundle,'minute-engineering',{'storage_contract':images.CONTRACT},
                           guard=lambda:None,progress=lambda _:None)==reader


def test_missing_or_changed_loop_never_counts_as_the_fixed_image(tmp_path,monkeypatch):
    target=tmp_path/'lower';target.mkdir();image=tmp_path/'image';image.touch()
    monkeypatch.setattr(images,'_mounted',lambda _:True)
    class Result:
        def __init__(self,stdout):self.stdout=stdout
    monkeypatch.setattr(images.subprocess,'run',lambda command,**kwargs:Result(
        'ext4 /dev/not-a-loop' if command[0]=='findmnt' else '{}'))
    with pytest.raises(SnapshotError,match='occupied'):
        images._mount_lower(image,target)


def test_resumable_copy_reserves_only_remaining_rounded_payload_and_metadata(tmp_path):
    source,index=indexed(tmp_path)
    with sqlite3.connect(index) as db:
        db.execute("UPDATE files SET state='pending' WHERE path IN ('a/data.npy','b/alias.npy')")
    result=relocation.remaining_copy_growth(index)
    assert result['remaining_files']==2
    assert result['remaining_payload_allocation_bytes']==8192
    assert result['verified_E_bytes_reserved_again']==0
    assert result['maximum_growth_bytes']<65*1024**2


def test_sealed_image_publication_does_not_reserve_missing_raw_bytes_again(tmp_path):
    image=tmp_path/'image.sqfs';unique=16*1024**3
    assert images.image_growth_budget(image,unique)==unique+images.SCRATCH_BYTES
    image.write_bytes(b'already encoded immutable image')
    assert images.image_growth_budget(image,unique)==images.SCRATCH_BYTES
    image.unlink();elsewhere=tmp_path/'elsewhere';elsewhere.touch();image.symlink_to(elsewhere)
    with pytest.raises(SnapshotError,match='not a regular file'):
        images.image_growth_budget(image,unique)


@pytest.mark.skipif(os.environ.get('STOCKAGENT_NATIVE_MINUTE_IMAGE_TEST')!='1',
                    reason='explicit isolated native mount acceptance')
def test_native_readonly_loop_swap_keeps_open_readers_and_hardlinks(tmp_path):
    import fcntl,mmap,shutil,subprocess
    source,_index=indexed(tmp_path)
    image=tmp_path/'original.sqfs';cached=tmp_path/'cached.sqfs';lower=tmp_path/'lower'
    subprocess.run(['mksquashfs',str(source),str(image),'-noappend','-comp','lz4',
                    '-processors','2','-no-progress'],check=True,capture_output=True)
    shutil.copyfile(image,cached)
    assert relocation.digest(image)==relocation.digest(cached)
    images._mount_lower(image,lower)
    try:
        device=subprocess.run(['findmnt','-n','-o','SOURCE','-M',str(lower)],
            check=True,capture_output=True,text=True).stdout.strip()
        before=(lower/'a/data.npy').stat()
        with (lower/'a/data.npy').open('rb') as reader,mmap.mmap(reader.fileno(),0,access=mmap.ACCESS_READ) as view:
            old_bytes=view[:]
            loop=os.open(device,os.O_RDONLY|os.O_CLOEXEC)
            replacement=os.open(cached,os.O_RDONLY|os.O_CLOEXEC)
            try:fcntl.ioctl(loop,0x4C06,replacement)  # LOOP_CHANGE_FD: identical, read-only image.
            finally:os.close(replacement);os.close(loop)
            assert view[:]==old_bytes
            after=(lower/'a/data.npy').stat()
            assert (before.st_dev,before.st_ino)==(after.st_dev,after.st_ino)
            assert (lower/'a/data.npy').samefile(lower/'b/alias.npy')
            row=json.loads(subprocess.run(['losetup','--json','--list',device],
                check=True,capture_output=True,text=True).stdout)['loopdevices'][0]
            assert row['ro'] and row['back-file']==str(cached)
    finally:subprocess.run(['umount',str(lower)],check=True)


@pytest.mark.skipif(os.environ.get('STOCKAGENT_NATIVE_MINUTE_IMAGE_TEST')!='1',
                    reason='explicit isolated native mount acceptance')
def test_native_image_publication_reader_mmap_hardlinks_writes_and_remount(tmp_path,monkeypatch):
    import mmap
    import subprocess
    source,index=indexed(tmp_path)
    private=(images.Path(os.environ['STOCKAGENT_NATIVE_MINUTE_COLD'])/tmp_path.name
             if os.environ.get('STOCKAGENT_NATIVE_MINUTE_COLD') else tmp_path/'D')
    packed.initialize_packed_layout(private,node_id='engineering')
    retention=tmp_path/'retention';retention.mkdir()
    (retention/offline_candidate.RESEARCH_PIN_MARKER).write_text(json.dumps({
        'contract':offline_candidate.RESEARCH_PIN_CONTRACT,'schema_version':1}))
    monkeypatch.setattr(offline_candidate,'RETENTION',retention)
    monkeypatch.setattr(images,'PRIVATE',private)
    monkeypatch.setattr(images.volume,'admit',lambda *_args,**_kwargs:None)
    monkeypatch.setattr(images.volume,'check',lambda **_kwargs:{'filesystem_uuid':'native-test-volume'})
    monkeypatch.setattr(images.volume,'configuration',lambda:{'mount_point':str(tmp_path/'E'),'minimum_free_bytes':0})
    original_plan=images.plan
    monkeypatch.setattr(images,'plan',lambda path:original_plan(path,maximum_bytes=500))
    queue=tmp_path/'E/migration/offline-replay-pairs-v1'/images.DATASET;queue.mkdir(parents=True)
    (queue/'source-index').mkdir()
    import shutil
    shutil.copyfile(index,queue/'source-index/files.sqlite');index=queue/'source-index/files.sqlite'
    saved={}
    reader=images.build(source,queue,private,index,'a'*64,guard=lambda:None,
                       progress=lambda _:None,save=lambda **values:saved.update(values),
                       config={'minimum_free_bytes':0})
    again=images.build(source,queue,private,index,'a'*64,guard=lambda:None,
                       progress=lambda _:None,save=lambda **values:saved.update(values),
                       config={'minimum_free_bytes':0})
    assert again==reader and saved['minute_image_batches_total']>=2
    state=tmp_path/'state';state.mkdir()
    value=images.prepare_reader(images.DATASET,reader,state)
    target=images.Path(value['target'])
    assert value['compressed_reader_verification']['all_original_SHA_verified'] is True
    original_inode=(target/'a/data.npy').stat().st_ino
    with (target/'a/data.npy').open('rb') as retained,mmap.mmap(retained.fileno(),0,access=mmap.ACCESS_READ) as mapped:
        before=mapped[:]
        cached=images.cache_images(reader,state)
        assert cached['state']=='completed' and cached['images_completed']==cached['images_total']
        assert mapped[:]==before and (target/'a/data.npy').stat().st_ino==original_inode
    # Existing isolated readers need the child mounts, not just an empty E
    # assembly directory. Exercise the shared transport's recursive export.
    from stockagent.data_sync.transport_namespace_handoff import prepared_tree,attach_tree
    cloned=tmp_path/'recursive-clone';cloned.mkdir()
    with prepared_tree(target,['rw','relatime'],recursive=True) as tree:
        attach_tree(tree,cloned)
    assert (cloned/'b/alias.npy').read_bytes()==(source/'a/data.npy').read_bytes()
    assert (cloned/'b/alias.npy').stat().st_ino==(cloned/'a/data.npy').stat().st_ino
    for child in cloned.iterdir():
        if images._mounted(child):subprocess.run(['umount',str(child)],check=True)
    subprocess.run(['umount',str(cloned)],check=True)
    assert not list(queue.glob('minute-images/*/bundle/image.sqfs'))
    assert (target/'a/data.npy').stat().st_ino==(target/'b/alias.npy').stat().st_ino
    with (target/'a/data.npy').open('rb') as stream,mmap.mmap(stream.fileno(),0,access=mmap.ACCESS_COPY) as view:
        assert view[:]==(source/'a/data.npy').read_bytes()
    (target/'new-file').write_bytes(b'new E values must survive remount')
    with (target/'a/data.npy').open('r+b') as stream:stream.write(b'UPDATED')
    assert (target/'b/alias.npy').read_bytes().startswith(b'UPDATED')
    assert not (target/'c/same.npy').read_bytes().startswith(b'UPDATED')
    subtree=state/'compressed'
    def unmount_reader():
        for child in target.iterdir():
            if images._mounted(child):subprocess.run(['umount',str(child)],check=True)
        for layer in sorted((subtree/'layers').iterdir(),reverse=True):
            subprocess.run(['umount',str(layer/'view')],check=True)
            subprocess.run(['umount',str(layer/'lower')],check=True)
    unmount_reader()
    again=images.prepare_reader(images.DATASET,reader,state)
    assert again==value
    assert (target/'new-file').read_bytes()==b'new E values must survive remount'
    assert (target/'b/alias.npy').read_bytes().startswith(b'UPDATED')
    assert (target/'a/data.npy').stat().st_ino==(target/'b/alias.npy').stat().st_ino
    # Reuse the actual journalled C unlink engine, including its live-reader
    # refusal and closed hardlink-group accounting. Only namespace enrollment
    # is replaced by this isolated test scope; D publication/readback is real.
    from stockagent.data_sync import archived_working_sets as work,handoff_source_repack as handoff
    monkeypatch.setattr(images.policy,'source_view',lambda _:source)
    monkeypatch.setattr(work,'_state_root',lambda _:state)
    monkeypatch.setattr(work,'require_handoff',lambda *_:value)
    original_signature=relocation.signature(source/'a/data.npy')
    (queue/'status.json').write_text(json.dumps({'dataset':images.DATASET,'D_archive_committed':True,
        'contract':'stockagent.offline_replay_pair_migration.v1','source':str(source),'source_identity':'a'*64,
        'compressed_minute_cache':True,'D_manifest_sha256':reader['manifest_sha256'],'reader_handoff':reader}))
    stage=queue/'archive'/('a'*64);stage.mkdir(parents=True)
    with pytest.raises(SnapshotError,match='running process'):
        handoff.retire(source,stage,images.DATASET,'a'*64,index,original_inode=source.stat().st_ino,
            original_lock_inode=(source/'.download.lock').stat().st_ino,compressed_minute_cache=True,
            process_check=lambda *_args,**_kwargs:['old C mmap remains'])
    assert (source/'a/data.npy').exists()
    retired=handoff.retire(source,stage,images.DATASET,'a'*64,index,original_inode=source.stat().st_ino,
        original_lock_inode=(source/'.download.lock').stat().st_ino,compressed_minute_cache=True,
        process_check=lambda *_args,**_kwargs:[])
    assert retired['files_removed']==3 and not (source/'a/data.npy').exists()
    assert work._fully_retired_inode_keys(images.DATASET,index,source,{original_signature[1]})=={
        (source.stat().st_dev,original_signature[1])}
    assert (target/'b/alias.npy').read_bytes().startswith(b'UPDATED')
    unmount_reader()
