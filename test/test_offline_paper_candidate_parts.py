"""Actual D-only decode, restore and refusal at the source-retirement boundary."""
import hashlib
import json
import os
from pathlib import Path
import tempfile
from contextlib import nullcontext
import zipfile

import pytest

from test_offline_candidate import setup
from scripts import run_offline_replay_pair_migration as runner
from stockagent.data_sync import offline_candidate, offline_replay_policy as policy, paper_candidate_stream as parts
from stockagent.data_sync import packed_snapshots as packed, workspace_relocation as relocation
from stockagent.data_sync.desync_snapshots import SnapshotError


def digest(value):
    return hashlib.sha256(value).hexdigest()


def release(queue, dataset, status, retire):
    (queue.parent/'paper-parts-release.json').write_text(json.dumps({
        'contract':parts.CONTRACT+'.release','indexes':{dataset:status['index_sha256']},
        'allow_retirement':retire,'implementation_sha256':parts.LOADED_IMPLEMENTATION_SHA}))


@pytest.fixture
def generation(tmp_path,monkeypatch):
    dataset,source,workspace,private=setup(tmp_path,monkeypatch)
    monkeypatch.setattr(runner,'ROOT',tmp_path)
    monkeypatch.setattr(runner,'D_INSTALL_RESERVE',0)
    monkeypatch.setattr(parts,'PART',4096)
    orig=(source/'data').read_bytes()
    (source/'data').write_bytes(orig+b'not in donor'*1000)
    (source/'suffix').write_bytes(b'first 4096 byte prefix'.ljust(4096,b'.')+b'original last range')
    (source/'dir').mkdir()
    (source/'dir/shared').write_bytes(b'original hardlink')
    os.link(source/'dir/shared',source/'hardlink')
    with (source/'signals.jsonl').open('wb') as file:
        file.seek(16427);file.write(b'raw sparse candidate tail')
    (source/'.download.lock').touch(mode=0o600)
    donor={'receipt.json':(source/'receipt.json').read_bytes(),'data':orig,
           'suffix':(source/'suffix').read_bytes()[:4096]+b'another suffix','empty':b''}
    carrier=tmp_path/'donor/archive';carrier.mkdir(parents=True)
    with zipfile.ZipFile(carrier/'original.zip','w',compression=zipfile.ZIP_DEFLATED) as z:
        for name,value in donor.items():z.writestr(name,value)
    raw=(carrier/'original.zip').read_bytes()
    (carrier/'manifest.json').write_text(json.dumps({'archive_sha256':digest(raw),'archive_bytes':len(raw),
        'files':{name:{'sha256':digest(value),'size':len(value)} for name,value in donor.items()}}))
    fixed=packed.publish_packed_snapshot(private,'fixture-paper-donor',carrier.parent,
        loose_file_threshold_bytes=1,large_file_layout=packed.WHOLE_LARGE_FILE_LAYOUT)
    monkeypatch.setattr(parts,'DONOR',('fixture-paper-donor',fixed.manifest['snapshot_id'],fixed.manifest_sha256))
    route='fixture/attempt-1'
    receipt=tmp_path/'artifacts/operations/tw_day_trade_minute_curves/postclose_recovery'/route/'application.json'
    receipt.parent.mkdir(parents=True)
    receipt.write_text(json.dumps({'status':'blocked_not_applied','simulation_only':True,'broker_orders':0,
        'successor':str(source),'live_ledger_replaced':False,'rollback_directory':None,'production_order_possible':False}))
    queue=workspace/'migration/offline-replay-pairs-v1'/dataset
    original={p.relative_to(source).as_posix():p.read_bytes() for p in source.rglob('*') if p.is_file()}
    index=runner.offline_replay_pairs.hash_index(source,queue/'empty-destination',queue/'source-index',
        guard=lambda:None,progress=lambda _:None)
    identity=digest(b'fixture source generation')
    status={'contract':runner.CONTRACT,'dataset':dataset,'source':str(source),'mirror':None,
        'source_root':[source.stat().st_dev,source.stat().st_ino],'mirror_root':None,
        'source_lock_inode':(source/'.download.lock').stat().st_ino,'source_identity':identity,
        'files':len(original)-1,'logical_bytes':sum(map(len,original.values())),'index_sha256':relocation.digest(index)}
    monkeypatch.setitem(policy.APPROVED_PAPER_REPAIR_CANDIDATES,dataset,('fixture',source.stat().st_ino,route,
        digest(receipt.read_bytes()),status['files'],status['logical_bytes']))
    (queue/'status.json').write_text(json.dumps(status))
    release(queue,dataset,status,False)
    return dataset,source,workspace,private,queue,original


@pytest.mark.parametrize('damage',[None,'part','pin','other-source','source-changed'])
def test_originals_roundtrip_and_negative_retirement(generation,damage,monkeypatch):
    dataset,source,workspace,private,queue,original=generation
    def run():return runner.migrate(dataset,workspace,private,{'minimum_free_bytes':0})
    with pytest.raises(BlockingIOError,match='not enabled retirement'):run()
    state=runner._load(queue/'status.json')
    assert policy.paper_candidate_full_readback_matches(state)
    assert state['D_full_source_readback']['source_C_payload_reads']==0
    binding=state['reader_handoff']
    catalog=parts.load_catalog(private,binding)
    assert catalog['direct_members'] and any(s=='zip' for _,s in catalog['exceptions']['suffix'])
    assert catalog['exceptions']['signals.jsonl'][0][1]=='zero'
    encoded=next(desc for rows in catalog['exceptions'].values() for _,desc in rows if isinstance(desc,dict))
    if damage is None:
        def no_online_lookup(*args,**kwargs):pytest.fail('D-only recovery depended on the online registry')
        with monkeypatch.context() as offline:
            offline.setattr(offline_candidate,'_pin_path',no_online_lookup)
            offline.setattr(packed,'_read_object_path',no_online_lookup)
            proof=parts.decode(private,binding,guard=lambda:None,progress=lambda event:None)
        assert proof['physical_D_only'] and proof['independently_reconstructed_files']==len(original)
    release(queue,dataset,state,True)
    if damage:
        if damage=='part':
            obj=parts.restore_pin(private,*encoded['pin'])
            path=parts.packed_file(private,obj,'payload.deflate')[0]
            raw=path.read_bytes();path.chmod(0o600);path.write_bytes(bytes([raw[0]^1])+raw[1:])
        elif damage=='pin':
            offline_candidate._pin_path(encoded['pin'][0]).unlink()
        elif damage=='other-source':
            release(queue,dataset,{**state,'index_sha256':'0'*64},True)
        elif damage=='source-changed':
            (source/'data').write_bytes(b'new unreviewed source')
        with pytest.raises((OSError,SnapshotError)):run()
        assert not runner._load(queue/'status.json').get('C_payload_retired')
        assert all((source/n).exists() for n in original)
        return
    assert policy.completed(run(),dataset)
    assert {p.relative_to(source).as_posix() for p in source.rglob('*') if p.is_file()}=={'.download.lock','COLD_SOURCE.json'}
    lease=offline_candidate.restore(private,workspace,dataset,binding)
    target=Path(lease['target'])
    assert {p.relative_to(target).as_posix():p.read_bytes() for p in target.rglob('*') if p.is_file()}==original
    assert (target/'hardlink').stat().st_ino==(target/'dir/shared').stat().st_ino
    assert (target/'signals.jsonl').stat().st_blocks*512 < (target/'signals.jsonl').stat().st_size
    assert offline_candidate.restore(private,workspace,dataset,binding,verify_existing=True)['target']==str(target)
    (target/'data').write_bytes(b'local unique edit')
    offline_candidate.expire_restore(private,workspace,dataset,binding)
    assert (target/'data').read_bytes()==b'local unique edit'


def test_trailing_or_oversize_encoded_frame_is_rejected():
    import zlib
    frame=zlib.compress(b'abc')
    for value,n in [(frame+b'bad',3),(frame,2),(frame,4),(frame[:-1],3)]:
        with pytest.raises(SnapshotError):parts.inflate(value,n,16)


def test_retirement_waits_for_actual_control_lease_and_propagates_integrity_or_body_failure(monkeypatch):
    from contextlib import contextmanager
    calls=[]
    @contextmanager
    def lease():
        calls.append('admit')
        if calls.count('admit')==1:raise runner.CapacityDeferred('filesystem_headroom_exhausted')
        try:yield
        finally:calls.append('released')
    monkeypatch.setattr(runner.time,'sleep',lambda _:None)
    with pytest.raises(SnapshotError,match='integrity'):
        with runner._admit_paper_retirement_control(lease,lambda:None):
            calls.append('body');raise SnapshotError('integrity')
    assert calls==['admit','admit','body','released']


def test_owner_retry_preserves_source_and_does_not_retry_any_integrity_error(monkeypatch):
    attempts=[]
    def action():
        attempts.append(1)
        if len(attempts)<3:raise packed.PackedPublicationBusy('already held')
        return 'pinned'
    monkeypatch.setattr(parts.time,'sleep',lambda _:None)
    assert parts.wait_for_owner(action,lambda:None)=='pinned' and len(attempts)==3
    def broken():
        attempts.append(1);raise SnapshotError('checksum differs')
    with pytest.raises(SnapshotError,match='checksum'):parts.wait_for_owner(broken,lambda:None)
    assert len(attempts)==4


def test_part_reuse_needs_no_E_allocation_when_latest_repacked_an_already_pinned_blob(generation,tmp_path,monkeypatch):
    dataset,source,workspace,private,queue,original=generation
    stage=tmp_path/'parts';stage.mkdir()
    raw=b'repeat across candidates'
    first=parts.publish_part(raw,private,stage,workspace,{'minimum_free_bytes':0},lambda:None)
    fixed=parts.restore_pin(private,*first['pin'])
    folder=tmp_path/'repack';folder.mkdir()
    (folder/'payload.deflate').write_bytes(parts.read_blob(private,fixed,'payload.deflate',4096))
    latest=packed.publish_packed_snapshot(private,first['pin'][0],folder,
        repack_exact_manifest_sha256=fixed.manifest_sha256,
        metadata={**fixed.manifest['metadata'],'physical_repack_original_manifest_sha256':fixed.manifest_sha256})
    assert latest.manifest_sha256!=fixed.manifest_sha256
    monkeypatch.setattr(parts,'scratch',lambda *a:pytest.fail('already pinned bytes need no scratch'))
    assert parts.publish_part(raw,private,stage,workspace,{},lambda:None)==first
    assert parts._part(private,first,len(raw))==raw


def test_donor_journal_range_is_exact_across_append_and_chunk_boundaries(tmp_path,monkeypatch):
    from stockagent.live import paper_journal as j
    monkeypatch.setattr(j,'CHUNK_BYTES',256)
    member=tmp_path/'signals.jsonl'
    before=b'original prefix'*63
    member.write_bytes(before)
    first=j.publish_snapshot(member,operation='seed')
    with member.open('ab') as out:out.write(b'second suffix'*118)
    full=member.read_bytes()
    j.publish_snapshot(member,operation='append',before_generation=first['source_generation'],
                       expected_parent=first['head']['sha256'])
    path=tmp_path/'carrier.zip'
    with zipfile.ZipFile(path,'w',zipfile.ZIP_DEFLATED) as out:
        for folder in (j.DIRECTORY,j.HEADS):
            for file in (tmp_path/folder).iterdir():
                if file.is_file():out.write(file,str(file.relative_to(tmp_path)))
    with zipfile.ZipFile(path) as carrier:
        for start,end in ((0,len(full)),(65,641),(len(before)-62,len(before)+103),(len(full)-25,len(full))):
            assert b''.join(parts.signal_spans(carrier,start,end))==full[start:end]


def test_actual_packer_uses_bounded_RAM_not_generic_E_and_requires_D_admission(tmp_path,monkeypatch):
    private=tmp_path/'D';packed.initialize_packed_layout(private,node_id='test')
    monkeypatch.setattr(parts,'PRIVATE',private)
    admission=lambda n:nullcontext()
    monkeypatch.setattr(parts,'_native_write_admission',lambda _:admission)
    monkeypatch.setattr(packed,'_check_native_pack_read_authority',lambda _:None)
    monkeypatch.setattr(packed,'_publication_staging_root',lambda _:pytest.fail('generic E stage used'))
    data=b'encoded sample'; address=digest(data); dataset='offline-paper-part-'+address
    with tempfile.TemporaryDirectory(prefix='paper-part-',dir='/dev/shm') as scratch:
        bundle=Path(scratch);(bundle/'payload.deflate').write_bytes(data)
        meta={'storage_contract':parts.CONTRACT+'.part','raw_sha256':address,'encoded_sha256':address}
        with pytest.raises(SnapshotError,match='D admission'):
            parts.require_bounded_publisher(private,dataset,bundle,meta,None)
        bad=bundle/'unexpected';bad.touch()
        with pytest.raises(SnapshotError,match='contents'):
            parts.require_bounded_publisher(private,dataset,bundle,meta,admission)
        bad.unlink()
        fixed=packed.publish_packed_snapshot(private,dataset,bundle,metadata=meta,loose_file_threshold_bytes=1,
            large_file_layout=packed.WHOLE_LARGE_FILE_LAYOUT,write_admission=admission,paper_range_in_ram=True)
        assert parts.read_blob(private,fixed,'payload.deflate',1024)==data


def test_peer_recipe_reuse_requires_file_SHA_and_peer_D_proof_not_just_equal_size(generation,tmp_path,monkeypatch):
    from stockagent.data_sync import paper_candidate_recipe_reuse as reuse
    import sqlite3
    parent,source,workspace,private,root,original=generation
    with pytest.raises(BlockingIOError):runner.migrate(parent,workspace,private,{'minimum_free_bytes':0})
    ds='second-independent-paper-source';folder=tmp_path/'other';folder.mkdir()
    same=original['suffix']
    (folder/'suffix').write_bytes(same)
    (folder/'data').write_bytes(b'X'*len(original['data']))
    new=root.parent/ds
    index=runner.offline_replay_pairs.hash_index(folder,new/'empty',new/'source-index')
    monkeypatch.setitem(policy.APPROVED_PAPER_REPAIR_CANDIDATES,ds,())
    status={'source_identity':'a'*64,'index_sha256':relocation.digest(index)}
    release_path=root.parent/'paper-parts-release.json'
    permit=json.loads(release_path.read_bytes());permit['verified_range_reuse_sha256']=reuse.IMPLEMENTATION
    permit['indexes'][ds]=status['index_sha256'];release_path.write_text(json.dumps(permit))
    stage=new/'archive'/status['source_identity']
    def seed():return reuse.seed(root.parent,stage,private,ds,status,index,workspace=workspace,config={'minimum_free_bytes':0},
                                 guard=lambda:None,minimum=1)
    receipt=json.loads((root/'status.json').read_bytes())
    damaged={**receipt,'D_full_source_readback':{**receipt['D_full_source_readback'],'source_fence_sha256':'0'*64}}
    (root/'status.json').write_text(json.dumps(damaged))
    assert seed()['added_bytes']==0 and not stage.exists()
    (root/'status.json').write_text(json.dumps(receipt))
    decision=seed()
    assert decision['added_bytes']==len(same) and decision['added_files']==1
    assert not decision['accepted_for_this_candidate'] and seed()['added_bytes']==0
    with sqlite3.connect(stage/'segments.sqlite') as db:
        assert db.execute('select distinct name from segments').fetchall()==[('suffix',)]
