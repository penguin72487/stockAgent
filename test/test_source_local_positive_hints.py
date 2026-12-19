"""Synthetic, isolated scheduling tests. No retirement child or real registry."""
from hashlib import sha256
from pathlib import Path
import json
import os
import sqlite3

import pytest

from scripts import source_local_positive_hints as pos
from scripts import run_source_local_retirement_queue as queue


def write(p, value):
    p.parent.mkdir(parents=True,exist_ok=True)
    raw=json.dumps(value,sort_keys=True).encode()
    p.write_bytes(raw)
    return sha256(raw).hexdigest()


@pytest.fixture
def sample(tmp_path,monkeypatch):
    workspace=tmp_path/'work'
    root=workspace/'migration/source-local-exact-repack'
    status=root/'retirement-queue-status.json'
    mat=tmp_path/'local'
    retention=tmp_path/'registry'
    index=tmp_path/'positive.sqlite'
    private='small'
    digest='a'*64
    snapshot='previous'
    proof=retention/'research-pins/offline-candidate-small/source.pin.json'
    marker=retention/'research-pins-enabled.json'
    write(marker,{'contract':'stockagent.research_pins.v1','schema_version':1})
    raw=write(proof,dict(schema_version=1,manifest_sha256=digest,
                         manifest=dict(dataset=private,snapshot_id=snapshot)))
    slot=sha256(b'offline-candidate-small/source.pin.json').hexdigest()
    with sqlite3.connect(index) as db:
        db.executescript("""
        PRAGMA application_id=0x53415249;
        PRAGMA user_version=1;
        CREATE TABLE frames(id,scope,role,evidence,quality);
        CREATE TABLE subjects(id,source,proof);
        CREATE TABLE uses(frame,subject);
        CREATE INDEX uses_back ON uses(subject,frame);
        CREATE TABLE targets(subject,relation,kind,digest);
        CREATE INDEX reverse_target ON targets(digest);
        CREATE TABLE current(feed,scope,seen,last_good);
        CREATE TABLE checkpoints(feed);
        INSERT INTO checkpoints VALUES('pins');
        INSERT INTO uses VALUES(1,1);
        """)
        scope='research/retention/small/'+slot
        db.execute("INSERT INTO frames VALUES(1,?,'research',?,'verified')",(scope,bytes.fromhex(raw)))
        db.execute("INSERT INTO subjects VALUES(1,?,?)",(scope,bytes.fromhex(raw)))
        db.execute("INSERT INTO targets VALUES(1,'research','manifest',?)",(bytes.fromhex(digest),))
        db.execute("INSERT INTO current VALUES('pins',?,1,1)",(scope,))
    db.close()
    index.chmod(0o600)
    rows=[]
    stages={}
    for ds,sha,pr in [(private,digest,True),('public','b'*64,False),('unseen','c'*64,True)]:
        stage=workspace/'migration/stream-source-repack-v1'/ds/sha
        stages[ds]=stage
        prepared=dict(contract=queue.stream_repack.CONTRACT+'.prepared',dataset=ds,old_manifest_sha256=sha,
            old_snapshot_id=snapshot,destination_independent_readback=False,raw_extraction_tree_created=False,
            source_member_sha_streamed=True,packages=[])
        prepared['identity_sha256']=queue.stream_repack._identity(prepared)
        write(stage/'prepared.json',prepared)
        rows.append(dict(dataset=ds,old_manifest_sha256=sha,mode='direct',private=pr,state='waiting'))
    js=dict(contract='stockagent.source_local_repack_queue.v1.retirement-status',entries=rows)
    write(status,js)
    ready=mat/'public'/'.previous.READY.json'
    write(ready,dict(snapshot_id=snapshot,manifest_sha256='b'*64,inventory_sha256='d'*64))
    clock=[1000.]
    monkeypatch.setenv(pos.ENV,str(index))
    monkeypatch.setattr(queue.packed_retention,'_local_protected_snapshot_ids',
                        lambda *_a,**_k: (_ for _ in ()).throw(AssertionError('unexpected full census')))
    def fetch(*a,**kw):
        return queue.prefetch_positive_pins(root,workspace,materialized=mat,retention_state=retention,
                                             now=lambda:clock[0],**kw)
    return locals()


def hit(hints,row,now=1000.):
    return queue.positive_pin_hint_applies(hints,row,now)


def test_exact_versions_and_authorities(sample):
    rows=sample['rows']
    result=sample['fetch']()
    assert [hit(result,row) for row in rows]==[True,True,False]
    for row in rows[:2]:
        for key,value in [('private',not row['private']),('dataset','other'),('old_manifest_sha256','c'*64),
                          ('mode','history')]:
            assert not hit(result,{**row,key:value})
    assert not hit(result,rows[0],1120.01)
    assert not hit(result,rows[0],999.)
    assert hit(result,rows[0],1120.)


@pytest.mark.parametrize('sql',[
    "UPDATE current SET seen=NULL", "UPDATE current SET feed='drive'",
    "UPDATE frames SET quality='partial'", "UPDATE frames SET role='training'",
    "UPDATE frames SET evidence=zeroblob(32)", "UPDATE subjects SET source='other'",
    "UPDATE targets SET kind='object'", "UPDATE targets SET relation='handoff_previous'",
    "UPDATE targets SET digest=zeroblob(32)",
    "UPDATE current SET scope='foreign'", "UPDATE subjects SET proof=zeroblob(32)",
])
def test_missing_or_historical_index_evidence_never_creates_a_hint(sample,sql):
    with sqlite3.connect(sample['index']) as db:
        db.execute(sql)
    db.close()
    result=sample['fetch']()
    assert not hit(result,sample['rows'][0]) and hit(result,sample['rows'][1])


@pytest.mark.parametrize('mod',['gone','symlink','mismatch','duplicate_key','hardlink','oversize','private_as_public',
                                'wrong_digest','wrong_version','malformed_private','wrong_contract'])
def test_corrupt_controls(sample,mod):
    proof=sample['proof']
    js=sample['js']
    if mod=='gone':
        proof.rename(proof.with_suffix('.withdrawn'))
    elif mod=='symlink':
        dst=proof.with_suffix('.held')
        proof.rename(dst)
        proof.symlink_to(dst)
    elif mod=='mismatch':
        proof.write_bytes(proof.read_bytes()+b' ')
    elif mod=='duplicate_key':
        proof.write_text('{"snapshot_id": "previous","snapshot_id": "other"}')
    elif mod=='hardlink':
        os.link(proof,proof.with_suffix('.extra'))
    elif mod=='oversize':
        with proof.open('r+b') as f:f.truncate(4194305)
    elif mod=='wrong_contract':
        write(proof,{'schema_version':0})
    elif mod=='wrong_version':
        p=sample['stages']['small']/'prepared.json'
        obj=json.loads(p.read_bytes())
        obj['old_snapshot_id']='future'
        obj['identity_sha256']=queue.stream_repack._identity(obj)
        write(p,obj)
    else:
        row=js['entries'][0]
        if mod=='private_as_public':row['private']=False
        if mod=='wrong_digest':row['old_manifest_sha256']='e'*64
        if mod=='malformed_private':row['private']='yes'
        write(sample['status'],js)
    result=sample['fetch']()
    assert not hit(result,sample['rows'][0]) and hit(result,sample['rows'][1])


@pytest.mark.parametrize('journal',['retirement.json','private-D-retirement.json'])
@pytest.mark.parametrize('ds',['small','public'])
def test_journal_before_or_after_read(sample,journal,ds):
    result=sample['fetch']()
    idx=0 if ds=='small' else 1
    row=sample['rows'][idx]
    assert hit(result,row)
    write(sample['stages'][ds]/journal,{'state':'planned'})
    assert not hit(result['_recheck_positive_controls'](),row)
    assert not hit(sample['fetch'](),row)


@pytest.mark.parametrize('field',['proof','marker','prepared'])
def test_change_after_observation(sample,field):
    hints=sample['fetch']()
    p=sample['stages']['small']/'prepared.json' if field=='prepared' else sample[field]
    p.write_bytes(p.read_bytes()+b' ')
    out=hints['_recheck_positive_controls']()
    assert not hit(out,sample['rows'][0])
    assert hit(out,sample['rows'][1])
    assert out['observed_at_epoch']==1000.


@pytest.mark.parametrize('current',[999.,1120.01,float('nan'),float('inf')])
def test_no_extended_lifetime(sample,current):
    hints=sample['fetch']()
    sample['clock'][0]=current
    assert hints['_recheck_positive_controls']() is None


@pytest.mark.parametrize('issue',['absent','sidecar','bad_header','no_config','no_permission'])
def test_unsafe_or_missing_index_uses_native_owner(sample,issue,monkeypatch):
    index=sample['index']
    if issue=='absent':index.rename(index.with_suffix('.held'))
    elif issue=='sidecar':Path(str(index)+'-journal').write_bytes(b'pending')
    elif issue=='bad_header':index.write_bytes(b'invalid')
    elif issue=='no_permission':index.chmod(0o644)
    else:monkeypatch.delenv(pos.ENV)
    calls=[]
    def census(*args,**kwargs):
        calls.append(1)
        return set(),[],[]
    monkeypatch.setattr(queue.packed_retention,'_local_protected_snapshot_ids',census)
    result=sample['fetch']()
    assert len(calls)==1 and not result['keys'] and not result['private_keys']


def test_scope_reopening_and_published_journal(sample,monkeypatch):
    original=queue.prefetch_positive_pins
    def observer(root,workspace,**kw):
        return original(root,workspace,materialized=sample['mat'],retention_state=sample['retention'],
                        now=lambda:sample['clock'][0],**kw)
    monkeypatch.setattr(queue,'prefetch_positive_pins',observer)
    read=queue._batch_pin_reader(sample['root'],sample['workspace'])
    private,public,_=sample['rows']
    assert read({'private','public'}) is None
    first=read({'public'})
    assert hit(first,private) and not hit(first,public)
    both=read(set())
    assert hit(both,private) and hit(both,public)
    private_only=read({'public'})
    assert hit(private_only,private) and not hit(private_only,public)
    public_only=read({'private'})
    assert not hit(public_only,private) and hit(public_only,public)
    write(sample['stages']['public']/'retirement.json',{'state':'planned'})
    narrowed=read(set())
    assert hit(narrowed,private) and not hit(narrowed,public)


def test_status_generation_change_during_lookup(sample,monkeypatch):
    old=pos._projections
    def shift(*args):
        checked=old(*args)
        sample['js']['entries'].pop()
        write(sample['status'],sample['js'])
        return checked
    monkeypatch.setattr(pos,'_projections',shift)
    assert sample['fetch']() is None


def test_alternate_ready_mismatches_never_delay_the_candidate(sample):
    private,public,_=sample['rows']
    for field,value in [('manifest_sha256','f'*64),('snapshot_id','later'),('inventory_sha256','none')]:
        doc=dict(manifest_sha256='b'*64,snapshot_id='previous',inventory_sha256='a'*64)
        doc[field]=value
        write(sample['ready'],doc)
        observed=sample['fetch']()
        assert hit(observed,private) and not hit(observed,public)


def test_alternate_stream_pin_and_revision_change(sample):
    row=sample['rows'][2]
    pin=sample['mat']/'.stream-repack-pins/unseen'/('c'*64+'.pin.json')
    value=dict(contract='stockagent.stream_source_local_repack.v1.source-pin',dataset='unseen',
               manifest_sha256='c'*64,manifest=dict(snapshot_id='previous'))
    write(pin,value)
    original=sample['fetch']()
    assert hit(original,row)
    for field,new in [('contract','unknown'),('manifest_sha256','b'*64),
                      ('manifest',dict(snapshot_id='later')),('dataset','other')]:
        write(pin,{**value,field:new})
        assert not hit(original['_recheck_positive_controls'](),row)
        assert not hit(sample['fetch'](),row)


def test_alternate_exact_completed_forward_projection(sample):
    row=sample['rows'][1]
    ds='completed-tw-forward-'+'e'*64
    stage=sample['stages']['public']
    moved=stage.parents[1]/ds/row['old_manifest_sha256']
    prepared=json.loads((stage/'prepared.json').read_bytes())
    prepared['dataset']=ds
    prepared['identity_sha256']=queue.stream_repack._identity(prepared)
    write(moved/'prepared.json',prepared)
    row['dataset']=ds
    write(sample['status'],sample['js'])
    pin=sample['mat']/'pins/completed-tw-forward'/('e'*64+'.pin.json')
    value=dict(schema_version=1,manifest_sha256='b'*64,manifest=dict(dataset=ds,snapshot_id='previous'))
    write(pin,value)
    assert hit(sample['fetch'](),row)
    write(pin,{**value,'manifest':dict(dataset='other',snapshot_id='previous')})
    assert not hit(sample['fetch'](),row)


def test_alternate_monotonic_expiry_without_advancing_wall_clock(sample,monkeypatch):
    now=[3000.]
    monkeypatch.setattr(pos.time,'monotonic',lambda:now[0])
    hints=sample['fetch']()
    now[0]+=121.
    assert hints['_recheck_positive_controls']() is None


def test_alternate_new_stage_keeps_old_cohort_out(sample):
    observed=sample['fetch']()
    row=sample['rows'][0]
    assert hit(observed,row)
    digest='f'*64
    stage=sample['stages']['small']
    obj=json.loads((stage/'prepared.json').read_bytes())
    obj.update(old_manifest_sha256=digest)
    obj['identity_sha256']=queue.stream_repack._identity(obj)
    write(stage.parent/digest/'prepared.json',obj)
    row.update(old_manifest_sha256=digest)
    write(sample['status'],sample['js'])
    assert not hit(observed,row)
    assert not hit(sample['fetch'](),row)
