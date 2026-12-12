import hashlib
import json
from contextlib import nullcontext
from pathlib import Path
import sqlite3
import stat
from types import SimpleNamespace

import pytest

from stockagent.data_sync import finmind_reader_cutover as cut
from stockagent.data_sync import finmind_history_reader as history
from stockagent.data_sync.desync_snapshots import SnapshotError


def test_remount_proof_reserves_before_reading_and_reuses_the_fixed_index(tmp_path):
    from contextlib import contextmanager
    cold, source, state = (tmp_path/name for name in ('D','source','control'))
    state.mkdir(mode=0o700)
    for scope in history.SCOPES:
        leaf = source/scope/'day'
        leaf.parent.mkdir(parents=True)
        leaf.write_bytes(scope.encode())
    fixed = cut.packed.publish_packed_snapshot(cold,history.DATASET,source,node_id='node')
    history.build_index(cold,fixed,state)
    doc = state/(fixed.manifest_sha256+'.json')
    binding=json.loads(doc.read_text())
    binding['inventory_generation'][0] += 1
    doc.write_text(json.dumps(binding))
    index=doc.with_suffix('.sqlite')
    original=index.stat()
    events = []
    @contextmanager
    def refused(size):
        assert size==65536
        raise BlockingIOError('shared capacity lease busy')
        yield
    with pytest.raises(BlockingIOError):
        history.build_index(cold,fixed,state,progress=events.append,reserve_proof=refused)
    assert not events and not doc.with_suffix('.mount-proof.json').exists()
    @contextmanager
    def admitted(size):
        events.append(('lease',size))
        yield
    result=history.build_index(cold,fixed,state,progress=events.append,reserve_proof=admitted,
                               reserve=lambda _size: pytest.fail('the existing index must be reused'))
    assert events[0]==('lease',65536)
    assert result['manifest_sha256']==fixed.manifest_sha256
    assert (original.st_ino,original.st_mtime_ns)==(index.stat().st_ino,index.stat().st_mtime_ns)
    with history.open_index(cold,fixed,doc) as (_,document):
        assert document==binding


def test_fixed_history_proof_and_transient_reads_use_the_shared_migration_lease(tmp_path, monkeypatch):
    from stockagent.data_sync import workspace_volume as volume
    config={'mount_point':str(tmp_path), 'minimum_free_bytes':96*1024**3}
    state=tmp_path/'migration'/history.STATE
    calls=[]
    monkeypatch.setattr(volume,'configuration',lambda:config)
    monkeypatch.setattr(volume,'scratch_write_reserve',lambda _c,*,migration:16*1024**3 if migration else 96*1024**3)
    def lease(n, *, c, key, migration):
        calls.append((n, c==config, migration))
        return nullcontext()
    monkeypatch.setattr(volume,'reserve_write',lease)
    with history.reserve_E(state,65536,fixed_control=True), history.reserve_E(state,8192,transient_read=True):
        assert calls==[(65536,True,True),(8192,True,True)]
    for folder, amount in ((state,65537),(state.parent/'other',65536)):
        with pytest.raises(SnapshotError),history.reserve_E(folder,amount,fixed_control=True):
            pytest.fail('unscoped admission')
    with history.reserve_E(state,65536+1234,retirement_wave=True):
        assert calls[-1]==(65536+1234,True,True)
    for folder, amount in ((state.parent,65537),(state,65536),(state,32*1024**2+65537)):
        with pytest.raises(SnapshotError),history.reserve_E(folder,amount,retirement_wave=True):
            pytest.fail('unbounded retirement journal')


@pytest.mark.parametrize('change', ['outside', 'changed', 'missing', 'added'])
def test_full_head_requires_exact_history_and_reuses_immutable_result(tmp_path, monkeypatch, change):
    cold, source, state = (tmp_path/name for name in ('D', 'source', 'control'))
    state.mkdir(mode=0o700)
    for role in history.SCOPES:
        root = source/role
        root.mkdir(parents=True)
        (root/'row').write_text(role)
    fixed = cut.packed.publish_packed_snapshot(cold, history.DATASET, source, node_id='node')
    history.build_index(cold, fixed, state)
    pin = tmp_path/'retained.pin.json'
    cut.packed.write_packed_pin(pin, fixed, exclusive=True)
    monkeypatch.setattr(history, 'reader_pin', lambda:pin)
    monkeypatch.setattr(history, 'reserve_E', lambda *_a, **_kw:nullcontext())
    (source/'another-dataset-day').write_text('outside the frozen subtrees')
    leaf = source/history.SCOPES[1]/'row'
    if change == 'changed':
        leaf.write_text('changed')
    elif change == 'missing':
        leaf.unlink()
    elif change == 'added':
        leaf.with_name('additional').write_text('new')
    head = cut.packed.publish_packed_snapshot(cold, history.DATASET, source, node_id='node')
    anchor = fixed.manifest_sha256
    assert not history.carries_fixed_history(cold, head, anchor, state=state)
    assert history.carries_fixed_history(cold, head, anchor, state=state, compare=True) == (change=='outside')
    assert json.loads((state/'scope-comparison-progress.json').read_bytes())['state'] == (
        'verified' if change=='outside' else 'different')
    monkeypatch.setattr(cut.packed, '_iter_inventory', lambda *_:pytest.fail('duplicate inventory scan'))
    assert history.carries_fixed_history(cold, head, anchor, state=state, compare=True) == (change=='outside')
    assert history.carries_fixed_history(cold, head, anchor, state=state) == (change=='outside')
    head.manifest['source'].setdefault('selection', {})['finmind_history_anchor_sha256'] = 'f'*64
    assert not history.carries_fixed_history(cold, head, anchor, state=state, compare=True)


def test_legacy_comparison_boot_is_recovered_only_from_matching_owner_and_shards(tmp_path, monkeypatch):
    from contextlib import closing
    source,cold,state,boots=(tmp_path/n for n in ('C','D','E','boots'))
    state.mkdir(mode=0o700);boots.mkdir(mode=0o700)
    for scope in history.SCOPES:
        leaf=source/scope/'symbol'/'row';leaf.parent.mkdir(parents=True);leaf.write_text(scope)
    fixed=cut.packed.publish_packed_snapshot(cold,history.DATASET,source,node_id='test')
    descriptor=history.build_index(cold,fixed,state);document=state/(fixed.manifest_sha256+'.json')
    monkeypatch.setattr(history,'_readonly_tree',lambda _:True)
    record=history.compare_C(cold,fixed,document,source,workers=1)
    for role in record.values():role.pop('comparison_boot_id')
    old='12345678-abcd-4321-aaaa-123456789abc'
    binding=history.shard_binding(descriptor,source,old)
    journal=document.with_suffix('.C-shards-v1.sqlite')
    with closing(sqlite3.connect(journal)) as db:
        for scope,name,*values in db.execute('SELECT scope,name,witness,files,dirs,bytes,empty FROM shards').fetchall():
            db.execute('UPDATE shards SET binding=?, proof_sha=? WHERE scope=? AND name=?',
                       (binding,history._shard_receipt(binding,scope,name,values),scope,name))
        db.commit()
    path=boots/f'first-{old}-recorded.json'
    path.write_text(json.dumps({'startup':{'wsl_boot_id':'different'}}))
    def qualify(prior):return history.comparison_origin(document,descriptor,source,record,prior,boot_history=boots)
    with pytest.raises(SnapshotError,match='no matching fixed receipt'):qualify({})
    path.write_text(json.dumps({'startup':{'wsl_boot_id':old}}))
    qualified=qualify({})
    assert qualified['comparison_boot_id']==old and qualified['comparison_shards']==3
    path.unlink()
    assert qualify(qualified)==qualified
    with closing(sqlite3.connect(journal)) as db:
        db.execute("UPDATE shards SET proof_sha='damaged' WHERE scope=?",(history.SCOPES[0],));db.commit()
    with pytest.raises(SnapshotError,match='shard receipt'):qualify(qualified)
    assert all((source/scope/'symbol/row').is_file() for scope in history.SCOPES)


def test_census_estimate_counts_only_files_in_fixed_ranges_and_reuses_the_index(tmp_path, monkeypatch):
    from scripts import prepare_finmind_cold_history as prepare
    from stockagent.data_sync.packing_checkpoint import SourceCensusCheckpoint

    checkpoint = SourceCensusCheckpoint(tmp_path/'checkpoint', None)
    scope = history.SCOPES[0]
    with sqlite3.connect(checkpoint.index) as db:
        db.execute('CREATE TABLE entries(path BLOB PRIMARY KEY, kind TEXT) WITHOUT ROWID')
        db.executemany('INSERT INTO entries VALUES (?,?)', ((k.encode(), kind) for k,kind in
            ((scope+'/file','file'),(scope+'/dir','directory'),(scope+'0/keep','file'),('other','file'))))
    checkpoint.record.write_text(json.dumps({'state':'sealed','sha256':'c'*64,
        'bytes':checkpoint.index.stat().st_size,'summary':{'files':3}}))
    (tmp_path/'publication').mkdir()
    first = prepare.record_census_workload(tmp_path, checkpoint, 'a'*32, 'd'*64)
    assert first['estimated_files'] == 2 and first['excluded_files_by_scope'][scope] == 1
    monkeypatch.setattr(sqlite3,'connect',lambda *args, **kwargs: pytest.fail('counted the same censused ranges twice'))
    second = prepare.record_census_workload(tmp_path, checkpoint, 'b'*32, 'd'*64)
    assert second == {**first, 'attempt_id':'b'*32}
    rebound = prepare.record_census_workload(tmp_path, checkpoint, 'c'*32, 'f'*64)
    assert rebound == {**first,'attempt_id':'c'*32,'anchor_sha256':'f'*64}
    checkpoint.record.write_text(json.dumps({'state':'superseded'}))
    assert prepare.record_census_workload(tmp_path, checkpoint, 'e'*32, 'd'*64) is None


def test_workload_query_yields_to_publication_without_persisting_partial_counts(tmp_path,monkeypatch):
    from scripts import prepare_finmind_cold_history as prepare
    from stockagent.data_sync.packing_checkpoint import SourceCensusCheckpoint
    checkpoint = SourceCensusCheckpoint(tmp_path/'checkpoint', None)
    with sqlite3.connect(checkpoint.index) as db:
        db.execute('CREATE TABLE entries(path BLOB PRIMARY KEY,kind TEXT) WITHOUT ROWID')
        db.executemany('INSERT INTO entries VALUES (?,?)',
                       (((history.SCOPES[0]+'/'+str(i)).encode(),'file') for i in range(12000)))
    checkpoint.record.write_text(json.dumps({'state':'sealed','sha256':'d'*64,
        'bytes':checkpoint.index.stat().st_size,'summary':{'files':13000}}))
    (tmp_path/'publication').mkdir()
    from types import SimpleNamespace
    ticks = iter([0.,.1,2.])
    monkeypatch.setattr(prepare,'time',SimpleNamespace(monotonic=lambda:next(ticks,2.)))
    assert prepare.record_census_workload(tmp_path,checkpoint,'a'*32,'b'*64) is None
    assert not list((tmp_path/'publication').iterdir())


@pytest.mark.parametrize('refresh', [False, True])
def test_reader_requires_the_new_original_catalog_commit_and_historical_anchor(tmp_path, monkeypatch, refresh):
    from stockagent.data_sync.dataset_migration import MIGRATION_COMMIT_CONTRACT
    old, new = 'a'*64, 'b'*64
    sample = SimpleNamespace(manifest_sha256=new, manifest={'snapshot_id':'new',
        'source':{'selection':{'finmind_history_anchor_sha256':old}},'archive':{'inventory':{'sha256':'c'*64}}})
    monkeypatch.setattr(cut.packed,'resolve_latest_packed',lambda *_a,**_kw:sample)
    control = tmp_path
    if refresh:
        previous = tmp_path/'freshness-history'/history.DATASET/('d'*64+'.json')
        previous.parent.mkdir(parents=True)
        previous.write_text('{}')
        control = previous.with_suffix('')
    receipt = control/'migration-commits'/'finmind-free.json'
    receipt.parent.mkdir(parents=True)
    row = {'state':'processing','manifest_sha256':new,'snapshot_id':'new','migration_commit_receipt':str(receipt)}
    if refresh:
        row['freshness_refresh'] = {'contract':'stockagent.whole_root_refresh.v1', 'previous_receipt':str(previous)}
    def check():
        (tmp_path/'progress.json').write_text(json.dumps({'datasets':{history.DATASET:row}}))
        return cut.accepted_head(tmp_path,tmp_path,old)
    assert check() is None
    row['state'] = 'migration_committed'
    value = {'contract':MIGRATION_COMMIT_CONTRACT,'dataset':history.DATASET,'manifest_sha256':new,
             'snapshot_id':'new','encoded_members_present_at_expected_size':True,'inventory_sha256':'c'*64}
    receipt.write_text(json.dumps(value))
    assert check()['manifest_sha256'] == new
    if refresh:
        row['migration_commit_receipt'] = str(tmp_path/'migration-commits'/'finmind-free.json')
        with pytest.raises(SnapshotError, match='original catalog commit receipt'):
            check()
        row['migration_commit_receipt'] = str(receipt)
    sample.manifest['source']['selection'].clear()
    assert check() is None
    receipt.write_text(json.dumps({**value,'encoded_members_present_at_expected_size':False}))
    with pytest.raises(SnapshotError,match='closure'):
        check()


def test_shard_reclaim_replays_only_its_intended_names(tmp_path, monkeypatch):
    from stockagent.data_sync import materialized_cache
    scope = history.SCOPES[0]
    root = tmp_path/scope/'symbol'
    root.mkdir(parents=True)
    row_index = sqlite3.connect(':memory:')
    row_index.execute('create table entries(path primary key, body)')
    for name in ('', 'a', 'b'):
        leaf = root/name
        if name:
            leaf.write_bytes(name.encode())
        key = leaf.relative_to(tmp_path).as_posix()
        data = {'path':key, 'kind':'file' if name else 'directory','mode':stat.S_IMODE(leaf.stat().st_mode),
                'size':len(name),'sha256':hashlib.sha256(name.encode()).hexdigest()}
        row_index.execute('insert into entries values(?,?)',(key,json.dumps(data)))
    proof = history._compare_shard(row_index,root,scope+'/symbol',None)[:-1]
    shards = sqlite3.connect(':memory:')
    shards.execute('create table shards(scope,name,binding,proof_sha,witness,files,dirs,bytes,empty)')
    shards.execute('insert into shards values(?,?,?,?,?,?,?,?,?)',
        (scope,'symbol','proof',history._shard_receipt('proof',scope,'symbol',proof),*proof))
    cursor = {'last':['',''],'files':0,'allocated':0,'empty':0}
    binding = {'manifest_sha256':'e'*64,'C_roots':{scope:cut.signature(root.parent)[:2]}}
    entry = {'backup':str(tmp_path)}
    plan = cut.plan_wave(shards,row_index,entry,binding,cursor,'proof')
    assert plan['next']['files'] == 2
    monkeypatch.setattr(materialized_cache,'process_references_many',lambda *_a,**_kw:['existing reader'])
    with pytest.raises(BlockingIOError):
        cut.apply_wave(plan,entry,binding,row_index)
    assert (root/'a').is_file() and (root/'b').is_file()
    monkeypatch.setattr(materialized_cache,'process_references_many',lambda *_a,**_kw:[])
    (root/'b').unlink()  # A crash after one journalled unlink.
    (root/'unexpected').touch()
    with pytest.raises(OSError):
        cut.apply_wave(plan,entry,binding,row_index)
    assert (root/'unexpected').exists()
    (root/'unexpected').unlink()
    cut.apply_wave(plan,entry,binding,row_index)
    cut.apply_wave(plan,entry,binding,row_index)
    assert not root.exists() and root.parent.is_dir()
    assert cut.plan_wave(shards,row_index,entry,binding,plan['next'],'proof') is None
    shards.close()
    row_index.close()


def test_post_commit_cutover_resumes_after_actual_reader_failure_without_retiring_C(tmp_path, monkeypatch):
    state, alias = tmp_path/'journal',tmp_path/'E'
    state.mkdir()
    for scope in history.SCOPES:
        (alias/scope).mkdir(parents=True)
    binding = {'contract':cut.CONTRACT,'manifest_sha256':'a'*64,'commit':{'manifest_sha256':'b'*64},
               'E_roots':{s:cut.signature(alias/s)[:2] for s in history.SCOPES}}
    (state/'reader-cutover.json').write_text(json.dumps(binding))
    report={'phase':'checking_finmind_readers','manifest_sha256':'a'*64,'reader_activated':False}
    (state/'progress.json').write_text(json.dumps(report))
    called = []
    installed={'alias':str(alias),'cold_history_reader':binding}
    fixed=SimpleNamespace(manifest_sha256='a'*64,manifest={})
    monkeypatch.setattr(cut.provider,'load',lambda:{'providers':{'finmind':installed}})
    monkeypatch.setattr(cut.provider,'check_entry',lambda *_:None)
    monkeypatch.setattr(cut.packed,'resolve_packed_pin',lambda *_a,**_kw:fixed)
    monkeypatch.setattr(cut.packed,'_try_publication_lock',lambda *_a,**_kw:nullcontext())
    monkeypatch.setattr(cut.packed,'_validate_object_presence',lambda *_:None)
    monkeypatch.setattr(cut,'check_anchor',lambda *_:called.append('D'))
    monkeypatch.setattr(cut,'configure_placement',lambda *_:called.append('placement'))
    monkeypatch.setattr(cut,'detach_scopes',lambda *_a,apply:called.append('detach' if apply else 'check') or 0)
    def failed(*_a,**_kw):
        raise SnapshotError('deployed consumer is unavailable')
    monkeypatch.setattr(cut,'probe_services',failed)
    first=cut.advance(tmp_path,tmp_path,state,report)
    assert first['cutover_blocker']=='finmind_cutover_consumer'
    assert not first['reader_activated'] and not (state/'reader-live.json').exists()
    monkeypatch.setattr(cut,'probe_services',lambda *_a,**_kw:{
        'research':{'checked':3,'start_ticks':1},'downloader':{'checked':1,'start_ticks':2}})
    def complete(_cold,_state,_fixed,_entry,_binding,_report,publish):
        assert (state/'reader-live.json').exists()
        called.append('retire')
        publish('C_history_retired',reader_activated=True,retirement_complete=True)
    monkeypatch.setattr(cut,'retire',complete)
    second=cut.advance(tmp_path,tmp_path,state,first)
    assert second['phase']=='C_history_retired' and second['retirement_complete']
    assert 'cutover_blocker' not in second and called.count('retire')==1
    assert cut.advance(tmp_path,tmp_path,state,second)==second and called.count('retire')==1


def test_real_C_retirement_cursor_and_resumable_E_reads(tmp_path,monkeypatch):
    source, cold, state = (tmp_path/name for name in ('old-C','D','reader'))
    state.mkdir(mode=0o700)
    names = []
    for scope in history.SCOPES:
        file = source/scope/'symbol'/'day'
        file.parent.mkdir(parents=True)
        file.write_bytes(scope.encode())
        names.append(file.relative_to(source).as_posix())
    fixed = cut.packed.publish_packed_snapshot(cold,history.DATASET,source,node_id='test')
    index = state/(fixed.manifest_sha256+'.json')
    history.build_index(cold,fixed,state)
    monkeypatch.setattr(history,'_readonly_tree',lambda _:True)
    counts = history.compare_C(cold,fixed,index,source,workers=1)
    monkeypatch.setattr(history,'reserve_E',lambda *_a,**_kw:nullcontext())
    entry = {'alias':str(source),'backup':str(source)}
    binding = {'manifest_sha256':fixed.manifest_sha256,'C_roots':{s:cut.signature(source/s)[:2] for s in history.SCOPES},
               'comparison_boot_id':Path('/proc/sys/kernel/random/boot_id').read_text().strip()}
    stages = []
    publish = lambda phase,**event: stages.append((phase,event))
    report = {'scoped_C_reconstruction':counts}
    cut.retire(cold,state,fixed,entry,binding,report,publish,seconds=0)
    assert stages[-1][0]=='retiring_finmind_history_C'
    cut.retire(cold,state,fixed,entry,binding,report,publish)
    assert stages[-1][0]=='C_history_retired' and stages[-1][1]['files_completed']==3
    assert all((source/s).is_dir() and not list((source/s).iterdir()) for s in history.SCOPES)
    with history.materialize(cold,fixed,index,names,state) as restored:
        assert [(restored/n).read_bytes() for n in names]==[s.encode() for s in history.SCOPES]
