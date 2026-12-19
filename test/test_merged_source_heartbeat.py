"""Check the production functions with synthetic data and private tempfs only."""
import json
from contextlib import nullcontext
from types import SimpleNamespace
import pytest
from stockagent.data_sync import packed_snapshots as packed, storage_progress as ops
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.finmind_history_reader import SCOPES

KEY='rechecking_merged_physical_source'
OLD='verifying_observation_cohort_stability'

def source(cold,hot):
    cold.mkdir(parents=True)
    (cold/'private-history.json').write_text('{"shared_export":false,"nas_export":false,"source_retirement":false}')
    for scope in SCOPES:
        (hot/scope).mkdir(parents=True)
        (hot/scope/'fixed').write_bytes(scope.encode())
    (hot/'other').write_bytes(b'before')
    return dict(node_id='test',private_partitioned_heads=True,private_observation_cohort=True,
                private_atomic_json_controls=True,local_census_turn=lambda _:nullcontext())

@pytest.mark.parametrize('mode',['ok','mutate','no_callback'])
def test_merged_native_commit(tmp_path,mode):
    cold = tmp_path/'cold/.local-state/private-history'
    hot = tmp_path/'data_finmind'
    options = source(cold,hot)
    initial=[]
    first=packed.publish_packed_snapshot(cold,'finmind-free',hot,progress=initial.append,**options)
    assert KEY not in [r['stage'] for r in initial]
    (hot/'other').write_bytes(b'after')
    events=[]
    def record(e):
        events.append(e)
        if mode=='mutate' and e['stage']==KEY and e['phase_completed_items']==0:
            (hot/'other').write_bytes(b'changed after first verification')
    def run():
        return packed.publish_packed_snapshot(cold,'finmind-free',hot,finmind_history_anchor_sha256=first.manifest_sha256,
                     progress=None if mode=='no_callback' else record,**options)
    if mode=='mutate':
        prior=first.head_path.read_bytes()
        with pytest.raises(SnapshotError):
            run()
        assert first.head_path.read_bytes()==prior
        assert [e['phase_completed_items'] for e in events if e['stage']==KEY]==[0]
        assert not any(e['stage']=='source_fences_verified' for e in events)
        return
    published=run()
    if mode=='ok':
        stages=[e['stage'] for e in events]
        assert stages.index(OLD)<stages.index('committing_complete_inventory')<stages.index(KEY)
        assert stages.index(KEY)<stages.index('source_fences_verified')<stages.index('counting_inventory_object_references')
        subset=[e for e in events if e['stage']==KEY]
        # The first physical cohort includes directories as well as the one local file.
        total=next(e['phase_total_items'] for e in events if e['stage']==OLD)
        assert total>1 and total<next(e['phase_total_items'] for e in events if e['stage']=='committing_complete_inventory')
        assert [(e['phase_completed_items'], e['phase_total_items']) for e in subset]==[(0,total),(total,total)]
        assert all(e['files_total']>1 and e['acceptance'] is False for e in subset)
    else:
        assert not events
    for idx,(snapshot,body) in enumerate(((first,b'before'),(published,b'after'))):
        restored=packed.fetch_packed_snapshot(cold,tmp_path/f'restored{idx}',snapshot)
        assert (restored/'other').read_bytes()==body
        assert all((restored/scope/'fixed').read_bytes()==scope.encode() for scope in SCOPES)

def run_guard(root,rows,n,log):
    ident=packed._source_stat(root.lstat())[:2]
    def report(stage,**kw):
        assert stage==KEY and kw['phase_total']==n
        log.append((kw['phase_completed'],kw['force']))
    packed._guard_merged_observation_cohort(root,iter(rows),ident,n,report)

def test_pulse_across_virtual_only_span(tmp_path):
    fixed=SimpleNamespace(virtual_base_member=True)
    checked=SimpleNamespace(virtual_base_member=False,kind='file',atomic_json_control=True,sha256='sealed',storage=True)
    log=[]
    run_guard(tmp_path,[checked]+[fixed]*3071+[checked],2,log)
    assert log==[(0,True),(1,False),(1,False),(1,False),(2,True)]

def test_incomplete_physical_scope_never_finishes(tmp_path):
    log=[]
    with pytest.raises(SnapshotError,match='cohort size changed'):
        run_guard(tmp_path,[SimpleNamespace(virtual_base_member=True)],1,log)
    assert log==[(0,True)]

def test_empty_physical_scope(tmp_path):
    log=[]
    run_guard(tmp_path,[SimpleNamespace(virtual_base_member=True)],0,log)
    assert log==[(0,True),(0,True)]

@pytest.mark.parametrize('age',[0,300,301,3600])
def test_public_stale_counter(tmp_path,monkeypatch,age):
    now=1793459000.
    def put(path,data):
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(json.dumps(data))
    op=tmp_path/'operations'/('a'*20)
    put(tmp_path/'current.json',{'operation_directory':str(op)})
    put(op/'progress.json',{'contract':'all_catalog_incremental_migration_v1','source_count':1,
        'runtime_owner':{'active_dataset':'finmind-free','active_attempt_id':'current'},
        'datasets':{'finmind-free':{'state':'processing','attempt_id':'current'}}})
    put(op/'publication/finmind-free.json',dict(attempt_id='current',stage=KEY,observed_at_utc=ops.iso(now-age),
        files_total=22216499,files_completed=13030403,phase_completed_items=45056,phase_total_items=16276344))
    monkeypatch.setattr(ops,'_process_identity_matches',lambda _: True)
    row=next(t for t in ops.migration_tasks(tmp_path,now=now) if t['kind']=='migration_publication')
    assert row['phase']==KEY and row['observed_at_utc']==ops.iso(now-age)
    assert (row['completed_items'],row['total_items'])==(45056,16276344)
    row['checked_at_utc']=ops.iso(now)
    public=ops.public_status(dict(contract=ops.CONTRACT,observed_at_utc=ops.iso(now),tasks=[row]),now=now)['tasks'][0]
    assert public['progress_stale']==(age>ops.STALE_SECONDS) and not public['stale']
    if age>ops.STALE_SECONDS:
        assert row['state']=='waiting' and public['eta']['state']=='stalled'
        assert public['eta']['reason']=='source_publication_no_heartbeat'
        assert public['eta']['completion_at_utc'] is None
    else:
        assert row['state']=='running'
