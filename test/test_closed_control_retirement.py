import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from stockagent.data_sync import closed_control_retirement as controls
from stockagent.data_sync import dataset_migration as migration


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value))


@pytest.fixture
def cohort(tmp_path, monkeypatch):
    name = 'finlab-research'
    waiver, manifest_sha = 'a'*64, 'b'*64
    workspace, cold, versions = (tmp_path/name for name in ('E', 'D', 'versions'))
    plan = {'catalog':[{'dataset':name,'publish':False}], 'policy':{}}
    plan_sha = migration._identity(plan)
    old = versions/'operations'/(plan_sha[:16]+'-'+'1'*32)
    active = old.parent/('c'*16+'-'+'2'*32)
    active.mkdir(parents=True)
    write(old/'plan.json', {**plan, 'contract':migration.CONTRACT,'plan_sha256':plan_sha})
    (cold/'.local-state/locks').mkdir(parents=True)
    scratch = workspace/'migration/dataset-versions'/old.name
    staging = scratch/'controls'/('controls-'+'7'*32)
    records, objects = {}, []
    for year in (2024, 2025):
        relative = 'normalized/builds/'+'e'*24+f'/part-{year}.parquet'
        contents = (str(year)*4200).encode()
        sha = hashlib.sha256(contents).hexdigest()
        path = staging/relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(contents)
        obj = controls.packed._object_relpath('blobs',sha,'.blob').as_posix()
        (cold/obj).parent.mkdir(parents=True, exist_ok=True)
        (cold/obj).write_bytes(contents)
        records[relative] = {'path':str(path),'bytes':len(contents),'sha256':sha,
                             'capture_kind':'closed_atomic_published_payload'}
        objects.append({'kind':'blob','sha256':sha,'bytes':len(contents),'relpath':obj})
    preparation = {'contract':migration.CONTRACT,'state':'prepared','dataset':name,'controls':records}
    write(old/'preparations'/(name+'.json'), preparation)
    source = str(tmp_path/'data_finlab')
    previous = {'state':'recovery_deferred_user_migration','domain':'host_private','source':source,
                'snapshot_id':'closed-snapshot','manifest_sha256':manifest_sha,
                'publication':{'frozen_control_files':records}}
    write(old/'progress.json',{'contract':migration.CONTRACT,'plan_sha256':plan_sha,'datasets':{name:previous}})
    binding = {'contract':'stockagent.whole_root_refresh_previous.v1','dataset':name,'source_root':'data_finlab',
               'previous':previous}
    evidence = active/'freshness-history'/name/(migration._identity(binding)+'.json')
    write(evidence,binding)
    write(evidence.with_suffix('.migration-commit.json'), {'contract':migration.MIGRATION_COMMIT_CONTRACT,
          'dataset':name,'snapshot_id':'closed-snapshot','manifest_sha256':manifest_sha,
          'inventory_sha256':'f'*64,'request_sha256':waiver,'encoded_members_present_at_expected_size':True,
          'full_original_file_reconstruction_verified':False})
    row = {'source':source,'domain':'host_private','freshness_refresh':{
        'contract':'stockagent.whole_root_refresh.v1','source_root':'data_finlab','previous_receipt':str(evidence)}}
    release = SimpleNamespace(manifest_sha256=manifest_sha, manifest={
        'source':{'selection':{'frozen_control_files':sorted(records)}},
        'archive':{'inventory':{'sha256':'f'*64},'objects':objects}})
    monkeypatch.setattr(controls.packed,'resolve_packed_snapshot_id',lambda *a,**kw:release)
    monkeypatch.setattr(migration,'_migration_scratch_root',lambda directory,create: scratch)
    def run(apply, **kwargs):
        return controls.retire_wave(active,workspace,cold,row,kwargs.pop('waiver',waiver),
                                    apply=apply,need=kwargs.pop('need',2**30),guard=lambda:None,**kwargs)
    return run, records, active, cold, old, objects


def test_interrupted_nested_refresh_observes_only_bytes_matching_its_donor(cohort,tmp_path):
    _,records,active,_,old,_=cohort
    dataset='finlab-research'
    workspace=tmp_path/'E'
    source=str(tmp_path/'data_finlab')
    prior=old/'freshness-history'/dataset/('c'*64+'.json')
    base=workspace/'migration/dataset-versions'/old.name/'controls'/('controls-'+'4'*32)
    raw=prior.with_suffix('')/'preparations'/(dataset+'.json')
    write(raw,{'state':'prepared','contract':migration.CONTRACT,'dataset':dataset,'source':source,
               'controls_staging':str(base)})
    write(base.with_suffix('.intent.json'),{'source':source,'contract':'recursive_mutable_controls_v24'})
    names=sorted(records)
    for n in names:
        target=base/n
        target.parent.mkdir(parents=True,exist_ok=True)
        target.write_bytes(Path(records[n]['path']).read_bytes())
    wrong=base/names[-1]
    wrong.write_bytes(b'x'*wrong.stat().st_size)
    binding={'source':source,'freshness_refresh':{'previous_receipt':str(prior)}}
    bound=({'manifest_sha256':'b'*64},records)
    def observe(apply):
        return controls._observe_closed_refresh(workspace,active,old,dataset,binding,bound,
                                                 apply=apply,guard=lambda:None,progress=None)
    preview=observe(False)
    assert set(preview['controls'])=={names[0]} and wrong.exists()
    saved=controls._preparation_path(old,dataset,prior.stem)
    assert not saved.exists() and 'controls' not in json.loads(raw.read_bytes())
    assert observe(True)==preview==json.loads(saved.read_bytes())
    (base/names[0]).unlink()
    assert observe(True)==preview
    write(raw,{**json.loads(raw.read_bytes()),'changed':True})
    with pytest.raises(migration.SnapshotError,match='no longer matches'):
        observe(True)


def test_only_accepted_closed_controls_can_retire_and_resume(cohort, monkeypatch):
    run, records, active, cold, old, objects = cohort
    paths = [Path(r['path']) for r in records.values()]
    assert run(True,waiver='d'*64) is None
    assert run(False)['files'] == 2
    assert all(path.exists() for path in paths)
    assert not (old/'pressure-retired-closed-controls').exists()
    with paths[0].open('rb'):
        assert run(True)['state'] == 'waiting_process_reference'
    def interrupted(*args, **kwargs):
        paths[0].unlink()
        raise InterruptedError('restart')
    with monkeypatch.context() as scoped:
        scoped.setattr(migration,'_retire_owned_scratch',interrupted)
        with pytest.raises(InterruptedError):
            run(True)
    assert any((old/'pressure-retired-closed-controls').glob('pending-*.json'))
    result = run(True,need=0)
    assert result['state'] == 'retired' and result['reclaimed_allocated_bytes'] > 0
    assert Path(result['receipt']).is_file()
    assert not any(path.exists() for path in paths)
    assert all((cold/o['relpath']).is_file() for o in objects)
    assert run(True) is None


def test_damaged_blob_and_active_inputs_keep_the_E_copy(cohort):
    run, records, active, cold, _, objects = cohort
    write(active/'preparations/finlab-research.json', {'controls':records})
    assert run(True) is None
    (active/'preparations/finlab-research.json').unlink()
    blob = cold/objects[0]['relpath']
    blob.write_bytes(b'X'*blob.stat().st_size)
    with pytest.raises(migration.SnapshotError, match='SHA-256'):
        run(True)
    assert all(Path(r['path']).exists() for r in records.values())


def test_E_hashing_allows_other_D_writers_and_unlink_keeps_the_D_lease(cohort,monkeypatch):
    run, records, _, cold, _, _ = cohort
    paths = {Path(r['path']) for r in records.values()}
    lock = cold/'.local-state/locks/publish-retention-global.lock'
    hash_file = migration.sha256_file
    unlink = Path.unlink
    hashed, removed = set(), set()
    def hash_outside_D(path):
        if path in paths:
            with controls.packed._try_publication_lock(lock):
                hashed.add(path)
        return hash_file(path)
    def unlink_inside_D(path, *args, **kwargs):
        if path in paths:
            with pytest.raises(controls.packed.PackedPublicationBusy), controls.packed._try_publication_lock(lock):
                pass
            removed.add(path)
        return unlink(path,*args,**kwargs)
    monkeypatch.setattr(migration,'sha256_file',hash_outside_D)
    monkeypatch.setattr(Path,'unlink',unlink_inside_D)
    assert run(True)['state']=='retired'
    assert paths == hashed == removed


def test_new_catalog_reclaims_only_exact_earlier_copies_and_resumes_its_own_wave(cohort, monkeypatch, tmp_path):
    run, records, _, cold, old, objects = cohort
    name = 'finlab-research'
    source = str(tmp_path/'data_finlab')
    workspace = tmp_path/'E'
    earlier_plan = {'catalog':[{'dataset':name,'publish':False,'source':source}], 'policy':{}}
    sha = migration._identity(earlier_plan)
    earlier = old.parent/(sha[:16]+'-'+'8'*32)
    stage = workspace/'migration/dataset-versions'/earlier.name/'controls'/('controls-'+'9'*32)
    copies = {}
    names = list(records)
    for n, item in zip(names, objects):
        path = stage/n
        path.parent.mkdir(parents=True, exist_ok=True)
        data = (cold/item['relpath']).read_bytes()
        if n == names[1]:
            data = b'X' + data[1:]
        path.write_bytes(data)
        copies[n] = {**records[n], 'path':str(path), 'sha256':hashlib.sha256(data).hexdigest()}
    write(earlier/'plan.json', {**earlier_plan,'contract':migration.CONTRACT,'plan_sha256':sha})
    row = {'source':source,'domain':'host_private'}
    write(earlier/'progress.json', {'contract':migration.CONTRACT,'plan_sha256':sha,'datasets':{name:row}})
    prep = {'contract':migration.CONTRACT,'dataset':name,'source':source,'state':'prepared',
            'controls_staging':str(stage),'controls':copies}
    write(earlier/'preparations'/f'{name}.json', prep)
    current = old.parent/('0'*16+'-'+'a'*32)
    current.mkdir()
    monkeypatch.setattr(migration, '_migration_scratch_root',
                        lambda directory,create:workspace/'migration/dataset-versions'/directory.name)
    def retire(*,apply=True):
        return controls.retire_wave(current,workspace,cold,row,'a'*64,apply=apply,need=1,guard=lambda:None)
    pin_calls = []
    def no_pin(*args):
        raise migration.SnapshotError('missing fixed donor')
    monkeypatch.setattr(controls,'_pin_donor',no_pin)
    assert retire(apply=False)['state'] == 'planned'
    with pytest.raises(migration.SnapshotError,match='missing fixed donor'):
        retire()
    original_copy = Path(copies[names[0]]['path'])
    assert original_copy.exists()
    monkeypatch.setattr(controls,'_pin_donor',lambda *args:pin_calls.append(True))
    # Simulate a live handle between the metadata proof and retirement.
    with original_copy.open('rb'):
        assert retire()['state'] == 'waiting_process_reference'
    intent, = controls.pending_waves(earlier.parent)
    pending = json.loads(intent.read_bytes())
    assert intent.parent.parent == earlier and pending['capture_preparation_sha256'] == migration._identity(prep)
    write(earlier/'preparations'/f'{name}.json', {**prep,'source':'another'})
    with pytest.raises(migration.SnapshotError, match='earlier private capture changed'):
        retire()
    assert original_copy.exists()
    write(earlier/'preparations'/f'{name}.json', prep)
    final = retire()
    assert pin_calls and final['state']=='retired' and final['reclaimed_allocated_bytes']>0
    assert not original_copy.exists() and not intent.exists() and Path(copies[names[1]]['path']).is_file()
    assert (cold/objects[0]['relpath']).is_file() and retire() is None
    observation = {'stage':'closed_control_cohort','dataset':name, 'manifest_sha256':final['manifest_sha256'],
        'scope_sha256':migration._identity([earlier.name,migration._identity(prep),[names[0]]]),
        'total_bytes':copies[names[0]]['bytes'],'total_items':1,'completed_bytes':0,'completed_items':0}
    monkeypatch.setattr(controls.packed,'resolve_packed_pin',lambda *a,**k:SimpleNamespace(manifest_sha256=final['manifest_sha256']))
    assert controls.reconciled_terminal_cohort(earlier.parent,cold,{**observation,'total_items':2}) is None
    terminal = controls.reconciled_terminal_cohort(earlier.parent,cold,observation)
    assert terminal['completed_items']==terminal['confirmed_history_files']==1
    assert terminal['confirmed_history_allocated_bytes']==final['reclaimed_allocated_bytes']
    original_copy.write_bytes(b'later content')
    assert controls.reconciled_terminal_cohort(earlier.parent,cold,observation) is None


def test_equivalent_controls_pin_the_exact_D_release_before_collection(tmp_path, monkeypatch):
    from stockagent.data_sync import packed_retention
    cold, src, registry = [tmp_path/name for name in ('D','source','retention')]
    src.mkdir()
    (src/'test.parquet').write_bytes(b'two fixed observations')
    controls.packed.initialize_packed_layout(cold,node_id='test')
    version = controls.packed.publish_packed_snapshot(cold,'finlab-research',src,node_id='test')
    write(registry/packed_retention.RESEARCH_PIN_MARKER,
          {'contract':packed_retention.RESEARCH_PIN_CONTRACT,'schema_version':1})
    monkeypatch.setattr(controls,'RETENTION',registry)
    controls._pin_donor(cold,'finlab-research',version)
    pin, = registry.glob('research-pins/*/source.pin.json')
    assert controls.packed.resolve_packed_pin(cold,pin,expected_dataset='finlab-research').manifest_sha256 == version.manifest_sha256
    controls._pin_donor(cold,'finlab-research',version)


def test_old_pending_wave_rebinds_only_to_its_exact_current_predecessor(cohort):
    run, records, _active, _cold, old, _objects = cohort
    first = Path(next(iter(records.values()))['path'])
    with first.open('rb'):
        assert run(True)['state'] == 'waiting_process_reference'
    pending, = controls.pending_waves(old.parent)
    intent = json.loads(pending.read_bytes())
    del intent['source_binding']
    write(pending, intent)
    with pytest.raises(migration.SnapshotError, match='authorizing operation'):
        run(True,need=0)
    del intent['acceptance_operation']
    write(pending, {**intent,'manifest_sha256':'9'*64})
    with pytest.raises(migration.SnapshotError, match='pending wave differs'):
        run(True,need=0)
    assert first.exists()
    write(pending,intent)
    assert run(True,need=0)['state'] == 'retired'
    assert not pending.exists() and not first.exists()


def test_native_wave_hashes_distinct_blobs_once_and_reports_checked_bytes(cohort, monkeypatch):
    from stockagent.data_sync import windows_cold_io
    run, records, _, cold, _, objects = cohort
    monkeypatch.setattr(controls.packed,'_NATIVE_IMMUTABLE_ROOTS',{cold})
    observed = []
    def hash_many(paths, *, single_read_admission):
        assert single_read_admission
        observed.extend(paths)
        return {p:hashlib.sha256(p.read_bytes()).hexdigest() for p in paths}
    monkeypatch.setattr(windows_cold_io,'hash_many',hash_many)
    events = []
    done = run(True,progress=events.append)
    assert done['D_blob_SHA256_verified'] and done['reclaimed_allocated_bytes'] > 0
    assert sorted(observed) == sorted(cold/o['relpath'] for o in objects)
    phases = [e for e in events if e['stage']=='verifying_frozen_preparation']
    assert phases[0]['completed_bytes'] == 0
    assert phases[-1]['completed_bytes'] == sum(r['bytes'] for r in records.values())


def test_native_memory_pressure_uses_the_same_D_file_without_restarting_the_bridge(cohort,monkeypatch):
    import errno
    from stockagent.data_sync import cold_primary,windows_cold_io
    run, _, _, cold, _, objects = cohort
    monkeypatch.setattr(controls.packed,'_NATIVE_IMMUTABLE_ROOTS',{cold})
    monkeypatch.setattr(controls.packed,'MIN_NATIVE_IMMUTABLE_HASH_BYTES',1)
    tried = []
    def unavailable(paths,**kwargs):
        tried.extend(paths)
        raise OSError(errno.ENOMEM, 'native allocation unavailable')
    monkeypatch.setattr(windows_cold_io,'hash_many',unavailable)
    alias_reads = []
    def alias(path, *, private_immutable):
        assert private_immutable and path.is_relative_to(cold)
        alias_reads.append(path)
        return path
    monkeypatch.setattr(cold_primary,'d_primary_read_alias',alias)
    result = run(True)
    assert result['state']=='retired' and result['D_object_SHA256_verified']
    assert sorted(tried)==sorted(alias_reads)==sorted(cold/o['relpath'] for o in objects)


def test_new_active_preparation_between_D_hash_and_unlink_preserves_E(cohort, monkeypatch):
    run, records, active, _, _, _ = cohort
    digest = controls.packed._installed_object_sha256
    def adopt(root, path):
        result = digest(root,path)
        write(active/'preparations/finlab-research.json', {'controls':records})
        return result
    monkeypatch.setattr(controls.packed,'_installed_object_sha256',adopt)
    with pytest.raises(controls.packed.PackedPublicationBusy, match='active preparation changed'):
        run(True)
    assert all(Path(r['path']).exists() for r in records.values())


def test_windows_hash_startup_failure_uses_full_same_device_read(cohort,monkeypatch):
    from stockagent.data_sync import cold_primary, windows_cold_io
    run, records, _, cold, _, objects = cohort
    monkeypatch.setattr(controls.packed,'_NATIVE_IMMUTABLE_ROOTS',{cold})
    def unavailable(*_args, **_kwargs):
        raise windows_cold_io.NativeReadStartupUnavailable('startup failed')
    monkeypatch.setattr(windows_cold_io,'hash_many',unavailable)
    seen=[]
    def alias(path, *, private_immutable):
        assert private_immutable and path.is_relative_to(cold)
        seen.append(path)
        return path
    monkeypatch.setattr(cold_primary,'d_primary_read_alias',alias)
    result = run(True)
    assert result['D_blob_SHA256_verified'] and result['reclaimed_allocated_bytes']>0
    assert set(seen)=={cold/o['relpath'] for o in objects}
    assert all(not Path(r['path']).exists() for r in records.values())


@pytest.mark.parametrize('damage_pack', [False,True])
def test_two_pressure_waves_share_exact_pack_and_inventory_hashes(cohort,tmp_path,monkeypatch,damage_pack):
    run, records, active, cold, old, _ = cohort
    data = tmp_path/'pack-source'
    for name,record in records.items():
        target = data/name
        target.parent.mkdir(exist_ok=True,parents=True)
        target.write_bytes(Path(record['path']).read_bytes())
    actual = controls.packed.publish_packed_snapshot(cold,'fixture-encoded',data,node_id='test',
                                                    loose_file_threshold_bytes=1024**2,pack_buckets=1)
    manifest = actual.manifest
    manifest['source']['selection']={'frozen_control_files':sorted(records)}
    inv=manifest['archive']['inventory']
    commit,=active.glob('freshness-history/*/*.migration-commit.json')
    write(commit,{**json.loads(commit.read_bytes()),'inventory_sha256':inv['sha256']})
    monkeypatch.setattr(controls.packed,'resolve_packed_snapshot_id',
                        lambda *a,**kw:SimpleNamespace(manifest=manifest,manifest_sha256='b'*64))
    first=run(True,need=1)
    assert first['D_objects_hashed']==1 and first['D_object_hashes_reused']==0
    bound=json.loads(Path(first['receipt']).read_bytes())
    assert len(bound['D_pack_members'])==1 and bound['inventory_sha256']==inv['sha256']
    assert bool(bound['D_objects']) and not first['D_readback']
    remaining=[Path(r['path']) for r in records.values() if Path(r['path']).is_file()]
    assert len(remaining)==1
    monkeypatch.setattr(controls.packed,'_iter_inventory',lambda *args:pytest.fail('same inventory rescanned'))
    if damage_pack:
        blob=cold/next(iter(bound['D_objects']))
        raw=blob.read_bytes()
        blob.write_bytes(b'X'+raw[1:])
        with pytest.raises(migration.SnapshotError,match='SHA-256'):
            run(True,need=1)
        assert remaining[0].is_file()
    else:
        monkeypatch.setattr(controls.packed,'_installed_object_sha256',lambda *args:pytest.fail('same pack hashed twice'))
        events=[]
        second=run(True,need=1,progress=events.append)
        assert second['D_objects_hashed']==0 and second['D_object_hashes_reused']==1
        assert not remaining[0].exists()
        assert run(True,need=1,progress=events.append) is None
        positions=[e for e in events if e['stage']=='closed_control_cohort']
        assert [e['completed_items'] for e in positions]==[1,2]
        assert positions[0]['scope_sha256']==positions[1]['scope_sha256']
        assert positions[1]['completed_bytes']==positions[1]['total_bytes']


def test_migration_drain_can_finish_closed_E_copies_above_target(tmp_path,monkeypatch):
    from stockagent.data_sync import cold_primary, frozen_sqlite_workspace as frozen, local_migration_window, packed_object_placement, workspace_volume
    work,cold,versions=(tmp_path/n for n in ('E','D','versions'))
    work.mkdir()
    operations=versions/'operations'
    active=operations/('a'*16+'-'+'1'*32)
    write(versions/'current.json',{'operation_directory':str(active),'plan_sha256':'b'*64})
    write(active/'progress.json',{'contract':migration.CONTRACT,'plan_sha256':'b'*64,
                                  'datasets':{'finlab-research':{'domain':'host_private'}}})
    cfg={'mount_point':str(work),'cold_root':str(cold),'minimum_free_bytes':1}
    monkeypatch.setattr(migration,'MIGRATION_OPERATIONS',operations)
    monkeypatch.setattr(frozen,'D_HISTORY',cold/migration.PRIVATE_RELATIVE)
    monkeypatch.setattr(workspace_volume,'configuration',lambda:cfg)
    monkeypatch.setattr(workspace_volume,'check',lambda *,c:c)
    monkeypatch.setattr(packed_object_placement,'load_policy',lambda:None)
    monkeypatch.setattr(cold_primary,'_check_d_primary_mount',lambda _:None)
    monkeypatch.setattr(local_migration_window,'restore_waiver',lambda:'a'*64)
    calls=[]
    def consume(*_args,need,guard,**_kw):
        guard()
        calls.append(need)
        return {'state':'planned'} if len(calls)==1 else None
    monkeypatch.setattr(controls,'retire_wave',consume)
    assert migration.retire_historical_frozen_preparation(apply=False)['state']=='headroom_met'
    assert migration.retire_historical_frozen_preparation(apply=False,finish_closed_controls=True)['state']=='planned'
    assert migration.retire_historical_frozen_preparation(apply=False,finish_closed_controls=True)['state']=='headroom_met'
    monkeypatch.setattr(local_migration_window,'restore_waiver',lambda:None)
    assert migration.retire_historical_frozen_preparation(apply=False,finish_closed_controls=True)['state']=='headroom_met'
    assert calls==[controls.WAVE_BYTES,controls.WAVE_BYTES]
    monkeypatch.setattr(local_migration_window,'restore_waiver',lambda:'a'*64)
    monkeypatch.setattr(migration.shutil,'disk_usage',lambda _:SimpleNamespace(free=100))
    cfg['minimum_free_bytes']=101
    monkeypatch.setattr(controls,'retire_wave',lambda *args,need,**kw:{'state':'planned','wave_bytes':need})
    near=migration.retire_historical_frozen_preparation(apply=False,finish_closed_controls=True,continue_closed_controls=True)
    assert near=={'state':'planned','wave_bytes':controls.WAVE_BYTES}
