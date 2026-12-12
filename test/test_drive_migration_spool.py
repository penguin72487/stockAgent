from hashlib import sha256
import errno
from pathlib import Path

import pytest

from stockagent.data_sync import drive_cold_handoff as handoff
from stockagent.data_sync import drive_migration_spool as spool, packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json


def test_fixed_drive_archive_checks_exact_public_recovery(tmp_path):
    cold, source = tmp_path/'cold', tmp_path/'source'
    source.mkdir()
    (source/'daily.csv').write_text('date,value\n1986-01-01,1\n')
    selected = packed.publish_packed_snapshot(cold, 'public-history', source, node_id='test')
    proof = packed.verify_packed_snapshot(cold, selected, reconstruct_all=True)
    proof.update(dataset='public-history', snapshot_id=selected.manifest['snapshot_id'],
                 manifest_sha256=selected.manifest_sha256,
                 contract='all_catalog_incremental_migration_v1',
                 proof_scope='fixed_D_release_not_NAS_or_source_retirement',
                 full_original_file_reconstruction_verified=True)
    evidence = tmp_path/'recovery.json'
    atomic_write_json(evidence, proof)
    private = {'datasets':[{'dataset':'public-history', 'publish':False}]}
    with pytest.raises(SnapshotError, match='outside the public catalog'):
        spool.fixed_members(cold, private, [evidence])
    public = {'datasets':[{'dataset':'public-history', 'publish':True}]}
    plan = spool.fixed_members(cold, public, [evidence])
    assert len(plan['releases']) == 1 and len(plan['members']) == 3
    assert plan['releases'][0]['recovery_receipt_sha256'] == sha256(evidence.read_bytes()).hexdigest()
    proof['independently_reconstructed_bytes'] += 1
    atomic_write_json(evidence, proof)
    with pytest.raises(SnapshotError, match='does not match'):
        spool.fixed_members(cold, public, [evidence])
    proof.pop('independently_reconstructed_bytes')
    proof['source_files'] = selected.manifest['source']['files']
    atomic_write_json(evidence,proof)
    assert spool.fixed_members(cold,public,[evidence])['members'] == plan['members']
    proof['inventory_sha256'] = '0'*64
    atomic_write_json(evidence,proof)
    with pytest.raises(SnapshotError,match='does not match'):
        spool.fixed_members(cold,public,[evidence])


def test_migration_drive_plan_uses_fixed_encoded_members_without_local_restore(tmp_path):
    cold, source = tmp_path/'cold', tmp_path/'source'
    source.mkdir()
    (source/'original.csv').write_text('date,value\n1986-01-01,1\n')
    selected = packed.publish_packed_snapshot(cold, 'public-history', source, node_id='test')
    evidence = tmp_path/'migration-commit.json'
    request = '1'*64
    atomic_write_json(evidence, {'dataset':'public-history', 'snapshot_id':selected.manifest['snapshot_id'],
        'manifest_sha256':selected.manifest_sha256, 'request_sha256':request,
        'contract':spool.MIGRATION_ENCODED_EVIDENCE, 'full_original_file_reconstruction_verified':False})
    catalog = {'datasets':[{'dataset':'public-history', 'publish':True}]}
    with pytest.raises(SnapshotError, match='active request'):
        spool.fixed_members(cold, catalog, [evidence])
    plan = spool.fixed_members(cold, catalog, [evidence], migration_request=request)
    sealed = spool.seal_carrier(cold, plan, tmp_path/'stage')
    assert sealed['plan_sha256'] == spool.identity(plan)
    with pytest.raises(SnapshotError, match='outside the public catalog'):
        spool.fixed_members(cold, {'datasets':[]}, [evidence], migration_request=request)


def test_D_relief_uses_a_partial_carrier_when_full_plan_exceeds_E_budget():
    from scripts.run_drive_migration_spool import _fit_D_relief, _source_workspace_growth

    plan = {'contract':spool.CONTRACT, 'dataset':'original', 'releases':[],
            'members':[{'relative':'manifest', 'bytes':100},
                       {'relative':'large', 'bytes':8*1024**3},
                       {'relative':'small', 'bytes':2*1024**3}]}
    sizes = {'large':8*1024**3, 'small':2*1024**3}
    budget = 4*1024**3
    chosen, reclaimed = _fit_D_relief(plan, sizes, budget)
    assert reclaimed == {'small':sizes['small']}
    assert chosen['retained_objects'] == ['large']
    assert [row['relative'] for row in chosen['members']] == ['manifest','small']
    assert _source_workspace_growth(spool.carrier_bound(chosen)) <= budget


@pytest.mark.parametrize('available,floor,remaining', [(95, 96, 0), (98, 96, 1), (95, 16, 78)])
def test_D_relief_sizing_uses_the_same_E_floor_as_carrier_sealing(tmp_path, monkeypatch, available, floor, remaining):
    from types import SimpleNamespace
    from scripts import run_drive_migration_spool as runner
    from stockagent.data_sync import completed_forward_capacity

    gib = 1024**3
    fake_leases = tmp_path/'migration/provider-state-temporary-20261103/capacity-leases'
    fake_leases.mkdir(parents=True)
    monkeypatch.setattr(runner.workspace_volume, 'configuration', lambda: {'mount_point': str(tmp_path),
        'minimum_free_bytes':64*gib})
    def scratch_reserve(config, *, migration=False):
        assert migration and config['mount_point'] == str(tmp_path)
        return floor*gib
    monkeypatch.setattr(runner.workspace_volume, 'scratch_write_reserve', scratch_reserve)
    monkeypatch.setattr(Path, 'is_mount', lambda path: path in (tmp_path, Path('/mnt/e')))
    monkeypatch.setattr(completed_forward_capacity, 'capacity_status',
        lambda *_a, **_kw: {'reserved_growth_bytes': gib})
    monkeypatch.setattr(runner.shutil, 'disk_usage', lambda path: SimpleNamespace(free=(
        available if path == tmp_path else 110)*gib))
    assert runner._stage_growth_budget() == max(0, remaining*gib-completed_forward_capacity.CONTROL_HEADROOM_BYTES)


def test_drive_carrier_uses_migration_scratch_only_for_the_current_reclaim_admission(tmp_path, monkeypatch):
    from scripts import run_drive_migration_spool as runner

    plan_id, request = 'a' * 64, 'b' * 64
    policy = {'mode': 'continuous', 'request_sha256': request}
    monkeypatch.setattr(runner.local_migration_window, 'policy', lambda: policy)
    assert not runner.migration_carrier_scratch(tmp_path, plan_id)
    atomic_write_json(tmp_path/'history-admission.json', {
        'contract': runner.HISTORY_ADMISSION, 'plan_sha256': plan_id, 'request_sha256': request, 'reclaim_bytes': 1,
    })
    assert runner.migration_carrier_scratch(tmp_path, plan_id)
    assert not runner.migration_carrier_scratch(tmp_path, 'c' * 64)
    policy['mode'] = 'incremental_only'
    assert not runner.migration_carrier_scratch(tmp_path, plan_id)


def test_D_relief_waits_for_carrier_capacity_before_rescanning_members(tmp_path, monkeypatch):
    from scripts import run_drive_migration_spool as runner
    from stockagent.data_sync.completed_forward_capacity import CapacityDeferred

    plan = {'contract':spool.CONTRACT, 'dataset':'original', 'releases':[],
            'members':[{'relative':'original', 'bytes':256}]}
    stage = tmp_path/spool.identity(plan)
    stage.mkdir()
    atomic_write_json(stage/'plan.json', plan)
    monkeypatch.setattr(runner, '_check_d_primary_mount', lambda _: None)
    def deny(target, bound):
        assert target == stage and bound == spool.carrier_bound(plan)
        raise CapacityDeferred('filesystem_headroom_exhausted')
    monkeypatch.setattr(runner, '_source_workspace_write', deny)
    monkeypatch.setattr(spool, 'fixed_members', lambda *_a, **_kw: pytest.fail('inspected a deferred closure'))
    with pytest.raises(CapacityDeferred, match='filesystem_headroom_exhausted'):
        runner.prepare(stage)


def test_D_handoff_reuses_only_the_active_migration_waiver(tmp_path, monkeypatch):
    from scripts import run_drive_migration_spool as runner
    cold, source = tmp_path/'cold', tmp_path/'source'
    source.mkdir()
    (source/'daily').write_bytes(b'one')
    selected = packed.publish_packed_snapshot(cold, 'public-history', source, node_id='test')
    evidence, cat = tmp_path/'receipt.json', tmp_path/'catalog.json'
    request = 'a'*64
    atomic_write_json(evidence, {'dataset':'public-history','snapshot_id':selected.manifest['snapshot_id'],
        'manifest_sha256':selected.manifest_sha256,'contract':spool.MIGRATION_ENCODED_EVIDENCE,
        'request_sha256':request,'full_original_file_reconstruction_verified':False})
    atomic_write_json(cat, {'datasets':[{'dataset':'public-history','publish':True}]})
    plan = spool.fixed_members(cold,spool.document(cat),[evidence],migration_request=request)
    stage = tmp_path/spool.identity(plan)
    stage.mkdir()
    for name, data in [('plan',plan),('sealed',{}),('remote',{})]:
        atomic_write_json(stage/(name+'.json'),data)
    monkeypatch.setattr(runner,'COLD',cold)
    monkeypatch.setattr(runner,'CATALOG',cat)
    monkeypatch.setattr(runner,'cold_guard',lambda:None)
    monkeypatch.setattr(runner,'report',lambda *_a,**_kw:None)
    monkeypatch.setattr(runner,'report_job',lambda *_a,**_kw:None)
    monkeypatch.setattr(runner.handoff,'remote_binding',lambda *_a,**_kw:{'bytes':3})
    def stop_before_unlink(*_a,**_kw):
        raise BlockingIOError('checked fixed plan')
    monkeypatch.setattr(runner.handoff,'prepare_retirement',stop_before_unlink)
    for active in (None,'b'*64,request):
        monkeypatch.setattr(runner.local_migration_window,'restore_waiver',lambda:active)
        with (pytest.raises(BlockingIOError,match='checked fixed plan') if active==request
              else pytest.raises(SnapshotError,match='active request')):
            runner.park_d(stage,None,provider_only=True)


def test_D_retirement_keeps_the_contested_grant_without_waiting_on_other_locks(tmp_path, monkeypatch):
    import fcntl
    from contextlib import contextmanager
    from stockagent.data_sync import cold_tiers, repack_retirement as retirement

    first, busy = tmp_path/'backup.lock', tmp_path/'replication.lock'
    for lock in (first,busy):
        lock.touch(mode=0o600)
    seen = []
    original = cold_tiers.ColdTierOwnerBusy.acquire_after_wait
    with busy.open('r+') as held:
        fcntl.flock(held,fcntl.LOCK_EX)
        @contextmanager
        def unblocked(waiter,seconds):
            with retirement.old_retirement._existing_lock(first):
                seen.append(waiter.path)
            fcntl.flock(held,fcntl.LOCK_UN)
            with original(waiter,seconds) as grant:
                yield grant
        monkeypatch.setattr(cold_tiers.ColdTierOwnerBusy,'acquire_after_wait',unblocked)
        with retirement._boundary(tmp_path,(first,busy),attempts=4,queue_busy_extra=True):
            for lock in (first,busy):
                with pytest.raises(BlockingIOError), retirement.old_retirement._existing_lock(lock):
                    pytest.fail('retirement lost an original owner lock')
    assert seen == [busy]


def test_drive_carrier_retirement_requires_same_verified_file_generation(tmp_path):
    cold, stage = tmp_path/'cold', tmp_path/'stage'
    cold.mkdir()
    payload = cold/'member.zip'
    payload.write_bytes(b'first encoded object')
    plan = {'contract':spool.CONTRACT, 'dataset':'history', 'members':[
        {'relative':payload.name, 'sha256':sha256(payload.read_bytes()).hexdigest(),
         'bytes':payload.stat().st_size}]}
    sealed = spool.seal_carrier(cold, plan, stage)
    archive = Path(sealed['carrier'])
    contents = {}
    spool.check_carrier(archive, plan, expected_sha256=sealed['sha256'], consume=lambda row, reader, _mode:
        contents.update({row['relative']: reader.read(row['bytes'])}))
    assert contents[payload.name] == payload.read_bytes()
    assert spool.seal_carrier(cold, plan, stage) == sealed
    remote = {**sealed, 'file_id':'expected-drive-id', 'independent_download_readback':True}
    with pytest.raises(SnapshotError, match='exact cloud proof'):
        spool.retire_local_carrier(stage, sealed, {**remote,'sha256':'0'*64},
                                   spool.identity(plan), references=lambda _:[])
    with pytest.raises(SnapshotError, match='has a reader'):
        spool.retire_local_carrier(stage, sealed, remote, spool.identity(plan),
                                   references=lambda _:['one-reader'])
    with pytest.raises(SnapshotError, match='exact cloud proof'):
        spool.retire_local_carrier(stage, sealed, {**remote,'independent_download_readback':False},
                                   spool.identity(plan), references=lambda _:[])
    assert archive.exists() and payload.exists()
    assert spool.retire_local_carrier(stage, sealed, remote, spool.identity(plan),
                                      references=lambda _:[]) > 0
    assert not archive.exists() and payload.read_bytes() == contents[payload.name]


@pytest.mark.parametrize('bad_field,bad_value', [('ID',''),('Size',5),('Hashes',{'sha256':'0'*64})])
def test_drive_provider_proof_rejects_unbound_payload(tmp_path, monkeypatch, bad_field, bad_value):
    import json

    config = tmp_path/'drive.conf'
    config.touch(mode=0o600)
    transport = spool.RcloneDrive(Path('/rclone'), config, 'drive', 'stage')
    sealed = {'sha256':'a'*64, 'bytes':4}
    item = {'ID':'remote', 'Size':4, 'Hashes':{'SHA-256':sealed['sha256']}}
    monkeypatch.setattr(transport, '_run', lambda *_args: json.dumps(item))
    assert transport.verify('drive:archive', sealed) == 'remote'
    item[bad_field] = bad_value
    with pytest.raises(SnapshotError, match='identity, size or SHA-256 differs'):
        transport.verify('drive:archive', sealed)


@pytest.mark.parametrize('mode', ['client', 'quota_project'])
def test_drive_transport_requires_all_recovery_files_before_switch(tmp_path, monkeypatch, mode):
    import json
    from stockagent.data_sync import drive_oauth_cutover as oauth

    alias, name, folder = 'drive','stage','fixed-folder-id'
    root = oauth._directory(tmp_path)
    oauth._write(root/'folder.json', {'contract':oauth.CONTRACT+'.folder','name':name,'folder_id':folder})
    if mode == 'client':
        config = root/'candidate.conf'
        config.write_text(f'[{alias}]\ntype = drive\nscope = {oauth.SCOPES}\nroot_folder_id = {folder}\n'
                          'client_id = 123-example.apps.googleusercontent.com\nclient_secret = local-fixture\n'
                          'token = {"refresh_token":"local-fixture"}\n')
    else:
        config = tmp_path/'rclone-drive.conf'
        config.write_text(f'[{alias}]\ntype = drive\nscope = drive.file\n'
                          'token = {"refresh_token":"local-fixture"}\n')
        oauth.enroll_quota_project(tmp_path, name, 'dedicated-quota-project')
    config.chmod(0o600)
    base = tmp_path/'archives'
    carrier = base/'old'
    atomic_write_json(carrier/'plan.json',{})
    archive = {'file_id':'archived-file-id','sha256':'a'*64,'bytes':512,'remote':'drive:stage/archive.tar'}
    index = {'file_id':'existing-index-id','sha256':'b'*64,'bytes':128,'remote':'drive:stage/old/control.json'}
    if mode == 'client':
        atomic_write_json(carrier/'remote.json',{**archive,'contract':spool.CONTRACT+'.remote',
            'independent_download_readback':False,'verification':spool.PROVIDER_SHA256})
    else:
        encoded = {key: value for key,value in archive.items() if key != 'remote'}
        atomic_write_json(carrier/'remote.json',{**encoded,'file_id':'original-archive-id',
            'contract':spool.CONTRACT+'.remote','independent_full_download':True,'parent_id':folder,
            'plan_sha256':carrier.name})
        atomic_write_json(carrier/'rclone-restore.json',{**archive,'contract':spool.CONTRACT+'.remote',
            'independent_download_readback':True,'original_file_id':'original-archive-id',
            'plan_sha256':carrier.name})
    atomic_write_json(carrier/'D-handoff-remote.json',index)
    uploaded,readbacks = [],[]
    def file_row(relative, record):
        return {'Path':relative,'ID':record['file_id'],'Size':record['bytes'],
                'Hashes':{'SHA-256':record['sha256']}}
    listed = [file_row('old/control.json',index)]
    def run(self, command, *args, **kwargs):
        if command == 'cat':
            assert args[0]=='drive:archive.tar'
            return 's'
        assert command == 'lsjson' and args[0]=='drive:'
        return json.dumps(listed)
    monkeypatch.setattr(spool.RcloneDrive,'_run',run)
    monkeypatch.setattr(spool.RcloneDrive,'readback',lambda _self,target,_proof:readbacks.append(target))
    def upload(self, path,target,proof,**options):
        assert self.remote_path(target).startswith('drive:stockagent-oauth-check-')
        uploaded.append((path,target,proof))
        return 'write-test-file-id'
    monkeypatch.setattr(spool.RcloneDrive,'upload_batch_member',upload)

    assert not oauth.advance(tmp_path,base,alias,name,Path('/rclone'))
    assert oauth.active(tmp_path,alias,name,Path('/rclone')) is None and not uploaded
    journal = root/'verification.json'
    oauth._write(journal,{**spool.document(journal),'retry_at_epoch':0})
    listed.append(file_row('archive.tar',archive))
    assert oauth.advance(tmp_path,base,alias,name,Path('/rclone'))
    assert readbacks == [index['remote']] and len(uploaded) == 1
    active = oauth.active(tmp_path,alias,name,Path('/rclone'))
    assert active.folder == 'drive:stage' and active.remote_path(index['remote'])=='drive:old/control.json'
    assert active.generation != 'shared'
    if mode == 'quota_project':
        assert 'x-goog-user-project: dedicated-quota-project' in active.command
        assert active.command[active.command.index('--drive-root-folder-id')+1] == folder
        assert spool.document(root/'status.json')['stage']=='active_quota_project'
    with pytest.raises(SnapshotError,match='outside the fixed'):
        active.remote_path('drive:unrelated-folder/private.txt')
    assert oauth.advance(tmp_path,base,alias,name,Path('/rclone')) and len(uploaded)==1


def test_sealing_next_pack_overlaps_one_active_network_transfer(tmp_path, monkeypatch):
    from threading import Event

    from scripts import run_drive_migration_spool as runner

    network_started, second_sealed = Event(), Event()
    states = []

    def prepare(entry, *, report_sealing):
        assert report_sealing is (entry.name == 'first')
        if entry.name == 'second':
            assert network_started.wait(5)
            second_sealed.set()
        return (entry.name, 'sealed')

    def transfer(entry, _drive, _prepared):
        states.append(entry.name)
        if entry.name == 'first':
            network_started.set()
            assert second_sealed.wait(5)

    monkeypatch.setattr(runner, 'report', lambda *_args, **_fields: None)
    monkeypatch.setattr(runner, 'prepare', prepare)
    monkeypatch.setattr(runner, 'transfer', transfer)
    runner.drain([tmp_path/'first', tmp_path/'second'], object())
    assert states == ['first', 'second']


def test_new_direct_batch_starts_without_waiting_for_next_timer(tmp_path, monkeypatch):
    from scripts import run_drive_migration_spool as runner

    direct, local = [], []
    monkeypatch.setattr(runner, 'STATE', tmp_path)
    monkeypatch.setattr(runner, 'run', lambda path: local.append(path))
    def upload(path):
        direct.append(path)
        stage = 'waiting_turn' if len(direct) == 1 else 'caught_up'
        atomic_write_json(tmp_path/'direct-packs/status.json', {'stage':stage})
        return True
    monkeypatch.setattr(runner, 'direct_pack_pass', upload)
    runner.run_cycle(tmp_path)
    assert direct == [tmp_path,tmp_path] and local == [tmp_path]


@pytest.mark.parametrize('shared_history', [False, True])
def test_verified_old_history_can_leave_D_and_return_with_original_names(tmp_path, monkeypatch, shared_history):
    cold, source = tmp_path/'cold', tmp_path/'source'
    source.mkdir()
    path = source/'values.csv'
    path.write_text('date,value\n1986-01-01,1\n')
    old = packed.publish_packed_snapshot(cold,'history',source,node_id='test')
    (cold/'.stignore').write_text('/objects/packs/*/*\n/objects/blobs/*/*\n')
    proof = packed.verify_packed_snapshot(cold,old,reconstruct_all=True)
    proof.update(contract='all_catalog_incremental_migration_v1', dataset='history',
        snapshot_id=old.manifest['snapshot_id'],manifest_sha256=old.manifest_sha256,
        proof_scope='fixed_D_release_not_NAS_or_source_retirement',full_original_file_reconstruction_verified=True)
    result = tmp_path/'original-recovery.json'
    atomic_write_json(result,proof)
    catalog = {'datasets':[{'dataset':'history','publish':True}]}
    evidence = [result]
    if shared_history:
        peer_path = old.manifest_path.with_name('zz-older-alias.json')
        atomic_write_json(peer_path,{**old.manifest,'snapshot_id':peer_path.stem})
        peer_sha = sha256(peer_path.read_bytes()).hexdigest()
        peer_proof = tmp_path/'equivalent-recovery.json'
        atomic_write_json(peer_proof,{'contract':spool.EQUIVALENT_RECOVERY,'dataset':'history',
            'snapshot_id':peer_path.stem,'manifest_sha256':peer_sha,
            'original_recovery_receipt':str(result),
            'original_recovery_receipt_sha256':sha256(result.read_bytes()).hexdigest()})
        evidence.append(peer_proof)
    plan = spool.fixed_members(cold,catalog,evidence)
    assert len(plan['members']) == 3+int(shared_history)
    stage = tmp_path/'spool'/spool.identity(plan)
    sealed = spool.seal_carrier(cold,plan,stage)
    remote = {**sealed,'contract':spool.CONTRACT+'.remote','file_id':'expected-file',
              'remote':'drive:history.tar','independent_download_readback':not shared_history,
              'verification':spool.PROVIDER_SHA256 if shared_history else 'full_readback'}
    if shared_history:
        with pytest.raises(SnapshotError,match='exact verified Drive carrier'):
            handoff.remote_binding(plan,sealed,remote)
    binding = handoff.remote_binding(plan,sealed,remote,allow_provider_sha256=shared_history)
    options = {'materialized':tmp_path/'materialized','retention_state':tmp_path/'retention',
               'reference_check':lambda _:[]}
    with pytest.raises(SnapshotError,match='current head'):
        handoff.prepare_retirement(cold,plan,binding)
    path.write_text('date,value\n1986-01-01,2\n')
    current = packed.publish_packed_snapshot(cold,'history',source,node_id='test')
    dry = handoff.prepare_retirement(cold,plan,binding,prior_signatures=sealed['source_signatures'])
    atomic_write_json(stage/'D-handoff-plan.json',dry)
    alias = cold/'manifests/other/shared.json'
    alias.parent.mkdir()
    atomic_write_json(alias,{**old.manifest,'dataset':'other','snapshot_id':'shared'})
    with monkeypatch.context() as check:
        check.setattr(handoff.history,'_protect',lambda *a,**kw: pytest.fail('a known shared object cannot be retired'))
        with pytest.raises(handoff.SharedVersionReference,match='another fixed version') as caught:
            handoff.retire_d(cold,stage,plan,binding,guard=lambda:None,extra_locks=(),**options)
    witness = {'member':caught.value.member,'owner':caught.value.owner,'plan_sha256':spool.identity(plan)}
    from scripts.run_drive_migration_spool import error_reason
    assert error_reason(caught.value) == 'drive_shared_manifest'
    with pytest.raises(handoff.SharedVersionReference):
        handoff.recheck_shared_reference(cold,plan,{'shared_reference':witness})
    from contextlib import closing
    from stockagent.data_sync.manifest_reference_cache import ManifestReferenceCache
    hints = tmp_path/'reference-hints'
    with closing(ManifestReferenceCache(hints,cold,'test')) as index:
        info=alias.stat()
        generation=(info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns)
        index.put(alias.relative_to(cold).as_posix(),generation,alias.stem,{dry['items'][0]['relative']})
    legacy={'reason':str(caught.value)}
    with pytest.raises(handoff.SharedVersionReference):
        handoff.recheck_shared_reference(cold,plan,legacy,dry_run=dry,cache_root=hints)
    handoff.recheck_shared_reference(cold,plan,legacy,dry_run={'binding':None,'items':[{}]},cache_root=hints)
    handoff.recheck_shared_reference(cold,plan,legacy,dry_run={**dry,'items':[None]},cache_root=hints)
    handoff.recheck_shared_reference(cold,plan,{'shared_reference':{**witness,'owner':'../../private'}})
    handoff.recheck_shared_reference(cold,plan,{'shared_reference':{**witness,'plan_sha256':'x'}})
    assert all((cold/item['relative']).exists() for item in dry['items'])
    alias.unlink()
    handoff.recheck_shared_reference(cold,plan,{'shared_reference':witness})
    handoff.recheck_shared_reference(cold,plan,legacy,dry_run=dry,cache_root=hints)
    if shared_history:
        monkeypatch.setattr(handoff.history,'_protect',lambda *_a,**_k:{peer_path.stem})
        with pytest.raises(SnapshotError,match='materialization pin'):
            handoff.retire_d(cold,stage,plan,binding,guard=lambda:None,extra_locks=(),**options)
        monkeypatch.undo()
    assert handoff.retire_d(cold,stage,plan,binding,guard=lambda:None,extra_locks=(),**options)>0
    assert old.manifest_path.exists()
    assert all(not (cold/item['relative']).exists() for item in dry['items'])
    assert packed.resolve_latest_packed(cold,'history').manifest_sha256==current.manifest_sha256
    enabled = tmp_path/'enabled.json'
    enabled.touch()
    monkeypatch.setattr(handoff,'AUTHORITY',cold)
    monkeypatch.setattr(handoff,'ENABLED',enabled)
    monkeypatch.setattr(handoff,'SPOOL',stage.parent)
    item = dry['items'][0]
    identity = (cold,'history',old.manifest['snapshot_id'],old.manifest_sha256,item['relative'])
    request = (cold,'history',peer_path.stem,peer_sha,item['relative']) if shared_history else identity
    assert handoff.request_return(*request)
    assert not handoff.request_return(*identity[:-1],'unregistered-object')
    target = cold/item['relative']
    partial = target.with_name('.drive-'+binding['plan_sha256']+'-'+item['sha256']+'.partial')
    def preserve_partial(row, reader, _mode):
        if row['relative'] == item['relative']:
            partial.write_bytes(reader.read(row['bytes']))
        else:
            while reader.read(spool.BLOCK_BYTES):
                pass
    spool.check_carrier(Path(sealed['carrier']), plan, consume=preserve_partial)
    original_inode = partial.stat().st_ino
    def unsupported(*_args):
        raise OSError(errno.EINVAL, 'Drive filesystem has no RENAME_NOREPLACE')
    monkeypatch.setattr(spool, 'rename_without_overwrite', unsupported)
    progress = []
    restored = handoff.return_d(cold,stage,Path(sealed['carrier']),plan,sealed,binding,
                               extra_locks=(),guard=lambda:None,available_budget=lambda:0,
                               progress=progress.append)
    assert progress == sorted(progress) and progress[-1] == sealed['bytes']
    assert restored.manifest_sha256==old.manifest_sha256
    assert target.stat().st_ino == original_inode and not partial.exists()
    assert all((cold/item['relative']).exists() for item in dry['items'])
    assert packed.resolve_latest_packed(cold,'history').manifest_sha256==current.manifest_sha256
    assert handoff.accepts_returned_generation(*identity,item['sha256'],cold/item['relative'])
    assert handoff.accepts_returned_generation(*request,item['sha256'],cold/item['relative'])
    assert not handoff.accepts_returned_generation(*identity,'0'*64,cold/item['relative'])


def test_drive_provider_only_transfer_does_not_read_back(tmp_path, monkeypatch):
    config = tmp_path/'drive.conf'
    config.touch(mode=0o600)
    transport = spool.RcloneDrive(Path('/rclone'), config, 'drive', 'stage')
    checks = []
    monkeypatch.setattr(transport,'verify',lambda *_args:'fixed-file')
    monkeypatch.setattr(transport,'readback',lambda *_args:checks.append('download'))
    sealed = {'sha256':'a'*64,'bytes':100,'carrier':'carrier','plan_sha256':'b'*64}
    result = transport.upload(sealed,'history',readback=False)
    assert spool.cloud_proof(result,allow_provider_sha256=True) and not checks
    assert not spool.cloud_proof(result)
    assert spool.cloud_proof(transport.upload(sealed,'history'))
    assert checks == ['download']


def test_immutable_batch_uses_one_capacity_query_and_no_redundant_preflight_stat(tmp_path, monkeypatch):
    config = tmp_path/'drive.conf'
    config.touch(mode=0o600)
    drive = spool.RcloneDrive(Path('/rclone'), config, 'drive', 'stage')
    calls = []
    def run(*args):
        calls.append(args)
        if 'about' in args:
            return '{"free": 100}'
        return '{"Size": 4, "ID": "object", "Hashes": {"SHA-256": "'+('a'*64)+'"}}'
    def copy(args, progress, *, pace_requests):
        assert pace_requests
        calls.append(args)
    monkeypatch.setattr(drive, '_run', run)
    monkeypatch.setattr(drive, '_copy', copy)
    for target in ('drive:stage/first','drive:stage/second'):
        assert drive.upload_batch_member(tmp_path/'fixed', target, {'bytes':4,'sha256':'a'*64},
                                         pace_requests=True) == 'object'
    assert [next(item for item in command if item in {'about','copyto','lsjson'}) for command in calls] == [
        'about','copyto','lsjson','copyto','lsjson']
    assert all('--drive-pacer-burst' in command for command in calls if 'copyto' not in command)
    assert all({'--immutable','--checksum','256Mi'} <= set(command) for command in calls if 'copyto' in command)


def test_immutable_batch_rechecks_missing_metadata_without_uploading_again(tmp_path, monkeypatch):
    config = tmp_path/'drive.conf'
    config.touch(mode=0o600)
    drive = spool.RcloneDrive(Path('/rclone'), config, 'drive', 'stage')
    reads = []
    copies = []
    def verify(*args, **kwargs):
        reads.append(args)
        if len(reads) == 1:
            raise spool.DriveObjectMissing('listing pending')
        return 'remote-id'
    monkeypatch.setattr(drive, 'verify', verify)
    monkeypatch.setattr(drive, 'quota', lambda **_:100)
    monkeypatch.setattr(drive, '_copy', lambda *args, **_:copies.append(args))
    monkeypatch.setattr(spool.time, 'sleep', lambda _:None)
    assert drive.upload_batch_member(tmp_path/'fixed','drive:stage/same',{'bytes':4,'sha256':'a'*64}) == 'remote-id'
    assert len(reads) == 2 and len(copies) == 1


def test_direct_drive_versions_share_encoded_objects_and_group_small_members(tmp_path, monkeypatch):
    from contextlib import nullcontext
    from stockagent.data_sync import dataset_migration, drive_direct_packs, materialized_cache

    cold, source, state = (tmp_path/name for name in ('cold','source','state'))
    source.mkdir()
    (source/'history.csv').write_text('timestamp,values\n2020-02-03,17\n')
    first = packed.publish_packed_snapshot(cold, 'public-history', source, node_id='test')
    second = first.manifest_path.with_name('second.json')
    atomic_write_json(second, {**first.manifest, 'snapshot_id':'second'})
    releases = [{'dataset':'public-history', 'snapshot_id':path.stem,
                 'manifest_sha256':sha256(path.read_bytes()).hexdigest()}
                for path in (first.manifest_path, second)]
    with pytest.raises(SnapshotError, match='outside the public catalog'):
        drive_direct_packs.make_plan(cold, set(), releases[0])
    monkeypatch.setattr(dataset_migration, '_source_workspace_write', lambda *_:nullcontext())
    monkeypatch.setattr(materialized_cache, 'process_references_many', lambda _:[])

    class TestDrive:
        folder = 'test:StockAgent 遷移暫存'
        objects = {}

        def upload_batch_member(self, path, remote, sealed, *, progress=None, pace_requests=False):
            data = path.read_bytes()
            assert remote not in self.objects
            assert sha256(data).hexdigest() == sealed['sha256'] and len(data) == sealed['bytes']
            self.objects[remote] = data
            return sealed['sha256']

        def verify(self, remote, sealed, *, pace_requests=False):
            digest = sha256(self.objects[remote]).hexdigest()
            assert digest == sealed['sha256'] and len(self.objects[remote]) == sealed['bytes']
            return digest

        def download(self, remote, sealed, partial):
            assert self.verify(remote['remote'], sealed) == remote['file_id']
            partial.write_bytes(self.objects[remote['remote']])

    drive = TestDrive()
    catalog = {'datasets':[{'dataset':'public-history','publish':True}]}
    drive_direct_packs.advance(cold, state, drive, catalog, dict, releases,
                              scope='test', staging=tmp_path/'staging')
    status = spool.document(state/'status.json')
    assert status['stage'] == 'caught_up' and status['history_completed'] == 2
    assert status['verified_bytes'] == status['total_bytes']
    assert status['history_deduplicated_bytes'] > 0
    first_index, second_index = [spool.document(state/'versions'/(row['manifest_sha256']+'.json'))
                                for row in releases]
    first_shared = next(row for row in first_index['members'] if row['relative'].startswith('objects/packs/'))
    assert first_shared in second_index['members']
    assert len([name for name in drive.objects if '/packed-blocks/' in name]) == 1
    assert len(drive.objects) == 4 and not list((tmp_path/'staging').rglob('*.tar'))
    drive_direct_packs.advance(cold, state, drive, catalog, dict, releases,
                              scope='test', staging=tmp_path/'staging')
    assert len(drive.objects) == 4
    second.unlink()  # Simulate local retirement after the fixed cloud index committed.
    drive_direct_packs.advance(cold, state, drive, catalog, dict, releases,
                              scope='test', staging=tmp_path/'staging', force_scan=True)
    assert spool.document(state/'status.json')['history_completed'] == 2
    assert len(drive.objects) == 4
    for release in releases:
        digest = release['manifest_sha256']
        restored = drive_direct_packs.restore_version(state, tmp_path/'restore', drive, digest,
                                                       admit=lambda *_:nullcontext())
        selected = packed.resolve_packed_snapshot_id(restored, release['dataset'], release['snapshot_id'])
        assert selected.manifest_sha256 == digest
        assert packed.verify_packed_snapshot(restored, selected, reconstruct_all=True)['independently_reconstructed_files'] == 1


def test_drive_queue_uses_fixed_disposition_without_calling_missing_history_complete(tmp_path):
    from stockagent.data_sync import backup_history, drive_direct_packs

    cold, source, state = (tmp_path/name for name in ('cold','source','state'))
    source.mkdir()
    data = source/'daily.csv'
    data.write_bytes(b'old bytes')
    old = packed.publish_packed_snapshot(cold, 'history', source, node_id='test')
    data.write_bytes(b'new bytes')
    packed.publish_packed_snapshot(cold, 'history', source, node_id='test')
    release = {'dataset':'history', 'snapshot_id':old.manifest['snapshot_id'],
               'manifest_sha256':old.manifest_sha256}
    member, = old.manifest['archive']['objects']
    unavailable = {'relative':member['relpath'], 'sha256':member['sha256'], 'bytes':member['bytes']}
    (cold/member['relpath']).unlink()
    catalog = {'datasets':[{'dataset':'history','publish':True}]}
    waiver_path = tmp_path/'history-disposition.json'
    decision = backup_history.build_disposition({
        'identity_sha256':'a'*64, 'metadata_errors':[], 'missing_objects':[unavailable],
        'releases':[{**release, 'manifest_relative':old.manifest_path.relative_to(cold).as_posix(),
                     'current_head':False, 'source_fingerprint_sha256':'b'*64,
                     'missing_objects':[unavailable['relative']]}]},
        authorization='fixture authorization of this exact missing object', evidence=[{'sha256':'c'*64}])
    atomic_write_json(waiver_path, decision)
    pending = drive_direct_packs._plans(cold,state,catalog,{},[release],(),())
    assert len(pending['entries']) == 1 and not pending['counts'].get('history_recovery_waived')
    drive_direct_packs.advance(cold, state, object(), catalog, dict, [release], scope='fixture',
                              history_disposition=waiver_path)
    status = spool.document(state/'status.json')
    assert status['stage'] == 'caught_up'
    assert status['history_recovery_waived'] == 1 and status['history_completed'] == 0
    assert old.manifest_path.is_file()


def test_only_exclusive_history_objects_are_parked_and_restored(tmp_path):
    cold, source = tmp_path/'cold', tmp_path/'source'
    source.mkdir()
    changing = source/'changing.csv'
    changing.write_bytes(b'original values')
    (source/'shared.csv').write_bytes(b'unchanged values')
    def publish():
        return packed.publish_packed_snapshot(cold, 'history', source, node_id='test',
                                              loose_file_threshold_bytes=1)

    old = publish()
    proof = packed.verify_packed_snapshot(cold, old, reconstruct_all=True)
    proof.update(contract='all_catalog_incremental_migration_v1', dataset='history',
                 snapshot_id=old.manifest['snapshot_id'], manifest_sha256=old.manifest_sha256,
                 proof_scope='fixed_D_release_not_NAS_or_source_retirement',
                 full_original_file_reconstruction_verified=True)
    evidence = tmp_path/'recovery.json'
    atomic_write_json(evidence, proof)
    changing.write_bytes(b'newer values')
    current = publish()
    (cold/'.stignore').write_text('/objects/packs/*/*\n/objects/blobs/*/*\n')
    previous_objects = {item['relpath'] for item in old.manifest['archive']['objects']}
    current_objects = {item['relpath'] for item in current.manifest['archive']['objects']}
    exclusive, = previous_objects - current_objects
    shared, = previous_objects & current_objects
    catalog = {'datasets':[{'dataset':'history', 'publish':True}]}
    plan = spool.fixed_members(cold, catalog, [evidence], transfer_objects={exclusive})
    assert plan['retained_objects'] == [shared]
    assert spool.fixed_members(cold, catalog, [evidence], retain_objects=[shared]) == plan
    actual_shared = (cold/shared).read_bytes()
    (cold/shared).write_bytes(b'different size')
    with pytest.raises(SnapshotError, match='retained local object changed'):
        handoff._closure(cold, plan)
    (cold/shared).write_bytes(actual_shared)
    with pytest.raises(SnapshotError, match='closure differs'):
        handoff._closure(cold, {**plan, 'retained_objects':[exclusive]})
    stage = tmp_path/'spool'/spool.identity(plan)
    sealed = spool.seal_carrier(cold, plan, stage)
    remote = {**sealed, 'contract':spool.CONTRACT+'.remote', 'file_id':'fixed-id',
              'remote':'drive:history.tar', 'independent_download_readback':False,
              'verification':spool.PROVIDER_SHA256}
    binding = handoff.remote_binding(plan, sealed, remote, allow_provider_sha256=True)
    dry = handoff.prepare_retirement(cold, plan, binding, prior_signatures=sealed['source_signatures'])
    assert [item['relative'] for item in dry['items']] == [exclusive]
    atomic_write_json(stage/'D-handoff-plan.json', dry)
    assert handoff.retire_d(cold, stage, plan, binding, guard=lambda:None, extra_locks=(),
                          materialized=tmp_path/'materialized', retention_state=tmp_path/'retention',
                          reference_check=lambda _:[]) > 0
    assert not (cold/exclusive).exists()
    assert (cold/shared).read_bytes() == actual_shared
    assert packed.resolve_latest_packed(cold, 'history').manifest_sha256 == current.manifest_sha256
    restored = handoff.return_d(cold, stage, Path(sealed['carrier']), plan, sealed, binding,
                               extra_locks=(), guard=lambda:None, available_budget=lambda:10**9)
    result = packed.verify_packed_snapshot(cold, restored, reconstruct_all=True)
    assert result['independently_reconstructed_files'] == 2
    assert restored.manifest_sha256 == old.manifest_sha256


def test_fixed_history_review_prioritizes_exclusive_D_allocations(tmp_path, monkeypatch):
    from scripts import run_drive_migration_spool as runner

    monkeypatch.setattr(runner, 'COLD', tmp_path)
    share = 'objects/packs/shared.zip'
    big = 'objects/packs/big.zip'
    small = 'objects/packs/small.zip'
    (tmp_path/'objects/packs').mkdir(parents=True)
    for name, size in [(share, 65536), (big, 16384), (small, 4096)]:
        (tmp_path/name).write_bytes(b'x'*size)

    def version(name, objects):
        return {'release':{'manifest_sha256':sha256(name.encode()).hexdigest(),
                           'dataset':'history', 'snapshot_id':name}, 'objects':objects}

    scoped = {'old-a':version('old-a', [share, small]), 'old-b':version('old-b', [share, big]),
              'old-peer':version('old-peer', [small]), 'rescue':version('rescue', [share]),
              'parked':version('parked', [])}
    released = scoped['parked']['release']['manifest_sha256']
    refs = {share:{'old-a','old-b','rescue','new'}, big:{'old-b'}, small:{'old-a','old-peer'}}
    queued = runner.review_history(scoped, {released}, {released}, {'history':{'new'}}, {'rescue'}, refs,
                                   {'old-peer':scoped['old-peer']})
    assert [row['snapshot_id'] for row in queued] == ['old-b', 'old-a']
    assert scoped['old-peer']['state'] == 'verified_for_admission'
    assert scoped['rescue']['state'] == 'pinned'
    assert scoped['parked']['state'] == 'parked'


def test_drive_quota_deadline_does_not_pause_local_history_review(tmp_path, monkeypatch):
    from scripts import run_drive_migration_spool as runner

    state, base = tmp_path/'state', tmp_path/'spool'
    state.mkdir()
    base.mkdir()
    for identity in ['a'*64, 'b'*64]:
        entry = base/identity
        entry.mkdir()
        atomic_write_json(entry/'plan.json', {'releases':[]})
    atomic_write_json(base/('a'*64)/'retry.json', {'retry_at_epoch':200, 'reason':'DriveDeferred'})
    reviewed = []
    monkeypatch.setattr(runner, 'STATE', state)
    monkeypatch.setattr(runner, 'transport', lambda: object())
    monkeypatch.setattr(runner.time, 'time', lambda:100)
    monkeypatch.setattr(runner, 'cold_pass', lambda *_args, **options: reviewed.append(options))
    monkeypatch.setattr(runner, 'drain', lambda *_args: pytest.fail('uploaded during the quota deadline'))
    runner.run(base)
    assert reviewed == [{'upload_ready':False}]
    assert spool.document(state/'status.json')['next_retry_at_epoch'] == 200


def test_migration_D_review_remains_periodic_with_funded_and_unfunded_runway(tmp_path, monkeypatch):
    from scripts import run_drive_migration_spool as runner

    authorization = 'a'*64
    state = tmp_path/'state'
    state.mkdir()
    history = state/'history.json'
    history.touch()
    calls = []
    monkeypatch.setattr(runner, 'STATE', state)
    monkeypatch.setattr(runner, 'HISTORY_POLICY', history)
    monkeypatch.setattr(runner, 'history_policy', lambda: {'request_sha256':authorization})
    monkeypatch.setattr(runner.local_migration_window, 'policy',
                        lambda: {'mode':'continuous', 'request_sha256':authorization})
    monkeypatch.setattr(runner.local_migration_window, 'restore_waiver', lambda: authorization)
    monkeypatch.setattr(runner, '_D_history_relief', lambda *_: 0)
    monkeypatch.setattr(runner.time, 'time', lambda: 1_000)

    def discover(*_args, **kwargs):
        calls.append(kwargs['relief'])
        return [], {'reviewed_releases': [], 'reclaimable_candidates': 0}

    monkeypatch.setattr(runner, 'admit_verified_history', discover)
    runner.cold_pass(tmp_path, [], None)
    monkeypatch.setattr(runner.time, 'time', lambda: 2_000)
    runner.cold_pass(tmp_path, [], None)
    assert calls == [0, 0]
    monkeypatch.setattr(runner, '_D_history_relief', lambda *_: 100)
    runner.cold_pass(tmp_path, [], None)
    assert calls == [0, 0, 100]


def test_missing_uploaded_source_does_not_block_other_D_discovery(tmp_path, monkeypatch):
    from scripts import run_drive_migration_spool as runner

    state, cold, base = (tmp_path/name for name in ('state','cold','spool'))
    state.mkdir()
    cold.mkdir()
    base.mkdir()
    policy = state/'history.json'
    policy.touch()
    authorization = 'a'*64
    release = {'dataset':'history-data', 'snapshot_id':'missing-version', 'manifest_sha256':'b'*64}
    plan = {'dataset':'history-data', 'releases':[release]}
    entry = base/spool.identity(plan)
    entry.mkdir()
    atomic_write_json(entry/'plan.json', plan)
    atomic_write_json(entry/'remote.json', {'independent_download_readback':False,
                                          'verification':spool.PROVIDER_SHA256})
    atomic_write_json(entry/'D-handoff-retry.json', {'retry_at_epoch':10_000, 'reason':'old missing manifest'})
    monkeypatch.setattr(runner, 'COLD', cold)
    monkeypatch.setattr(runner, 'STATE', state)
    monkeypatch.setattr(runner, 'HISTORY_POLICY', policy)
    monkeypatch.setattr(runner, 'history_policy', lambda: {'request_sha256':authorization})
    monkeypatch.setattr(runner.local_migration_window, 'policy',
                        lambda: {'mode':'continuous','request_sha256':authorization})
    monkeypatch.setattr(runner.local_migration_window, 'restore_waiver', lambda: authorization)
    monkeypatch.setattr(runner, '_D_history_relief', lambda *_: 0)
    monkeypatch.setattr(runner.time, 'time', lambda: 1_000)
    checked = []
    monkeypatch.setattr(runner, 'park_d', lambda *_a, **_kw: pytest.fail('missing source cannot retire'))
    monkeypatch.setattr(runner, 'admit_verified_history', lambda *_a, **_kw: (checked.append(True) or [], {}))
    runner.cold_pass(base, [entry], None)
    assert checked == [True]
    assert spool.document(entry/'D-handoff-retry.json')['missing_source_manifest'] is True
    assert spool.document(state/'jobs'/(entry.name+'.json'))['reason'] == 'incremental_base_missing'
    assert (entry/'remote.json').exists() and not (entry/'D-retirement.json').exists()


def test_uploaded_history_reuses_exact_original_retirement_and_never_credits_D_again(tmp_path, monkeypatch):
    from scripts import run_drive_migration_spool as runner
    from stockagent.data_sync import superseded_repack_history as history
    dataset, waiver = 'public-research', 'a'*64
    releases = [{'dataset':dataset,'snapshot_id':f'old-{i}','manifest_sha256':str(i)*64} for i in (1,2)]
    plan = {'dataset':dataset,'releases':releases}
    cold, state = tmp_path/'D', tmp_path/'state'
    state.mkdir()
    entry = tmp_path/spool.identity(plan)
    entry.mkdir()
    head = cold/'heads'/dataset/'current.json'
    head.parent.mkdir(parents=True)
    atomic_write_json(head,{'dataset':dataset,'snapshot_id':'new','manifest_sha256':'f'*64})
    seal = {'contract':spool.CONTRACT+'.sealed','plan_sha256':entry.name,'bytes':123,'sha256':'d'*64}
    remote = {**seal,'contract':spool.CONTRACT+'.remote','file_id':'id','remote':'folder/item',
              'verification':spool.PROVIDER_SHA256,'independent_download_readback':False}
    atomic_write_json(entry/'sealed.json',seal)
    atomic_write_json(entry/'remote.json',remote)
    monkeypatch.setattr(runner,'COLD',cold)
    monkeypatch.setattr(runner,'STATE',state)
    monkeypatch.setattr(runner.workspace_volume,'path',lambda kind:tmp_path/'E'/kind)
    monkeypatch.setattr(runner,'provider_checksum_allowed',lambda *a,**kw:True)
    calls, missing = [], {'old-2'}
    def proof(_cold, workspace, name, version, digest):
        assert workspace==tmp_path/'E' and name==dataset
        calls.append(version)
        if version not in missing:
            return {'contract':'stockagent.catalog_retired_history_binding.v1','original_snapshot_id':version,
                    'original_manifest_sha256':digest,'retirement_plan_sha256':'f'*64}
    monkeypatch.setattr(history,'catalog_retirement_proof',proof)
    def run():
        return runner.reconcile_retired_drive_history(entry,plan,{},waiver)
    assert not run() and not (entry/'D-history-disposition.json').exists()
    missing.clear()
    assert run() and calls == ['old-1','old-2']*2
    job=spool.document(state/'jobs'/(entry.name+'.json'))
    assert job['phase']=='previously_retired' and job['additional_D_bytes_reclaimed']==0
    assert job['total_items']==2 and not (entry/'D-retirement.json').exists()
    assert run() and len(calls)==4
    atomic_write_json(head,releases[0])
    with pytest.raises(SnapshotError,match='still a current head'):
        run()
    (entry/'D-return-request.json').touch()
    assert not run()
    (entry/'D-return-request.json').unlink()
    atomic_write_json(entry/'remote.json',{**remote,'sha256':'5'*64})
    with pytest.raises(SnapshotError,match='verified Drive carrier'):
        run()


def test_new_layout_drive_discovers_an_exact_superseded_public_head(tmp_path):
    from stockagent.data_sync import drive_direct_packs as direct

    cold, source, state = (tmp_path/name for name in ('cold','source','state'))
    source.mkdir()
    signal = source/'history.csv'
    signal.write_text('original')
    options = {'node_id':'test', 'pack_layout':packed.SOURCE_DATASET_PACK_LAYOUT, 'file_chunk_bytes':1024}
    first = packed.publish_packed_snapshot(cold, 'public-history', source, **options)
    head_path = cold/'heads/public-history/test.json'
    previous = head_path.read_bytes()
    history = cold/'head-history/heads/public-history/test'
    history.mkdir(parents=True)
    (history/(sha256(previous).hexdigest()+'.json')).write_bytes(previous)
    signal.write_text('new version')
    second = packed.publish_packed_snapshot(cold, 'public-history', source, **options)
    catalog = {'datasets':[{'dataset':'public-history','publish':True}]}
    queue = direct._plans(cold, state, catalog, {}, (), (), ())
    assert queue['counts']['latest_total'] == queue['counts']['history_total'] == 1
    assert {(row['manifest_sha256'], row['latest'], row['published_new']) for row in queue['entries']} == {
        (first.manifest_sha256, False, True), (second.manifest_sha256, True, True)}
    assert direct._plans(cold, state, {'datasets':[]}, {}, (), (), ())['entries'] == []


def test_new_source_layout_includes_the_content_alias_format():
    from types import SimpleNamespace
    from stockagent.data_sync import drive_direct_packs as direct

    manifest = {'schema_version':packed.ALIAS_SNAPSHOT_SCHEMA_VERSION,
                'archive':{'new_pack_layout':packed.SOURCE_DATASET_PACK_LAYOUT}}
    assert direct._new_source_layout(SimpleNamespace(manifest=manifest))


def test_migration_D_relief_accounts_for_larger_already_sealed_next_object(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from scripts import run_drive_migration_spool as runner, run_private_subset_reuse_queue as queue

    gib = 1024**3
    waiting = {'finmind-free': {'pending_D_object_bytes': 12*gib},
               'local-bybit': {'snapshot_id': 'already-committed', 'pending_D_object_bytes': 80*gib}}
    monkeypatch.setattr(queue, '_current_operation', lambda _: (tmp_path, {'datasets':waiting}))
    monkeypatch.setattr(runner, '_source_cold_minimum', lambda _: 32*gib)
    monkeypatch.setattr(runner.shutil, 'disk_usage', lambda _: SimpleNamespace(free=41*gib))
    assert runner._D_history_relief(tmp_path, tmp_path) == 3*gib


def test_recent_drive_receipt_survives_D_lock_retry_only_for_same_transaction(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from scripts import run_drive_migration_spool as runner

    stage = tmp_path/('a'*64)
    stage.mkdir()
    dry = stage/'D-handoff-plan.json'
    binding = {'verification':spool.PROVIDER_SHA256,'plan_sha256':stage.name,'file_id':'archive-id'}
    atomic_write_json(dry,{'binding':binding})
    drive = SimpleNamespace(folder='drive:fixed-root')
    plan = {'dataset':'history'}
    remote = {'observed_at_epoch':90}
    proof = {'file_id':'control-id','plan_sha256':stage.name,'verified_at_epoch':95,
             'remote':f'drive:fixed-root/history/{stage.name}-handoff.json',
             'sha256':sha256(dry.read_bytes()).hexdigest(),'bytes':dry.stat().st_size}
    atomic_write_json(stage/'D-handoff-remote.json',proof)
    monkeypatch.setattr(runner.time,'time',lambda:100)
    assert runner.recent_provider_control(stage,drive,plan,remote,binding)
    assert not runner.recent_provider_control(stage,drive,plan,remote,{**binding,'file_id':'wrong'})
    assert not runner.recent_provider_control(stage,drive,plan,remote,{**binding,'verification':'full_readback'})
    monkeypatch.setattr(runner.time,'time',lambda:95+runner.HANDOFF_CONFIRMATION_SECONDS+1)
    assert not runner.recent_provider_control(stage,drive,plan,remote,binding)


def test_provider_sha_for_automatically_admitted_history_is_plan_and_request_bound(tmp_path, monkeypatch):
    from scripts import run_drive_migration_spool as runner

    request = 'a'*64
    window = {'mode':'continuous','request_sha256':request}
    monkeypatch.setattr(runner.local_migration_window,'policy',lambda:window)
    policy = {'provider_sha256_verified_history':True,'request_sha256':request}
    old = {'releases':[{'manifest_sha256':'b'*64}]}
    manually_enrolled = runner.enqueue_plan(tmp_path, old)
    assert not runner.provider_checksum_allowed(old,policy,entry=manually_enrolled)
    assert not runner.provider_checksum_allowed(old,policy)
    big = {'releases':[{'manifest_sha256':'c'*64}]}
    admitted = runner.enqueue_plan(tmp_path,big,history_request=request,reclaim_bytes=2048)
    assert runner.provider_checksum_allowed(big,policy,entry=admitted)
    assert not runner.provider_checksum_allowed(old,policy,entry=admitted)
    assert runner.reclaim_priority(admitted) < runner.reclaim_priority(manually_enrolled)
    window['request_sha256'] = 'd'*64
    assert not runner.provider_checksum_allowed(big,policy,entry=admitted)
