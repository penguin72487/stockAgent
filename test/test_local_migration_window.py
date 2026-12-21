"""The local campaign changes clock admission, with a receipt-bound finish."""
from datetime import datetime
import json
import os
import sys
import time

import pytest

from scripts import check_outside_tw_opening_resource_window as opening
from scripts import run_bounded_storage_maintenance as maintenance
from stockagent.data_sync import local_migration_window as migration
from stockagent.data_sync.desync_snapshots import SnapshotError


@pytest.fixture
def first_issue(tmp_path, monkeypatch):
    """Small, disconnected authority and the four signed-off feeds."""
    if os.geteuid() != 0:
        pytest.skip('production authorizations are root-owned')
    import sqlite3
    from contextlib import closing
    from datetime import timezone

    from scripts import check_storage_migration as check
    from tools import stockagent_reference_index as index

    now = time.time()
    repo, cold, versions = tmp_path/'repo', tmp_path/'D', tmp_path/'versions'
    source = repo/'data_us_shioaji/parts'
    operation = versions/'operations'/'original'
    assets = repo/'artifacts/operations/architecture-migration-20261212/one-cut'
    source.parent.mkdir(parents=True)
    for top in (cold,cold/'.local-state/private-history'):
        for branch in ('heads','manifests'):
            (top/branch).mkdir(parents=True)

    def save(path, body):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(body))
        path.chmod(0o600)

    us = migration._US
    entry = {'dataset':us, 'source':'data_us_shioaji/parts','publish':False,'role':'training-and-source-audit'}
    body = {'catalog':[entry, {'dataset':'tw-shioaji-history'}, {'dataset':'us-other'}], 'policy':{}}
    digest = migration._catalog_key(body)
    save(operation/'plan.json', dict(body, contract='all_catalog_incremental_migration_v1',plan_sha256=digest))
    save(versions/'current.json',dict(operation_directory=str(operation),plan_sha256=digest))
    save(repo/'configs/data_sync/packed_datasets.json',dict(datasets=[entry]))
    row = {'source':str(source),'state':'waiting_source_owner','domain':'host_private','attempts':490,
           'publication':{'state':'waiting_source_directory','source_status':{'dataset':us,'source':str(source),
                'publish':False,'publish_ready':False,'source_exists':False,'active_blockers':[]}}}
    good = {'state':'verified','snapshot_id':'prior','manifest_sha256':'a'*64}
    progress = dict(contract='all_catalog_incremental_migration_v1',source_count=3,plan_sha256=digest,
                    datasets={us:row,'tw-shioaji-history':good,'us-other':dict(good)})
    save(operation/'progress.json',progress)
    timer = repo/'artifacts/data_repair/shioaji_us_history/scheduler.json'
    save(timer,dict(observed_at_utc=datetime.fromtimestamp(now,timezone.utc).isoformat(),
          source='shioaji_us_equity_all_sessions_v1',scheduler='stockagent-shioaji-us-history.timer',
          state='deferred',reason='production_route_not_authorized',provider_calls=0,
          market_data_response_verified=False,next_eligible_timer_at_utc=None,
          provenance=dict(stage='route_admission',environment=None,simulation=None,
                          login_attempted=False,query_attempted=False)))
    material = tmp_path/'material'
    drive, db_path = tmp_path/'drive.json', tmp_path/'refs.sqlite'
    pins = [material/k for k in ('.training-pins','research-pins','deployment_pins')]+[tmp_path/'retention']
    adapter = assets/'single-edges-143/retention_adapter.py'
    for path in pins:
        path.mkdir(parents=True)
    for f in (adapter,drive):
        save(f, {})
    monkeypatch.setattr(check,'ROOT',repo)
    for k,v in dict(INDEX=db_path,MATERIAL=material,RETENTION=pins[-1],DRIVE=drive).items():
        monkeypatch.setattr(migration,'_US_'+k,v)
    mark = migration._us_control_marker
    feeds = {}
    with closing(sqlite3.connect(db_path)) as db, db:
        db.executescript('PRAGMA application_id=0x53415249;'+index.DDL)
        for i, (name, role, scope, gap) in enumerate((
                ('committed','commit','commit/private/'+us+'/gap-'+'1'*64,'no_committed_version'),
                ('head','head','head/unknown/'+us+'/gap-'+'2'*64,'no_head'),
                ('pins','deployment','deployment/materialized/tw-shioaji-history/key',None),
                ('drive','backup','backup/drive/us-other/current',None)),1):
            token = bytes([i])*32
            db.execute('INSERT INTO frames VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
                       (i,scope,token,token,'owner',role,token,'partial' if gap else 'verified',
                        json.dumps([gap] if gap else []),'{}',0 if gap else 1,1))
            db.execute('INSERT INTO current VALUES (?,?,?,?)',(name,scope,i,None if gap else i))
            db.execute('INSERT INTO checkpoints VALUES(?,?,?,?,?)',(name,token,1,1,0))
            feeds[name] = dict(feed=name,token=token.hex(),scopes=1,missing=0,gaps={},observed_ns=int(now*1e9),
                               retirement_authority=False)
    feeds['pins']['signal'] = migration._catalog_key([[mark(p) for p in pins], mark(adapter)])
    feeds['drive']['signal'] = migration._catalog_key(mark(drive))
    save(assets/'single-ops-143/status.json',dict(contract='stockagent.references.143',feeds=feeds,failures={},
          production_cutover=False,retirement_authority=False))
    def probe():
        return check._catalog_progress(versions,cold)
    return probe, timer, source, cold, operation, pins, db_path, save


def test_dispatch_scope_and_full_evidence_remain_distinct(first_issue):
    probe, _, _, _, op, _, _, save = first_issue
    source = op/'progress.json'
    original = source.read_bytes()
    actual = probe()
    assert actual['state']=='deferred' and actual['accepted']==2 and actual['total']==3
    assert actual['catalog_scope']==dict(total=3,eligible_total=2,covered=2,committed=2,refreshing=0,
        eligible_pending=0,deferred=['us-shioaji-history'],retirement_authority=False)
    assert actual['missing_baselines']['us-shioaji-history']['attempts']==490
    assert original==source.read_bytes()
    missing = json.loads(original)
    missing['datasets']['tw-shioaji-history'] = {'state':'waiting_retry'}
    save(source,missing)
    active = probe()
    assert active['state']=='waiting' and active['catalog_scope']['eligible_pending']==1
    assert set(active['missing_baselines'])=={'tw-shioaji-history','us-shioaji-history'}


def test_deferred_not_accepted_by_strict_cli_or_other_owners(first_issue, monkeypatch, capsys):
    from scripts import check_storage_migration as check
    probe = first_issue[0]()
    monkeypatch.setattr(check, 'read_snapshot', lambda _: {'operations':{}})
    monkeypatch.setattr(check, 'public_status', lambda _: {'state':'ready'})
    monkeypatch.setattr(check, 'failed_local_owners', lambda: [])
    monkeypatch.setattr(check, 'inspect_local_owners', lambda _: ([],[]))
    monkeypatch.setattr(check, 'live_capacity', lambda _: {})
    monkeypatch.setattr(check, 'inspect_automation', lambda _: {'baseline':probe})
    args = ['--live', '--check-automation', '--json']
    assert check.main(args)==0
    assert check.main([*args, '--require-complete'])==75
    monkeypatch.setattr(check, 'inspect_automation', lambda _: {'other':probe})
    assert check.main(args)==75
    monkeypatch.setattr(check, 'inspect_automation', lambda _: {'baseline':dict(probe,catalog_scope={})})
    assert check.main(args)==75


@pytest.mark.parametrize('change', ['parts','summary','head','manifest','backup','training','deployment','active',
    'expired','login','provider','pending_timer','receipt','prior','seal','index_tx','seen','last_good','pin',
    'old_training','old_research','old_deployment','missing_gap','different_role'])
def test_first_issue_defer_is_revoked(first_issue, change):
    import sqlite3
    from contextlib import closing
    probe,timer,source,cold,op,pins,db_path,save = first_issue
    us = migration._US
    if change == 'parts': source.mkdir()
    if change == 'summary': save(source.parent/'summary.json', {})
    if change == 'head': (cold/'heads'/us).mkdir()
    if change == 'manifest': (cold/'.local-state/private-history/manifests'/us).mkdir()
    if change == 'backup': save(migration._US_DRIVE,{'version':1})
    if change == 'training': (pins[0]/'new').touch()
    if change == 'deployment': (pins[2]/'new').touch()
    if change in ('expired','login','provider','pending_timer'):
        value=json.loads(timer.read_bytes())
        if change=='expired': value['observed_at_utc']='2020-02-03T00:00:00+00:00'
        if change=='login': value['provenance']['login_attempted']=True
        if change=='provider': value['provider_calls']=1
        if change=='pending_timer': value['next_eligible_timer_at_utc']=value['observed_at_utc']
        save(timer,value)
    if change=='receipt': save(op/'migration-commits'/(us+'.json'),{})
    if change=='seal': save(op/'sealed-installs'/(us+'.json'),{})
    if change=='prior':
        value=json.loads((op/'progress.json').read_bytes())
        value['datasets'][us]['freshness_refresh']={'previous_receipt':'protected'}
        save(op/'progress.json',value)
    if change=='active':
        value=json.loads((op/'progress.json').read_bytes())
        value['runtime_owner']={'active_dataset':us}
        save(op/'progress.json',value)
    if change=='different_role':
        path=op/'plan.json'
        value=json.loads(path.read_bytes())
        value['catalog'][0]['role']='new-consumer'
        save(path,value)
    if change=='index_tx': db_path.with_suffix('.sqlite-wal').touch()
    if change in ('seen','last_good','pin','missing_gap') or change.startswith('old_'):
        with closing(sqlite3.connect(db_path)) as db, db:
            if change=='seen': db.execute('UPDATE frames SET edge_count=1 WHERE id=1')
            if change=='last_good': db.execute('UPDATE current SET last_good=seen WHERE feed="head"')
            if change=='missing_gap': db.execute('DELETE FROM current WHERE feed="head"')
            if change=='pin':
                db.execute('UPDATE frames SET scope=? WHERE id=3',('deployment/materialized/'+us+'/pin',))
                db.execute('UPDATE current SET scope=? WHERE seen=3',('deployment/materialized/'+us+'/pin',))
            if change.startswith('old_'):
                role=change[4:]
                db.execute('INSERT INTO frames VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',
                    (5,role+'/materialized/'+us+'/old',b'x',b'y','owner',role,b'a','verified','[]','{}',1,1))
    actual=probe()
    assert actual['state']=='waiting' and actual['catalog_scope']['deferred']==[]
    assert actual['catalog_scope']['eligible_pending']==1 and actual['catalog_scope']['eligible_total']==3


@pytest.mark.skipif(os.geteuid() != 0, reason='production authorizations are root-owned')
@pytest.mark.parametrize('refreshing,other,returns,expected',[
    (8,0,0,'pending'),(0,1,0,'pending'),(0,0,0,'eligible_drained'),(0,0,2,'eligible_waiting_D_returns')])
def test_deferred_scope_does_not_complete_authorize_or_stop_backups(tmp_path,monkeypatch,refreshing,other,returns,expected):
    from stockagent.data_sync import interrupted_carrier_placement as carrier
    now = time.time()
    request=tmp_path/migration.REQUEST
    request.write_text(json.dumps(dict(mode='continuous',contract=migration.CONTRACT,requested_at_epoch=now-1)))
    request.chmod(0o600)
    calls=[]
    def requirements(*args,catalog_scope,**kwargs):
        catalog_scope.update(deferred=[migration._US],refreshing=refreshing,eligible_pending=0,covered=67,total=68)
        return {**dict.fromkeys(migration.LANES,0),'catalog':1,'C_retirement':other}
    monkeypatch.setattr(migration,'STATE',tmp_path)
    monkeypatch.setattr(migration,'pending_requirements',requirements)
    monkeypatch.setattr(migration,'_pending_drive_returns',lambda *args: calls.append(1) or returns)
    monkeypatch.setattr(carrier,'pending_return',lambda: returns)
    monkeypatch.setattr(carrier,'wake_return_if_ready',lambda:pytest.fail('no side effects from a deferral'))
    migration.reconcile(tmp_path,tmp_path,{},state=tmp_path,now=now)
    receipt=json.loads((tmp_path/migration.STATUS).read_bytes())
    assert receipt['state']==expected and receipt['pending']['catalog']==1
    assert calls==([] if refreshing or other else [1])
    policy=migration.policy(tmp_path)
    assert policy['mode']=='continuous' and not policy.get('drive_return_only')


@pytest.mark.skipif(os.geteuid() != 0, reason='production authorizations are root-owned')
def test_acceptance_closes_only_the_matching_campaign(tmp_path, monkeypatch):
    def request(stamp):
        path = tmp_path/migration.REQUEST
        path.write_text(json.dumps({'contract':migration.CONTRACT, 'mode':'continuous',
                                    'requested_at_epoch':stamp}))
        path.chmod(0o600)

    now = time.time()
    request(now-60)
    assert migration.policy(tmp_path)['mode'] == 'continuous'
    previous_request = migration.policy(tmp_path)['request_sha256']
    waiver = tmp_path/migration.RESTORE_WAIVER
    waiver.write_text(json.dumps({'contract':migration.WAIVER_CONTRACT,
                                  'request_sha256':previous_request, 'defer_independent_restore':True}))
    waiver.chmod(0o600)
    assert migration.restore_waiver(tmp_path) == previous_request
    outstanding = dict.fromkeys(migration.LANES, 0)
    outstanding['old_generations'] = 1
    monkeypatch.setattr(migration, 'pending_requirements', lambda *args, **kwargs:outstanding)
    migration.reconcile(tmp_path, tmp_path, {}, state=tmp_path, now=now)
    assert migration.policy(tmp_path)['mode'] == 'continuous'
    assert migration.policy(tmp_path)['pending']['old_generations'] == 1
    outstanding['old_generations'] = 0
    migration.reconcile(tmp_path, tmp_path, {}, state=tmp_path, now=now)
    assert migration.policy(tmp_path)['mode'] == 'incremental_only'
    assert migration.restore_waiver(tmp_path) is None
    request(now-1)
    assert migration.policy(tmp_path)['mode'] == 'continuous'
    assert migration.restore_waiver(tmp_path) is None
    (tmp_path/migration.REQUEST).chmod(0o644)
    assert migration.policy(tmp_path)['mode'] == 'scheduled'


@pytest.mark.parametrize('catalog_present', [False, True])
def test_campaign_counts_offline_and_catalog_acceptance_with_their_own_receipts(
        tmp_path, monkeypatch, catalog_present):
    from stockagent.data_sync import offline_replay_policy as offline

    repo, workspace, version_root = (tmp_path/name for name in ('repo','workspace','versions'))
    workset = 'reviewed-offline-pair'
    monkeypatch.setattr(offline, 'ENROLLED', (workset,))

    def save(path, payload):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(payload))

    if catalog_present:
        operation = version_root/'operations'/'fixed'
        save(version_root/'current.json', {'operation_directory':str(operation), 'plan_sha256':'a'*64,
                                           'state':'verified'})
        save(operation/'progress.json', {'contract':'all_catalog_incremental_migration_v1', 'plan_sha256':'a'*64,
            'source_count':1, 'datasets':{'market':{'state':'verified', 'snapshot_id':'fixed',
                                                   'manifest_sha256':'b'*64}}})
    contract = 'stockagent.frozen_retirement_queue.v1'
    save(repo/'configs/data_sync/wsl_retirement_queue.json', {'contract':contract, 'cohorts':[{'id':'cohort'}]})
    save(repo/'service_data/storage-retirement/status.json', {'contract':contract, 'all_enrolled_accepted':True,
                                                             'enrolled_cohort_ids':['cohort']})
    pair = workspace/'migration/offline-replay-pairs-v1'/workset/'status.json'
    save(pair, {'contract':offline.CONTRACT, 'dataset':workset, 'state':'completed',
                'D_archive_committed':True, 'D_manifest_sha256':'c'*64, 'C_payload_retired':True,
                'C_retirement':{'state':'paired_payload_retired'}, 'E_archive_cleanup':{'state':'completed'}})

    pending = migration.pending_requirements(repo, workspace, {}, version_state=version_root, now=time.time())
    assert pending['catalog'] == (0 if catalog_present else None)
    assert pending['C_retirement'] == 0
    save(workspace/'migration/finmind-us-minute-cold-history-v1/progress.json',
         {'contract':'finmind-us-minute-cold-history-v1', 'reader_activated':False, 'source_files_reclaimed':0})
    assert migration.pending_requirements(repo, workspace, {}, version_state=version_root,
                                          now=time.time())['C_retirement'] == 1


def test_market_exec_condition_bypass_is_limited_to_enrolled_storage_units(monkeypatch, capsys):
    args = ['check', '--observed-at', '2026-11-23T10:00:00+08:00',
            '--minimum-runway-minutes','120','--protected-until','13:30',
            '--official-calendar-root',str(maintenance.ROOT/'data_tw_public')]
    monkeypatch.setattr(sys, 'argv', args)
    monkeypatch.setattr(migration, 'active', lambda:True)
    monkeypatch.setattr(migration, 'enrolled_unit', lambda:'stockagent-prepared-stream-install.service')
    monkeypatch.setattr(opening, 'evaluate', lambda *a, **k:{'allowed':False,'protected':True})
    assert opening.main() == 0
    assert json.loads(capsys.readouterr().out)['policy'] == 'continuous_local_migration'
    monkeypatch.setattr(migration, 'enrolled_unit', lambda:None)
    assert opening.main() == 1


def test_retirement_totals_follow_the_exact_terminal_generation(tmp_path, monkeypatch):
    from stockagent.data_sync import retained_source_layout as retained, repack_retirement, stream_repack

    def save(path, value):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value))

    name, old, new = 'training-dataset-recipes', 'a'*64, 'b'*64
    root = tmp_path/'migration/source-local-exact-repack'
    fixed = {'dataset':name, 'state':'published', 'origin':'cold', 'expected_manifest_sha256':old,
             'historical_snapshot_id':'original-research'}
    untouched = {'dataset':'tw-shioaji-history','state':'published','origin':'cold','expected_manifest_sha256':'e'*64}
    now = time.time()
    save(root/'queue-status.json', {'contract':'stockagent.source_local_repack_queue.v1.status',
         'observed_at_epoch':now, 'entries':[fixed, untouched, untouched]})
    save(root/'retirement-queue-status.json', {'contract':'stockagent.source_local_repack_queue.v1.retirement-status',
         'observed_at_epoch':now, 'entries':[]})
    def outstanding():
        return migration.pending_requirements(tmp_path, tmp_path, {}, version_state=tmp_path/'state', now=now)['old_generations']

    assert outstanding() == 2
    monkeypatch.setattr(retained, 'completion', lambda *a: {'new_D_payload_bytes':0, 'old_release_removed':False})
    assert outstanding() == 1
    plan = {'old_snapshot_id':'original-research', 'new_snapshot_id':'fixed-research',
            'items':[{'relative':'manifests/original-research.json'}]}
    journal = {'contract':repack_retirement.CONTRACT,'state':'completed','dataset':name,
               'old_manifest_sha256':old,'new_manifest_sha256':new,
               'removed':[plan['items'][0]['relative']], 'plan':plan, 'plan_sha256':stream_repack._identity(plan)}
    path = retained.stage_path(tmp_path, name, old)/'retirement.json'
    save(path, journal)
    assert outstanding() == 1
    publication = {'contract':'stockagent.source_local_exact_repack.v1','dataset':name,
                   'state':'historical_D_version_committed_from_exact_E_source',
                   'old_manifest_sha256':old,'new_manifest_sha256':new,'new_snapshot_id':'fixed-research',
                   'moving_head_updated':False,'old_release_removed':True,'historical_protection':{
                       'contract':'stockagent.historical_source_repack.v1','moving_head_updated':False,
                       'manifest_sha256':new,'snapshot_id':'fixed-research'}}
    save(root/name/(new+'.json'), publication)
    assert outstanding() == 0
    save(path, {**journal, 'removed':[]})
    assert outstanding() == 1
    save(path, {**journal, 'plan_sha256':'c'*64})
    assert outstanding() == 1
    save(path, journal)
    save(root/name/(new+'.json'), {**publication, 'new_manifest_sha256':'c'*64})
    assert outstanding() == 1
    save(root/name/(new+'.json'), publication)
    save(root/'retirement-queue-status.json', {'contract':'stockagent.source_local_repack_queue.v1.retirement-status',
         'observed_at_epoch':now, 'entries':[{'dataset':name,'old_manifest_sha256':old,'state':'waiting_retry'}]})
    assert outstanding() == 1


@pytest.mark.parametrize('repacked', [False, True])
def test_proven_daily_refresh_does_not_reopen_the_historical_catalog_lane(tmp_path, repacked):
    from stockagent.data_sync.dataset_migration import MIGRATION_COMMIT_CONTRACT, _identity

    version_root = tmp_path/'versions'
    operation = version_root/'operations/fixed'
    current = {'operation_directory':str(operation), 'plan_sha256':'a'*64, 'state':'processing'}
    prior = {'state':'verified','snapshot_id':'ready','manifest_sha256':'b'*64,
             'domain':'shared','source':'/enrolled/root'}
    if repacked:
        prior['state'] = 'recovery_deferred_user_migration'
    record = {'contract':'stockagent.whole_root_refresh_previous.v1', 'dataset':'market',
              'source_root':'observed', 'previous':prior}
    path = operation/'freshness-history/market'/(_identity(record)+'.json')
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps(record))
    (version_root/'current.json').write_text(json.dumps(current))
    refresh = {'contract':'stockagent.whole_root_refresh.v1','source_root':'observed',
               'previous_receipt':str(path)}
    row = {**prior, 'state':'waiting_retry', 'freshness_refresh':refresh}
    progress = {'contract':'all_catalog_incremental_migration_v1','plan_sha256':'a'*64,
                'source_count':1,'datasets':{'market':row}}
    (operation/'progress.json').write_text(json.dumps(progress))
    def pending():
        return migration.pending_requirements(tmp_path,tmp_path,{},version_state=version_root,now=time.time())['catalog']
    if repacked:
        assert pending() == 1
        proof = {'contract':'stockagent.refresh_exact_repack_binding.v1',
                 'previous_snapshot_id':'ready', 'previous_manifest_sha256':'b'*64,
                 'snapshot_id':'replacement', 'manifest_sha256':'e'*64}
        receipt = {'contract':MIGRATION_COMMIT_CONTRACT, 'dataset':'market',
                   'snapshot_id':'replacement', 'manifest_sha256':'e'*64,
                   'refresh_predecessor':proof, 'encoded_members_present_at_expected_size':True,
                   'full_original_file_reconstruction_verified':False}
        side = path.with_suffix('.migration-commit.json')
        side.write_text(json.dumps(receipt))
        assert pending() == 0
        proof['previous_manifest_sha256'] = 'f'*64
        side.write_text(json.dumps(receipt))
        assert pending() == 1
        proof['previous_manifest_sha256'] = 'b'*64
        side.write_text(json.dumps(receipt))
    assert pending() == 0
    path.write_text(json.dumps({**record, 'previous':{**prior, 'manifest_sha256':'c'*64}}))
    assert pending() == 1


def test_repacking_counts_one_exact_generation_across_the_two_queues(tmp_path):
    root = tmp_path/'migration/source-local-exact-repack'
    root.mkdir(parents=True)
    stamp = time.time()
    fixed = {'dataset':'minute', 'expected_manifest_sha256':'c'*64}
    (root/'queue-status.json').write_text(json.dumps({
        'contract':'stockagent.source_local_repack_queue.v1.status', 'observed_at_epoch':stamp,
        'entries':[{**fixed,'state':'retrying'}]}))
    status = root/'prepared-install-queue-status.json'
    for stage, pending in [('running',1), ('completed',0)]:
        status.write_text(json.dumps({'contract':'stockagent.prepared_stream_install_queue.v1',
                                      'observed_at_epoch':stamp, 'entries':[{**fixed,'state':stage}]}))
        actual = migration.pending_requirements(tmp_path,tmp_path,{},version_state=tmp_path/'versions',now=stamp)
        assert actual['repacking'] == pending


def test_inflight_guard_rechecks_after_automatic_close_in_market_hours(monkeypatch):
    enabled = True
    tick = 10
    monkeypatch.setenv(maintenance.GUARD_ENV, '1')
    monkeypatch.setattr(migration, 'active', lambda:enabled)
    monkeypatch.setattr(migration, 'enrolled_unit', lambda:'stockagent-source-local-repack.service')
    monkeypatch.setattr(maintenance.time, 'monotonic', lambda:tick)
    monkeypatch.setattr(maintenance, 'session_requires_protection', lambda _:True)
    observed = datetime.fromisoformat('2026-11-23T10:00:00+08:00')
    guard = maintenance.TradingPriorityGuard()
    guard.check(observed)
    enabled = False
    tick += 2
    with pytest.raises(SnapshotError, match='priority window'):
        guard.check(observed)
