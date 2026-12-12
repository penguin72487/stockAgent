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
