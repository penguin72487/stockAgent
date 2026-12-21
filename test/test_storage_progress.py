"""Storage estimates must follow the evidence clock, phase and acceptance scope."""
import json
import hashlib
import sqlite3
import time
from pathlib import Path

import pytest

from stockagent.data_sync import storage_progress as ops
from stockagent.data_sync.storage_monitor import CONTRACT as STORAGE_CONTRACT, public_status as fleet


NOW = 1793459000.


def test_a_scheduled_upstream_check_is_separate_from_a_migration_finish_estimate():
    task = ops.task('migration_dependency','us-shioaji-history',state='waiting',
        phase='waiting_source_directory',reason='source_broker_session_reserved',
        observed=NOW-3600,metrics={'source_collector_check_epoch':int(NOW)+60})
    due, _ = ops.estimate(task, {}, now=NOW)
    assert due['state']=='unknown' and due['reason']=='source_broker_session_reserved'
    assert due['completion_at_utc'] is None
    task['eta'] = due
    task['checked_at_utc'] = ops.iso(NOW)
    public = ops.public_status({'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW),'tasks':[task]},now=NOW)
    assert public['tasks'][0]['eta']['reason']=='source_broker_session_reserved'
    assert public['tasks'][0]['progress_stale'] is False
    stale = ops.public_status({'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW-3600),'tasks':[task]},now=NOW)
    assert stale['tasks'][0]['eta']['state']=='stale'
    overdue, _ = ops.estimate(task, {}, now=NOW+61)
    assert overdue['state']=='stale' and overdue['completion_at_utc'] is None


@pytest.mark.parametrize(('scheduler','validation','expected_reason'), [
    (None, 'production_marketdata_login_BadRequestError', 'source_legacy_validation_unconfirmed'),
    ('stockagent-shioaji-us-history.timer', 'production_marketdata_login_BadRequestError',
     'source_legacy_validation_unconfirmed'),
    ('stockagent-shioaji-us-history.timer', 'production_route_not_authorized',
     'source_production_route_not_authorized'),
])
def test_missing_us_source_shows_only_validated_reason_and_native_retry_time(
        tmp_path, scheduler, validation, expected_reason):
    root = tmp_path / 'migration'
    operation = root / 'operations' / ('a' * 16)
    name = 'us-shioaji-history'
    save(root / 'current.json', {'operation_directory': str(operation)})
    save(operation / 'progress.json', {'contract': 'all_catalog_incremental_migration_v1',
         'source_count': 1, 'datasets': {name: {'state': 'waiting_source_owner',
          'publication': {'source_status': {'dataset': name, 'source_exists': False}}, 'retry_at_unix': NOW + 60}}})
    next_retry = ops.iso(NOW + 3600)
    save(tmp_path / 'artifacts/data_repair/shioaji_us_history/scheduler.json', {
        'source': 'shioaji_us_equity_all_sessions_v1', 'scheduler': scheduler, 'state': 'deferred',
        'reason': validation, 'observed_at_utc': ops.iso(NOW - 10),
        'provenance': {'stage':'route_admission','environment':None,'simulation':None,
                       'login_attempted':False,'query_attempted':False},
        'provider_calls': 0, 'market_data_response_verified': False,
        'next_check_at_utc': next_retry})
    row, = [row for row in ops.migration_tasks(root, repo=tmp_path, now=NOW) if row.get('subject') == name]
    assert row['reason'] == expected_reason and row['next_attempt_at_utc'] == next_retry
    assert ops.estimate(row, {}, now=NOW)[0]['completion_at_utc'] is None


def test_busy_us_history_slot_shows_proven_owner_check_and_never_predicts_completion(tmp_path):
    root = tmp_path / 'migration'
    operation = root / 'operations' / ('a' * 16)
    name = 'us-shioaji-history'
    save(root / 'current.json', {'operation_directory': str(operation)})
    save(operation / 'progress.json', {'contract': 'all_catalog_incremental_migration_v1',
         'source_count': 1, 'datasets': {name: {'state': 'waiting_source_owner',
          'publication': {'source_status': {'dataset': name, 'source_exists': False}}}}})
    path = tmp_path / 'artifacts/data_repair/shioaji_us_history/scheduler.json'
    upstream = {'source': 'shioaji_us_equity_all_sessions_v1',
                'scheduler': 'stockagent-shioaji-us-history.timer', 'state': 'history_login_slot_busy',
                'observed_at_utc': ops.iso(NOW - 2), 'next_check_at_utc': ops.iso(NOW + 58),
                'next_eligible_timer_at_utc': ops.iso(NOW + 3000)}
    for change in ({}, {'scheduler': 'foreign.timer'}, {'observed_at_utc': ops.iso(NOW - 7201)}):
        save(path, {**upstream, **change})
        row, = [item for item in ops.migration_tasks(root, repo=tmp_path, now=NOW)
                if item.get('subject') == name]
        if change:
            assert row['reason'] == 'source_directory_pending'
            assert 'source_collector_check_epoch' not in row['metrics']
        else:
            assert row['reason'] == 'source_broker_session_reserved'
            assert row['next_attempt_at_utc'] == upstream['next_check_at_utc']
            assert row['metrics']['source_collector_eligible_epoch'] == int(NOW + 3000)
            assert ops.estimate(row, {}, now=NOW)[0]['completion_at_utc'] is None


def test_finmind_C_stage_shows_only_a_matching_completed_D_reconstruction(tmp_path):
    from stockagent.data_sync.finmind_history_reader import STATE

    state = tmp_path/'migration'/STATE
    (state/'D-recovery').mkdir(parents=True)
    sha = 'a'*64
    (state/'progress.json').write_text(json.dumps({'contract':STATE, 'snapshot_id':'fixed', 'manifest_sha256':sha,
        'phase':'comparing_C_history','files_completed':3,'files_total':7,'workers':4,'checkpoint_reused_files':2,
        'source_files_reclaimed':0,'observed_at_epoch':NOW}))
    path = state/'D-recovery'/(sha+'.json')
    proof = {'contract':'all_catalog_incremental_migration_v1','dataset':'finmind-free','snapshot_id':'fixed',
        'manifest_sha256':sha,'source_files':12,'independently_reconstructed_files':12,
        'independently_reconstructed_bytes':123,'full_original_file_reconstruction_verified':True}
    for mutation in ({'snapshot_id':'other'}, {'source_files':13}, {'full_original_file_reconstruction_verified':False}, {}):
        path.write_text(json.dumps({**proof, **mutation}))
        row, = ops.finmind_history_handoff_tasks(tmp_path)
        metrics = row['metrics']
        assert metrics.get('finmind_history_D_verified_files') == (None if mutation else 12)
        assert metrics['finmind_history_C_workers'] == 4 and metrics['finmind_history_C_reused_files'] == 2
        assert row['completed_items'] == 3 and row['total_items'] == 7


def test_finmind_history_only_projects_matching_current_D_readback(tmp_path):
    from stockagent.data_sync.finmind_history_reader import STATE

    state = tmp_path/'migration'/STATE
    recovery = state/'D-recovery'
    recovery.mkdir(parents=True)
    manifest = 'a'*64
    value = {'contract': STATE, 'phase': 'verifying_D_history', 'work_stage': 'load-packed-inventory',
             'snapshot_id': 'private-id', 'manifest_sha256': manifest, 'observed_at_epoch': NOW,
             'files_completed': 20, 'files_total': 20, 'source_files_reclaimed': 0}
    status = state/'progress.json'
    status.write_text(json.dumps(value))
    event = {'updated_at_utc': ops.iso(NOW-1), 'snapshot_id': 'private-id', 'acceptance': False,
             'stage': 'load-packed-inventory', 'completed_items': 5, 'total_items': 90}
    path = recovery/(manifest+'.progress.json')
    path.write_text(json.dumps(event))
    first, = ops.finmind_history_handoff_tasks(tmp_path)
    assert (first['phase'], first['completed_items'], first['total_items']) == ('reading_finmind_D_inventory', 5, 90)
    assert first['observed_at_utc'] == ops.iso(NOW-1)
    assert first['state'] == 'running' and first['complete_evidence'] is False

    originals = {**event, 'stage':'reconstruct-original-pack-files', 'completed_items':3, 'total_items':70,
                 'completed_bytes':43, 'total_bytes':196}
    status.write_text(json.dumps({**value, 'work_stage': originals['stage']}))
    path.write_text(json.dumps(originals))
    next_stage, = ops.finmind_history_handoff_tasks(tmp_path)
    assert next_stage['phase'] == 'verifying_finmind_D_originals'
    assert next_stage['generation'] != first['generation']
    assert next_stage['completed_bytes'] == 43 and next_stage['total_items'] == 70
    assert next_stage['metrics']['finmind_history_C_reclaimed'] == 0
    packed = {**originals,'total_objects':7,'verified_objects':2,
              'total_object_bytes':190,'verified_object_bytes':18}
    path.write_text(json.dumps(packed))
    pack_readback, = ops.finmind_history_handoff_tasks(tmp_path)
    assert pack_readback['phase'] == 'verifying_finmind_D_objects'
    assert (pack_readback['completed_items'],pack_readback['total_items'],pack_readback['completed_bytes']) == (2,7,18)
    object_read = {**event,'stage':'verify-cold-objects','completed_items':3,
                   'total_items':7,'completed_bytes':69,'total_bytes':190}
    status.write_text(json.dumps({**value,'work_stage':object_read['stage']}))
    path.write_text(json.dumps(object_read))
    progressed, = ops.finmind_history_handoff_tasks(tmp_path)
    assert progressed['generation'] == pack_readback['generation']
    assert progressed['completed_bytes'] == 69
    status.write_text(json.dumps({**value,'work_stage':originals['stage']}))

    for mismatch in ({'snapshot_id':'another-release'}, {'updated_at_utc':ops.iso(NOW-60)},
                     {'acceptance':True}, {'stage':'load-packed-inventory'}):
        path.write_text(json.dumps({**originals, **mismatch}))
        fallback, = ops.finmind_history_handoff_tasks(tmp_path)
        assert fallback['phase'] == 'verifying_D_history'
        assert fallback['completed_items'] is None and fallback['total_items'] is None


def test_finmind_D_pack_eta_uses_bytes_across_uneven_pack_sizes():
    def row(t, size, count):
        return ops.task('finmind_history_handoff','finmind',observed=t,state='running',
            generation='fixed',phase='verifying_finmind_D_objects',
            done_bytes=size,total_bytes=1000,done_items=count,total_items=150)

    _, previous = ops.estimate(row(NOW-60,100,1),{},now=NOW-60)
    eta, _ = ops.estimate(row(NOW,400,2),previous,now=NOW)
    assert eta['unit'] == 'bytes'
    assert eta['completion_at_utc'] == ops.iso(NOW + 120)


def test_finmind_E_retirement_does_not_complete_the_C_reader_cutover(tmp_path):
    from stockagent.data_sync.finmind_history_reader import STATE

    migration = tmp_path/'migration'
    history = migration/STATE
    staging = migration/'finmind-c-readonly-us-minute-e-20261120-v1'
    history.mkdir(parents=True)
    staging.mkdir()
    fixed = {'snapshot_id': 'fixed', 'manifest_sha256': 'a'*64}
    (history/'progress.json').write_text(json.dumps(
        {**fixed, 'contract': STATE, 'phase': 'waiting_reader_cutover', 'observed_at_epoch': NOW-7200,
         'source_files_reclaimed': 0}))
    (staging/'redundant-E-retirement.json').write_text(json.dumps(
        {**fixed, 'contract': 'stockagent.finmind_redundant_workspace_retirement.v1',
         'state': 'completed_with_retained', 'source_files_deleted': 0, 'observed_at_epoch': NOW,
         'reclaimed_allocated_bytes': 4096, 'unmatched': 1,
         'scope': 'receipts', 'scopes': {'receipts': {'shards_checked': 1, 'shards_total': 1}}}))
    rows = ops.finmind_history_handoff_tasks(tmp_path)
    for row in rows:
        row['checked_at_utc'] = ops.iso(NOW)
    status = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW), 'tasks': rows}, now=NOW)
    by_kind = {row['kind']: row for row in status['tasks']}
    assert by_kind['finmind_workspace_reclaim']['metrics']['finmind_history_E_reclaimed_copy_bytes'] == 4096
    assert by_kind['finmind_workspace_reclaim']['scope']
    assert by_kind['finmind_history_handoff']['state'] == 'waiting'
    assert not by_kind['finmind_history_handoff']['complete_evidence']


def test_checked_fixed_reader_dependency_keeps_its_original_clock_and_never_borrows_publication_eta():
    reason = 'finmind_history_deployed_catalog_handoff'
    item = ops.task('finmind_history_handoff', 'history', state='waiting', phase='waiting_reader_cutover',
                    observed=NOW-20*86400, reason=reason)
    item['checked_at_utc'] = ops.iso(NOW)
    item['eta'], _ = ops.estimate(item, {}, now=NOW)
    assert (item['eta']['state'], item['eta']['reason']) == ('unknown', reason)
    record = {'contract':ops.CONTRACT, 'observed_at_utc':ops.iso(NOW), 'tasks':[item]}
    out, = ops.public_status(record, now=NOW)['tasks']
    assert out['eta']['reason'] == reason and out['eta']['completion_at_utc'] is None
    assert out['observed_at_utc'] == ops.iso(NOW-20*86400) and not out['complete_evidence']
    expired, = ops.public_status(record, now=NOW+2*ops.STALE_SECONDS)['tasks']
    assert expired['eta']['state'] == 'stale'


def test_finmind_remounted_index_progress_does_not_validate_the_reader_cutover(tmp_path):
    from stockagent.data_sync.finmind_history_reader import MOUNT_PROOF, STATE

    history = tmp_path / 'migration' / STATE
    history.mkdir(parents=True)
    fixed = {'snapshot_id': 'fixed', 'manifest_sha256': 'a'*64}
    (history / 'progress.json').write_text(json.dumps({**fixed, 'contract': STATE,
        'phase': 'waiting_reader_cutover', 'observed_at_epoch': NOW-60}))
    (history / 'reader-index-recovery.json').write_text(json.dumps({**fixed,
        'contract': MOUNT_PROOF+'.progress', 'state': 'running', 'observed_at_epoch': NOW,
        'files_completed': 48, 'files_total': 100, 'completed_bytes': 128, 'total_bytes': 1024}))
    row, = ops.finmind_history_handoff_tasks(tmp_path)
    assert row['phase'] == 'reauthenticating_D_history_index'
    assert row['state'] == 'running' and row['complete_evidence'] is False
    assert (row['completed_items'], row['total_items']) == (48, 100)
    assert (row['completed_bytes'], row['total_bytes']) == (128, 1024)

    (history/'reader-index-recovery.json').unlink()
    path = history/'scope-comparison-progress.json'
    for status, expected in [('running', 'running'), ('different', 'blocked')]:
        path.write_text(json.dumps({'contract':STATE+'.full_head_scope.v1', 'state':status,
            'anchor':fixed['manifest_sha256'],'head':'b'*64,'observed_at_epoch':NOW,
            'files_completed':55,'files_total':120}))
        row, = ops.finmind_history_handoff_tasks(tmp_path)
        assert row['state']==expected and not row['complete_evidence']
        assert (row['completed_items'],row['total_items'])==(55,120)


def test_drive_history_displays_actual_progress_retry_and_keeps_private_controls_local(tmp_path):
    (tmp_path/'jobs').mkdir()
    base = 'stockagent.drive_migration_spool.v1'
    (tmp_path/'status.json').write_text(json.dumps({'contract':base+'.status','stage':'uploading',
        'observed_at_epoch':NOW, 'remote':'private-drive:folder'}))
    job = {'contract':base+'.job','phase':'uploading','dataset':'tw-microstructure-train',
        'observed_at_epoch':NOW,'started_at_epoch':NOW-20,'completed_bytes':400,'total_bytes':1000,
        'releases':3,'remote':'private-drive:folder'}
    job_path = tmp_path/'jobs'/('a'*64+'.json')
    job_path.write_text(json.dumps(job))
    rows = ops.drive_history_tasks(tmp_path)
    assert len(rows) == 2
    rows[1]['eta'], _ = ops.estimate(rows[1],{},now=NOW)
    public = ops.public_status({'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW),'tasks':rows},now=NOW)
    visible = next(row for row in public['tasks'] if row['kind']=='drive_history_job')
    assert visible['eta']['remaining_seconds'] == 30
    assert visible['metrics']['drive_job_versions'] == 3
    assert 'private-drive' not in json.dumps(public)
    job_path.write_text(json.dumps({**job,'phase':'waiting','reason':'drive_D_owner_busy',
                                    'next_retry_at_epoch':NOW+60}))
    blocked = ops.drive_history_tasks(tmp_path)[1]
    blocked['eta'], _ = ops.estimate(blocked,{},now=NOW)
    assert blocked['eta']['completion_at_utc'] is None
    assert blocked['reason'] == 'drive_D_owner_busy'
    reconciled = {**job,'phase':'previously_retired','disposition_sha256':'d'*64,'additional_D_bytes_reclaimed':0,
                  'completed_items':3,'total_items':3}
    job_path.write_text(json.dumps(reconciled))
    row = ops.drive_history_tasks(tmp_path)[1]
    assert row['state']=='completed' and row['complete_evidence']
    job_path.write_text(json.dumps({**reconciled,'additional_D_bytes_reclaimed':400}))
    assert len(ops.drive_history_tasks(tmp_path))==1


def test_drive_history_projects_fixed_review_counts_and_provider_retry(tmp_path):
    contract = 'stockagent.drive_migration_spool.v1'
    (tmp_path/'status.json').write_text(json.dumps({'contract':contract+'.status','stage':'waiting_retry',
        'observed_at_epoch':NOW,'next_retry_at_epoch':NOW+60,'parked_releases':7}))
    (tmp_path/'cold-handoff-discovery.json').write_text(json.dumps({
        'review':{'count':48,'parked':7,'pinned':6,'referenced_by_other_versions':24,
                  'awaiting_original_verification':11},
        'reviewed_releases':[{'snapshot_id':'private-fixed-release-identity'}]}))
    rows = ops.drive_history_tasks(tmp_path)
    public = ops.public_status({'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW),'tasks':rows},now=NOW)
    overview = public['tasks'][0]
    assert overview['metrics']['drive_review_count'] == 48
    assert overview['metrics']['drive_review_retained'] == 30
    assert overview['metrics']['drive_review_verification_pending'] == 11
    assert overview['next_attempt_at_utc'] == ops.iso(NOW+60)
    assert overview['eta']['completion_at_utc'] is None
    assert 'private-fixed-release-identity' not in json.dumps(public)

    (tmp_path/'status.json').write_text(json.dumps({'contract':contract+'.status','stage':'holding_D_history',
        'observed_at_epoch':NOW,'parked_releases':8}))
    (tmp_path/'cold-handoff-discovery.json').write_text(json.dumps({
        'review':{'count':48,'parked':8,'pinned':23,'referenced_by_other_versions':17}}))
    overview = ops.drive_history_tasks(tmp_path)[0]
    assert overview['state'] == 'completed' and overview['complete_evidence'] is True


def test_drive_direct_projects_verified_progress_and_exact_rate_limit(tmp_path):
    path = tmp_path/'direct-packs/status.json'
    status = {'contract':'stockagent.drive_direct_packs.v1.status','stage':'uploading',
        'observed_at_epoch':NOW,'total_bytes':1000,'verified_bytes':300,'active_bytes':100,
        'latest_total':2,'latest_completed':1,'history_total':40,'history_completed':1,'history_retired':10,
        'history_deduplicated_bytes':800,'remote':'private-drive:do-not-publish'}
    save(path, status)
    visible = view(*ops.drive_direct_tasks(tmp_path))['tasks'][0]
    assert visible['progress']['percent'] == 40
    assert visible['metrics']['drive_direct_verified_bytes'] == 300
    assert visible['metrics']['drive_direct_history_retired'] == 10
    assert 'private-drive' not in json.dumps(visible)
    before, = ops.drive_direct_tasks(tmp_path)
    _, sample = ops.estimate(before, {}, now=NOW)
    save(path, {**status,'observed_at_epoch':NOW+60,'active_bytes':200})
    after, = ops.drive_direct_tasks(tmp_path)
    eta, _ = ops.estimate(after, sample, now=NOW+60)
    assert eta['state'] == 'sampling' and eta['completion_at_utc'] is None
    for count in range(1,4):
        save(path, {**status, 'observed_at_epoch':NOW+60*count, 'active_bytes':100+100*count})
        observed, = ops.drive_direct_tasks(tmp_path)
        eta, sample = ops.estimate(observed, sample, now=NOW+60*count)
    assert eta['state'] == 'estimated'
    save(path, {**status, 'observed_at_epoch':NOW+240, 'active_bytes':500,
                'drive_generation':'dedicated-private-generation'})
    switched, = ops.drive_direct_tasks(tmp_path)
    provisional, _ = ops.estimate(switched, sample, now=NOW+240)
    assert switched['completed_bytes'] == 800
    assert provisional['state'] == 'sampling' and provisional['completion_at_utc'] is None
    assert 'dedicated-private-generation' not in json.dumps(view(switched))
    save(path, {**status,'stage':'waiting','reason':'drive_provider_limit',
        'provider_detail':'Drive API project request limit reached','next_retry_at_epoch':NOW+60})
    visible = view(*ops.drive_direct_tasks(tmp_path))['tasks'][0]
    assert visible['reason_code'] == 'drive_project_request_limit'
    assert visible['progress']['percent'] == 30 and visible['eta']['completion_at_utc'] is None
    assert visible['next_attempt_at_utc'] == ops.iso(NOW+60)


def test_drive_version_eta_survives_an_unrelated_queue_census(tmp_path):
    path = tmp_path/'direct-packs/status.json'
    identity = 'a'*64
    status = {'contract':'stockagent.drive_direct_packs.v1.status','stage':'uploading',
        'observed_at_epoch':NOW,'total_bytes':1000,'verified_bytes':300,'active_bytes':100,
        'generation':'first-queue','active_release':{'dataset':'tw-index-futures',
            'manifest_sha256':identity,'total_bytes':600,'verified_bytes':100}}
    save(path, status)
    aggregate, version = ops.drive_direct_tasks(tmp_path)
    assert aggregate['total_bytes'] == 1000
    assert version['subject'] == 'tw-index-futures' and version['completed_bytes'] == 200
    _, saved = ops.estimate(version, {}, now=NOW)

    status.update(generation='another-queue', observed_at_epoch=NOW+60, active_bytes=200)
    save(path, status)
    _, version = ops.drive_direct_tasks(tmp_path)
    eta, saved = ops.estimate(version, saved, now=NOW+60)
    assert eta['state'] == 'estimated' and eta['remaining_seconds'] == 180
    public = view(version)['tasks'][0]
    assert public['kind'] == 'drive_direct_version' and identity not in json.dumps(public)

    status['active_release']['manifest_sha256'] = 'b'*64
    status['observed_at_epoch'] = NOW+120
    save(path, status)
    _, replacement = ops.drive_direct_tasks(tmp_path)
    eta, _ = ops.estimate(replacement, saved, now=NOW+120)
    assert eta['state'] == 'sampling'


def test_catalog_seal_publication_has_exact_attempt_and_its_own_reclaim_receipt(tmp_path):
    operation = tmp_path/'operations'/('a'*20)
    save(tmp_path/'current.json', {'operation_directory':str(operation)})
    save(operation/'progress.json', {'contract':'all_catalog_incremental_migration_v1', 'source_count':1,
        'datasets':{'local-bybit':{'state':'waiting_retry','attempt_id':'current'}}})
    status = operation/'sealed-installs/local-bybit.json'
    evidence = {'contract':'stockagent.catalog_sealed_pack_install.v1','state':'installed',
        'observed_at_epoch':NOW,'completed_bytes':100,'total_bytes':100,'independently_verified_D':True,
        'E_reclaimed_bytes':128,'unbound_pack_count':2,'unbound_pack_bytes':256}
    save(status, {**evidence,'attempt_id':'previous'})
    assert all(row['kind'] != 'migration_sealed_install' for row in ops.migration_tasks(tmp_path,now=NOW))
    save(status, {**evidence,'attempt_id':'current'})
    row = next(row for row in ops.migration_tasks(tmp_path,now=NOW) if row['kind']=='migration_sealed_install')
    visible = view(row)['tasks'][0]
    assert visible['complete_evidence'] and visible['subject']=='local-bybit'
    assert visible['metrics']['catalog_seal_E_reclaimed_bytes']==128
    assert visible['metrics']['catalog_seal_unbound_packs']==2


@pytest.mark.parametrize(('receipt_attempt','expected_reason','error'), [
    ('a'*32, 'sealed_io_resume','OSError'), ('b'*32, 'sealed_io_retry','OSError'),
    ('a'*32, 'sealed_io_resume','PackedPublicationBusy')])
def test_interrupted_copy_requires_the_same_attempt_for_public_resume(tmp_path, receipt_attempt, expected_reason, error):
    name = 'local-bybit'
    operation = tmp_path/'operations'/('a'*20)
    attempt, digest = 'a'*32, 'd'*64
    save(tmp_path/'current.json', {'operation_directory':str(operation)})
    save(operation/'progress.json', {'contract':'all_catalog_incremental_migration_v1', 'source_count':1,
        'datasets':{name:{'state':'waiting_retry','domain':'host_private','attempt_id':attempt,
                          'error_type':error,'error':'[Errno 12] Cannot allocate memory' if error=='OSError' else
                          'publication owner busy: cold-install-write-owner.lock', **({'pending_D_object_sha256':digest,
                              'pending_D_object_bytes':100} if error=='PackedPublicationBusy' else {})}}})
    save(operation/'publication'/(name+'.json'), {'stage':'installing_sealed_source_batch',
        'attempt_id':attempt,'dataset':name,'acceptance':False,'batch_D_generation':digest,
        'batch_D_encoded_bytes':100,'completed_bytes':100,'total_bytes':100})
    save(operation/'sealed-installs'/(name+'.json'), {'contract':'stockagent.catalog_sealed_pack_install.v1',
        'attempt_id':receipt_attempt,'dataset':name,'independently_verified_D':True,'state':'installed',
        'encoded_sha256':digest,'bytes':100,'observed_at_epoch':NOW})
    row = next(row for row in ops.migration_tasks(tmp_path, now=NOW) if row['kind']=='migration_dependency')
    assert row['state']=='waiting' and row['reason']==expected_reason
    public, = view(row)['tasks']
    assert public['reason'] == ops.REASONS[expected_reason] and not public['complete_evidence']


def test_catalog_seal_shows_manifest_reconstruction_for_enrolled_sources(tmp_path):
    dataset = 'local-tw-index-derivatives-ticks'
    operation = tmp_path/'operations'/('a'*20)
    save(tmp_path/'current.json', {'operation_directory':str(operation)})
    save(operation/'progress.json', {'contract':'all_catalog_incremental_migration_v1', 'source_count':1,
        'datasets':{dataset:{'state':'waiting_retry','attempt_id':'current'}}})
    identity = 'b'*64
    status = operation/'sealed-installs'/(dataset+'.json')
    evidence = {'contract':'stockagent.catalog_sealed_pack_install.v1', 'attempt_id':'current',
        'observed_at_epoch':NOW, 'completed_bytes':0, 'total_bytes':1000, 'expected_encoded_sha256':identity}
    save(status, {**evidence, 'state':'reconstructing'})
    row = next(row for row in ops.migration_tasks(tmp_path,now=NOW) if row['kind']=='migration_sealed_install')
    visible = view(row)['tasks'][0]
    assert visible['subject'] == dataset and visible['phase'] == 'catalog_seal_reconstructing'
    assert row['completed_bytes'] is None and visible['eta']['completion_at_utc'] is None
    assert identity not in json.dumps(visible)

    save(status, {**evidence, 'state':'waiting', 'reason':'physical_capacity',
                  'D_available_bytes':1024, 'D_reserve_bytes':512})
    row = next(row for row in ops.migration_tasks(tmp_path,now=NOW) if row['kind']=='migration_sealed_install')
    visible = view(row)['tasks'][0]
    assert row['reason'] == 'physical_capacity' and visible['reason'] == ops.REASONS['physical_capacity']
    assert visible['metrics']['source_free_bytes'] == 1024 and visible['metrics']['source_reserve_bytes'] == 512


def test_drive_oauth_projection_shows_authorization_without_exposing_local_login(tmp_path):
    path = tmp_path/'oauth-dedicated/status.json'
    status = {'contract':'stockagent.drive_oauth_cutover.v1.status','observed_at_epoch':NOW,
              'login_url':'secret-loopback-state','client_id':'private-project-identifier'}
    save(path,{**status,'stage':'waiting_login'})
    visible = view(*ops.drive_oauth_tasks(tmp_path))['tasks'][0]
    assert visible['phase']=='drive_oauth_login' and not visible['complete_evidence']
    assert 'secret-loopback-state' not in json.dumps(visible)
    save(path,{**status,'stage':'active','verified_objects':16,'verified_indexes':5})
    visible = view(*ops.drive_oauth_tasks(tmp_path))['tasks'][0]
    assert visible['complete_evidence'] and visible['metrics']['drive_oauth_verified_indexes']==5
    save(path,{**status,'stage':'active_quota_project','verified_objects':16,'verified_indexes':5})
    visible = view(*ops.drive_oauth_tasks(tmp_path))['tasks'][0]
    assert visible['phase']=='drive_quota_project_active' and visible['complete_evidence']
    assert 'private-project-identifier' not in json.dumps(visible)


def test_finished_taifex_refresh_uses_matching_nested_recovery_not_prior_wave(tmp_path):
    name = 'local-taifex-public-history'
    operation = tmp_path/'operations'/('a'*20)
    manifest, prior = 'b'*64, 'c'*64
    previous = operation/'freshness-history'/name/(prior+'.json')
    receipt = previous.with_suffix('')/'recovery'/(name+'.json')
    save(previous, {})
    save(tmp_path/'current.json', {'operation_directory':str(operation)})
    save(operation/'progress.json', {'contract':'all_catalog_incremental_migration_v1', 'source_count':1,
        'datasets':{name:{'state':'verified','snapshot_id':'next','manifest_sha256':manifest,
            'verified_at_utc':ops.iso(NOW), 'freshness_refresh':{
                'contract':'stockagent.whole_root_refresh.v1','previous_receipt':str(previous)},
            'owned_scratch_retirement':{'contract':'owned_migration_scratch_retirement_v1',
                'dataset':name,'state':'retired','allocated_bytes_reclaimed':512}}}})
    proof = {'dataset':name,'snapshot_id':'next','manifest_sha256':manifest,
        'full_original_file_reconstruction_verified':True,
        'independently_reconstructed_files':123,'independently_reconstructed_bytes':456}
    save(operation/'recovery'/(name+'.json'), {**proof,'snapshot_id':'previous','manifest_sha256':prior})
    assert not any(row.get('subject')==name for row in ops.migration_tasks(tmp_path,now=NOW))
    save(receipt, proof)
    row = next(row for row in ops.migration_tasks(tmp_path,now=NOW) if row.get('subject')==name)
    assert row['complete_evidence'] and row['phase']=='source_wave_completed'
    assert row['completed_items']==123 and row['completed_bytes']==456


@pytest.mark.parametrize('phase',['censusing_source','discovering_sqlite_states'])
def test_source_census_reports_measured_rate_without_a_completion_date(phase):
    if phase=='discovering_sqlite_states':
        assert ops.publication_counters({'stage':phase,'files_completed':0,'files_examined':700})=={'done_items':700}
    row = ops.task('migration_publication', 'census', state='running', phase=phase,
                   generation='fixed-attempt', observed=NOW-60, done_items=100)
    _, history = ops.estimate(row, {}, now=NOW-60)
    row.update(observed_at_utc=ops.iso(NOW), completed_items=700)
    row['eta'], _ = ops.estimate(row, history, now=NOW)
    visible = ops.public_status({'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW),
                                 'tasks':[row]},now=NOW)['tasks'][0]
    assert visible['eta']['rate_per_second'] == 10
    assert visible['eta']['completion_at_utc'] is None
    assert visible['progress']['percent'] is None
    row['generation'] = 'next-attempt'
    eta, _ = ops.estimate(row, history, now=NOW)
    assert eta['rate_per_second'] is None


@pytest.mark.parametrize('damage', [None, 'old_attempt', 'changed_scope', 'bad_count', 'outgrew_estimate'])
@pytest.mark.parametrize('retry', [False, True])
def test_finmind_census_time_keeps_actual_total_unknown(tmp_path, damage, retry):
    from stockagent.data_sync.finmind_history_reader import SCOPES
    operation = tmp_path/'operations'/('a'*20)
    attempt = 'c'*32
    prior_attempt = 'd'*32
    source = '/root/stockAgent/data_finmind'
    turn = 'e'*64
    save(tmp_path/'current.json', {'operation_directory':str(operation)})
    save(operation/'progress.json', {'contract':'all_catalog_incremental_migration_v1',
        'runtime_owner':{'active_dataset':'finmind-free'}, 'datasets':{'finmind-free':{
            'state':'processing','attempt_id':attempt,'attempts':25,'source':source,
            'reader_publication_turn_sha256':turn,'last_failure':{'attempt_id':prior_attempt}}}})
    if retry and damage!='old_attempt':
        save(operation/'attempts'/'finmind-free'/(prior_attempt+'.json'), {
            'state':'waiting_retry','attempt_id':prior_attempt,'attempts':24,'source':source,
            'reader_publication_turn_sha256':'f'*64 if damage=='changed_scope' else turn})
    save(operation/'publication/finmind-free.census-reference.json', {
        'contract':'stockagent.finmind_physical_census_estimate.v1', 'dataset':'finmind-free',
        'attempt_id':prior_attempt if retry or damage in {'old_attempt','changed_scope'} else attempt,
        'scopes':list(SCOPES),'anchor_sha256':'a'*64,'checkpoint_sha256':'b'*64,
        'previous_files':1800,'excluded_files_by_scope':dict.fromkeys(SCOPES,200),
        'estimated_files':1300 if damage=='bad_count' else 1200,'acceptance':False})
    def observed(t, count):
        save(operation/'publication/finmind-free.json', {'stage':'censusing_source','observed_at_utc':ops.iso(t),
            'attempt_id':attempt,'files_completed':count,'files_total':None})
        return next(r for r in ops.migration_tasks(tmp_path, now=t) if r['kind']=='migration_publication')
    _, history = ops.estimate(observed(NOW-60,100), {}, now=NOW-60)
    row = observed(NOW, 1201 if damage=='outgrew_estimate' else 700)
    row['eta'], _ = ops.estimate(row, history, now=NOW)
    shown = ops.public_status({'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW),'tasks':[row]},now=NOW)['tasks'][0]
    assert shown['progress']['total_items'] is None and shown['progress']['percent'] is None
    assert shown['metrics']['attempt_number'] == 25
    assert not shown['complete_evidence']
    if damage:
        assert shown['eta']['completion_at_utc'] is None
    else:
        assert shown['eta']['scope'] == 'finmind_source_census_estimate'
        assert shown['eta']['remaining_seconds'] == 50 and shown['eta']['rate_per_second'] == 10


def test_E_archive_finish_estimate_requires_funded_D_capacity():
    GiB = 1024**3
    row = ops.task('archive_workspace_reclaim', 'workspace', state='running',
        phase='archive_return_verify', observed=NOW, generation='fixed',
        done_bytes=2*GiB,total_bytes=34*GiB,
        metrics={'archive_headroom_available_bytes':64*GiB, 'archive_headroom_required_bytes':96*GiB,
                 'archive_return_pack_bytes':4*GiB})
    ops._apply_archive_return_capacity([row], {'state':'measured', 'observed_at_epoch':NOW,
                                               'available_bytes':56*GiB}, now=NOW)
    assert row['metrics']['archive_return_D_writable_bytes'] == 24*GiB
    assert row['metrics']['archive_return_D_shortfall_bytes'] == 4*GiB
    eta, _ = ops.estimate(row, {}, now=NOW)
    assert eta['state'] == 'unknown' and eta['completion_at_utc'] is None
    assert eta['reason'] == 'archive_return_D_capacity'
    row.update(state='waiting', phase='archive_return_wait', reason='archive_return_D_capacity', eta=eta)
    visible = ops.public_status({'contract':ops.CONTRACT, 'observed_at_utc':ops.iso(NOW),
                                 'tasks':[row]}, now=NOW)['tasks'][0]
    assert visible['eta']['reason'] == 'archive_return_D_capacity'
    assert visible['eta']['completion_at_utc'] is None
    row['phase'] = 'archive_return_verify'
    ops._apply_archive_return_capacity([row], {'state':'measured','observed_at_epoch':NOW,
                                               'available_bytes':60*GiB}, now=NOW)
    assert row['metrics']['archive_return_D_shortfall_bytes'] == 0


def test_D_residency_keeps_the_archive_backlog_after_E_reaches_its_free_target():
    gib = 1024**3
    row = ops.task('archive_workspace_reclaim', 'D-residency', state='waiting',
                   phase='archive_return_wait', observed=NOW, generation='fixed',
                   done_items=2, total_items=12, done_bytes=10*gib, total_bytes=110*gib,
                   metrics={'archive_headroom_available_bytes':115*gib, 'archive_headroom_required_bytes':96*gib,
                            'archive_remaining_bytes':100*gib})
    ops._apply_archive_return_capacity([row], {'state':'measured','observed_at_epoch':NOW,
                                               'available_bytes':51*gib}, now=NOW)
    assert row['metrics']['archive_return_D_shortfall_bytes'] == 81*gib
    row['eta'],_ = ops.estimate(row,{},now=NOW)
    public, = ops.public_status({'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW),
                                 'tasks':[row]}, now=NOW)['tasks']
    assert public['metrics']['archive_remaining_bytes'] == 100*gib
    assert public['progress']['total_items']-public['progress']['completed_items'] == 10


@pytest.fixture(autouse=True)
def isolate_runtime_window_policy(tmp_path,monkeypatch):
    from scripts import run_bounded_storage_maintenance as bounded
    monkeypatch.setattr(bounded,'WINDOW_OVERRIDE',tmp_path/'no-user-window-override.json')


@pytest.mark.parametrize('state,done', [('running', 1), ('waiting', 1), ('checking', 2)])
def test_ordinary_generation_recheck_does_not_inherit_old_full_progress(tmp_path, state, done):
    settings = {'dataset_version_lifecycle': {
        'ordinary_history_retention': 'current-and-research-pins',
        'ordinary_history_migration_catchup': True,
        'daily_merge_window': {'timezone': 'Asia/Taipei', 'start_hour': 3, 'end_hour': 7}}}
    (tmp_path/'configs').mkdir()
    (tmp_path/'configs/columnar_storage.json').write_text(json.dumps(settings))
    owner = tmp_path/'owner'; owner.mkdir()
    original = {'contract': 'stockagent.ordinary_archive_cycle.v1', 'state': state,
        'observed_at_epoch': NOW, 'day': 'migration-catchup',
        'owners': [{'authority': 'private', 'dataset': 'local-openbb'},
                   {'authority': 'public', 'dataset': 'tw-public'}],
        'current': {'authority': 'private', 'dataset': 'local-openbb'},
        'completed': {'private/local-openbb': {'state': 'no_unpinned_history'},
                      'public/tw-public': {'state': 'no_unpinned_history'}},
        'totals': {'versions_removed': 7}}
    path = owner/'status.json'; path.write_text(json.dumps(original)); before = path.read_bytes()
    row, = ops.ordinary_archive_tasks(tmp_path, owner, now=NOW)
    assert row['completed_items'] == done and row['total_items'] == 2
    assert not row['complete_evidence'] and row['metrics']['ordinary_history_versions_removed'] == 7
    assert path.read_bytes() == before


def test_ordinary_reconciliation_preserves_prior_clock_and_reports_zero_new_reclamation(tmp_path):
    proof = {'contract': 'stockagent.prior_ordinary_retirement.v1', 'dataset': 'yahoo-market',
        'old_manifest_sha256': 'a'*64, 'completed_at_epoch': NOW-3600,
        'completion_scope': 'exact_old_manifest_only', 'new_deletions': False,
        'journal_path': '/private/original-owner/control.json'}
    save(tmp_path/'migration/source-local-exact-repack/retirement-queue-status.json', {
        'contract': 'stockagent.source_local_repack_queue.v1.retirement-status', 'observed_at_epoch': NOW,
        'entries': [{'dataset': 'yahoo-market', 'old_manifest_sha256': 'a'*64, 'mode': 'direct',
                     'state': 'completed', 'deleted_bytes': 0, 'deleted_objects': 0,
                     'estimated_reclaimed_bytes': 0, 'prior_ordinary_retirement': proof}]})
    row, = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    assert row['phase'] == 'source_repack_retirement_reconciled' and row['complete_evidence']
    assert row['observed_at_utc'] == ops.iso(NOW-3600)
    row['checked_at_utc'] = ops.iso(NOW)
    public = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW),
                                'tasks': [row]}, now=NOW)
    actual, = public['tasks']
    assert actual['state'] == 'completed' and actual['eta']['state'] == 'completed'
    assert '未新增刪除' in actual['phase_label']
    assert actual['metrics']['estimated_reclaimed_allocated_bytes'] == 0
    assert '/private/' not in json.dumps(public)


def test_only_current_version_observation_has_its_own_zero_reclaim_phase(tmp_path):
    path=tmp_path/'migration/source-local-exact-repack/retirement-queue-status.json'
    path.parent.mkdir(parents=True)
    row={'state':'completed','dataset':'yahoo-market','mode':'history','old_manifest_sha256':'a'*64,
         'reason':'no_unpinned_history','completed_direct_plan':'b'*64,
         'deleted_bytes':0,'deleted_objects':0,'estimated_reclaimed_bytes':0}
    path.write_text(json.dumps({'contract':'stockagent.source_local_repack_queue.v1.retirement-status',
                               'observed_at_epoch':NOW,'entries':[row]}))
    item,=ops.source_repack_retirement_tasks(tmp_path,workspace_checked=True)
    assert item['phase']=='source_repack_current_head_only' and item['complete_evidence']


def test_offline_replay_status_reports_phase_without_private_paths(tmp_path):
    from scripts.run_offline_replay_pair_migration import CONTRACT
    name = 'offline-replay-multibasis22'
    path = tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json'
    save(path, {'contract': CONTRACT, 'dataset': name, 'state': 'running', 'observed_at_epoch': NOW,
                'source': '/private/path', 'source_identity': 'a'*64, 'files': 10, 'logical_bytes': 1000,
                'progress': {'stage': 'streaming_source_into_E_packs', 'files_completed': 4,
                             'logical_bytes_processed': 200}})
    first, second, *_others = ops.offline_replay_pair_tasks(tmp_path, workspace_checked=True)
    assert (first['state'], first['phase'], first['completed_bytes'], first['total_bytes']) == (
        'running', 'offline_replay_pack', 200, 1000)
    assert second['state'] == 'waiting' and not first['complete_evidence']
    first['checked_at_utc'] = second['checked_at_utc'] = ops.iso(NOW)
    public = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW),
                                'tasks': [first, second]}, now=NOW)
    assert len(public['tasks']) == 2 and '當沖多基底 22 舊回放' in public['tasks'][0]['label']
    assert '/private/path' not in json.dumps(public, ensure_ascii=False)
    assert public['tasks'][1]['eta']['reason'] == 'staging_queued'


def test_offline_capacity_reports_measured_shortfall_without_claiming_an_eta(tmp_path):
    from scripts.run_offline_replay_pair_migration import CONTRACT
    name='offline-replay-multibasis22'
    path=tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json'
    save(path,{'contract':CONTRACT,'dataset':name,'state':'waiting_retry','observed_at_epoch':NOW,
        'error':'completed-forward capacity deferred: filesystem_headroom_exhausted',
        'capacity_deferred':{'reason':'filesystem_headroom_exhausted','available_bytes':100,
            'reserved_and_requested_growth_bytes':150,'minimum_free_bytes':32}})
    first,*_=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert first['reason']=='offline_replay_capacity'
    assert first['metrics']['candidate_E_shortfall_bytes']==82
    public=ops.public_status({'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW),
        'tasks':[first]},now=NOW)
    assert public['tasks'][0]['metrics']['candidate_E_required_bytes']==182
    assert not public['tasks'][0]['eta'].get('completion_at_utc')


def test_public_offline_projection_uses_one_enrollment_snapshot_for_all_labels(monkeypatch):
    from stockagent.data_sync import offline_replay_policy as replay
    from stockagent.data_sync import working_set_policy as policy

    futures_name = policy.futures_dataset('reviewed-research')
    rows = {
        'offline-workset-finlab-sdk': {'source': '/root/finlab_db', 'root_inode': 1, 'marker_sha256': 'a'*64},
        futures_name: {'source': str(policy.FUTURES_ROOT/'reviewed-research'),
                       'root_inode': 2, 'marker_sha256': 'b'*64},
    }
    reads = []

    def enrollments():
        reads.append(True)
        return rows

    monkeypatch.setattr(policy, 'enrollments', enrollments)
    monkeypatch.setattr(policy, 'scope', lambda *_: pytest.fail('public labels must not reopen each root'))
    monkeypatch.setattr(replay, 'ENROLLED', {})
    monkeypatch.setattr(replay, 'SINGLE_SOURCES', {})
    monkeypatch.setattr(replay, 'SOURCE_OVERRIDES', {})
    monkeypatch.setattr(ops, 'SUBJECTS', dict(ops.SUBJECTS))
    tasks = [{**ops.task('offline_replay_pair', name, state='waiting', observed=NOW),
              'subject': name} for name in rows]
    projection = {'contract': 'stockagent.offline_replay_projection.v1',
                  'observed_at_utc': ops.iso(NOW), 'tasks': tasks}
    projection['identity_sha256'] = hashlib.sha256(json.dumps(
        projection, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()).hexdigest()
    public = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW),
                               'tasks': [], 'offline_replay_projection': projection}, now=NOW)
    assert len(reads) == 1
    assert {row['subject'] for row in public['tasks']} == set(rows)
    assert ops.SUBJECTS['offline-workset-finlab-sdk'] == 'FinLab SDK 快取'
    assert ops.SUBJECTS[futures_name] == '期貨研究 · reviewed-research'


@pytest.fixture
def sdk_workset(monkeypatch):
    from stockagent.data_sync import offline_replay_policy as worker, working_set_policy

    name = worker.SDK_DATASET
    rows = {name: {"source": str(working_set_policy.SCOPES[name]), "root_inode": 1,
                   "marker_sha256": "a" * 64}}
    monkeypatch.setattr(working_set_policy, "enrollments", lambda: rows)
    for key in ("ENROLLED", "SINGLE_SOURCES", "SOURCE_OVERRIDES"):
        monkeypatch.setattr(worker, key, {})
    monkeypatch.setattr(ops, "SUBJECTS", dict(ops.SUBJECTS))
    return name


def test_offline_capacity_preserves_queued_retry_and_remaining_copy_count(tmp_path, sdk_workset):
    from scripts.run_offline_replay_pair_migration import CONTRACT
    name = sdk_workset
    save(tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json', {
        'contract':CONTRACT,'dataset':name,'state':'waiting_retry','observed_at_epoch':NOW,
        'error':'completed-forward capacity deferred: filesystem_headroom_exhausted',
        'next_retry_at_epoch':NOW+60,'copy_capacity':{'remaining_files':4928195},
        'capacity_deferred':{'reason':'filesystem_headroom_exhausted','available_bytes':100,
            'reserved_and_requested_growth_bytes':150,'minimum_free_bytes':32}})
    row=next(row for row in ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
             if row.get('subject')==name and row['kind']=='offline_replay_pair')
    assert row['next_attempt_at_utc']==ops.iso(NOW+60)
    assert row['metrics']['candidate_copy_remaining_files']==4928195
    assert row['completed_items'] is None and not row['complete_evidence']
    public=view(row)['tasks'][0]
    assert public['next_attempt_at_utc']==ops.iso(NOW+60)
    assert public['metrics']['candidate_copy_remaining_files']==4928195
    assert public['eta']['remaining_seconds'] is None


def test_resumed_SDK_copy_does_not_export_its_old_capacity_deferral(tmp_path,monkeypatch):
    from stockagent.data_sync import offline_replay_policy as worker
    name='offline-workset-shioaji-sdk'
    monkeypatch.setattr(worker,'ENROLLED',{name:'fixture'})
    monkeypatch.setattr(worker,'SOURCE_OVERRIDES',{name:tmp_path/'C'})
    monkeypatch.setattr(worker,'refresh_working_sets',lambda:{})
    save(tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json',{
        'contract':worker.CONTRACT,'dataset':name,'state':'indexing','observed_at_epoch':NOW,
        'progress':{'stage':'preparing_E_verified_copy'},
        'capacity_deferred':{'reason':'filesystem_headroom_exhausted','available_bytes':100,
            'reserved_and_requested_growth_bytes':150,'minimum_free_bytes':32}})
    row,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert row['metrics']['candidate_E_shortfall_bytes']==0
    assert row['metrics']['candidate_E_required_bytes']==0


@pytest.mark.parametrize('state,expected',[
    ('verifying_previously_copied_files','offline_working_copy_recheck'),
    ('copying_and_independent_sha_readback','offline_working_copy'),
    ('verifying_source_namespace','offline_working_source_check'),
    ('verifying_destination_namespace','offline_working_destination_check'),
    ('applying_destination_directory_metadata','offline_working_directory_clocks')])
def test_SDK_recheck_has_a_separate_phase_and_ETA_generation(tmp_path,monkeypatch,state,expected):
    from stockagent.data_sync import offline_replay_policy as worker
    name='offline-workset-shioaji-sdk'
    monkeypatch.setattr(worker,'ENROLLED',{name:'fixture'})
    monkeypatch.setattr(worker,'SOURCE_OVERRIDES',{name:tmp_path/'C'})
    monkeypatch.setattr(worker,'refresh_working_sets',lambda:{})
    root=tmp_path/'migration/offline-replay-pairs-v1'/name
    save(root/'status.json',{'contract':worker.CONTRACT,'dataset':name,'state':'indexing',
        'source':'/original-C','source_root':[1,2],'observed_at_epoch':NOW,
        'progress':{'stage':'preparing_E_verified_copy'}})
    save(root/'source-index/intent.json',{'contract':'workspace_exact_relocation_v1','state':'indexed',
        'source':'/original-C','source_root_signature':[1,2,0,0,0,0,0,0,1]})
    save(root/'source-index/progress.json',{'state':state,'files_completed':20,'files_total':100,
        'entries_completed':20,'entries_total':100,
        'observed_at_epoch':NOW+1})
    row,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert row['phase']==expected and row['completed_items']==20 and row['total_items']==100
    assert row['observed_at_utc']==ops.iso(NOW+1) and not row['complete_evidence']
    if expected!='offline_working_copy':
        from scripts import run_handoff_index_archive_queue as locks
        monkeypatch.setattr(locks,'lock_owner_pid',lambda _path:123)
        fresh,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
        assert fresh['generation']!=row['generation']  # Old-owner speed cannot time the new backend.


@pytest.mark.parametrize('same_owner',[False,True])
def test_research_alias_wait_uses_the_actual_shared_lock_owner(tmp_path,monkeypatch,same_owner):
    from stockagent.data_sync import offline_replay_policy as worker
    from scripts import run_handoff_index_archive_queue as locks
    name='offline-workset-futures-97d312faefd2d7a4'
    monkeypatch.setattr(worker,'ENROLLED',{name:'fixture'})
    monkeypatch.setattr(worker,'SOURCE_OVERRIDES',{name:tmp_path/'C'})
    monkeypatch.setattr(worker,'refresh_working_sets',lambda:{})
    monkeypatch.setattr(locks,'lock_owner_pid',lambda path:
        123 if path.name=='owner.lock' else (123 if same_owner else 456) if path.name=='research-alias-owner.lock' else None)
    root=tmp_path/'migration/offline-replay-pairs-v1'/name
    save(root/'status.json',{'contract':worker.CONTRACT,'dataset':name,'state':'waiting_retry',
        'observed_at_epoch':NOW,'error_type':'BlockingIOError',
        'error':'[Errno 11] Resource temporarily unavailable','next_retry_at_epoch':NOW+60})
    row,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert row['state']=='waiting' and not row['complete_evidence']
    assert row['reason']==('offline_research_alias_turn' if same_owner else 'offline_replay_owner_busy')
    assert row['next_attempt_at_utc']==ops.iso(NOW+60)


def test_offline_stage_plan_uses_each_milestone_without_reusing_upstream_eta():
    row={'kind':'offline_replay_pair','subject':'offline-workset-shioaji-sdk','state':'running',
        'phase':'offline_working_copy_recheck','complete_evidence':False,
        'metrics':{'candidate_working_set':1,'candidate_source_indexed':0,
            'candidate_D_published':0,'candidate_C_retired':0},
        'eta':{'state':'estimated','completion_at_utc':'2026-11-17T01:00:00Z'}}
    assert ops.offline_flow_stage(row,'e_copy')['eta']['state']=='estimated'
    assert ops.offline_flow_stage(row,'d_new')['state']=='waiting'
    assert ops.offline_flow_stage(row,'d_new')['eta']['state']=='unknown'
    assert ops.offline_flow_stage(row,'d_new')['eta']['completion_at_utc'] is None
    assert row['eta']['state']=='estimated' and row['state']=='running'
    row.update(phase='offline_replay_retire')
    row['metrics'].update(candidate_E_sealed=1,candidate_D_published=1,candidate_original_reader_ready=1)
    for stage in ['repack','d_new','e_handoff']:
        assert ops.offline_flow_stage(row,stage)['complete_evidence']
    assert not ops.offline_flow_stage(row,'retire')['complete_evidence']
    assert ops.offline_flow_stage(row,'retire')['state']=='running'
    assert not ops.offline_flow_stage(row,'old_gc')['complete_evidence']
    row['metrics'].update(candidate_C_retired=1)
    assert ops.offline_flow_stage(row,'retire')['complete_evidence']
    row['subject']='offline-workset-futures-97d312faefd2d7a4'
    assert ops.offline_flow_stage(row,'e_copy') is None
    assert ops.offline_flow_stage(row,'nas') is None


@pytest.mark.parametrize('writer_ready',[False,True])
def test_SDK_writer_receipt_never_means_D_publication_or_C_retirement(tmp_path,monkeypatch,writer_ready):
    from stockagent.data_sync import offline_replay_policy as worker
    name='offline-workset-shioaji-sdk'
    monkeypatch.setattr(worker,'ENROLLED',{name:'fixture'})
    monkeypatch.setattr(worker,'SOURCE_OVERRIDES',{name:tmp_path/'C'})
    monkeypatch.setattr(worker,'refresh_working_sets',lambda:{})
    monkeypatch.setattr(ops,'_sdk_native_wait_reason',lambda _repo:'offline_sdk_native_batch')
    digest='a'*64
    value={'contract':worker.CONTRACT,'dataset':name,'state':'waiting_retry','observed_at_epoch':NOW,
        'progress':{'stage':'waiting_SDK_native_history_batch'},'error_type':'BlockingIOError',
        'error':'native Shioaji history batch is active; migration waits without restarting it',
        'verified_E_seed':{'copy_result_sha256':digest},'SDK_writer_handoff':{
            'contract':'stockagent.shioaji_sdk_writer_placement.v1','state':'mutable_E_writer_C_baseline_retained',
            'cold_acceptance':False,'C_source_files_deleted':0,
            'copy_result_sha256':digest if writer_ready else 'b'*64}}
    save(tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json',value)
    row,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert row['state']=='waiting' and row['reason']=='offline_sdk_native_batch'
    assert row['phase']=='offline_working_history_boundary' and not row['complete_evidence']
    assert row['metrics']['candidate_sdk_writer_ready']==int(writer_ready)
    assert row['metrics']['candidate_D_published']==row['metrics']['candidate_C_retired']==0


def test_shioaji_tiny_member_pack_eta_uses_files_without_losing_byte_progress():
    row=ops.task('offline_replay_pair','offline-workset-shioaji-sdk',state='running',
        phase='offline_replay_pack',observed=NOW-60,generation='sdk-worker-a',
        done_items=1000,total_items=10000,done_bytes=100,total_bytes=10**9)
    row['subject']='offline-workset-shioaji-sdk'
    _,history=ops.estimate(row,{},now=NOW-60)
    row.update(observed_at_utc=ops.iso(NOW),completed_items=7000,completed_bytes=200)
    eta,_=ops.estimate(row,history,now=NOW)
    assert eta['unit']=='items' and eta['remaining_seconds']==30
    assert row['completed_bytes']==200 and row['total_bytes']==10**9
    row['generation']='sdk-worker-b'
    eta,_=ops.estimate(row,history,now=NOW)
    assert eta['state']=='sampling' and eta['completion_at_utc'] is None


def test_minute_projection_keeps_sdk_whole_forecast_through_public_override(tmp_path,monkeypatch):
    from test_offline_sdk_forecast import fixture as forecast_fixture
    from stockagent.data_sync import offline_replay_policy as worker
    model,_owner,_base=forecast_fixture()
    name='offline-workset-shioaji-sdk'
    row=ops.task('offline_replay_pair',name,state='running',phase='offline_replay_pack',
        observed=NOW,done_items=400,total_items=1000,
        metrics={'candidate_sdk_writer_ready':1,'candidate_source_indexed':1})
    row.update(subject=name,_sdk_lifecycle_model=model,_sdk_owner_stage='streaming_source_into_E_packs')
    monkeypatch.setattr(ops,'offline_replay_pair_tasks',lambda *a,**kw:[dict(row)])
    monkeypatch.setattr(worker,'ENROLLED',{name:'fixture'})
    monkeypatch.setattr(worker,'refresh_working_sets',lambda:{})
    projected,_history=ops.offline_replay_projection(tmp_path,{},now=NOW)
    assert projected['tasks'][0]['lifecycle_forecast']['state']=='estimated'
    assert not any(key.startswith('_sdk_') for key in projected['tasks'][0])
    value={'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW),'tasks':[],
           'offline_replay_projection':projected,'schedules':[],'owner_locks':[]}
    public=ops.public_status(value,now=NOW)
    assert public['tasks'][0]['lifecycle_forecast']['state']=='estimated'
    assert public['tasks'][0]['lifecycle_forecast']['scope']=='shioaji_sdk_remaining_lifecycle'


@pytest.mark.parametrize('stage,phase',[
    ('checking_source_namespace','offline_working_inventory'),
    ('indexing_source_inventory','offline_working_index_metadata'),
    ('rechecking_source_namespace','offline_working_namespace_recheck'),
    ('writing_E_inventory','offline_working_archive_inventory'),
])
def test_SDK_pack_substages_have_distinct_public_progress_and_estimation_identity(tmp_path,monkeypatch,stage,phase):
    from stockagent.data_sync import offline_replay_policy as worker
    name='offline-workset-shioaji-sdk'
    monkeypatch.setattr(worker,'ENROLLED',{name:'fixture'})
    monkeypatch.setattr(worker,'SOURCE_OVERRIDES',{name:tmp_path/'C'})
    monkeypatch.setattr(worker,'refresh_working_sets',lambda:{})
    value={'contract':worker.CONTRACT,'dataset':name,'state':'running','observed_at_epoch':NOW,
           'source_identity':'a'*64,'files':90,'namespace_entries':100,'logical_bytes':1000,
           'progress':{'stage':stage,'inventory_items_completed':30,'inventory_items_total':100}}
    save(tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json',value)
    row,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert row['phase']==phase
    public=view(row)['tasks'][0]
    assert public['phase']==phase and public['progress']['completed_items']==30
    assert public['progress']['total_items']==100 and public['progress']['metric']=='items'
    assert ops.offline_flow_stage(row,'repack') is not None
    value['progress']['stage']=('indexing_source_inventory' if stage=='checking_source_namespace'
                                else 'checking_source_namespace')
    save(tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json',value)
    next_row,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert next_row['generation']!=row['generation']


@pytest.mark.parametrize('matching_writer',[False,True])
def test_verified_SDK_metadata_index_uses_file_count_not_payload_bytes(tmp_path,monkeypatch,matching_writer):
    from stockagent.data_sync import offline_replay_policy as worker
    name='offline-workset-shioaji-sdk';digest='a'*64
    monkeypatch.setattr(worker,'ENROLLED',{name:'fixture'})
    monkeypatch.setattr(worker,'SOURCE_OVERRIDES',{name:tmp_path/'C'})
    monkeypatch.setattr(worker,'refresh_working_sets',lambda:{})
    value={'contract':worker.CONTRACT,'dataset':name,'state':'running','observed_at_epoch':NOW,
        'progress':{'stage':'hashing_source','files_completed':30,'files_total':100,
            'logical_bytes_processed':900,'logical_bytes_total':1000},
        'copy_capacity':{'remaining_files':70},'verified_E_seed':{'copy_result_sha256':digest},
        'SDK_writer_handoff':{'contract':'stockagent.shioaji_sdk_writer_placement.v1',
            'state':'mutable_E_writer_C_baseline_retained','cold_acceptance':False,
            'C_source_files_deleted':0,'copy_result_sha256':digest if matching_writer else 'b'*64}}
    save(tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json',value)
    row,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert row['phase']==('offline_working_index_metadata' if matching_writer else 'offline_replay_hash')
    public=view(row)['tasks'][0]
    assert public['progress']['metric']==('items' if matching_writer else 'bytes')
    assert public['progress']['percent']==(30 if matching_writer else 90)
    assert row['metrics']['candidate_copy_remaining_files']==(0 if matching_writer else 70)
    assert row['metrics']['candidate_D_published']==row['metrics']['candidate_C_retired']==0
    assert ops.offline_flow_stage(row,'repack') is not None


@pytest.mark.parametrize('damage',[None,'audit_module','local_daily','hybrid_build','daily_api',
    'publish','publish_relative','publish_wrong_cwd','publish_wrong_fd','publish_wrong_parent','publish_wrong_group','publish_wrong_dataset',
    'other_module','other_parent','other_lock','no_lock','other_cgroup'])
def test_SDK_wait_can_identify_readonly_minute_build_without_claiming_API_activity(tmp_path,monkeypatch,damage):
    import os
    from types import SimpleNamespace
    repo=tmp_path/'repo';proc=tmp_path/'proc';parent=proc/'200';child=proc/'201'
    lock=repo/'artifacts/data_repair/shioaji_minute_full/runner.lock'
    lock.parent.mkdir(parents=True);lock.write_bytes(b'');named=lock.stat()
    for p in [parent/'fd',parent/'fdinfo',parent/'task/200',child]:p.mkdir(parents=True,exist_ok=True)
    (parent/'cmdline').write_bytes(b'/usr/bin/bash\0'+os.fsencode(repo/'scripts/run_shioaji_minute_full_backfill.sh')+b'\0')
    target=lock
    if damage=='other_lock':target=lock.with_name('other.lock');target.write_bytes(b'')
    (parent/'fd/9').symlink_to(target)
    identity=f'{os.major(named.st_dev):02x}:{os.minor(named.st_dev):02x}:{named.st_ino}'
    (parent/'fdinfo/9').write_text('' if damage=='no_lock' else f'lock:\t1: FLOCK ADVISORY WRITE 0 {identity} 0 EOF\n')
    (parent/'task/200/children').write_text('201')
    module=b'api_batch' if damage=='other_module' else b'scripts.build_shioaji_tw_minute_dataset'
    if damage=='audit_module':module=b'scripts.audit_shioaji_tw_minute_dataset'
    if damage=='hybrid_build':module=b'scripts.build_tw_shioaji_dataset'
    if damage in {'local_daily','daily_api'}:module=b'downloader.download_shioaji_tw_kbars'
    command=b'python\0-m\0'+module+b'\0'
    if damage=='local_daily':command+=b'--local-only\0'
    publication=damage is not None and damage.startswith('publish')
    if publication:
        command=b'bash\0'+os.fsencode(repo/'scripts/run_data_release.sh')+b'\0publish\0tw-minute-source-cold\0--source-lock-fd\09\0'
        if damage in {'publish_relative','publish_wrong_cwd'}:
            command=b'bash\0scripts/run_data_release.sh\0publish\0tw-minute-source-cold\0--source-lock-fd\09\0'
            (child/'cwd').symlink_to(repo if damage=='publish_relative' else tmp_path/'other')
        (child/'task/201').mkdir(parents=True)
        (child/'task/201/children').write_text('202')
        nested=proc/'202';nested.mkdir()
        dataset=b'other' if damage=='publish_wrong_dataset' else b'tw-minute-source-cold'
        descriptor=b'8' if damage=='publish_wrong_fd' else b'9'
        (nested/'cmdline').write_bytes(b'python\0'+os.fsencode(repo/'scripts/publish_data_releases.py')
            +b'\0publish\0'+dataset+b'\0--source-lock-fd\0'+descriptor+b'\0')
        (nested/'stat').write_text('202 (python) R '+('199' if damage=='publish_wrong_parent' else '201'))
        (nested/'cgroup').write_text('0::/system.slice/'+('other.service' if damage=='publish_wrong_group'
            else 'stockagent-shioaji-minute-backfill.service'))
    (child/'cmdline').write_bytes(command)
    (child/'stat').write_text('201 (python) R '+('199' if damage=='other_parent' else '200'))
    (child/'cgroup').write_text('0::/system.slice/'+('other.service' if damage=='other_cgroup' else 'stockagent-shioaji-minute-backfill.service'))
    monkeypatch.setattr(ops.subprocess,'run',lambda *_a,**_kw:SimpleNamespace(stdout='ActiveState=active\nMainPID=200\n'))
    expected=('offline_sdk_minute_publish' if damage in {'publish','publish_relative'} else
        'offline_sdk_minute_build' if damage in {None,'audit_module','local_daily','hybrid_build'} else 'offline_sdk_native_batch')
    assert ops._sdk_native_wait_reason(repo,proc=proc)==expected


@pytest.mark.parametrize('enrolled,inode_changed',[(True,False),(False,False),(True,True)])
def test_remounted_unsealed_SDK_shows_only_fresh_enrolled_inode_progress(tmp_path,monkeypatch,enrolled,inode_changed):
    from stockagent.data_sync import workspace_relocation as relocation, workspace_source_handoff as handoff
    source=tmp_path/'C';source.mkdir();signature=relocation.signature(source)
    original=[signature[0]+100,signature[1]+int(inode_changed)]
    value={'state':'indexing','source':str(source),'source_root':original,
           'observed_at_epoch':NOW,'progress':{'stage':'preparing_E_verified_copy'}}
    root=tmp_path/'proof'
    save(root/'source-index/intent.json',{'contract':'workspace_exact_relocation_v1',
        'state':'indexed','source':str(source),'source_root_signature':signature})
    save(root/'source-index/progress.json',{'state':'verifying_previously_copied_files',
        'files_completed':20,'files_total':100,'observed_at_epoch':NOW+1})
    monkeypatch.setattr(handoff,'_canonical_c_source',lambda path,device:enrolled and path==source)
    observed=ops._offline_indexing_observation(root,value)
    if enrolled and not inode_changed:
        assert observed['progress']['files_completed']==20
        assert observed['observed_at_epoch']==NOW+1
        assert not observed.get('complete_evidence')
    else:
        assert observed==value


@pytest.mark.parametrize('stage,phase',[
    ('restoring_E_file_clocks','offline_working_clocks'),
    ('reclaiming_abandoned_E_copies','offline_working_restore_cleanup')])
def test_reader_substage_is_not_overwritten_by_the_parent_reader_state(tmp_path,monkeypatch,stage,phase):
    from stockagent.data_sync import offline_replay_policy as worker
    from scripts import run_handoff_index_archive_queue as queue
    name='offline-workset-overnight-research'
    monkeypatch.setattr(worker,'ENROLLED',{name:'fixture'})
    monkeypatch.setattr(worker,'SOURCE_OVERRIDES',{name:tmp_path/'C'})
    monkeypatch.setattr(worker,'refresh_working_sets',lambda:{})
    monkeypatch.setattr(queue,'lock_owner_pid',lambda _:123)
    save(tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json',{
        'contract':worker.CONTRACT,'dataset':name,'state':'preparing_working_set_reader',
        'observed_at_epoch':NOW,'progress':{'stage':stage,'files_completed':4,'files_total':10}})
    row,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert row['phase']==phase and row['state']=='running'
    assert row['completed_items']==4 and row['total_items']==10


@pytest.mark.parametrize('damage',[None,'stale','wrong_manifest','wrong_snapshot','no_owner'])
def test_interrupted_restore_cleanup_requires_current_fixed_binding_and_cache_owner(tmp_path,monkeypatch,damage):
    from stockagent.data_sync import offline_replay_policy as worker
    from scripts import run_handoff_index_archive_queue as queue
    name='offline-workset-overnight-research';root=tmp_path/'migration/offline-replay-pairs-v1'/name
    monkeypatch.setattr(ops.time,'time',lambda:NOW)
    monkeypatch.setattr(worker,'ENROLLED',{name:'fixture'})
    monkeypatch.setattr(worker,'SOURCE_OVERRIDES',{name:tmp_path/'C'})
    monkeypatch.setattr(worker,'refresh_working_sets',lambda:{})
    monkeypatch.setattr(queue,'lock_owner_pid',lambda path:
        456 if '.cache-state/locks' in str(path) and damage!='no_owner' else None)
    save(root/'status.json',{'contract':worker.CONTRACT,'dataset':name,'state':'waiting_retry',
        'observed_at_epoch':NOW-10,'D_archive_committed':True,
        'D_manifest_sha256':'a'*64,'D_snapshot_id':'fixed-snapshot',
        'error':'completed-forward capacity deferred: filesystem_headroom_exhausted'})
    save(root/'abandoned-copy-cleanup.json',{
        'contract':'stockagent.abandoned_reader_copy_cleanup.v1','dataset':name,'state':'running',
        'manifest_sha256':'b'*64 if damage=='wrong_manifest' else 'a'*64,
        'snapshot_id':'other-snapshot' if damage=='wrong_snapshot' else 'fixed-snapshot',
        'observed_at_epoch':NOW-121 if damage=='stale' else NOW,
        'progress':{'stage':'reconstruct-originals','completed_items':4,'total_items':10}})
    row,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert (row['phase']=='offline_working_restore_cleanup')==(damage is None)
    if damage is None:
        assert row['state']=='running' and row['completed_items']==4
        assert not row['complete_evidence']


@pytest.mark.parametrize('done,estimated',[(40,True),(100,False),(110,False)])
def test_live_source_census_can_forecast_from_a_labelled_prior_full_inventory(tmp_path,monkeypatch,done,estimated):
    from stockagent.data_sync import offline_replay_policy as worker
    from scripts import run_handoff_index_archive_queue as queue
    name='offline-workset-shioaji-sdk'
    monkeypatch.setattr(worker,'ENROLLED',{name:'fixture'})
    monkeypatch.setattr(worker,'SOURCE_OVERRIDES',{name:tmp_path/'C'})
    monkeypatch.setattr(worker,'refresh_working_sets',lambda:{})
    monkeypatch.setattr(queue,'lock_owner_pid',lambda _:123)
    save(tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json',{
        'contract':worker.CONTRACT,'dataset':name,'state':'running','namespace_entries':100,
        'observed_at_epoch':NOW,'progress':{'stage':'checking_source_namespace',
                                          'inventory_items_completed':done}})
    row,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert row['completed_items']==done and row['total_items']==(100 if estimated else None)
    assert row['metrics']['candidate_inventory_total_estimated']==int(estimated)
    assert not row['complete_evidence']


@pytest.mark.parametrize('previous_stage',['reclaiming_abandoned_E_copies','preparing_E_working_copy'])
def test_post_cleanup_capacity_wait_does_not_show_a_finished_cleanup_as_the_blocker(tmp_path,monkeypatch,previous_stage):
    from stockagent.data_sync import offline_replay_policy as worker
    name='offline-workset-strategy-research'
    monkeypatch.setattr(worker,'ENROLLED',{name:'fixture'})
    monkeypatch.setattr(worker,'SOURCE_OVERRIDES',{name:tmp_path/'C'})
    monkeypatch.setattr(worker,'refresh_working_sets',lambda:{})
    save(tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json',{
        'contract':worker.CONTRACT,'dataset':name,'state':'waiting_retry','observed_at_epoch':NOW,
        'progress':{'stage':previous_stage,'files_completed':1,'files_total':1},
        'capacity_deferred':{'reason':'filesystem_headroom_exhausted','available_bytes':100,
            'reserved_and_requested_growth_bytes':150,'minimum_free_bytes':32}})
    row,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert row['phase']=='offline_working_capacity' and row['state']=='blocked'
    assert row['metrics']['candidate_E_shortfall_bytes']==82
    assert row['completed_items'] is None and not row['complete_evidence']


@pytest.mark.parametrize('stage,phase',[('verify-materialized-files','offline_working_reader_files'),
                                      ('verify-materialized-tree','offline_working_reader_tree')])
def test_working_reader_separates_independent_readback_from_copying(tmp_path,monkeypatch,stage,phase):
    from stockagent.data_sync import offline_replay_policy as worker
    from scripts import run_handoff_index_archive_queue as locks
    name='offline-workset-overnight-research'
    monkeypatch.setattr(worker,'ENROLLED',{name:'fixture'})
    monkeypatch.setattr(worker,'SOURCE_OVERRIDES',{name:tmp_path/'C'})
    monkeypatch.setattr(worker,'refresh_working_sets',lambda:{})
    monkeypatch.setattr(locks,'lock_owner_pid',lambda _p:123)
    save(tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json',{
        'contract':worker.CONTRACT,'dataset':name,'state':'running','observed_at_epoch':NOW,
        'progress':{'stage':'preparing_E_working_copy','reader_stage':stage,
                    'files_completed':4,'files_total':10}})
    row,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert row['phase']==phase and row['completed_items']==4 and not row['complete_evidence']
    row['eta']={'state':'sampling'}
    assert ops.offline_flow_stage(row,'e_handoff')['state']=='running'
    assert not ops.offline_flow_stage(row,'retire')['complete_evidence']


@pytest.mark.parametrize('completed',[False,True])
def test_minute_SSD_cache_is_a_separate_step_and_never_C_reclamation(tmp_path,monkeypatch,completed):
    from scripts import run_handoff_index_archive_queue as queue
    dataset='offline-workset-minute-parity';manifest='a'*64
    monkeypatch.setattr(queue,'lock_owner_pid',lambda _:None if completed else 123)
    save(tmp_path/'migration/offline-replay-pairs-v1'/dataset/'status.json',{
        'contract':'stockagent.offline_replay_pair_migration.v1','dataset':dataset,
        'D_archive_committed':True,'D_manifest_sha256':manifest})
    save(tmp_path/'migration/archived-working-sets'/dataset/'ssd-cache-status.json',{
        'contract':'stockagent.minute_compressed_working_set.v1.SSD_cache',
        'manifest_sha256':manifest,'state':'completed' if completed else 'running',
        'images_completed':2 if completed else 1,'images_total':2,
        'work_bytes_completed':200 if completed else 120,'work_bytes_total':200,
        'encoded_bytes_total':100,'C_files_removed':0,'D_objects_removed':0,'observed_at_epoch':NOW})
    row,=ops.minute_reader_cache_tasks(tmp_path,workspace_checked=True)
    assert row['state']==('completed' if completed else 'running')
    assert row['completed_bytes']==(200 if completed else 120) and row['total_bytes']==200
    assert row['complete_evidence']==completed
    result=ops.public_status({'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW),
        'tasks':[row]},now=NOW)
    assert result['summary'].get('C_reclaimed_allocated_bytes',0)==0
    assert '不代表整體遷移完成' in result['tasks'][0]['scope']


@pytest.mark.parametrize('stage',['minute_image_batch_committed','routing_and_hashing'])
def test_minute_image_progress_exports_bounded_budget_aliases_and_batch_counts(tmp_path,monkeypatch,stage):
    from stockagent.data_sync import offline_replay_policy as worker
    from scripts import run_handoff_index_archive_queue as queue
    name='offline-workset-minute-parity'
    monkeypatch.setattr(worker,'ENROLLED',{name:'fixture'})
    monkeypatch.setattr(worker,'SOURCE_OVERRIDES',{name:tmp_path/'C'})
    monkeypatch.setattr(worker,'refresh_working_sets',lambda:{})
    monkeypatch.setattr(queue,'lock_owner_pid',lambda _:123)
    save(tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json',{
        'contract':worker.CONTRACT,'dataset':name,'state':'running','observed_at_epoch':NOW,
        'minute_compressed_reader_planned':True,'minute_image_batches_total':15,
        'minute_image_batches_completed':2,'minute_image_maximum_growth_bytes':16500,
        'minute_image_unique_bytes_committed':20000,
        'minute_image_plan':{'unique_bytes':173000,'hardlink_aliases':14000},
        'progress':{'stage':stage,'batches_completed':2,'batches_total':15,
                    'logical_bytes_processed':20000,'logical_bytes_total':173000}})
    row,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert row['phase']=='offline_minute_images' and row['completed_items']==2
    public=ops.public_status({'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW),'tasks':[row]},now=NOW)
    metric=public['tasks'][0]['metrics']
    assert metric['candidate_compressed_minute_planned']==1
    assert metric['candidate_image_batches_total']==15 and metric['candidate_image_batches_completed']==2
    assert metric['candidate_image_maximum_growth_bytes']==16500
    assert metric['candidate_image_hardlink_aliases']==14000
    assert metric['candidate_E_shortfall_bytes']==0
    assert row['eta_work']['completed_bytes']==20000


@pytest.mark.parametrize('observed_owner',[None,123])
def test_sdk_inventory_queued_behind_another_owner_job_is_not_reported_running(tmp_path,monkeypatch,observed_owner):
    from stockagent.data_sync import offline_replay_policy as worker
    from scripts import run_handoff_index_archive_queue as queue
    name='offline-workset-finlab-sdk'
    monkeypatch.setattr(worker,'ENROLLED',{name:'fixture'})
    monkeypatch.setattr(worker,'SOURCE_OVERRIDES',{name:tmp_path/'C'})
    monkeypatch.setattr(worker,'refresh_working_sets',lambda:{})
    monkeypatch.setattr(queue,'lock_owner_pid',lambda path:observed_owner if path.name=='owner.lock' else None)
    save(tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json',{
        'contract':worker.CONTRACT,'dataset':name,'state':'indexing','observed_at_epoch':NOW,
        'progress':{'stage':'checking_source_namespace','inventory_items_completed':10,
                    'inventory_items_total':100}})
    row,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert row['state']=='waiting' and row['reason']=='offline_working_owner_queue'
    assert row['phase']=='offline_working_inventory'
    public=ops.public_status({'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW),
        'tasks':[row]},now=NOW)
    assert not public['tasks'][0]['eta'].get('completion_at_utc')


@pytest.mark.parametrize('cleaned',[False,True])
def test_sdk_E_transport_cleanup_does_not_claim_C_retirement_or_service_data_removed(tmp_path,monkeypatch,cleaned):
    from stockagent.data_sync import offline_replay_policy as worker
    from scripts import run_handoff_index_archive_queue as queue
    name='offline-workset-shioaji-sdk'
    monkeypatch.setattr(worker,'ENROLLED',{name:'fixture'})
    monkeypatch.setattr(worker,'SOURCE_OVERRIDES',{name:tmp_path/'C'})
    monkeypatch.setattr(worker,'refresh_working_sets',lambda:{})
    monkeypatch.setattr(queue,'lock_owner_pid',lambda _:123)
    save(tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json',{
        'contract':worker.CONTRACT,'dataset':name,'state':'D_archive_committed',
        'observed_at_epoch':NOW,'D_archive_committed':True,'source_identity':'a'*64,
        'reader_handoff':{'state':'fixed_pin_ready'},
        'working_set_handoff':{'state':'original_path_reads_E'},
        'E_archive_cleanup':{'state':'completed' if cleaned else 'removing'},
        'progress':{'stage':'retiring_C_payload' if cleaned else 'releasing_E_published_packs',
                    'files_completed':5,'files_total':10}})
    row,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert row['phase']==('offline_replay_retire' if cleaned else 'offline_archive_cleanup')
    public=ops.public_status({'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW),'tasks':[row]},now=NOW)
    actual,=public['tasks']
    assert actual['metrics']['candidate_E_clean']==int(cleaned)
    assert actual['metrics']['candidate_C_retired']==0
    assert actual['metrics']['candidate_mutable_E_workspace']==1
    assert actual['complete_evidence'] is False and actual['eta']['state']!='completed'


def test_D_transfer_rate_survives_stream_and_completed_object_events(tmp_path,monkeypatch):
    from stockagent.data_sync import offline_replay_policy as worker
    from scripts import run_handoff_index_archive_queue as queue
    name='offline-workset-shioaji-sdk';owner=[123]
    monkeypatch.setattr(worker,'ENROLLED',{name:'fixture'})
    monkeypatch.setattr(worker,'SOURCE_OVERRIDES',{name:tmp_path/'C'})
    monkeypatch.setattr(worker,'refresh_working_sets',lambda:{})
    monkeypatch.setattr(queue,'lock_owner_pid',lambda _:owner[0])
    path=tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json'
    history={};generations=[]
    for i,stage in enumerate(('installing_D_objects','streaming_D_object','installing_D_objects')):
        value={'contract':worker.CONTRACT,'dataset':name,'state':'running','source_identity':'a'*64,
               'observed_at_epoch':NOW+i*60,
               'progress':{'stage':stage,'objects_completed':i,'objects_total':10,
                           'encoded_bytes_installed':100+i*100,'encoded_bytes_total':1000}}
        if stage=='streaming_D_object':
            value['progress']['encoded_bytes_streamed']=250
        save(path,value)
        row,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
        assert row['phase']=='offline_replay_publish' and row['complete_evidence'] is False
        generations.append(row['generation'])
        eta,history=ops.estimate(row,history,now=NOW+i*60)
        if i:
            assert eta['state']=='estimated' and eta['remaining_seconds']>0
    assert len(set(generations))==1
    original=json.loads(path.read_text())
    for changed in ({'source_identity':'b'*64},{'owner':456},{'inventory':True}):
        current=json.loads(json.dumps(original))
        owner[0]=123
        if changed.get('source_identity'):current['source_identity']=changed['source_identity']
        if changed.get('owner'):owner[0]=changed['owner']
        if changed.get('inventory'):
            current['progress']={'stage':'validating_D_inventory','inventory_items_completed':2,
                                 'inventory_items_total':10}
        current['observed_at_epoch']=NOW+180
        save(path,current)
        different,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
        assert different['generation']!=generations[0]
        reset,_=ops.estimate(different,history,now=NOW+180)
        assert reset['state']=='sampling'


@pytest.mark.parametrize('stage',[
    'retirement_source_namespace','retirement_planning','retirement_plan_recheck'])
def test_sdk_retirement_recheck_counts_are_not_reported_as_C_unlinks(tmp_path,monkeypatch,stage):
    from stockagent.data_sync import offline_replay_policy as worker
    from scripts import run_handoff_index_archive_queue as queue
    name='offline-workset-finlab-sdk'
    monkeypatch.setattr(worker,'ENROLLED',{name:'fixture'})
    monkeypatch.setattr(worker,'SOURCE_OVERRIDES',{name:tmp_path/'C'})
    monkeypatch.setattr(worker,'refresh_working_sets',lambda:{})
    monkeypatch.setattr(queue,'lock_owner_pid',lambda _:123)
    save(tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json',{
        'contract':worker.CONTRACT,'dataset':name,'state':'running',
        'observed_at_epoch':NOW,'D_archive_committed':True,'source_identity':'a'*64,
        'progress':{'stage':stage,'inventory_items_completed':7,'inventory_items_total':10}})
    row,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert row['phase']=='offline_retirement_recheck'
    assert row['completed_items']==7 and row['total_items']==10
    public=ops.public_status({'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW),
        'tasks':[row]},now=NOW)
    actual,=public['tasks']
    assert actual['phase_label']=='核對 C 回收計畫與固定來源索引'
    assert actual['metrics']['candidate_C_retired']==0 and not actual['complete_evidence']


def test_sdk_yield_for_ready_minute_is_a_journalled_wait_not_a_data_failure(tmp_path,monkeypatch):
    from stockagent.data_sync import offline_replay_policy as worker
    name='offline-workset-finlab-sdk'
    monkeypatch.setattr(worker,'ENROLLED',{name:'fixture'})
    monkeypatch.setattr(worker,'SOURCE_OVERRIDES',{name:tmp_path/'C'})
    monkeypatch.setattr(worker,'refresh_working_sets',lambda:{})
    save(tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json',{
        'contract':worker.CONTRACT,'dataset':name,'state':'waiting_retry',
        'observed_at_epoch':NOW,'D_archive_committed':True,'source_identity':'a'*64,
        'E_archive_cleanup':{'state':'completed'},'error_type':'BlockingIOError',
        'error':'SDK retirement yields to ready minute C handoff; source journal retained',
        'progress':{'stage':'retiring_C_payload','files_completed':5,'files_total':10}})
    row,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert row['state']=='waiting' and row['reason']=='offline_sdk_yield_minute'
    assert row['metrics']['candidate_E_clean']==1 and row['metrics']['candidate_C_retired']==0


@pytest.mark.parametrize('fresh',[False,True])
def test_old_sdk_identity_error_requires_newer_original_admission_before_queueing(tmp_path,monkeypatch,fresh):
    from stockagent.data_sync import offline_replay_policy as worker
    name='offline-workset-finlab-sdk'
    monkeypatch.setattr(worker,'ENROLLED',{name:'fixture'})
    monkeypatch.setattr(worker,'SOURCE_OVERRIDES',{name:tmp_path/'C'})
    monkeypatch.setattr(worker,'refresh_working_sets',lambda:{})
    root=tmp_path/'migration/offline-replay-pairs-v1'/name
    save(root/'status.json',{'contract':worker.CONTRACT,'dataset':name,'state':'waiting_retry',
        'observed_at_epoch':NOW,'error':'working-set fixed source identity differs'})
    original=(root/'status.json').read_bytes()
    save(root/'admission-audit.json',{'contract':worker.CONTRACT+'.admission_audit','dataset':name,
        'state':'queued','exact_inventory_pending':True,'observed_at_epoch':NOW+(60 if fresh else -60)})
    row,=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert row['state']==('waiting' if fresh else 'blocked')
    if fresh:
        assert row['reason']=='offline_working_readmitted' and not row['complete_evidence']
    assert (root/'status.json').read_bytes()==original


def test_offline_candidate_public_stages_and_shared_ledger_blocker(tmp_path):
    from stockagent.data_sync.offline_replay_policy import CONTRACT
    name = 'offline-candidate-close-20261112'
    path = tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json'
    save(path, {'contract': CONTRACT, 'dataset': name, 'state': 'waiting_retry',
                'observed_at_epoch': NOW, 'error': 'offline candidate external hardlinks retain live source names'})
    row = next(r for r in ops.offline_replay_pair_tasks(tmp_path, workspace_checked=True) if r['subject'] == name)
    row['checked_at_utc'] = ops.iso(NOW)
    result = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW), 'tasks': [row]}, now=NOW)
    actual = result['tasks'][0]
    assert actual['subject'] == name and actual['reason_code'] == 'offline_replay_shared_live'
    assert actual['metrics']['candidate_C_retired'] == 0
    assert actual['eta']['completion_at_utc'] is None


def test_offline_candidate_large_file_eta_uses_bytes_not_file_count():
    row = ops.task('offline_replay_pair', 'fixture', state='running', phase='offline_replay_pack',
                   observed=NOW, generation='g', done_items=4, total_items=10000,
                   done_bytes=1000, total_bytes=10000)
    _eta, history = ops.estimate(row, {}, now=NOW)
    later = {**row, 'completed_bytes': 2000, 'observed_at_utc': ops.iso(NOW+60)}
    eta, history = ops.estimate(later, history, now=NOW+60)
    assert eta['unit'] == 'bytes'
    assert 'items' not in history


def test_offline_minute_projection_remains_fresh_during_slow_general_inventory(tmp_path):
    from stockagent.data_sync.offline_replay_policy import CONTRACT
    name = 'offline-candidate-recovery-20261111'
    path = tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json'
    value = {'contract': CONTRACT, 'dataset': name, 'state': 'running', 'observed_at_epoch': NOW,
             'source_identity': 'a'*64, 'files': 20, 'logical_bytes': 10000,
             'progress': {'stage': 'streaming_source_into_E_packs', 'files_completed': 5,
                          'logical_bytes_processed': 1000}}
    save(path, value)
    _projection, history = ops.offline_replay_projection(tmp_path, {}, now=NOW)
    value['observed_at_epoch'] += 60
    value['progress']['logical_bytes_processed'] = 2000
    save(path, value)
    projection, _history = ops.offline_replay_projection(tmp_path, history, now=NOW+60)
    old = {'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW-3600),
           'tasks': [], 'offline_replay_projection': projection}
    public = ops.public_status(old, now=NOW+60)
    row = next(r for r in public['tasks'] if r['subject'] == name)
    assert row['stale'] is False and row['progress']['completed_bytes'] == 2000
    assert public['observed_at_utc'] == old['observed_at_utc']
    projection['tasks'][0]['kind'] = 'migration'
    assert not ops.public_status(old, now=NOW+60)['tasks']


@pytest.mark.parametrize('damage',['none','duplicate','wrong_kind','wrong_subject','unknown_task'])
def test_optional_SSD_cache_projection_preserves_all_current_handoffs_and_its_own_clock(tmp_path,damage):
    from stockagent.data_sync import offline_replay_policy as worker
    name='offline-replay-multibasis22'
    save(tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json',{
        'contract':worker.CONTRACT,'dataset':name,'state':'running','observed_at_epoch':NOW,
        'files':20,'logical_bytes':1000,'progress':{'stage':'retiring_C_payload',
            'files_completed':10,'files_total':20,'logical_bytes_processed':500}})
    projection,_=ops.offline_replay_projection(tmp_path,{},now=NOW)
    cache=ops.task('minute_reader_cache','offline-workset-minute-parity',state='completed',
        phase='minute_reader_cache_ready',observed=NOW,done_items=2,total_items=2,proof=True)
    cache['subject']='offline-workset-minute-parity'
    cache['checked_at_utc']=ops.iso(NOW)
    projection['tasks'].append(cache)
    if damage=='duplicate':projection['tasks'].append(dict(cache))
    elif damage=='wrong_kind':cache['kind']='migration'
    elif damage=='wrong_subject':cache['subject']='offline-workset-finlab-sdk'
    elif damage=='unknown_task':cache['id']='f'*24
    projection['identity_sha256']=hashlib.sha256(json.dumps(
        {k:v for k,v in projection.items() if k!='identity_sha256'},
        sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()).hexdigest()
    old={'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW-3600),
         'tasks':[],'offline_replay_projection':projection}
    public=ops.public_status(old,now=NOW)
    if damage!='none':
        assert not public['tasks']
        return
    row=next(r for r in public['tasks'] if r['subject']==name)
    assert not row['stale'] and row['progress']['completed_items']==10
    actual=next(r for r in public['tasks'] if r['kind']=='minute_reader_cache')
    assert not actual['stale'] and actual['state']=='completed'
    assert len(public['tasks'])==len(projection['tasks'])


def test_offline_replay_completion_requires_D_retirement_and_E_cleanup(tmp_path):
    from scripts.run_offline_replay_pair_migration import CONTRACT
    name = 'offline-replay-multibasis22'
    path = tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json'
    value = {'contract': CONTRACT, 'dataset': name, 'state': 'completed', 'observed_at_epoch': NOW,
             'D_archive_committed': True, 'D_manifest_sha256': 'a'*64, 'C_payload_retired': True,
             'C_retirement': {'state': 'paired_payload_retired', 'files_removed': 2},
             'E_archive_cleanup': {'state': 'completed'},
             'progress': {'stage': 'retiring_C_pair', 'files_completed': 1, 'files_total': 2}}
    save(path, value)
    first, *_ = ops.offline_replay_pair_tasks(tmp_path, workspace_checked=True)
    assert first['state'] == 'completed' and first['complete_evidence']
    assert first['completed_items'] == first['total_items'] == 2
    value['D_archive_committed'] = False
    save(path, value)
    first, *_ = ops.offline_replay_pair_tasks(tmp_path, workspace_checked=True)
    assert first['state'] != 'completed' and not first['complete_evidence']


def test_offline_replay_blocked_reason_explains_consumer_and_capacity(tmp_path):
    from scripts.run_offline_replay_pair_migration import CONTRACT
    name = 'offline-replay-multibasis22'
    path = tmp_path/'migration/offline-replay-pairs-v1'/name/'status.json'
    value = {'contract': CONTRACT, 'dataset': name, 'state': 'waiting_retry', 'observed_at_epoch': NOW,
             'error': 'offline replay has an active process consumer'}
    save(path, value)
    first, *_ = ops.offline_replay_pair_tasks(tmp_path, workspace_checked=True)
    assert first['reason'] == 'offline_replay_consumer_busy'
    value['error'] = 'archived working set has an old C inode consumer'
    save(path,value)
    first,*_=ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert first['reason']=='offline_replay_consumer_busy'
    value['error'] = 'D free space is below offline replay install and reserve'
    save(path, value)
    first, *_ = ops.offline_replay_pair_tasks(tmp_path, workspace_checked=True)
    assert first['reason'] == 'offline_replay_capacity'
    value.update(error='E workspace lacks physical/guest verification headroom', error_type='WorkspaceHeadroom')
    save(path, value)
    first, *_ = ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    assert first['reason'] == 'source_workspace_headroom_previous'


def test_sdk_retry_keeps_committed_C_counts_and_labels_the_actual_dependency(tmp_path,monkeypatch,sdk_workset):
    from stockagent.data_sync import offline_replay_policy as worker
    from scripts import run_handoff_index_archive_queue as queue

    dataset = sdk_workset
    path = tmp_path/'migration/offline-replay-pairs-v1'/dataset/'status.json'
    monkeypatch.setattr(queue,'lock_owner_pid',lambda _path: 123)
    value = {'contract':worker.CONTRACT,'dataset':dataset,'state':'D_archive_committed',
        'source_identity':'a'*64,'observed_at_epoch':NOW,'progress':{'stage':'releasing_E_published_packs'},
        'D_archive_committed':True,'E_archive_cleanup':{'state':'completed'},
        'C_retirement_progress':{'files_completed':1200,'files_total':4000,
            'allocated_bytes_reclaimed':5242880,'allocated_bytes_total':16777216}}
    save(path,value)
    observed = ops.offline_replay_pair_tasks(tmp_path,workspace_checked=True)
    row = next(row for row in observed if row['subject']==dataset)
    assert row['phase'] == 'offline_retirement_dependencies'
    assert row['metrics']['candidate_C_files_reclaimed'] == 1200
    assert row['metrics']['candidate_C_allocated_bytes_reclaimed'] == 5242880
    value.update(state='waiting_retry', error='archived working set has an old C inode consumer',
                 progress={'stage':'waiting_C_inode_references'})
    save(path,value)
    projection,_ = ops.offline_replay_projection(tmp_path,{},now=NOW)
    public = ops.public_status({'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW),'tasks':[],
        'offline_replay_projection':projection},now=NOW)
    row = next(row for row in public['tasks'] if row['subject']==dataset)
    assert row['phase'] == 'offline_retirement_dependencies'
    assert row['state'] == 'blocked' and row['reason_code'] == 'offline_replay_consumer_busy'
    assert row['metrics']['candidate_C_files_reclaimed'] == 1200
    assert row['lifecycle_forecast']['state'] == 'blocked'
    assert row['eta']['completion_at_utc'] is None


def test_pinned_research_retirements_have_safe_distinct_public_categories(tmp_path):
    old = 'c'*64
    names = ['completed-tw-forward-'+'a'*64, 'completed-tw-forward-'+'b'*64,
             'artifact-tw-day-trade-multi-basis-22-effective-rank-projection-l1-capital10m-v1',
             'artifact-tw-day-trade-v8-combined-annual-log-cash-v5']
    save(tmp_path/'migration/source-local-exact-repack/retirement-queue-status.json', {
        'contract': 'stockagent.source_local_repack_queue.v1.retirement-status', 'observed_at_epoch': NOW,
        'entries': [{'dataset': name, 'old_manifest_sha256': old, 'mode': 'direct',
                     'state': 'waiting_retry', 'reason': 'retirement_pinned'} for name in names]})
    rows = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    public = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW),
                                'tasks': rows}, now=NOW)['tasks']
    labels = [row['label'] for row in public]
    assert len(labels) == len(set(labels)) == 4
    assert sum('台股研究回傳產物' in label for label in labels) == 2
    assert sum('台股當沖研究產物' in label for label in labels) == 2
    assert all(' #' in label for label in labels)
    assert all(name not in json.dumps(public, ensure_ascii=False) for name in names)
    assert ops.source_subject('completed-tw-forward-not-a-fixed-hash') == 'other-cold-dataset'


@pytest.mark.parametrize(('state', 'visible_state', 'reason'), [
    ('ready', 'waiting', 'edge_reader_monitoring'),
    ('recovered', 'waiting', 'edge_reader_monitoring'),
    ('remote_unavailable', 'blocked', 'edge_reader_remote_unavailable'),
    ('base_not_enrolled', 'blocked', 'edge_reader_base_missing'),
    ('reader_intact', 'blocked', 'edge_reader_runtime_wait'),
    ('waiting_trading', 'waiting', 'edge_reader_trading_deferred'),
    ('release_mismatch', 'blocked', 'edge_reader_identity_changed'),
    ('retrying', 'blocked', 'edge_reader_retry'),
    ('disabled', 'waiting', 'edge_reader_disabled'),
])
def test_edge_reader_recovery_monitor_has_no_payload_or_nas_claim(tmp_path, state, visible_state, reason):
    save(tmp_path/'migration/edge-reader-recovery-v1/status.json', {
        'contract': 'stockagent.edge_reader_recovery_queue.v1', 'apply': True,
        'state': state, 'reader_manifest_sha256': 'a'*64, 'observed_at_epoch': NOW,
        'probe_dataset_manifest_sha256': 'b'*64, 'last_recovered_at_epoch': NOW-10,
        'remote_payload_fetched': False, 'market_payload_deleted': False, 'NAS_accepted': False})
    row, = ops.edge_reader_recovery_tasks(tmp_path, workspace_checked=True)
    assert (row['state'], row['reason'], row['node_id']) == (visible_state, reason, 'vastai1T')
    public = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW),
                                'tasks': [row]}, now=NOW)
    item, = public['tasks']
    assert not item['complete_evidence'] and '不下載或驗證市場內容' in item['scope']
    assert item['metrics']['edge_reader_last_recovered_epoch'] == NOW-10
    assert 'a'*64 not in json.dumps(public)


def test_edge_reader_recovery_monitor_rejects_missing_proof_and_wrong_scope(tmp_path):
    path = tmp_path/'migration/edge-reader-recovery-v1/status.json'
    data = {'contract': 'stockagent.edge_reader_recovery_queue.v1', 'apply': True,
            'state': 'ready', 'reader_manifest_sha256': 'a'*64, 'observed_at_epoch': NOW,
            'remote_payload_fetched': False, 'market_payload_deleted': False, 'NAS_accepted': False}
    save(path, data)
    assert ops.edge_reader_recovery_tasks(tmp_path, workspace_checked=True) == []
    data['probe_dataset_manifest_sha256'] = 'b'*64
    data['NAS_accepted'] = True
    save(path, data)
    assert ops.edge_reader_recovery_tasks(tmp_path, workspace_checked=True) == []
    assert ops.edge_reader_recovery_tasks(tmp_path, workspace_checked=False) == []


@pytest.mark.parametrize(('status', 'state', 'reason'), [
    ('scan_batch_processed', 'waiting', None),
    ('deferred_existing_folder_scan', 'waiting', 'cold_scan_owner_busy'),
    ('retry_partial_failure', 'blocked', 'cold_scan_retry_error'),
])
def test_cold_scan_notification_reports_only_the_observed_source_queue(tmp_path, status, state, reason):
    path = tmp_path/'latest.json'
    save(path, {'schema_version': 1, 'status': status, 'observed_at_utc': ops.iso(NOW),
                'pending_after': 23, 'acknowledged_count': 8, 'elapsed_seconds': 19.84,
                'peer_convergence': 'not_checked', 'release_verification': 'not_checked',
                'datasets': [{'dataset': 'sensitive-private-name'}]})
    row, = ops.cold_scan_notification_tasks(path)
    assert (row['state'], row['reason']) == (state, reason)
    assert row['metrics'] == {'cold_scan_pending': 23, 'cold_scan_last_acks': 8,
                              'cold_scan_last_elapsed_seconds': 20}
    public = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW),
                                'tasks': [row]}, now=NOW)
    item, = public['tasks']
    assert item['metrics']['cold_scan_pending'] == 23 and not item['complete_evidence']
    assert '不表示 Vast 已同步' in item['scope']
    assert 'sensitive-private-name' not in json.dumps(public)


def test_cold_scan_notification_rejects_invalid_or_missing_receipt(tmp_path):
    path = tmp_path/'latest.json'
    assert ops.cold_scan_notification_tasks(path) == []
    save(path, {'schema_version': 1, 'status': ['invalid']})
    assert ops.cold_scan_notification_tasks(path) == []


@pytest.mark.parametrize(('state', 'public_state', 'phase', 'reason'), [
    ('waiting_reader', 'blocked', 'v3_reader_check', 'v3_reader_unavailable'),
    ('reader_ready', 'waiting', 'v3_reader_check', None),
    ('idle', 'waiting', 'v3_reader_idle', 'v3_reader_no_pending'),
])
def test_v3_reader_activation_monitor_never_claims_d_publication(tmp_path, state, public_state, phase, reason):
    now = time.time()
    save(tmp_path/'migration/source-local-exact-repack/v3-reader-activation-status.json', {
        'contract': 'stockagent.v3_reader_activation_queue.v1', 'apply': True,
        'state': state, 'observed_at_epoch': now, 'candidate_count': 4, 'blocked_count': 1,
        'last_activated_count': 2, 'last_activated_at_epoch': now})
    row, = ops.v3_reader_activation_tasks(tmp_path, workspace_checked=True)
    assert (row['state'], row['phase'], row['reason']) == (public_state, phase, reason)
    assert row['metrics']['v3_activated_last'] == 2 and not row['complete_evidence']
    public = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(now), 'tasks': [row]}, now=now)
    assert len(public['tasks']) == 1 and not public['tasks'][0]['complete_evidence']
    assert '不表示 D 已安裝' in public['tasks'][0]['scope']


def test_foreign_head_monitor_distinguishes_peer_wait_from_retirement(tmp_path):
    from stockagent.data_sync import authoritative_head_handoff as authority
    now = time.time()
    root = tmp_path/'migration/authoritative-head-handoffs'
    requests = []
    for name, digest, state in (('dataset-a', 'a'*64, 'moved'), ('dataset-b', 'b'*64, 'completed')):
        request = {'dataset': name, 'old_manifest_sha256': digest}
        stage = root/name/digest
        stage.mkdir(parents=True)
        authority._save(stage, {'contract': authority.CONTRACT, 'request': request, 'state': state})
        requests.append(request)
    save(tmp_path/'migration/source-local-exact-repack/foreign-head-handoff-status.json', {
        'contract': 'stockagent.foreign_head_handoff_queue.v1', 'apply': True,
        'observed_at_epoch': now, 'candidate_count': 61,
        'recovered': [{**requests[0], 'state': 'waiting_peer'}]})
    rows = ops.foreign_head_handoff_tasks(tmp_path, workspace_checked=True)
    assert len(rows) == 2
    summary, pending = rows
    assert summary['metrics'] == {'foreign_head_candidates': 61, 'foreign_head_completed': 1,
                                  'foreign_head_pending': 1}
    assert pending['reason'] == 'foreign_head_peer_pending' and not pending['complete_evidence']
    assert pending['checked_at_utc'] == ops.iso(now)
    public = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(now), 'tasks': rows}, now=now)
    assert len(public['tasks']) == 2 and all(not item['complete_evidence'] for item in public['tasks'])
    assert str(tmp_path) not in json.dumps(public) and 'dataset-a' not in json.dumps(public)
    assert ops.foreign_head_handoff_tasks(tmp_path, workspace_checked=False) == []


@pytest.mark.parametrize('age,expected', [(0, 'blocked'), (13*3600, 'waiting'), (-121, 'waiting')])
def test_zero_exact_handoff_candidates_does_not_hide_other_current_source_heads(tmp_path, age, expected):
    now = time.time()
    (tmp_path/'migration/authoritative-head-handoffs').mkdir(parents=True)
    save(tmp_path/'migration/source-local-exact-repack/foreign-head-handoff-status.json', {
        'contract': 'stockagent.foreign_head_handoff_queue.v1', 'apply': True,
        'observed_at_epoch': now, 'candidate_count': 0})
    layout = {'contract': 'stockagent.d_pack_layout_inventory.v1.presence',
              'observed_at_utc': ops.iso(now-age), 'dataset_inventory': [
                  {'authority': 'public', 'dataset': 'private/path/not-for-browser', 'current_layout': 'mixed'}]}
    row, = ops.foreign_head_handoff_tasks(tmp_path, workspace_checked=True, layout=layout, now=now)
    assert row['state'] == expected and row['complete_evidence'] is False
    public = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(now),
                                'tasks': [row]}, now=now)
    if expected == 'blocked':
        assert public['tasks'][0]['reason_code'] == 'foreign_head_mixed_sources'
        assert public['tasks'][0]['eta']['completion_at_utc'] is None
    assert 'private/path' not in json.dumps(public)


def test_every_registered_operation_has_a_public_scope():
    assert set(ops.LABELS) <= set(ops.SCOPES)


def test_interrupted_carrier_native_launch_timeout_retries_without_identity_failure(tmp_path, monkeypatch):
    from stockagent.data_sync import interrupted_carrier_placement as placement
    monkeypatch.setattr(placement, 'D', tmp_path/'destination')
    monkeypatch.setattr(placement, 'OBSERVATION', tmp_path/'observation.json')
    monkeypatch.setattr(placement, '_journal', lambda: {'state':'copying', 'direction':'to_d',
        'observed_at_epoch':1, 'bytes':placement.SIZE})
    save(placement.OBSERVATION, {'state':'deferred','reason':'WSL UtilAcceptVsock: accept4 failed 110'})
    row, = ops.interrupted_carrier_tasks(now=NOW)
    assert row['state'] == 'waiting' and row['reason'] == 'interrupted_carrier_native_bridge'
    assert 'accept4' not in str(view(row))
    save(placement.OBSERVATION, {'state':'deferred','reason':'interrupted_carrier_source_generation_differs'})
    row, = ops.interrupted_carrier_tasks(now=NOW)
    assert row['state'] == 'blocked' and row['reason'] == 'retirement_identity'


def test_interrupted_carrier_copy_and_receipt_are_distinct(tmp_path, monkeypatch):
    from stockagent.data_sync import interrupted_carrier_placement as placement

    target = tmp_path/'carrier'
    target.with_name('carrier.copying').write_bytes(b'x'*16)
    monkeypatch.setattr(placement, 'E', target)
    monkeypatch.setattr(placement, 'OBSERVATION', tmp_path/'observation.json')
    receipt = {'state':'copying', 'direction':'to_e', 'observed_at_epoch':NOW,
               'bytes':placement.SIZE, 'private_reference':str(target)}
    monkeypatch.setattr(placement, '_journal', lambda: receipt)
    task, = ops.interrupted_carrier_tasks(now=NOW)
    assert task['completed_bytes'] == 16 and not task['complete_evidence']
    assert task['phase'] == 'copying_interrupted_carrier_to_E'
    receipt.update(state='on_E', destination_sha256_verified=True)
    parked, = ops.interrupted_carrier_tasks(now=NOW)
    assert parked['completed_bytes'] == placement.SIZE and not parked['complete_evidence']
    assert placement.pending_return() == 1 and parked['state'] == 'waiting'
    public = ops.public_status({'contract':ops.CONTRACT, 'observed_at_utc':ops.iso(NOW),
                                'tasks':[parked]}, now=NOW)
    assert public['tasks'][0]['phase'] == 'interrupted_carrier_on_E'
    assert str(tmp_path) not in json.dumps(public)
    receipt.update(state='returned', direction='to_d')
    returned, = ops.interrupted_carrier_tasks(now=NOW)
    assert returned['complete_evidence'] and placement.pending_return() == 0


def test_build_retirement_keeps_original_phase_and_allocations_after_the_queue_drains(tmp_path):
    path=tmp_path/'status.json'
    receipt=dict(contract='stockagent.expired_build_restore.v1',state='checking_expired_build',eligible_leases=1,
        observed_at_epoch=NOW, dataset='private-dataset',snapshot_id='private-build-id',
        progress=dict(stage='verify-cold-objects',completed_bytes=29,total_bytes=37))
    save(path, receipt)
    row,=ops.expired_build_restore_tasks(path)
    assert row['completed_bytes']==29 and row['total_bytes']==37 and not row['complete_evidence']
    assert 'private-build-id' not in json.dumps(view(row))
    receipt.update(state='no_expired_build_leases',eligible_leases=0,
        last_retirement=dict(manifest_sha256='f'*64,encoded_and_E_SHA_checked=True,full_D_decode=False,
                             observed_at_epoch=NOW-60,reclaimed_single_link_bytes=71))
    save(path,receipt)
    row,=ops.expired_build_restore_tasks(path)
    public,=view(row)['tasks']
    assert public['complete_evidence'] and public['metrics']['archive_E_reclaimed_bytes']==71
    assert public['phase']=='build_restore_retired' and public['observed_at_utc']==ops.iso(NOW-60)
    receipt['last_retirement']['manifest_sha256']='wrong'
    save(path,receipt)
    assert not ops.expired_build_restore_tasks(path)


def test_idle_research_capacity_receipt_separates_active_readback_from_reclaim(tmp_path):
    path = tmp_path / 'idle-research.json'
    receipt = {'contract': 'stockagent.archived_working_sets.v1.idle_research_retirement',
               'observed_at_epoch': NOW, 'state': 'checking_research_copy', 'target_bytes': 96 * 1024**3,
               'available_bytes': 81 * 1024**3}
    save(path, receipt)
    row, = ops.idle_research_restore_tasks(path)
    assert row['state'] == 'running' and row['phase'] == 'build_restore_tree'
    assert not row['complete_evidence'] and row['completed_bytes'] is None
    event = {'stage': 'verify-cold-objects', 'completed_items': 2, 'total_items': 3,
             'completed_bytes': 7, 'total_bytes': 9}
    save(path, {**receipt, 'check_started_at_epoch': NOW-5, 'progress': event})
    row, = ops.idle_research_restore_tasks(path)
    assert row['phase'] == 'verify-cold-objects' and row['completed_bytes'] == 7
    assert row['total_bytes'] == 9 and row['complete_evidence'] is False
    save(path, {**receipt, 'check_started_at_epoch': NOW-1, 'progress': event})
    retry, = ops.idle_research_restore_tasks(path)
    assert retry['generation'] != row['generation']
    save(path, {**receipt, 'state': 'target_met', 'available_bytes': 100 * 1024**3,
                'reclaimed_single_link_bytes': 19 * 1024**3})
    row, = ops.idle_research_restore_tasks(path)
    assert row['state'] == 'completed' and row['complete_evidence']
    assert row['metrics']['archive_E_reclaimed_bytes'] == 19 * 1024**3


def test_frozen_preparation_status_reports_phases_without_private_paths(tmp_path):
    path = tmp_path / 'status.json'
    receipt = dict(contract='stockagent.frozen_preparation_retirement.v1', observed_at_epoch=NOW,
        state='verifying', completed_items=0, progress={'dataset':'private-state',
            'stage':'packing-frozen-database','completed_bytes':20,'total_bytes':32})
    path.write_text(json.dumps(receipt))
    rows = ops.frozen_preparation_retirement_tasks(path)
    assert rows[0]['state'] == 'running' and rows[0]['completed_bytes'] == 20
    assert rows[0]['phase'] == 'encode-and-check-receipts'
    assert rows[0]['complete_evidence'] is False
    receipt['completed_items'] = 1
    path.write_text(json.dumps(receipt))
    next_batch, = ops.frozen_preparation_retirement_tasks(path)
    assert next_batch['generation'] != rows[0]['generation']
    next_batch['eta'] = {'state':'estimated', 'remaining_seconds':60, 'completion_at_utc':ops.iso(NOW+60)}
    local = ops.public_status({'contract':ops.CONTRACT, 'observed_at_utc':ops.iso(NOW),
                               'tasks':[next_batch]}, now=NOW)['local_migration_eta']
    assert local['known_completion_at_utc'] == ops.iso(NOW+60)
    receipt.update(state='headroom_met', progress=None, reclaimed_allocated_bytes=64,
                   completed_items=1, completed=[{'state':'retired', 'D_readback':True,
                       'reclaimed_allocated_bytes':64,'stage':'/private/source-path'}])
    path.write_text(json.dumps(receipt))
    public = ops.public_status({'contract':ops.CONTRACT, 'observed_at_utc':ops.iso(NOW),
                                'tasks':ops.frozen_preparation_retirement_tasks(path)}, now=NOW)
    row = public['tasks'][0]
    assert row['complete_evidence'] and row['metrics']['archive_E_reclaimed_bytes'] == 64
    assert '/private/source-path' not in json.dumps(public)

    receipt.update(completed=[], completed_items=0, reclaimed_allocated_bytes=0,
                   decision={'state':'headroom_met', 'available_bytes':128, 'target_bytes':96})
    path.write_text(json.dumps(receipt))
    row, = ops.frozen_preparation_retirement_tasks(path)
    assert row['state'] == 'completed' and row['phase'] == 'archive_return_ready'
    assert row['metrics']['archive_E_reclaimed_bytes'] == 0


def test_frozen_retirement_queue_reports_candidate_separately_from_freed_bytes(tmp_path):
    path = tmp_path/'status.json'
    save(path, {'contract':'stockagent.frozen_preparation_retirement.v1','observed_at_epoch':NOW,
        'state':'verifying','reclaimed_allocated_bytes':7,'progress':{'dataset':'news-fulltext-local',
            'stage':'waiting_catalog_retirement_turn','allocated_bytes':1000}})
    row, = ops.frozen_preparation_retirement_tasks(path)
    assert row['state']=='waiting' and row['phase']=='waiting_catalog_retirement_turn'
    visible, = view(row)['tasks']
    assert visible['metrics']['archive_E_reclaimed_bytes']==7
    assert visible['metrics']['archive_E_candidate_bytes']==1000
    assert not visible['complete_evidence']


def test_local_forecast_includes_unattributed_archives_and_reader_handoffs():
    now = time.time()
    rows = [ops.task('staged_cold_attribution', 'legacy-objects', state='blocked', observed=now,
                     reason='staged_cold_unresolved'),
            ops.task('foreign_head_handoff', 'heads', state='blocked', observed=now,
                     reason='foreign_head_mixed_sources')]
    public = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(now),
                                'tasks': rows}, now=now)
    assert public['local_migration_eta']['blocked_tasks'] == 2
    assert public['local_migration_eta']['unestimated_tasks'] == 2
    for stage in public['flow']:
        if stage['id'] in {'identify_legacy', 'head_handoff'}:
            assert stage['branch'] == 'local_migration' and stage['required_for_local_migration']
            assert stage['blocked_tasks'] == 1 and stage['known_current_step_completion_at_utc'] is None


@pytest.mark.parametrize(('state', 'phase', 'reason'), [
    ('planned', 'foreign_head_recovery', 'foreign_head_recovery_pending'),
    ('peer_confirmed', 'foreign_head_release_pin', 'foreign_head_release_pin_pending'),
])
def test_foreign_head_monitor_reports_each_recovery_stage(tmp_path, state, phase, reason):
    from stockagent.data_sync import authoritative_head_handoff as authority
    request = {'dataset': 'dataset-a', 'old_manifest_sha256': 'a'*64}
    stage = tmp_path/'migration/authoritative-head-handoffs'/request['dataset']/request['old_manifest_sha256']
    stage.mkdir(parents=True)
    authority._save(stage, {'contract': authority.CONTRACT, 'request': request, 'state': state})
    save(tmp_path/'migration/source-local-exact-repack/foreign-head-handoff-status.json', {
        'contract': 'stockagent.foreign_head_handoff_queue.v1', 'apply': True,
        'observed_at_epoch': time.time(), 'candidate_count': 1})
    _summary, row = ops.foreign_head_handoff_tasks(tmp_path, workspace_checked=True)
    assert row['phase'] == phase and row['reason'] == reason and not row['complete_evidence']


def test_bybit_staging_is_a_separate_source_not_a_completed_handoff(tmp_path, monkeypatch):
    from scripts import run_workspace_source_staging as queue

    name, relative, marker = queue.BYBIT_STREAM_SCOPE
    item = {'name': name, 'source': relative, 'marker': marker,
            'catalog_source': 'data_bybit', 'budget_bytes': 1024,
            'seed_hardlinks': False, 'copy_mode': 'source_stream_no_readback'}
    monkeypatch.setattr(queue, 'ROOT', tmp_path)
    monkeypatch.setattr(queue, 'load_sources', lambda _path: [item])
    monkeypatch.setattr(queue, 'verified_report', lambda *_args: None)
    monkeypatch.setattr(ops, '_staging_e_io', lambda *_args: 7)
    workspace = tmp_path / 'workspace'
    source, destination, evidence, _ = queue.paths(item, workspace)
    save(evidence / 'intent.json', {'contract': 'workspace_exact_relocation_v1',
         'state': 'indexed', 'source': str(source), 'destination': str(destination),
         'files': 2, 'logical_bytes': 100, 'started_at_epoch': NOW - 5})
    save(evidence / 'progress.json', {'state': 'source_stream_copy', 'files_completed': 1,
         'bytes_completed': 30, 'observed_at_epoch': NOW})
    row, = ops.workspace_source_staging_tasks(tmp_path, tmp_path / 'config.json', workspace, now=NOW)
    assert (row['subject'], row['state'], row['phase']) == (
        'bybit-market', 'running', 'workspace_source_stream_copy')
    public = view(row)['tasks'][0]
    assert 'Bybit' in public['label']
    assert not public['complete_evidence']
    assert public['progress']['completed_bytes'] == 30
    assert public['progress']['total_bytes'] == 100


@pytest.mark.parametrize('done', [False, True])
def test_offline_repair_handoff_is_assessed_by_its_own_owner(done):
    staged = ops.task('workspace_source_staging', 'offline-stage', state='completed',
                      phase='workspace_source_stream_staged', observed=NOW, proof=True)
    staged['subject'] = 'tw-daytrade-offline-repair'
    handoff = ops.task('offline_repair_handoff', 'offline-handoff',
                       state='completed' if done else 'blocked',
                       phase='offline_repair_C_retired' if done else 'handoff_source_queued',
                       observed=NOW, proof=done, reason=None if done else 'source_or_copy_recheck_required')
    handoff['subject'] = 'tw-daytrade-offline-repair'
    result = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW),
                                'tasks': [staged, handoff]}, now=NOW)
    flow = next(row for row in result['flow'] if row['id'] == 'e_handoff')
    assert flow['unassessed_source_count'] == 0
    assert flow['state'] == ('completed' if done else 'blocked')


def test_raw_minute_existing_d_reuse_has_its_own_honest_public_scope():
    row = ops.task('handoff_index_archive', 'example', state='running',
                   phase='handoff_source_retirement_plan', observed=NOW)
    row['subject'] = 'tw-minute-source-workspace'
    public = ops.public_status({'contract':ops.CONTRACT, 'observed_at_utc':ops.iso(NOW),
                                'tasks':[row]}, now=NOW)['tasks'][0]
    assert public['label'] == 'C 舊副本回收 · 永豐分鐘原始資料'
    assert '沿用逐項比對相符並固定的 D 封裝' in public['scope']
    assert '不代表獨立還原或 NAS 驗收' in public['scope']


def test_raw_minute_direct_public_coverage_never_creates_a_fake_merge_blocker(tmp_path, monkeypatch):
    from scripts import prepare_handoff_index_archive as cli
    from stockagent.data_sync import index_archive_existing
    name = 'tw-minute-source-workspace'
    monkeypatch.setattr(cli, 'ENROLLED', {'source':(name, ['.download.lock'], True)})
    monkeypatch.setattr(index_archive_existing, 'receipt_matches', lambda *_args:True)
    root = tmp_path/'migration/handoff-index-archive-v1'; root.mkdir(parents=True)
    receipt = {'dataset':name, 'old_manifest_sha256':'a'*64,
               'source_mode':'retained_handoff_C_index', 'state':'existing_D_head_matches_source_inventory'}
    value = {'contract':cli.CONTRACT, 'dataset':name, 'state':'C_payload_retired_root_and_locks_preserved',
             'C_payload_deleted':True, 'source_identity':'a'*64, 'prepared_sha256':'b'*64,
             'observed_at_epoch':NOW, 'D_archive_committed':True, 'D_publication':receipt,
             'D_E_stage_cleanup_complete':True,
             'C_retirement':{'state':'C_payload_retired_root_and_lock_preserved','prepared_sha256':'b'*64}}
    (root/(name+'.status.json')).write_text(json.dumps(value))
    rows = ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
    assert len(rows) == 2 and all(row['state'] == 'completed' for row in rows)
    assert rows[1]['phase'] == 'handoff_source_D_direct_reused'


def test_remote_return_projects_one_cycle_without_claiming_full_history(tmp_path):
    path = tmp_path/'remote-ingress-status.json'
    value = {'automation_contract': 'cold-return-v4-bounded-confirmations', 'state': 'cycle-complete',
             'apply': True, 'observed_at_epoch': NOW, 'observed': 52, 'eligible': 44, 'published': 1,
             'pending_return_count': 0, 'pending_return_limit': 32,
             'rows': [{'action': 'published', 'relative_root': '/private/run'},
                      *[{'action': 'return-cycle-limit', 'receipt': '/private/receipt'} for _ in range(43)]]}
    path.write_text(json.dumps(value))
    row, = ops.remote_return_tasks(path)
    public = view(row)['tasks'][0]
    assert public['state'] == 'waiting' and not public['complete_evidence']
    assert public['metrics']['remote_observed'] == 52
    assert public['metrics']['remote_eligible'] == 44
    assert public['metrics']['remote_published'] == 1
    assert public['metrics']['remote_cycle_deferred'] == 43
    assert public['progress']['percent'] is None
    assert '/private' not in json.dumps(public)


def test_remote_return_exposes_unavailable_wave_without_private_details(tmp_path):
    path = tmp_path/'return.json'
    path.write_text(json.dumps({'automation_contract':'cold-return-v4-bounded-confirmations',
        'state':'cycle-complete', 'apply':True, 'observed_at_epoch':NOW,
        'rows':[{'action':'waiting-fixed-release-unavailable','relative_root':'/secret',
                 'error_type':'SnapshotError'}]}))
    public = view(ops.remote_return_tasks(path)[0])['tasks'][0]
    assert public['state'] == 'blocked' and public['reason_code'] == 'remote_return_release_unavailable'
    assert '/secret' not in json.dumps(public)


def test_remote_return_exposes_user_deferred_restore_as_waiting(tmp_path):
    path = tmp_path/'return.json'
    path.write_text(json.dumps({'automation_contract':'cold-return-v4-bounded-confirmations',
        'state':'cycle-complete', 'apply':True, 'observed_at_epoch':NOW,
        'rows':[{'action':'confirming-held-wave',
                 'source_retirement':{'state':'recovery-deferred-user-migration','deleted':False}}]}))
    public = view(ops.remote_return_tasks(path)[0])['tasks'][0]
    assert public['state'] == 'waiting' and public['reason_code'] == 'recovery_deferred_user_migration'
    assert public['eta']['state'] == 'unknown'


def test_remote_return_displays_deferred_restore_separately_from_transport_capacity(tmp_path):
    path = tmp_path/'return.json'
    path.write_text(json.dumps({'automation_contract':'cold-return-v4-bounded-confirmations',
        'state':'cycle-complete', 'apply':True, 'observed_at_epoch':NOW,
        'observed':2, 'eligible':1, 'published':0, 'pending_return_count':3,
        'pending_return_limit':32, 'deferred_return_count':29, 'rows':[]}))
    public = view(ops.remote_return_tasks(path)[0])['tasks'][0]
    assert public['metrics']['remote_pending_confirmation'] == 3
    assert public['metrics']['remote_confirmation_limit'] == 32
    assert public['metrics']['remote_deferred_recovery'] == 29
    assert not public['complete_evidence']


def test_remote_return_projects_separately_timed_cache_pressure_observation(tmp_path):
    path = tmp_path/'return.json'
    path.write_text(json.dumps({'automation_contract':'cold-return-v4-bounded-confirmations',
        'state':'cycle-complete', 'apply':True, 'observed_at_epoch':NOW,
        'observed':0, 'eligible':0, 'published':0, 'rows':[]}))
    (tmp_path/'remote-cache-pressure.json').write_text(json.dumps({
        'contract':'stockagent.remote_cache_pressure_observation.v1','state':'checked',
        'observed_at_epoch':NOW-90, 'available_before_bytes':80, 'available_after_bytes':90,
        'removed_allocated_bytes':10, 'threshold_bytes':100, 'private_detail':'/secret'}))
    public = view(ops.remote_return_tasks(path)[0])['tasks'][0]
    assert public['metrics']['remote_cache_available_bytes'] == 90
    assert public['metrics']['remote_cache_threshold_bytes'] == 100
    assert public['metrics']['remote_cache_reclaimed_bytes'] == 10
    assert public['metrics']['remote_cache_observed_epoch'] == int(NOW-90)
    assert '/secret' not in json.dumps(public)
    cache = json.loads((tmp_path/'remote-cache-pressure.json').read_text())
    cache.update(state='partial', profile_issues=1)
    (tmp_path/'remote-cache-pressure.json').write_text(json.dumps(cache))
    public = view(ops.remote_return_tasks(path)[0])['tasks'][0]
    assert public['metrics']['remote_cache_profile_issues'] == 1
    cache.update(state='waiting', error_type='private problem')
    (tmp_path/'remote-cache-pressure.json').write_text(json.dumps(cache))
    public = view(ops.remote_return_tasks(path)[0])['tasks'][0]
    assert public['metrics']['remote_cache_failure_epoch'] == int(NOW-90)
    assert 'private problem' not in json.dumps(public)


@pytest.mark.parametrize('phase,expected', [
    ('discovering-completed-runs', 'remote_return_discovery'),
    ('transferring-from-origin', 'remote_return_transfer'),
    ('publishing-d-cold', 'remote_return_publish'),
    ('verifying-held-cold-wave', 'remote_return_confirmation'),
    ('prestage-e-transfer', 'remote_return_e_prestage'),
    ('prestage-e-content-proof', 'remote_return_e_check'),
    ('new-unrecognized-phase', 'working'),
])
def test_remote_return_running_stage_is_not_a_completion_receipt(tmp_path, phase, expected):
    path = tmp_path/'status.json'
    path.write_text(json.dumps({'automation_contract': 'cold-return-v4-bounded-confirmations',
        'state': 'cycle-running', 'phase': phase, 'observed_at_epoch': NOW,
        'source_files': 64, 'source_logical_bytes': 1000, 'current_root': '/private/run'}))
    row, = ops.remote_return_tasks(path)
    public = view(row)['tasks'][0]
    assert public['state'] == 'running' and public['phase'] == expected
    assert public['progress']['total_bytes'] == 1000
    assert public['progress']['completed_bytes'] is None and not public['complete_evidence']
    assert '/private' not in json.dumps(public)


def test_remote_return_keeps_previous_cycle_counts_during_a_new_cycle(tmp_path):
    path = tmp_path/'status.json'
    path.write_text(json.dumps({'automation_contract': 'cold-return-v4-bounded-confirmations',
        'state': 'cycle-running', 'phase': 'publishing-d-cold', 'observed_at_epoch': NOW,
        'last_completed_summary': {'observed_at_epoch': NOW-100, 'observed': 52, 'eligible': 44,
            'published': 1, 'deferred': 43, 'pending_return_count': 0, 'pending_return_limit': 32}}))
    public = view(ops.remote_return_tasks(path)[0])['tasks'][0]
    assert public['state'] == 'running' and not public['complete_evidence']
    assert public['metrics']['remote_cycle_deferred'] == 43
    assert public['metrics']['remote_summary_epoch'] == int(NOW-100)
    assert public['progress']['percent'] is None


def test_remote_return_failure_and_capacity_are_visible_without_private_diagnostics(tmp_path):
    path = tmp_path/'status.json'
    value = {'automation_contract': 'cold-return-v4-bounded-confirmations',
             'state': 'cycle_failed', 'observed_at_epoch': NOW, 'remote_exit_code': 255,
             'diagnostics': '/private/ssh.log'}
    path.write_text(json.dumps(value))
    public = view(ops.remote_return_tasks(path)[0])['tasks'][0]
    assert public['state'] == 'blocked' and public['reason_code'] == 'remote_return_connection_failed'
    assert '/private' not in json.dumps(public)
    value.update(state='cycle-complete', apply=True, rows=[{'action': 'waiting-local-capacity'}])
    path.write_text(json.dumps(value))
    public = view(ops.remote_return_tasks(path)[0])['tasks'][0]
    assert public['state'] == 'blocked' and public['reason_code'] == 'remote_return_capacity'


def test_remote_return_rejects_unapplied_or_foreign_status(tmp_path):
    path = tmp_path/'status.json'
    path.write_text(json.dumps({'automation_contract': 'cold-return-v4-bounded-confirmations',
        'state': 'cycle-complete', 'observed_at_epoch': NOW, 'apply': False, 'rows': []}))
    row, = ops.remote_return_tasks(path)
    assert row['state'] == 'unknown' and not row['complete_evidence']
    path.write_text(json.dumps({'automation_contract': 'other',
        'state': 'cycle-running', 'observed_at_epoch': NOW}))
    row, = ops.remote_return_tasks(path)
    assert row['state'] == 'unknown' and not row['complete_evidence']


def test_source_pause_is_pending_until_worker_observes_this_request(tmp_path):
    marker = {'contract': 'stockagent.source_replication_migration_pause.v1',
              'paused': True, 'requested_at_epoch': NOW}
    (tmp_path/'source-replication-migration-pause.json').write_text(json.dumps(marker))
    path = tmp_path/'source-replication-status.json'
    path.write_text(json.dumps({'state': 'paused_for_user_migration', 'observed_at_epoch': NOW-1}))
    row, = ops.source_replication_pause_tasks(tmp_path)
    assert row['state'] == 'waiting' and not row['complete_evidence']
    path.write_text(json.dumps({'state': 'paused_for_user_migration', 'observed_at_epoch': NOW+1}))
    row, = ops.source_replication_pause_tasks(tmp_path)
    assert row['state'] == 'completed' and row['complete_evidence']


def test_handoff_source_progress_separates_E_preparation_and_C_retirement(tmp_path):
    root = tmp_path/'migration/handoff-source-repack-v1'
    root.mkdir(parents=True)
    path = root/'coinmetrics-community.status.json'
    value = {'contract': 'stockagent.handoff_source_repack.v1', 'dataset': 'coinmetrics-community',
             'state': 'running', 'original_manifest_sha256': 'a'*64, 'observed_at_epoch': NOW,
             'files_total': 10, 'logical_bytes_total': 100,
             'progress': {'stage': 'streaming_source_into_E_packs', 'files_completed': 5,
                          'logical_bytes_processed': 60}}
    path.write_text(json.dumps(value))
    row, = ops.handoff_source_repack_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == 'running' and row['phase'] == 'handoff_source_packing'
    assert row['completed_bytes'] == 60 and not row['complete_evidence']
    value.update(state='E_source_hashed_prepared', C_payload_deleted=False)
    path.write_text(json.dumps(value))
    row, = ops.handoff_source_repack_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == 'waiting' and row['phase'] == 'handoff_source_prepared'
    value.update(state='C_payload_retired_root_and_lock_preserved', C_payload_deleted=True,
                 prepared_sha256='b'*64, C_retirement={'state': 'C_payload_retired_root_and_lock_preserved',
                 'prepared_sha256': 'b'*64, 'files_removed': 9, 'logical_bytes_removed': 100,
                 'estimated_allocated_bytes_reclaimed': 112})
    path.write_text(json.dumps(value))
    row, = ops.handoff_source_repack_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == 'completed' and row['complete_evidence']
    assert row['metrics']['reclaimed_allocated_bytes'] == 112


def test_handoff_queue_shows_queued_retry_and_unpublished_D_independently(tmp_path):
    root = tmp_path/'migration/handoff-source-repack-v1'
    root.mkdir(parents=True)
    value = {'contract': 'stockagent.handoff_source_repack.v1', 'dataset': 'coinmetrics-community',
             'state': 'C_payload_retired_root_and_lock_preserved', 'C_payload_deleted': True,
             'D_new_head_committed': False, 'prepared_sha256': 'a'*64, 'observed_at_epoch': NOW,
             'C_retirement': {'state': 'C_payload_retired_root_and_lock_preserved', 'prepared_sha256': 'a'*64}}
    (root/'coinmetrics-community.status.json').write_text(json.dumps(value))
    (root/'queue-status.json').write_text(json.dumps({'contract': 'stockagent.handoff_source_repack_queue.v1',
        'observed_at_epoch': NOW, 'entries': [{'dataset': 'coinmetrics-community', 'state': 'completed'},
            {'dataset': 'crypto-reference', 'state': 'waiting'}, {'dataset': 'dune-crypto', 'state': 'retrying'}]}))
    rows = ops.handoff_source_repack_tasks(tmp_path, workspace_checked=True)
    assert [(row['subject'], row['phase'], row['state']) for row in rows] == [
        ('coinmetrics-community', 'handoff_source_retired', 'completed'),
        ('coinmetrics-community', 'handoff_source_D_waiting', 'blocked'),
        ('crypto-reference', 'handoff_source_queued', 'waiting'),
        ('dune-crypto', 'handoff_source_queued', 'blocked')]
    assert not rows[1]['complete_evidence'] and not rows[2]['complete_evidence']
    (root/'D-queue-status.json').write_text(json.dumps({'contract': 'stockagent.handoff_private_D_queue.v1',
        'observed_at_epoch': NOW, 'entries': [{'dataset': 'coinmetrics-community',
        'state': 'waiting_priority', 'error': 'E_only_priority'}]}))
    row = next(row for row in ops.handoff_source_repack_tasks(tmp_path, workspace_checked=True)
               if row['kind'] == 'handoff_private_d')
    assert row['state'] == 'waiting' and row['reason'] == 'waiting_E_only_priority'


def test_private_D_retirement_shows_busy_owner_then_exact_retirement(tmp_path):
    root = tmp_path/'migration/handoff-source-repack-v1'
    root.mkdir(parents=True)
    value = {'contract': 'stockagent.handoff_source_repack.v1', 'dataset': 'coinmetrics-community',
             'state': 'C_payload_retired_root_and_lock_preserved', 'C_payload_deleted': True,
             'original_manifest_sha256': 'c'*64, 'prepared_sha256': 'a'*64,
             'C_retirement': {'state': 'C_payload_retired_root_and_lock_preserved', 'prepared_sha256': 'a'*64},
             'D_new_head_committed': True, 'D_E_stage_cleanup_complete': True,
             'D_publication': {'dataset': 'coinmetrics-community', 'old_manifest_sha256': 'c'*64,
                 'new_manifest_sha256': 'd'*64, 'state': 'new_D_head_committed_from_exact_E_source'}}
    (root/'coinmetrics-community.status.json').write_text(json.dumps(value))
    (root/'queue-status.json').write_text(json.dumps({'contract': 'stockagent.handoff_source_repack_queue.v1',
        'entries': [{'dataset': 'coinmetrics-community', 'state': 'completed'}]}))
    (root/'D-retirement-queue-status.json').write_text(json.dumps({
        'contract': 'stockagent.handoff_private_D_retirement_queue.v1',
        'entries': [{'dataset': 'coinmetrics-community', 'state': 'retrying', 'error': 'owner_busy'}]}))
    rows = ops.handoff_source_repack_tasks(tmp_path, workspace_checked=True)
    row = next(row for row in rows if row['kind'] == 'handoff_private_retirement')
    assert row['state'] == 'blocked' and row['reason'] == 'handoff_private_old_owner_busy'
    value.update(D_old_release_removed=True, D_retirement={'state': 'completed', 'apply': True,
        'old_manifest_sha256': 'c'*64, 'new_manifest_sha256': 'd'*64, 'estimated_allocated_bytes_reclaimed': 123})
    (root/'coinmetrics-community.status.json').write_text(json.dumps(value))
    rows = ops.handoff_source_repack_tasks(tmp_path, workspace_checked=True)
    row = next(row for row in rows if row['kind'] == 'handoff_private_retirement')
    assert row['state'] == 'completed' and row['complete_evidence']


def test_prepack_progress_requires_live_owner_and_never_claims_C_retirement(tmp_path, monkeypatch):
    from scripts import prepare_handoff_index_archive as cli
    from scripts import run_handoff_index_archive_queue as archive_queue
    from scripts import run_handoff_index_prepack_queue as prepack_queue
    root = tmp_path/'migration/handoff-index-archive-v1'; root.mkdir(parents=True)
    monkeypatch.setattr(cli, 'ENROLLED', {'source':('dataset', [], False)})
    monkeypatch.setattr(archive_queue, 'lock_owner_pid', lambda _path:42)
    (root/'prepack-queue-status.json').write_text(json.dumps({
        'contract':prepack_queue.CONTRACT, 'state':'running', 'source':'source', 'dataset':'dataset',
        'owner_pid':42, 'observed_at_epoch':time.time()}))
    value = {'contract':cli.CONTRACT, 'dataset':'dataset', 'state':'running', 'source_identity':'a'*64,
             'observed_at_epoch':time.time(), 'files_total':100, 'logical_bytes_total':1000,
             'progress':{'stage':'streaming_source_into_E_packs', 'files_completed':30,
                         'logical_bytes_processed':300}}
    path = root/'dataset.status.json'; path.write_text(json.dumps(value))
    row, = ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == 'running' and row['phase'] == 'handoff_source_packing'
    assert row['completed_bytes'] == 300 and row['_handoff_prepack_owner']
    assert not row['complete_evidence']
    monkeypatch.setattr(archive_queue, 'lock_owner_pid', lambda _path:None)
    row, = ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == 'waiting' and not row['complete_evidence']
    value['state'] = 'E_index_source_hashed_prepared'; path.write_text(json.dumps(value))
    monkeypatch.setattr(prepack_queue, 'prepared', lambda *_args:True)
    row, = ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == 'waiting' and row['phase'] == 'handoff_source_E_prepared'
    assert not row['complete_evidence']


def test_index_archive_does_not_treat_dead_owner_heartbeat_as_running(tmp_path, monkeypatch):
    from scripts import prepare_handoff_index_archive as cli
    from scripts import run_handoff_index_archive_queue as archive_queue
    root = tmp_path/'migration/handoff-index-archive-v1'; root.mkdir(parents=True)
    monkeypatch.setattr(cli, 'ENROLLED', {'source':('dataset', [], False)})
    (root/'queue-status.json').write_text(json.dumps({'contract':archive_queue.CONTRACT,
        'owner_pid':42, 'observed_at_epoch':time.time(),
        'entries':[{'dataset':'dataset', 'source':'source', 'state':'running'}]}))
    (root/'dataset.status.json').write_text(json.dumps({'contract':cli.CONTRACT, 'dataset':'dataset',
        'state':'running', 'observed_at_epoch':time.time(),
        'progress':{'stage':'retiring_C_payload', 'files_completed':5, 'files_total':10}}))
    monkeypatch.setattr(archive_queue, 'lock_owner_pid', lambda _path:42)
    row, = ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == 'running' and row['phase'] == 'handoff_source_retiring'
    queue_path = root/'queue-status.json'
    current = json.loads(queue_path.read_text())
    current['implementation_sha256'] = next(iter(ops.LEGACY_ARCHIVE_OWNER_WALL_LIMITS))
    current['entries'][0]['started_at_epoch'] = time.time()-100
    queue_path.write_text(json.dumps(current))
    row, = ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
    assert row['reason'] == 'handoff_archive_legacy_timeout' and row['_legacy_archive_deadline'] > time.time()
    before_restart = row['generation']
    current['entries'][0]['started_at_epoch'] += 1
    queue_path.write_text(json.dumps(current))
    row, = ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
    assert row['generation'] != before_restart
    current['implementation_sha256'] = 'f'*64
    queue_path.write_text(json.dumps(current))
    row, = ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
    assert '_legacy_archive_deadline' not in row
    monkeypatch.setattr(archive_queue, 'lock_owner_pid', lambda _path:None)
    row, = ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == 'waiting' and not row['complete_evidence']


def test_legacy_archive_deadline_suppresses_an_impossible_completion_estimate():
    deadline = 2_000_000_000
    row = {'_legacy_archive_deadline':deadline,
           'eta':{'state':'estimated', 'completion_at_utc':ops.iso(deadline+60),
                  'remaining_seconds':300, 'rate_per_second':10}}
    ops.apply_legacy_archive_deadline(row)
    assert row['eta']['state'] == 'unknown' and row['eta']['completion_at_utc'] is None
    assert row['eta']['reason'] == 'handoff_archive_legacy_timeout'
    assert row['owner_deadline_at_utc'] == ops.iso(deadline)
    row = {'_legacy_archive_deadline':deadline,
           'eta':{'state':'estimated', 'completion_at_utc':ops.iso(deadline-60)}}
    ops.apply_legacy_archive_deadline(row)
    assert row['eta']['state'] == 'estimated'


def test_futures_D_coverage_reports_only_bound_inventory_evidence(tmp_path, monkeypatch):
    from scripts import run_handoff_index_archive_queue as archive_queue, run_handoff_index_coverage_queue as coverage
    from stockagent.data_sync import index_archive_existing, stream_repack
    root = tmp_path/'migration/handoff-index-archive-v1'; root.mkdir(parents=True)
    dataset, identity = 'fixture', 'a'*64
    monkeypatch.setattr(coverage, 'DATASETS', (dataset,))
    monkeypatch.setattr(archive_queue, 'lock_owner_pid', lambda _path:42)
    source = {'source_identity':identity}
    (root/(dataset+'.status.json')).write_text(json.dumps(source))
    value = {'contract':coverage.CONTRACT, 'state':'running', 'dataset':dataset, 'source_identity':identity,
             'owner_pid':42, 'observed_at_epoch':time.time(), 'started_at_epoch':time.time()-5,
             'progress':{'files_completed':5, 'files_total':10,
                         'logical_bytes_processed':50, 'logical_bytes_total':100}}
    (root/'coverage-precheck-status.json').write_text(json.dumps(value))
    row, = ops.handoff_index_coverage_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == 'running' and row['completed_items'] == 5 and not row['complete_evidence']
    value['progress'] = {'stage':'scanning_D_parent_inventory', 'inventory_items_completed':8192}
    (root/'coverage-precheck-status.json').write_text(json.dumps(value))
    row, = ops.handoff_index_coverage_tasks(tmp_path, workspace_checked=True)
    assert row['phase'] == 'handoff_index_coverage_parent_scan'
    assert row['completed_items'] == 8192 and row['total_items'] is None and row['total_bytes'] is None
    stage = root/dataset/identity; stage.mkdir(parents=True)
    proof = {'identity_sha256':'b'*64, 'snapshot_id':'snapshot', 'manifest_sha256':'c'*64,
             'files':10, 'logical_bytes':100}
    (stage/'existing-D-match.json').write_text(json.dumps(proof))
    value.update(state='completed', matched_files=10, matched_logical_bytes=100,
                 comparison_identity='b'*64, D_or_NAS_readback=False, source_files_deleted=0)
    (root/(dataset+'.coverage-status.json')).write_text(json.dumps(value))
    monkeypatch.setattr(stream_repack, '_prepared_metadata', lambda *_a, **_k: {'identity_sha256':'d'*64})
    monkeypatch.setattr(index_archive_existing, 'receipt_matches', lambda *_a, **_k:True)
    (root/'coverage-precheck-status.json').write_text(json.dumps({'contract':coverage.CONTRACT, 'state':'waiting'}))
    row, = ops.handoff_index_coverage_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == 'completed' and row['complete_evidence']
    value['comparison_identity'] = 'f'*64
    (root/(dataset+'.coverage-status.json')).write_text(json.dumps(value))
    row, = ops.handoff_index_coverage_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == 'blocked' and not row['complete_evidence']
    value.update(state='retrying', reason='PackedPublicationBusy')
    (root/(dataset+'.coverage-status.json')).write_text(json.dumps(value))
    row, = ops.handoff_index_coverage_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == 'waiting' and row['reason'] == 'handoff_index_coverage_owner_busy'


def test_index_archive_C_completion_does_not_claim_D_completion(tmp_path):
    root = tmp_path/'migration/handoff-index-archive-v1'
    root.mkdir(parents=True)
    value = {'contract': 'stockagent.handoff_index_archive.v1', 'dataset': 'binance',
        'state': 'C_payload_retired_root_and_locks_preserved', 'C_payload_deleted': True,
        'D_archive_committed': False, 'prepared_sha256': 'a'*64,
        'C_retirement': {'state': 'C_payload_retired_root_and_lock_preserved', 'prepared_sha256': 'a'*64}}
    (root/'binance.status.json').write_text(json.dumps(value))
    (root/'queue-status.json').write_text(json.dumps({'contract': 'stockagent.handoff_index_archive_queue.v1',
        'entries': [{'dataset': 'binance', 'state': 'completed'}, {'dataset': 'okx', 'state': 'waiting'}]}))
    rows = ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
    assert sorted((row['kind'], row['state']) for row in rows) == sorted([
        ('handoff_index_archive', 'completed'), ('handoff_index_D_storage', 'blocked'),
        ('handoff_index_D', 'blocked'), ('handoff_index_archive', 'waiting')])
    assert all(not row['complete_evidence'] for row in rows if row['kind'] in {'handoff_index_D_storage', 'handoff_index_D'})
    (root/'D-queue-status.json').write_text(json.dumps({'contract': 'stockagent.handoff_index_private_D_queue.v1',
        'observed_at_epoch': NOW, 'entries': [{'dataset': 'binance',
        'state': 'waiting_priority', 'error': 'E_only_priority'}]}))
    row = next(row for row in ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
               if row['kind'] == 'handoff_index_D_storage')
    assert row['state'] == 'waiting' and row['reason'] == 'waiting_E_only_priority'
    (root/'D-queue-status.json').write_text(json.dumps({'contract': 'stockagent.handoff_index_private_D_queue.v1',
        'observed_at_epoch': NOW, 'entries': [{'dataset': 'binance',
        'state': 'retrying', 'error': 'owner_busy', 'retry_after_epoch': NOW + 15}]}))
    row = next(row for row in ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
               if row['kind'] == 'handoff_index_D_storage')
    assert row['state'] == 'waiting' and row['reason'] == 'handoff_index_D_owner_busy'
    assert row['next_attempt_at_utc'] == ops.iso(NOW + 15)
    assert 'tw-minute-train-workspace' in ops.SUBJECTS


def test_index_archive_reports_each_inventory_phase_without_mixing_rates(tmp_path):
    root = tmp_path/'migration/handoff-index-archive-v1'
    root.mkdir(parents=True)
    name = 'news-fulltext-bodies-workspace'
    value = {'contract':'stockagent.handoff_index_archive.v1', 'dataset':name,
             'state':'running', 'source_identity':'a'*64, 'observed_at_epoch':time.time(),
             'files_total':100, 'logical_bytes_total':10000,
             'progress':{'stage':'checking_source_namespace',
                         'inventory_items_completed':40, 'inventory_items_total':120}}
    path = root/(name+'.status.json')
    path.write_text(json.dumps(value))
    (root/'queue-status.json').write_text(json.dumps({'contract':'stockagent.handoff_index_archive_queue.v1',
        'observed_at_epoch':time.time(), 'entries':[{'dataset':name, 'state':'running'}]}))
    row = next(r for r in ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True) if r['subject'] == name)
    assert row['phase'] == 'handoff_source_namespace' and row['state'] == 'running'
    assert row['completed_items'] == 40 and row['total_items'] == 120
    assert row['completed_bytes'] is None and row['total_bytes'] is None
    before = row['generation']
    value['progress']['stage'] = 'rechecking_source_namespace'
    value['progress']['inventory_items_completed'] = 0
    path.write_text(json.dumps(value))
    row = next(r for r in ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True) if r['subject'] == name)
    assert row['generation'] != before and row['completed_items'] == 0


def test_existing_D_inventory_comparison_reports_its_actual_work_counters():
    counters = ops._D_progress_counters({'stage': 'comparing_D_existing_inventory',
        'inventory_items_completed': 27, 'files_completed': 20, 'files_total': 40,
        'logical_bytes_processed': 500, 'logical_bytes_total': 1000})
    assert counters == {'done_items': 20, 'total_items': 40, 'done_bytes': 500, 'total_bytes': 1000}
    assert ops.SUBJECTS['tw-futures-universe725-workspace'] == '台灣期貨 725 標的訓練來源'


def test_D_publisher_parent_scan_reports_unbounded_inventory_progress(tmp_path):
    root = tmp_path/'migration/handoff-index-archive-v1'
    root.mkdir(parents=True)
    name = 'tw-futures-universe765-workspace'
    value = {'contract':'stockagent.handoff_index_archive.v1', 'dataset':name,
             'state':'C_payload_retired_root_and_locks_preserved', 'C_payload_deleted':True,
             'source_identity':'b'*64, 'prepared_sha256':'a'*64,
             'C_retirement':{'state':'C_payload_retired_root_and_lock_preserved', 'prepared_sha256':'a'*64},
             'D_progress':{'stage':'scanning_D_parent_inventory', 'inventory_items_completed':8192},
             'observed_at_epoch':time.time()}
    (root/(name+'.status.json')).write_text(json.dumps(value))
    (root/'D-queue-status.json').write_text(json.dumps({'contract':'stockagent.handoff_index_private_D_queue.v1',
        'observed_at_epoch':time.time(), 'entries':[{'dataset':name, 'state':'running'}]}))
    row = next(row for row in ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
               if row['kind'] == 'handoff_index_D_storage')
    assert row['state'] == 'running' and row['phase'] == 'handoff_index_D_parent_scan'
    assert row['completed_items'] == 8192 and row['total_items'] is None and not row['complete_evidence']
    value['D_progress'] = {'stage':'comparing_D_existing_inventory', 'files_completed':95, 'files_total':100}
    (root/(name+'.status.json')).write_text(json.dumps(value))
    (root/'D-queue-status.json').write_text(json.dumps({'contract':'stockagent.handoff_index_private_D_queue.v1',
        'observed_at_epoch':time.time(), 'entries':[{'dataset':name, 'state':'retrying', 'error':'owner_busy'}]}))
    row = next(row for row in ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
               if row['kind'] == 'handoff_index_D_storage')
    assert row['state'] == 'waiting' and row['completed_items'] is None and row['total_items'] is None


def test_D_queue_including_offline_repair_datasets_reports_live_publication(tmp_path, monkeypatch):
    from scripts import prepare_handoff_index_archive as archive, prepare_offline_repair_archive as offline

    monkeypatch.setattr(archive, 'ENROLLED', {'source': ('bybit', ['.download.lock'], True)})
    root = tmp_path / 'migration/handoff-index-archive-v1'
    root.mkdir(parents=True)
    value = {'contract': 'stockagent.handoff_index_archive.v1', 'dataset': 'bybit',
             'state': 'C_payload_retired_root_and_locks_preserved', 'C_payload_deleted': True,
             'source_identity': 'b' * 64, 'prepared_sha256': 'a' * 64,
             'C_retirement': {'state': 'C_payload_retired_root_and_lock_preserved', 'prepared_sha256': 'a' * 64},
             'D_progress': {'stage': 'streaming_D_object', 'encoded_bytes_streamed': 30,
                            'encoded_bytes_total': 100, 'objects_completed': 0, 'objects_total': 1},
             'observed_at_epoch': time.time()}
    (root / 'bybit.status.json').write_text(json.dumps(value))
    entries = [{'dataset': 'bybit', 'state': 'running'}]
    entries.extend({'dataset': name, 'state': 'completed'} for name in offline.DATASET_SCOPES)
    (root / 'D-queue-status.json').write_text(json.dumps({
        'contract': 'stockagent.handoff_index_private_D_queue.v1',
        'observed_at_epoch': time.time(), 'entries': entries}))
    row = next(row for row in ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
               if row['kind'] == 'handoff_index_D_storage')
    assert row['state'] == 'running' and row['phase'] == 'handoff_source_D_installing'
    assert row['completed_bytes'] == 30 and row['total_bytes'] == 100
    assert not row['complete_evidence']


def test_index_archive_capacity_is_bound_to_prepared_identity_and_refreshed_observation(tmp_path):
    from stockagent.data_sync import stream_repack
    from scripts.run_stream_packed_repack import D_INSTALL_RESERVE
    root = tmp_path/'migration/handoff-index-archive-v1'
    identity = 'c'*64
    stage = root/'binance'/identity
    stage.mkdir(parents=True)
    prepared = {'contract': stream_repack.CONTRACT+'.prepared', 'dataset': 'binance',
        'old_manifest_sha256': identity, 'destination_independent_readback': False,
        'source_member_sha_streamed': True, 'raw_extraction_tree_created': False,
        'source_mode': 'retained_handoff_C_index',
        'packages': [{'sha256': 'd'*64, 'bytes': 80}], 'inventory': {'sha256': 'e'*64, 'bytes': 5}}
    prepared['identity_sha256'] = stream_repack._identity(prepared)
    (stage/'prepared.json').write_text(json.dumps(prepared))
    value = {'contract': 'stockagent.handoff_index_archive.v1', 'dataset': 'binance',
        'state': 'C_payload_retired_root_and_locks_preserved', 'C_payload_deleted': True,
        'source_identity': identity, 'prepared_sha256': prepared['identity_sha256'],
        'C_retirement': {'state': 'C_payload_retired_root_and_lock_preserved',
                         'prepared_sha256': prepared['identity_sha256']}, 'observed_at_epoch': 1}
    (root/'binance.status.json').write_text(json.dumps(value))
    (root/'D-queue-status.json').write_text(json.dumps({
        'contract': 'stockagent.handoff_index_private_D_queue.v1', 'observed_at_epoch': 1000,
        'entries': [{'dataset': 'binance', 'state': 'retrying', 'error': 'capacity'}]}))
    row = next(x for x in ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
               if x['kind'] == 'handoff_index_D_storage')
    assert row['_D_encoded_remaining_bytes'] == 85 and ops.timestamp(row['observed_at_utc']) == 1000
    ops._apply_stream_D_capacity([row], {'state': 'measured', 'observed_at_epoch': 1000,
                                           'available_bytes': D_INSTALL_RESERVE+10}, now=1001)
    assert row['metrics']['D_shortfall_bytes'] == 75 and row['metrics']['D_capacity_live'] == 1
    assert row['state'] == 'blocked'
    ops._apply_stream_D_capacity([row], {'state': 'measured', 'observed_at_epoch': 1001,
                                           'available_bytes': D_INSTALL_RESERVE+85}, now=1002)
    assert row['state'] == 'waiting' and row['reason'] == 'staging_queued'
    assert row['metrics']['D_shortfall_bytes'] == 0
    prepared['packages'][0]['bytes'] = 70  # Stale/tampered identity cannot yield an estimate.
    (stage/'prepared.json').write_text(json.dumps(prepared))
    row = next(x for x in ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
               if x['kind'] == 'handoff_index_D_storage')
    assert '_D_encoded_remaining_bytes' not in row


def test_index_archive_D_publication_is_distinct_from_public_integration(tmp_path):
    root = tmp_path/'migration/handoff-index-archive-v1'
    root.mkdir(parents=True)
    value = {'contract': 'stockagent.handoff_index_archive.v1', 'dataset': 'okx',
        'state': 'C_payload_retired_root_and_locks_preserved', 'C_payload_deleted': True,
        'source_identity': 'c'*64, 'prepared_sha256': 'a'*64,
        'C_retirement': {'state': 'C_payload_retired_root_and_lock_preserved', 'prepared_sha256': 'a'*64},
        'D_archive_committed': True, 'D_E_stage_cleanup_complete': True,
        'D_publication': {'dataset': 'okx', 'old_manifest_sha256': 'c'*64,
            'state': 'new_D_head_committed_from_exact_E_source', 'source_mode': 'retained_handoff_C_index'}}
    (root/'okx.status.json').write_text(json.dumps(value))
    rows = ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
    assert [(row['kind'], row['state']) for row in rows] == [('handoff_index_archive', 'completed'),
        ('handoff_index_D_storage', 'completed'), ('handoff_index_D', 'blocked')]
    assert rows[0]['phase'] == 'handoff_index_C_retired_D' and not rows[2]['complete_evidence']


def test_legacy_parquet_index_archive_is_reported_with_all_registered_queue_entries(tmp_path):
    root = tmp_path/'migration/handoff-index-archive-v1'
    root.mkdir(parents=True)
    value = {'contract': 'stockagent.handoff_index_archive.v1', 'dataset': 'legacy-parquet',
        'state': 'C_payload_retired_root_and_locks_preserved', 'C_payload_deleted': True,
        'source_identity': 'c'*64, 'prepared_sha256': 'a'*64,
        'C_retirement': {'state': 'C_payload_retired_root_and_lock_preserved',
                         'prepared_sha256': 'a'*64, 'files_removed': 750,
                         'logical_bytes_removed': 173360411, 'estimated_allocated_bytes_reclaimed': 174903296},
        'D_archive_committed': True, 'D_E_stage_cleanup_complete': True,
        'D_publication': {'dataset': 'legacy-parquet', 'old_manifest_sha256': 'c'*64,
            'state': 'new_D_head_committed_from_exact_E_source', 'source_mode': 'retained_handoff_C_index'}}
    (root/'legacy-parquet.status.json').write_text(json.dumps(value))
    (root/'queue-status.json').write_text(json.dumps({'contract': 'stockagent.handoff_index_archive_queue.v1',
        'observed_at_epoch': NOW, 'entries': [
            {'dataset': name, 'state': 'completed'} for name in
            ('legacy-parquet', 'free-public-context', 'public-economic-history', 'forex-frankfurter',
             'binance', 'binance-public-archive', 'okx')]}))
    rows = [row for row in ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
            if row.get('subject') == 'legacy-parquet']
    assert [(row['kind'], row['state']) for row in rows] == [
        ('handoff_index_archive', 'completed'), ('handoff_index_D_storage', 'completed'),
        ('handoff_index_D', 'blocked')]
    assert rows[0]['completed_items'] == 750 and rows[0]['metrics']['reclaimed_allocated_bytes'] == 174903296
    assert rows[1]['complete_evidence'] and not rows[2]['complete_evidence']


def test_private_existing_D_match_is_visible_without_public_integration(tmp_path):
    from stockagent.data_sync import index_archive_existing as existing, stream_repack
    root = tmp_path/'migration/handoff-index-archive-v1'
    root.mkdir(parents=True)
    dataset = 'public-economic-history'
    proof = {'contract': existing.CONTRACT, 'dataset': dataset, 'source_identity': 'c'*64,
             'prepared_sha256': 'a'*64, 'snapshot_id': 'economic-private', 'manifest_sha256': 'd'*64,
             'root_name': 'data_public_economic', 'excluded_coordination_paths': list(existing.REVIEWED[dataset][1]),
             'matched_items': 10, 'files': 8, 'logical_bytes': 100,
             'source_payload_read': False, 'independent_D_readback': False, 'NAS_accepted': False}
    proof['identity_sha256'] = stream_repack._identity(proof)
    receipt = {'dataset': dataset, 'old_manifest_sha256': 'c'*64,
               'new_manifest_sha256': 'd'*64, 'new_snapshot_id': 'economic-private',
               'state': 'existing_D_head_matches_source_inventory', 'source_mode': 'retained_handoff_C_index',
               'files': 8, 'logical_bytes': 100, 'existing_match': proof}
    value = {'contract': 'stockagent.handoff_index_archive.v1', 'dataset': dataset,
             'state': 'C_payload_retired_root_and_locks_preserved', 'C_payload_deleted': True,
             'source_identity': 'c'*64, 'prepared_sha256': 'a'*64,
             'C_retirement': {'state': 'C_payload_retired_root_and_lock_preserved', 'prepared_sha256': 'a'*64},
             'D_archive_committed': True, 'D_E_stage_cleanup_complete': True, 'D_publication': receipt}
    (root/(dataset+'.status.json')).write_text(json.dumps(value))
    rows = [row for row in ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
            if row.get('subject') == dataset]
    assert [row['kind'] for row in rows] == ['handoff_index_archive', 'handoff_index_D_storage']
    assert rows[1]['phase'] == 'handoff_source_D_reused' and rows[1]['complete_evidence']
    public = view(rows[1])['tasks'][0]
    assert public['phase'] == 'handoff_source_D_reused' and '既有版本' in public['phase_label']


def test_inventory_stream_progress_is_a_separate_uncommitted_phase():
    row = ops.task('source_local_repack_queue', 'fixture', state='running',
                   phase='source_local_D_validating', observed=NOW-60, generation='fixed',
                   done_items=20, total_items=100)
    _, history = ops.estimate(row, {}, now=NOW-60)
    row.update(observed_at_utc=ops.iso(NOW), completed_items=40)
    row['eta'], _ = ops.estimate(row, history, now=NOW)
    public = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW),
                                'tasks': [row]}, now=NOW)['tasks'][0]
    assert public['phase_label'] == '串流檢查新版本清冊'
    assert public['progress']['metric'] == 'items' and public['progress']['percent'] == 40
    assert public['eta']['remaining_seconds'] == 180 and public['complete_evidence'] is False


def test_index_comparison_displays_bound_counts_without_claiming_merge(tmp_path, monkeypatch):
    monkeypatch.setattr(ops, '_IntegrationGenerationObserver', lambda: lambda *_: 'current')
    root = tmp_path/'migration/handoff-index-archive-v1'
    root.mkdir(parents=True)
    value = {'contract': 'stockagent.handoff_index_archive.v1', 'dataset': 'okx',
        'state': 'C_payload_retired_root_and_locks_preserved', 'C_payload_deleted': True,
        'source_identity': 'c'*64, 'prepared_sha256': 'a'*64,
        'C_retirement': {'state': 'C_payload_retired_root_and_lock_preserved', 'prepared_sha256': 'a'*64},
        'D_archive_committed': True, 'D_E_stage_cleanup_complete': True,
        'D_publication': {'dataset': 'okx', 'old_manifest_sha256': 'c'*64,
            'new_manifest_sha256': 'd'*64, 'new_snapshot_id': 'okx-private',
            'state': 'new_D_head_committed_from_exact_E_source', 'source_mode': 'retained_handoff_C_index'}}
    (root/'okx.status.json').write_text(json.dumps(value))
    comparison = {'contract': 'stockagent.handoff_index_integration_plan.v1', 'dataset': 'okx',
        'state': 'metadata_compared', 'private_manifest_sha256': 'd'*64, 'private_snapshot_id': 'okx-private',
        'semantic_merge_complete': False, 'counters': {'equal': 5, 'public_only': 2, 'private_only': 1,
                                                       'private_excluded': 3, 'conflict': 7}}
    (root/'okx.diff-status.json').write_text(json.dumps(comparison))
    (root/'integration-queue-status.json').write_text(json.dumps({
        'contract': 'stockagent.handoff_index_integration_queue.v1', 'observed_at_epoch': time.time(),
        'entries': [{'dataset': 'okx', 'state': 'completed'}]}))
    row = next(row for row in ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
               if row['kind'] == 'handoff_index_D')
    assert row['phase'] == 'handoff_index_compared' and not row['complete_evidence']
    assert row['metrics']['source_conflict_items'] == 7 and row['metrics']['source_excluded_items'] == 3
    comparison['counters'] = {'equal': 750, 'public_only': 0, 'private_only': 0,
                              'private_excluded': 0, 'unexpected_public_excluded': 0, 'conflict': 0}
    (root/'okx.diff-status.json').write_text(json.dumps(comparison))
    row = next(row for row in ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
               if row['kind'] == 'handoff_index_D')
    assert row['phase'] == 'handoff_index_equal_pending' and not row['complete_evidence']
    (root/'integration-queue-status.json').write_text(json.dumps({
        'contract': 'stockagent.handoff_index_integration_queue.v1', 'observed_at_epoch': time.time(),
        'entries': [{'dataset': 'okx', 'state': 'retrying', 'error': 'owner_busy',
                     'retry_after_epoch': time.time()+15}]}))
    row = next(row for row in ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
               if row['kind'] == 'handoff_index_D')
    assert row['state'] == 'waiting' and row['phase'] == 'handoff_index_integration_waiting'
    assert row['reason'] == 'handoff_index_integration_owner_busy' and row['next_attempt_at_utc']
    (root/'integration-queue-status.json').write_text(json.dumps({
        'contract': 'stockagent.handoff_index_integration_queue.v1', 'observed_at_epoch': time.time(),
        'entries': [{'dataset': 'okx', 'state': 'completed'}]}))
    comparison['private_manifest_sha256'] = 'e'*64
    (root/'okx.diff-status.json').write_text(json.dumps(comparison))
    row = next(row for row in ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
               if row['kind'] == 'handoff_index_D')
    assert row['phase'] == 'handoff_index_D_archived' and row['metrics']['source_conflict_items'] is None


@pytest.mark.parametrize('compacted', [False, True])
def test_index_generation_integration_requires_matching_current_head_and_repack_lineage(tmp_path, compacted, monkeypatch):
    monkeypatch.setattr(ops, '_IntegrationGenerationObserver', lambda: lambda *_: 'current')
    root = tmp_path/'migration/handoff-index-archive-v1'
    root.mkdir(parents=True)
    name = 'forex-frankfurter'
    value = {'contract': 'stockagent.handoff_index_archive.v1', 'dataset': name,
        'state': 'C_payload_retired_root_and_locks_preserved', 'C_payload_deleted': True,
        'source_identity': 'c'*64, 'prepared_sha256': 'a'*64,
        'C_retirement': {'state': 'C_payload_retired_root_and_lock_preserved', 'prepared_sha256': 'a'*64},
        'D_archive_committed': True, 'D_E_stage_cleanup_complete': True,
        'D_publication': {'dataset': name, 'old_manifest_sha256': 'c'*64,
            'new_manifest_sha256': 'd'*64, 'new_snapshot_id': 'fx-private',
            'state': 'new_D_head_committed_from_exact_E_source', 'source_mode': 'retained_handoff_C_index'}}
    (root/(name+'.status.json')).write_text(json.dumps(value))
    head = ('e' if compacted else 'f')*64
    comparison = {'contract': 'stockagent.handoff_index_integration_plan.v1', 'dataset': name,
        'state': 'metadata_compared', 'private_manifest_sha256': 'd'*64, 'private_snapshot_id': 'fx-private',
        'public_manifest_sha256': head, 'semantic_merge_complete': False, 'counters': {}}
    (root/(name+'.diff-status.json')).write_text(json.dumps(comparison))
    (root/'integration-queue-status.json').write_text(json.dumps({
        'contract': 'stockagent.handoff_index_integration_queue.v1', 'observed_at_epoch': time.time(),
        'entries': [{'dataset': name, 'state': 'completed'}]}))
    integration = {'contract': 'stockagent.frankfurter_fixed_generation_integration.v1',
        'state': 'public_generation_integrated', 'private_original_manifest_sha256': 'd'*64,
        'new_public_manifest_sha256': 'f'*64, 'public_only_rows': 0, 'conflicting_overlap_rows': 0}
    (root/name).mkdir()
    (root/name/'frankfurter-semantic-integration-v1.json').write_text(json.dumps(integration))
    def row():
        return next(item for item in ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
                    if item['kind'] == 'handoff_index_D')
    if compacted:
        assert not row()['complete_evidence']
        repack = tmp_path/'migration/source-local-exact-repack'/name/(head+'.json')
        save(repack, {'contract': 'stockagent.source_local_exact_repack.v1', 'dataset': name,
            'old_manifest_sha256': 'f'*64, 'new_manifest_sha256': head,
            'state': 'new_D_head_committed_from_exact_E_source'})
    assert row()['complete_evidence'] and row()['state'] == 'completed'
    comparison['private_manifest_sha256'] = '0'*64
    (root/(name+'.diff-status.json')).write_text(json.dumps(comparison))
    assert not row()['complete_evidence']


def test_binance_integration_requires_current_public_and_private_generations(tmp_path, monkeypatch):
    monkeypatch.setattr(ops, '_IntegrationGenerationObserver', lambda: lambda *_: 'current')
    root = tmp_path/'migration/handoff-index-archive-v1'
    name = 'binance-public-archive'
    value = {'contract': 'stockagent.handoff_index_archive.v1', 'dataset': name,
        'state': 'C_payload_retired_root_and_locks_preserved', 'C_payload_deleted': True,
        'source_identity': 'c'*64, 'prepared_sha256': 'a'*64,
        'C_retirement': {'state': 'C_payload_retired_root_and_lock_preserved', 'prepared_sha256': 'a'*64},
        'D_archive_committed': True, 'D_E_stage_cleanup_complete': True,
        'D_publication': {'dataset': name, 'old_manifest_sha256': 'c'*64,
            'new_manifest_sha256': 'd'*64, 'new_snapshot_id': 'private-fixed',
            'state': 'new_D_head_committed_from_exact_E_source', 'source_mode': 'retained_handoff_C_index'}}
    save(root/(name+'.status.json'), value)
    comparison = {'contract': 'stockagent.handoff_index_integration_plan.v1', 'dataset': name,
        'state': 'metadata_compared', 'private_manifest_sha256': 'd'*64, 'private_snapshot_id': 'private-fixed',
        'public_manifest_sha256': 'e'*64, 'semantic_merge_complete': False, 'counters': {}}
    save(root/(name+'.diff-status.json'), comparison)
    save(root/'integration-queue-status.json', {'contract': 'stockagent.handoff_index_integration_queue.v1',
        'observed_at_epoch': time.time(), 'entries': [{'dataset': name, 'state': 'completed'}]})
    promotion = {'contract': 'stockagent.semantic_link_promotion.v1', 'state': 'committed',
        'new_manifest_sha256': 'e'*64, 'private_manifest_sha256': 'd'*64, 'observed_at_epoch': NOW}
    path = root/name/('semantic-promotion-'+'f'*64+'.json')
    save(path, promotion)
    def row():
        return next(item for item in ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
                    if item['kind'] == 'handoff_index_D')
    assert row()['state'] == 'completed' and row()['complete_evidence']
    promotion['new_manifest_sha256'] = '0'*64
    save(path, promotion)
    assert row()['state'] == 'blocked' and not row()['complete_evidence']
    # A newer public head may add paths while still retaining every fixed
    # private source member with the same content identity.
    comparison['counters'] = {'equal': 10, 'conflict': 0, 'public_only': 1,
        'private_only': 0, 'private_excluded': 0, 'unexpected_public_excluded': 0}
    save(root/(name+'.diff-status.json'), comparison)
    assert row()['state'] == 'completed' and row()['complete_evidence']
    comparison['counters']['conflict'] = 1
    save(root/(name+'.diff-status.json'), comparison)
    assert row()['state'] == 'blocked' and not row()['complete_evidence']
    save(root/'integration-queue-status.json', {'contract': 'stockagent.handoff_index_integration_queue.v1',
        'observed_at_epoch': time.time(), 'entries': [{'dataset': name, 'state': 'blocked_semantic_merge',
                                                       'work': 'archive_union_required'}]})
    assert row()['reason'] == 'handoff_index_binance_union_required' and not row()['complete_evidence']


def test_binance_fixed_audit_phase_progress_requires_current_generation_and_fresh_status(tmp_path):
    root = tmp_path/'migration/handoff-index-archive-v1'
    name, identity = 'binance-public-archive', 'f'*64
    source = {'contract': 'stockagent.handoff_index_archive.v1', 'dataset': name,
        'state': 'C_payload_retired_root_and_locks_preserved', 'C_payload_deleted': True,
        'source_identity': 'c'*64, 'prepared_sha256': 'a'*64,
        'C_retirement': {'state': 'C_payload_retired_root_and_lock_preserved', 'prepared_sha256': 'a'*64},
        'D_archive_committed': True, 'D_E_stage_cleanup_complete': True,
        'D_publication': {'dataset': name, 'old_manifest_sha256': 'c'*64,
            'new_manifest_sha256': 'd'*64, 'new_snapshot_id': 'private-fixed',
            'state': 'new_D_head_committed_from_exact_E_source', 'source_mode': 'retained_handoff_C_index'}}
    comparison = {'contract': 'stockagent.handoff_index_integration_plan.v1', 'dataset': name,
        'state': 'metadata_compared', 'comparison_identity_sha256': identity,
        'private_manifest_sha256': 'd'*64, 'private_snapshot_id': 'private-fixed',
        'public_manifest_sha256': 'e'*64, 'semantic_merge_complete': False, 'counters': {}}
    now = time.time()
    save(root/(name+'.status.json'), source)
    save(root/(name+'.diff-status.json'), comparison)
    save(root/'integration-queue-status.json', {'contract': 'stockagent.handoff_index_integration_queue.v1',
        'observed_at_epoch': now, 'entries': [{'dataset': name, 'state': 'running', 'work': 'archive_rows'}]})
    status = {'contract': 'stockagent.binance_archive_generation_audit.v1', 'state': 'running',
        'comparison_identity_sha256': identity, 'private_manifest_sha256': 'd'*64,
        'public_manifest_sha256': 'e'*64, 'stage': 'reading_fixed_private',
        'stage_files_completed': 12, 'stage_files_total': 30, 'stage_bytes_completed': 40,
        'stage_bytes_total': 100, 'observed_at_epoch': now}
    path = root/name/'row-audit-status.json'
    save(path, status)
    def row(generation='current'):
        return next(item for item in ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True,
            current_generation=lambda *_: generation) if item['kind'] == 'handoff_index_D')
    active = row()
    assert active['state'] == 'running' and active['phase'] == 'handoff_index_reading_fixed_private'
    assert (active['completed_items'], active['total_items'], active['completed_bytes'], active['total_bytes']) == (12, 30, 40, 100)
    assert row('changed')['completed_items'] is None
    status['observed_at_epoch'] = now-181
    save(path, status)
    assert row()['completed_items'] is None
    status.update(observed_at_epoch=now, private_manifest_sha256='0'*64)
    save(path, status)
    assert row()['completed_items'] is None


def test_fred_pin_recovery_reports_owner_progress_without_claiming_nas(tmp_path):
    root = tmp_path/'migration/fred-exact-pin-recovery-v1'
    value = {'contract': 'stockagent.fred_exact_pin_recovery.v1', 'dataset': 'fred-crypto-macro',
        'state': 'installing_exact_objects', 'original_manifest_sha256': 'a'*64,
        'expected_objects': 65, 'installed_objects': 16, 'current_head_changed': False,
        'source_deleted': False, 'independent_recovery_verified': False, 'NAS_accepted': False,
        'observed_at_epoch': NOW}
    save(root/'status.json', value)
    row, = ops.fred_pin_recovery_tasks(tmp_path, workspace_checked=True, now=NOW)
    assert row['state'] == 'running' and (row['completed_items'], row['total_items']) == (16, 65)
    assert not row['complete_evidence']
    value.update(state='exact_pin_restored', exact_pin_resolved=True, installed_objects=65)
    save(root/'status.json', value)
    row, = ops.fred_pin_recovery_tasks(tmp_path, workspace_checked=True, now=NOW)
    assert row['state'] == 'completed' and row['complete_evidence']
    value['exact_pin_resolved'] = False
    save(root/'status.json', value)
    assert ops.fred_pin_recovery_tasks(tmp_path, workspace_checked=True, now=NOW)[0]['state'] == 'waiting'
    assert not ops.fred_pin_recovery_tasks(tmp_path, workspace_checked=False, now=NOW)


@pytest.mark.parametrize('name', ['binance', 'yahoo-market', 'legacy-parquet', 'free-public-context'])
def test_latest_selection_displays_uncompared_prior_values(tmp_path, name, monkeypatch):
    monkeypatch.setattr(ops, '_IntegrationGenerationObserver', lambda: lambda *_: 'current')
    root = tmp_path/'migration/handoff-index-archive-v1'
    value = {'contract': 'stockagent.handoff_index_archive.v1', 'dataset': name,
        'state': 'C_payload_retired_root_and_locks_preserved', 'C_payload_deleted': True,
        'source_identity': 'c'*64, 'prepared_sha256': 'a'*64,
        'C_retirement': {'state': 'C_payload_retired_root_and_lock_preserved', 'prepared_sha256': 'a'*64},
        'D_archive_committed': True, 'D_E_stage_cleanup_complete': True,
        'D_publication': {'dataset': name, 'old_manifest_sha256': 'c'*64,
            'new_manifest_sha256': 'd'*64, 'new_snapshot_id': 'private-fixed',
            'state': 'new_D_head_committed_from_exact_E_source', 'source_mode': 'retained_handoff_C_index'}}
    save(root/(name+'.status.json'), value)
    comparison = {'contract': 'stockagent.handoff_index_integration_plan.v1',
        'dataset': name, 'state': 'metadata_compared', 'private_manifest_sha256': 'd'*64,
        'private_snapshot_id': 'private-fixed', 'public_manifest_sha256': 'e'*64,
        'semantic_merge_complete': False, 'counters': {'equal': 10, 'conflict': 0,
            'public_only': 0, 'private_only': 0, 'private_excluded': 0, 'unexpected_public_excluded': 0}}
    save(root/(name+'.diff-status.json'), comparison)
    save(root/'integration-queue-status.json', {'contract': 'stockagent.handoff_index_integration_queue.v1',
        'observed_at_epoch': time.time(), 'entries': [{'dataset': name, 'state': 'completed'}]})
    path = root/name/('latest-promotion-'+'f'*64+'.json')
    promotion = {'contract': 'stockagent.latest_fixed_link_promotion.v1', 'state': 'committed',
        'new_manifest_sha256': 'e'*64, 'private_manifest_sha256': 'd'*64,
        'changed_member_values_compared': False, 'old_historical_value_coverage': 'not_compared',
        'uncompared_changed_members': 0 if name in {'legacy-parquet', 'free-public-context'} else 12,
        'observed_at_epoch': NOW}
    save(path, promotion)
    def row():
        return next(item for item in ops.handoff_index_archive_tasks(tmp_path, workspace_checked=True)
                    if item['kind'] == 'handoff_index_D')
    expected_phase = ('handoff_index_public_exact_equal' if name in {'legacy-parquet', 'free-public-context'}
                      else 'handoff_index_public_latest_selected')
    assert row()['state'] == 'completed' and row()['phase'] == expected_phase
    assert row()['metrics']['uncompared_changed_members'] == promotion['uncompared_changed_members']
    comparison['public_manifest_sha256'] = '1'*64
    save(root/(name+'.diff-status.json'), comparison)
    assert row()['state'] == 'completed', 'a later head with identical fixed files must not look unselected'
    if name in {'legacy-parquet', 'free-public-context'}:
        comparison['counters']['public_only'] = 1
        save(root/(name+'.diff-status.json'), comparison)
        assert row()['state'] == 'completed' and row()['phase'] == 'handoff_index_public_fixed_covered'
    comparison['counters']['conflict'] = 1
    save(root/(name+'.diff-status.json'), comparison)
    if name in {'legacy-parquet', 'free-public-context'}:
        assert not row()['complete_evidence'], 'equal-only selection cannot certify a changed later head'
    else:
        assert row()['complete_evidence'] and row()['phase'] == 'handoff_index_public_latest_selected'
        assert row()['metrics']['uncompared_changed_members'] == 12
        # Completion certifies the fixed selection, not future value coverage.
    comparison['public_manifest_sha256'] = 'e'*64
    save(root/(name+'.diff-status.json'), comparison)
    promotion['old_historical_value_coverage'] = 'complete'
    save(path, promotion)
    assert not row()['complete_evidence']
    save(root/'integration-queue-status.json', {'contract': 'stockagent.handoff_index_integration_queue.v1',
        'observed_at_epoch': time.time(), 'entries': [{'dataset': name, 'state': 'waiting_generation_changed'}]})
    assert row()['reason'] == 'handoff_index_generation_changed'


def test_stale_queue_keeps_fixed_completion_only_while_actual_generation_matches(tmp_path):
    root = tmp_path/'migration/handoff-index-archive-v1'
    name = 'bybit'
    save(root/(name+'.status.json'), {
        'contract': 'stockagent.handoff_index_archive.v1', 'dataset': name,
        'state': 'C_payload_retired_root_and_locks_preserved', 'C_payload_deleted': True,
        'source_identity': 'c'*64, 'prepared_sha256': 'a'*64,
        'C_retirement': {'state': 'C_payload_retired_root_and_lock_preserved', 'prepared_sha256': 'a'*64},
        'D_archive_committed': True, 'D_E_stage_cleanup_complete': True,
        'D_publication': {'dataset': name, 'old_manifest_sha256': 'c'*64,
            'new_manifest_sha256': 'd'*64, 'new_snapshot_id': 'private-fixed',
            'state': 'new_D_head_committed_from_exact_E_source', 'source_mode': 'retained_handoff_C_index'}})
    save(root/(name+'.diff-status.json'), {
        'contract': 'stockagent.handoff_index_integration_plan.v1', 'dataset': name,
        'state': 'metadata_compared', 'private_manifest_sha256': 'd'*64,
        'private_snapshot_id': 'private-fixed', 'public_manifest_sha256': 'e'*64,
        'catalog_sha256': 'f'*64, 'semantic_merge_complete': False,
        'counters': {'equal': 10, 'conflict': 0, 'public_only': 0, 'private_only': 0,
                     'private_excluded': 0, 'unexpected_public_excluded': 0}})
    save(root/'integration-queue-status.json', {
        'contract': 'stockagent.handoff_index_integration_queue.v1', 'observed_at_epoch': time.time()-3600,
        'entries': [{'dataset': name, 'state': 'completed'}]})
    save(root/name/('latest-promotion-'+'f'*64+'.json'), {
        'contract': 'stockagent.latest_fixed_link_promotion.v1', 'state': 'committed',
        'new_manifest_sha256': 'e'*64, 'private_manifest_sha256': 'd'*64,
        'changed_member_values_compared': False, 'old_historical_value_coverage': 'not_compared',
        'uncompared_changed_members': 3, 'observed_at_epoch': time.time()-3600})
    def row(result):
        return next(item for item in ops.handoff_index_archive_tasks(
            tmp_path, workspace_checked=True, current_generation=lambda *_: result)
            if item['kind'] == 'handoff_index_D')
    completed = row('current')
    assert completed['state'] == 'completed' and completed['complete_evidence']
    assert completed['metrics']['uncompared_changed_members'] == 3
    changed = row('changed')
    assert not changed['complete_evidence'] and changed['reason'] == 'handoff_index_generation_changed'
    unknown = row('unavailable')
    assert unknown['state'] == 'waiting' and not unknown['complete_evidence']
    assert unknown['reason'] == 'handoff_index_binding_unavailable'


def test_integration_generation_observer_checks_catalog_and_head_each_collection(tmp_path):
    from types import SimpleNamespace
    catalog = tmp_path/'catalog.json'
    catalog.write_text('{"version":1}')
    expected = {'catalog_sha256': hashlib.sha256(catalog.read_bytes()).hexdigest(),
                'public_manifest_sha256': 'a'*64}
    calls = []
    def mount(path):
        calls.append(('mount', path))
    def resolve(path, dataset, *, require_objects):
        calls.append(('resolve', dataset, require_objects))
        return SimpleNamespace(manifest_sha256='a'*64 if dataset == 'one' else 'b'*64)
    observe = ops._IntegrationGenerationObserver(cold=tmp_path, catalog=catalog,
                                                  mount_check=mount, resolve=resolve)
    assert observe('one', expected) == 'current'
    assert observe('two', expected) == 'changed'
    assert sum(call[0] == 'mount' for call in calls) == 1
    assert all(call[-1] is False for call in calls if call[0] == 'resolve')
    catalog.write_text('{"version":2}')
    assert observe('one', expected) == 'unavailable'
    assert ops._IntegrationGenerationObserver(cold=tmp_path, catalog=catalog,
        mount_check=mount, resolve=resolve)('one', expected) == 'changed'
    assert ops._IntegrationGenerationObserver(cold=tmp_path, catalog=catalog,
        mount_check=lambda _: (_ for _ in ()).throw(OSError('unmounted')), resolve=resolve)(
            'one', expected) == 'unavailable'


@pytest.mark.parametrize('defect', [None, 'old', 'new', 'deleted', 'state'])
def test_semantic_retirement_receipt_remains_visible_after_queue_advances(tmp_path, defect):
    queue = tmp_path/'migration/source-local-exact-repack/retirement-queue-status.json'
    save(queue, {'contract': 'stockagent.source_local_repack_queue.v1.retirement-status',
                 'observed_at_epoch': NOW, 'entries': []})
    name, old, new, comparison = 'binance-public-archive', 'a'*64, 'b'*64, 'c'*64
    result = {'state': 'completed', 'apply': True, 'dataset': name,
              'old_manifest_sha256': old, 'new_manifest_sha256': new,
              'object_count': 24, 'object_bytes': 1000, 'estimated_allocated_bytes_reclaimed': 900,
              'observed_at_epoch': NOW}
    receipt = {'contract': 'stockagent.semantic_link_promotion.v1', 'dataset': name, 'state': 'committed',
               'comparison_identity_sha256': comparison, 'old_manifest_sha256': old,
               'new_manifest_sha256': new, 'old_sources_deleted': True, 'retirement': result}
    if defect == 'old': result['old_manifest_sha256'] = 'd'*64
    if defect == 'new': result['new_manifest_sha256'] = 'd'*64
    if defect == 'deleted': receipt['old_sources_deleted'] = False
    if defect == 'state': result['state'] = 'running'
    save(tmp_path/'migration/handoff-index-archive-v1'/name/('semantic-promotion-'+comparison+'.json'), receipt)
    rows = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    if defect:
        assert rows == []
    else:
        row, = rows
        assert row['subject'] == name and row['state'] == 'completed' and row['complete_evidence']
        assert row['completed_items'] == 24 and row['completed_bytes'] == 1000
        assert row['metrics']['estimated_reclaimed_allocated_bytes'] == 900


@pytest.mark.parametrize('name', ['binance', 'yahoo-market'])
def test_latest_retirement_keeps_uncompared_scope_after_queue_advances(tmp_path, name):
    queue = tmp_path/'migration/source-local-exact-repack/retirement-queue-status.json'
    save(queue, {'contract': 'stockagent.source_local_repack_queue.v1.retirement-status',
                 'observed_at_epoch': NOW, 'entries': []})
    old, new, comparison = 'a'*64, 'b'*64, 'c'*64
    result = {'state': 'completed', 'apply': True, 'dataset': name, 'old_manifest_sha256': old,
        'new_manifest_sha256': new, 'object_count': 2, 'object_bytes': 1000,
        'estimated_allocated_bytes_reclaimed': 900, 'changed_member_values_compared': False,
        'old_historical_value_coverage': 'not_compared', 'observed_at_epoch': NOW}
    receipt = {'contract': 'stockagent.latest_fixed_link_promotion.v1', 'dataset': name, 'state': 'committed',
        'comparison_identity_sha256': comparison, 'old_manifest_sha256': old, 'new_manifest_sha256': new,
        'old_sources_deleted': True, 'changed_member_values_compared': False,
        'old_historical_value_coverage': 'not_compared', 'uncompared_changed_members': 12, 'retirement': result}
    path = tmp_path/'migration/handoff-index-archive-v1'/name/('latest-promotion-'+comparison+'.json')
    save(path, receipt)
    row, = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == 'completed' and row['phase'] == 'source_latest_retirement_working'
    assert row['metrics']['uncompared_changed_members'] == 12
    assert row['metrics']['estimated_reclaimed_allocated_bytes'] == 900
    result['changed_member_values_compared'] = True
    save(path, receipt)
    assert ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True) == []


def test_shared_object_work_and_completed_receipt_are_reported_separately(tmp_path):
    queue = tmp_path/'migration/source-local-exact-repack/retirement-queue-status.json'
    name, old, comparison = 'okx', 'a'*64, 'b'*64
    save(queue, {'contract': 'stockagent.source_local_repack_queue.v1.retirement-status',
        'observed_at_epoch': NOW, 'entries': [{'dataset': name, 'old_manifest_sha256': old,
            'mode': 'dedup', 'state': 'waiting_retry', 'reason': 'd_e_owner_busy',
            'logical_bytes': 1000, 'retry_after_epoch': NOW+180}]})
    row, = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    assert row['kind'] == 'source_object_dedup' and row['state'] == 'waiting'
    assert row['phase'] == 'source_shared_object_working'
    assert row['metrics']['duplicate_encoded_bytes_pending'] == 1000
    public = view(row)['tasks'][0]
    assert public['kind'] == 'source_object_dedup' and '去重' in public['label']
    assert public['reason_code'] == 'd_e_owner_busy'
    save(queue, {'contract': 'stockagent.source_local_repack_queue.v1.retirement-status',
                 'observed_at_epoch': NOW+200, 'entries': []})
    fixed = {'promotion_before': {'dataset': name, 'old_manifest_sha256': old,
                                   'comparison_identity_sha256': comparison},
             'comparison_identity_sha256': comparison, 'install_before': {}, 'items': []}
    identity = hashlib.sha256(json.dumps(fixed, sort_keys=True, separators=(',', ':'),
                                         ensure_ascii=False).encode()).hexdigest()
    receipt = {'contract': 'stockagent.fixed_generation_shared_objects.v1', 'state': 'completed',
        'apply': True, 'dataset': name, 'old_manifest_sha256': old, 'plan': fixed, 'plan_sha256': identity,
        'independent_D_readback': False, 'NAS_accepted': False, 'object_count': 1, 'object_bytes': 1000,
        'estimated_allocated_bytes_reclaimed': 900, 'completed_at_epoch': NOW+190}
    path = tmp_path/'migration/handoff-index-archive-v1'/name/('shared-objects-'+comparison+'.json')
    save(path, receipt)
    row, = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    assert row['kind'] == 'source_object_dedup' and row['state'] == 'completed'
    assert row['phase'] == 'source_shared_object_completed' and row['completed_bytes'] == 1000
    assert row['metrics']['estimated_reclaimed_allocated_bytes'] == 900
    receipt['plan_sha256'] = '0'*64
    save(path, receipt)
    assert ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True) == []


def _retirement_cursor_fixture(tmp_path, *, count=1, mode='direct'):
    name, old = 'okx', 'a'*64
    root = tmp_path/'migration/source-local-exact-repack'
    save(root/'retirement-queue-status.json', {'contract': 'stockagent.source_local_repack_queue.v1.retirement-status',
        'observed_at_epoch': NOW, 'entries': [{'dataset': name, 'old_manifest_sha256': old,
                                               'mode': mode, 'state': 'running'}]})
    stage = tmp_path/'migration/stream-source-repack-v1'/name/old
    stage.mkdir(parents=True)
    plan = {'items': [{'kind': 'object', 'relative': 'private-name-'+str(i)} for i in range(3)]}
    raw = json.dumps(plan, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()
    digest = hashlib.sha256(raw).hexdigest()
    (stage/('retirement-plan-'+digest+'.json')).write_bytes(raw+b'\n')
    journal = {'contract': ('stockagent.source_local_repack_retirement.v1' if mode == 'direct'
                            else 'stockagent.superseded_repack_history.v1'), 'dataset': name,
               'old_manifest_sha256': old, 'state': 'removing', 'plan_sha256': digest,
               'plan_ref': 'retirement-plan-'+digest+'.json', 'removed_count': count,
               'pending': ['private-unconfirmed-name']}
    filename = ('retirement.json' if mode == 'direct' else
                ('prepared-history-retirement-' if mode == 'prepared_history' else 'history-retirement-')+digest+'.json')
    save(stage/filename, journal)
    import os
    os.utime(stage/filename, (NOW, NOW))
    return root, stage, journal


def test_active_retirement_projects_only_confirmed_journal_names_and_estimates(tmp_path):
    root, stage, journal = _retirement_cursor_fixture(tmp_path)
    row, = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    assert row['phase'] == 'source_repack_retirement_unlink'
    assert (row['completed_items'], row['total_items']) == (1, 3)
    assert row['completed_bytes'] is None and not row['complete_evidence']
    _, history = ops.estimate(row, {}, now=NOW)
    journal['removed_count'] = 2
    save(stage/'retirement.json', journal)
    import os
    os.utime(stage/'retirement.json', (NOW+60, NOW+60))
    row, = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    eta, _ = ops.estimate(row, history, now=NOW+60)
    assert eta['state'] == 'estimated' and eta['unit'] == 'items' and eta['remaining_seconds'] == 60
    row['eta'] = eta
    public = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW+60),
                                'tasks': [row]}, now=NOW+60)['tasks'][0]
    assert public['progress']['completed_items'] == 2 and public['progress']['total_items'] == 3
    assert not public['complete_evidence'] and 'private-name' not in json.dumps(public)


@pytest.mark.parametrize('defect', ['changed_plan', 'wrong_generation', 'count_overflow', 'redirected_plan'])
def test_active_retirement_rejects_unbound_or_invalid_cursor(tmp_path, defect):
    _root, stage, journal = _retirement_cursor_fixture(tmp_path)
    plan = stage/journal['plan_ref']
    if defect == 'changed_plan':
        plan.write_text('{"items": []}\n')
    elif defect == 'wrong_generation':
        journal['old_manifest_sha256'] = 'b'*64
        save(stage/'retirement.json', journal)
    elif defect == 'count_overflow':
        journal['removed_count'] = 4
        save(stage/'retirement.json', journal)
    else:
        plan.unlink(); plan.symlink_to(stage/'retirement.json')
    row, = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    assert row['phase'] == 'source_repack_retirement_working'
    assert row['completed_items'] is None and not row['complete_evidence']


@pytest.mark.parametrize('mode', ['history', 'prepared_history'])
def test_history_retirement_projects_only_its_active_bounded_batch(tmp_path, mode):
    _root, stage, journal = _retirement_cursor_fixture(tmp_path, count=2, mode=mode)
    row, = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    assert row['phase'] == 'source_repack_history_unlink' and row['state'] == 'running'
    assert (row['completed_items'], row['total_items']) == (2, 3)
    assert not row['complete_evidence']
    prefix = 'prepared-history-retirement-' if mode == 'prepared_history' else 'history-retirement-'
    path = stage/(prefix+journal['plan_sha256']+'.json')
    journal['state'] = 'completed'
    save(path, journal)
    row, = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    assert row['phase'] != 'source_repack_history_unlink' and row['completed_items'] is None


def test_history_retirement_rejects_multiple_active_journals(tmp_path):
    _root, stage, journal = _retirement_cursor_fixture(tmp_path, mode='history')
    other = dict(journal, plan_sha256='c'*64, plan_ref='retirement-plan-'+'c'*64+'.json')
    save(stage/('history-retirement-'+'c'*64+'.json'), other)
    row, = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    assert row['phase'] == 'source_repack_history_working' and row['completed_items'] is None


def test_history_estimate_does_not_reuse_the_previous_batch_rate(tmp_path):
    _root, stage, journal = _retirement_cursor_fixture(tmp_path, mode='history')
    first, = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    _, history = ops.estimate(first, {}, now=NOW)
    prior = stage/('history-retirement-'+journal['plan_sha256']+'.json')
    journal['state'] = 'completed'
    save(prior, journal)
    plan = {'items': [{'kind': 'object', 'relative': 'second-'+str(i)} for i in range(3)]}
    raw = json.dumps(plan, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()
    digest = hashlib.sha256(raw).hexdigest()
    (stage/('retirement-plan-'+digest+'.json')).write_bytes(raw+b'\n')
    journal.update(state='removing', plan_sha256=digest, plan_ref='retirement-plan-'+digest+'.json', removed_count=2)
    next_path = stage/('history-retirement-'+digest+'.json')
    save(next_path, journal)
    import os
    os.utime(next_path, (NOW+60, NOW+60))
    second, = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    eta, _ = ops.estimate(second, history, now=NOW+60)
    assert first['generation'] != second['generation'] and eta['state'] == 'sampling'


def test_transient_plan_read_failure_is_retried_for_the_same_generation(tmp_path, monkeypatch):
    _root, _stage, _journal = _retirement_cursor_fixture(tmp_path)
    original = ops._fixed_retirement_plan_count
    calls = []
    def sometimes_unavailable(*args):
        calls.append(True)
        return None if len(calls) == 1 else original(*args)
    monkeypatch.setattr(ops, '_fixed_retirement_plan_count', sometimes_unavailable)
    ops._cached_retirement_plan_count.cache_clear()
    first, = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    second, = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    assert first['completed_items'] is None and second['completed_items'] == 1
    assert len(calls) == 2


def test_all_retirement_names_do_not_replace_the_completion_receipt(tmp_path):
    _retirement_cursor_fixture(tmp_path, count=3)
    row, = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    eta, _ = ops.estimate(row, {}, now=NOW)
    assert row['state'] == 'running' and not row['complete_evidence']
    assert eta['state'] == 'finalizing' and eta['reason'] == 'finalizing'


def test_retirement_reservation_is_visible_while_waiting_and_after_owner_interrupt(tmp_path, monkeypatch):
    path = tmp_path/'migration/source-local-exact-repack/retirement-turn-observation.json'
    value = {'contract': 'stockagent.source_local_retirement_turn_observation.v1',
             'state': 'waiting_writer', 'observed_at_epoch': NOW, 'completion_proved': False,
             'owner_identity': {'pid': 123, 'start_ticks': 456,
                                'boot_id': '12345678-1234-1234-1234-123456789abc'}}
    save(path, value)
    monkeypatch.setattr(ops, '_process_identity_matches', lambda _identity: True)
    row, = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == 'waiting' and row['reason'] == 'retirement_turn_waiting_writer'
    assert not row['complete_evidence']
    public = view(row)['tasks'][0]
    assert '不是回收完成時間' in public['reason'] and '12345678' not in json.dumps(public)
    monkeypatch.setattr(ops, '_process_identity_matches', lambda _identity: False)
    row, = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == 'blocked' and row['reason'] == 'retirement_turn_interrupted'
    value['state'] = 'released'
    save(path, value)
    assert ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True) == []


@pytest.mark.parametrize(('reason', 'state'), [
    ('d_e_owner_busy', 'waiting'),
    ('retirement_source_replication_busy', 'waiting'),
    ('retirement_backup_cycle_busy', 'waiting'),
    ('retirement_process_references', 'waiting'),
    ('retirement_pinned', 'blocked'),
    ('retirement_current_head', 'blocked'),
    ('retirement_metadata_retry', 'blocked'),
])
def test_retirement_waits_for_owner_but_keeps_real_blockers_visible(tmp_path, reason, state):
    queue = tmp_path/'migration/source-local-exact-repack/retirement-queue-status.json'
    save(queue, {'contract': 'stockagent.source_local_repack_queue.v1.retirement-status',
        'observed_at_epoch': NOW, 'entries': [{'dataset': 'okx', 'old_manifest_sha256': 'a'*64,
            'mode': 'direct', 'state': 'waiting_retry', 'reason': reason, 'retry_after_epoch': NOW+60}]})
    row, = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == state and row['reason'] == reason and not row['complete_evidence']
    public = view(row)['tasks'][0]
    assert public['state'] == state and public['reason_code'] == reason
    assert public['next_attempt_at_utc'] is not None
    assert (public['metrics'].get('head_transition_recheck') == 1) == (reason == 'retirement_current_head')


def test_private_head_retirement_does_not_claim_public_head_recheck(tmp_path):
    path = tmp_path/'migration/source-local-exact-repack/retirement-queue-status.json'
    save(path, {'contract': 'stockagent.source_local_repack_queue.v1.retirement-status',
        'observed_at_epoch': NOW, 'entries': [{'dataset': 'okx', 'old_manifest_sha256': 'a'*64,
            'mode': 'direct', 'private': True, 'state': 'waiting_retry',
            'reason': 'retirement_current_head', 'retry_after_epoch': NOW+60}]})
    row, = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    assert 'head_transition_recheck' not in view(row)['tasks'][0]['metrics']


def test_large_retirement_queue_keeps_active_blocker_visible(tmp_path):
    path = tmp_path/'migration/source-local-exact-repack/retirement-queue-status.json'
    history = [{'dataset': None, 'internal_receipt': 'x'*1024}] * 1200
    active = {'dataset': 'okx', 'old_manifest_sha256': 'a'*64, 'mode': 'direct',
              'state': 'waiting_retry', 'reason': 'retirement_pinned', 'retry_after_epoch': NOW+60}
    save(path, {'contract': 'stockagent.source_local_repack_queue.v1.retirement-status',
                'observed_at_epoch': NOW, 'entries': [*history, active]})
    row, = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    assert row['subject'] == 'okx' and row['state'] == 'blocked'
    assert row['reason'] == 'retirement_pinned' and not row['complete_evidence']


def test_repack_retirement_cards_bind_each_fixed_source_generation(tmp_path):
    root = tmp_path/'migration/source-local-exact-repack'
    name, current, older, newer = 'forex-frankfurter', 'a'*64, 'b'*64, 'c'*64
    save(root/'retirement-queue-status.json', {
        'contract':'stockagent.source_local_repack_queue.v1.retirement-status', 'observed_at_epoch':NOW,
        'entries':[{'dataset':name, 'old_manifest_sha256':current, 'mode':'history','state':'waiting'}]})
    save(root/name/(newer+'.json'), {'contract':'stockagent.source_local_exact_repack.v1',
        'dataset':name, 'old_manifest_sha256':older, 'new_manifest_sha256':newer,
        'old_release_removed':True,
        'retirement':{'state':'completed','apply':True,'old_manifest_sha256':older,
                      'object_count':2,'object_bytes':100,'observed_at_epoch':NOW-10},
        'history_retirement':{'versions_removed':1,'object_bytes_removed':50,
                              'estimated_allocated_bytes_reclaimed':50,'observed_at_epoch':NOW-5,
                              'original_anchor_missing_without_successor':True}})
    rows = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    assert len(rows) == 3 and len({row['id'] for row in rows}) == 3
    histories = [row for row in rows if row['phase'] == 'source_repack_history_working']
    assert sorted(row['state'] for row in histories) == ['completed','waiting']
    completed, = [row for row in histories if row['state'] == 'completed']
    assert completed['metrics']['history_anchor_missing'] == 1
    assert view(completed)['tasks'][0]['metrics']['history_anchor_missing'] == 1


def test_missing_history_anchor_note_survives_a_new_waiting_sweep(tmp_path):
    root = tmp_path/'migration/source-local-exact-repack'
    name, old, new = 'forex-frankfurter', 'a'*64, 'b'*64
    save(root/'retirement-queue-status.json', {
        'contract':'stockagent.source_local_repack_queue.v1.retirement-status', 'observed_at_epoch':NOW,
        'entries':[{'dataset':name, 'old_manifest_sha256':old, 'mode':'history','state':'waiting'}]})
    save(root/name/(new+'.json'), {'contract':'stockagent.source_local_exact_repack.v1',
        'dataset':name, 'old_manifest_sha256':old, 'new_manifest_sha256':new, 'old_release_removed':True,
        'retirement':{'state':'completed','apply':True,'old_manifest_sha256':old,
                      'object_count':1,'object_bytes':100,'observed_at_epoch':NOW-10},
        'history_retirement':{'versions_removed':1,'object_bytes_removed':50,
            'estimated_allocated_bytes_reclaimed':50,'observed_at_epoch':NOW-5,
            'original_anchor_missing_without_successor':True}})
    rows = ops.source_repack_retirement_tasks(tmp_path, workspace_checked=True)
    history, = [row for row in rows if row['phase'] == 'source_repack_history_working']
    assert history['state'] == 'waiting' and history['metrics']['history_anchor_missing'] == 1
    assert view(history)['tasks'][0]['metrics']['history_anchor_missing'] == 1


def test_staged_object_attribution_never_claims_reconstruction_or_deletion(tmp_path):
    root = tmp_path/'migration/d-cold-object-staging-v1'
    root.mkdir(parents=True)
    value = {'contract': 'stockagent.staged_cold_orphan_attribution.v1', 'state': 'metadata_attributed',
        'payloads_read': False, 'complete_dataset_reconstructed': False, 'deletion_authorized': False,
        'object_count': 525, 'attributed_objects': 53, 'object_bytes': 1000, 'attributed_bytes': 200,
        'last_checked_at_epoch': time.time(), 'inventory_errors': [], 'deferred_batches': []}
    (root/'orphan-attribution-v1.json').write_text(json.dumps(value))
    row, = ops.staged_cold_attribution_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == 'blocked' and not row['complete_evidence']
    assert row['completed_items'] == 53 and row['total_items'] == 525
    assert row['metrics']['unattributed_objects'] == 472
    value['deferred_batches'] = [{'batch': 'still-pending'}]
    (root/'orphan-attribution-v1.json').write_text(json.dumps(value))
    row, = ops.staged_cold_attribution_tasks(tmp_path, workspace_checked=True)
    assert row['reason'] == 'staged_cold_partial'
    assert row['completed_items'] == 53 and row['completed_bytes'] == 200
    assert row['total_items'] is None and row['total_bytes'] is None
    assert row['metrics']['staged_known_subset_objects'] == 525
    assert row['metrics']['staged_deferred_batches'] == 1
    value['deletion_authorized'] = True
    (root/'orphan-attribution-v1.json').write_text(json.dumps(value))
    assert ops.staged_cold_attribution_tasks(tmp_path, workspace_checked=True) == []


def test_historical_index_candidates_remain_separate_from_attribution_and_nas_acceptance(tmp_path):
    from scripts.attribute_staged_recovery_index import CONTRACT as candidate_contract, _result_identity
    root = tmp_path/'migration/d-cold-object-staging-v1'
    root.mkdir(parents=True)
    primary = {'contract': 'stockagent.staged_cold_orphan_attribution.v1', 'state': 'metadata_attributed',
        'payloads_read': False, 'complete_dataset_reconstructed': False, 'deletion_authorized': False,
        'input_identity_sha256': 'a'*64, 'object_count': 525, 'attributed_objects': 249,
        'object_bytes': 1000, 'attributed_bytes': 200, 'last_checked_at_epoch': NOW,
        'inventory_errors': [], 'deferred_batches': []}
    save(root/'orphan-attribution-v1.json', primary)
    candidate = {'contract': candidate_contract, 'state': 'metadata_index_matched',
        'primary_input_identity_sha256': primary['input_identity_sha256'], 'objects_scanned': 525,
        'deferred_batches': 0, 'payloads_read': False, 'current_NAS_readback': False,
        'complete_dataset_reconstructed': False, 'deletion_authorized': False,
        'historical_index_matched_objects': 83, 'historical_index_matched_bytes': 300,
        'not_locally_referenced_objects': 38, 'not_locally_referenced_bytes': 70, 'observed_at_epoch': NOW+0.25}
    candidate['identity_sha256'] = _result_identity(candidate)
    save(root/'orphan-recovery-index-candidates-v1.json', candidate)
    status = {'contract': candidate_contract+'.status', 'state': 'available',
              'candidate_identity_sha256': candidate['identity_sha256'], 'observed_at_epoch': NOW}
    save(root/'orphan-recovery-index-status-v1.json', status)
    row, = ops.staged_cold_attribution_tasks(tmp_path, workspace_checked=True)
    assert row['metrics']['staged_index_matched_objects'] == 83
    assert row['metrics']['staged_index_new_objects'] == 38
    assert row['metrics']['unattributed_objects'] == 276 and row['completed_items'] == 249
    assert row['metrics']['staged_index_unavailable'] == 0 and not row['complete_evidence']
    result = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW), 'tasks': [row]}, now=NOW)
    assert result['tasks'][0]['metrics']['staged_index_new_objects'] == 38
    assert result['tasks'][0]['metrics']['staged_index_observed_epoch'] == int(NOW)
    status['state'] = 'unavailable'
    save(root/'orphan-recovery-index-status-v1.json', status)
    row, = ops.staged_cold_attribution_tasks(tmp_path, workspace_checked=True)
    assert row['metrics']['staged_index_unavailable'] == 1
    candidate['not_locally_referenced_objects'] = 400  # Integrity and bounds both fail.
    save(root/'orphan-recovery-index-candidates-v1.json', candidate)
    row, = ops.staged_cold_attribution_tasks(tmp_path, workspace_checked=True)
    assert 'staged_index_new_objects' not in row['metrics']


def test_staged_lineage_preservation_and_remote_schedule_keep_independent_clocks(tmp_path):
    from scripts.attribute_staged_manifest_sources import CONTRACT,identity
    from scripts.staged_source_lineage import CONTRACT as preservation_contract
    root=tmp_path/'migration/d-cold-object-staging-v1';root.mkdir(parents=True)
    primary={'contract':'stockagent.staged_cold_orphan_attribution.v1','state':'metadata_attributed',
        'input_identity_sha256':'a'*64,'payloads_read':False,'complete_dataset_reconstructed':False,
        'deletion_authorized':False,'object_count':525,'attributed_objects':249,
        'object_bytes':1000,'attributed_bytes':200,'last_checked_at_epoch':NOW,
        'inventory_errors':[],'deferred_batches':[]}
    save(root/'orphan-attribution-v1.json',primary)
    def fixed(path,value):
        value['identity_sha256']=identity(value);save(root/path,value)
    fixed('orphan-manifest-sources-v1.json',{'contract':CONTRACT,'primary_input_identity_sha256':'a'*64,
        'object_count':525,'deletion_authorized':False,'current_NAS_readback':False,
        'source_unresolved_objects':247,'source_unresolved_bytes':600,'manifest_mapped_objects':0,
        'additional_source_mapped_objects':0,'lineage_mapped_objects':29,'lineage_mapped_bytes':200,
        'source_lookup_request_identity_sha256':'b'*64,'source_lookup_requested_objects':276})
    fixed('orphan-source-reply-status-v1.json',{'contract':CONTRACT+'.peer-status',
        'request_identity_sha256':'b'*64,'primary_input_identity_sha256':'a'*64,
        'current_NAS_readback':False,'deletion_authorized':False,'peer_replies_validated':1,
        'peer_latest_reply_epoch':NOW-300,'peer_latest_unresolved_objects':276,
        'peer_resume_cursor':{'candidate_snapshot_ids':['c'*64]*15,'next_candidate_index':0,
            'reason':'original_repository_exclusive_lock_preflight_previously_failed_exit_11',
            'scheduler':{'individual_job_next_retry_at_utc':None}}})
    fixed('closed-owner-preservation-status-v1.json',{'contract':preservation_contract,'NAS_accepted':False,
        'groups':[{'state':'retired','objects':29,'bytes':200,'reclaimed_allocated_bytes':4096,
                   'archive_stored_bytes':150,'archive_payload_objects':1}]})
    row,=ops.staged_cold_attribution_tasks(tmp_path,workspace_checked=True)
    assert row['completed_items']==29 and row['total_items']==276 and row['observed_at_utc']==ops.iso(NOW)
    assert ops.public_status({'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW),'tasks':[row]},now=NOW)[
        'tasks'][0]['progress']['percent']==round(29/276*100,2)
    assert row['state']=='blocked' and not row['complete_evidence']
    m=row['metrics']
    assert m['staged_lineage_objects']==29 and m['staged_preserved_objects']==29
    assert m['staged_peer_unresolved']==276 and m['staged_source_unresolved_objects']==247
    assert m['staged_peer_snapshot_checked']==0 and m['staged_peer_retry_scheduled']==0
    assert m['staged_peer_reply_epoch']==NOW-300 and m['staged_original_reclaimed_bytes']==4096


def test_local_staged_progress_does_not_inherit_an_old_remote_blocker(tmp_path):
    from scripts.attribute_staged_manifest_sources import CONTRACT, identity
    from scripts.staged_local_evidence import CONTRACT as local_contract
    root = tmp_path/'migration/d-cold-object-staging-v1'; root.mkdir(parents=True)
    primary = {'contract': 'stockagent.staged_cold_orphan_attribution.v1', 'state': 'metadata_attributed',
        'input_identity_sha256': 'a'*64, 'payloads_read': False, 'complete_dataset_reconstructed': False,
        'deletion_authorized': False, 'object_count': 525, 'attributed_objects': 249,
        'object_bytes': 1000, 'attributed_bytes': 200, 'last_checked_at_epoch': NOW,
        'inventory_errors': [], 'deferred_batches': []}
    save(root/'orphan-attribution-v1.json', primary)
    def fixed(name, value):
        value['identity_sha256'] = identity(value); save(root/name, value)
    fixed('orphan-manifest-sources-v1.json', {'contract': CONTRACT,
        'lookup_scope': 'local_only', 'primary_input_identity_sha256': 'a'*64,
        'object_count': 525, 'deletion_authorized': False, 'current_NAS_readback': False,
        'source_unresolved_objects': 247, 'source_unresolved_bytes': 600, 'manifest_mapped_objects': 0,
        'additional_source_mapped_objects': 0, 'lineage_mapped_objects': 29, 'lineage_mapped_bytes': 200,
        'source_lookup_request_identity_sha256': 'b'*64, 'source_lookup_requested_objects': 276})
    fixed('orphan-source-reply-status-v1.json', {'contract': CONTRACT+'.peer-status',
        'request_identity_sha256': 'b'*64, 'primary_input_identity_sha256': 'a'*64,
        'current_NAS_readback': False, 'deletion_authorized': False, 'peer_replies_validated': 1,
        'peer_latest_reply_epoch': NOW-300, 'peer_latest_unresolved_objects': 276})
    fixed('closed-local-evidence-status-v1.json', {'contract': local_contract,
        'journals_checked': 100, 'journals_total': 100, 'metadata_cache_hits': 99,
        'bytes_read': 4096, 'elapsed_seconds': 0.5, 'errors': [], 'observed_at_epoch': NOW-10,
        'source_payloads_read': False, 'deletion_authorized': False})
    row, = ops.staged_cold_attribution_tasks(tmp_path, workspace_checked=True)
    assert row['reason'] == 'staged_local_source_unresolved' and not row['complete_evidence']
    assert row['metrics']['staged_local_lookup_only'] == 1
    assert row['metrics']['staged_source_unresolved_objects'] == 247
    assert row['metrics']['staged_evidence_journals_checked'] == 100
    assert row['metrics']['staged_evidence_checked_epoch'] == NOW-10
    public = view(row)['tasks'][0]
    assert public['metrics']['staged_evidence_bytes_read'] == 4096
    assert public['eta']['completion_at_utc'] is None


def test_staged_projection_can_refresh_one_task_without_renewing_a_slow_census(tmp_path):
    from scripts.attribute_staged_manifest_sources import identity
    now=NOW
    source=ops.task('staged_cold_attribution','staged-objects',state='blocked',phase='staged_cold_attributed',
        observed=now,done_items=278,total_items=525,reason='staged_source_reply_unresolved')
    source['checked_at_utc']=ops.iso(now)
    projection={'contract':'stockagent.staged_source_projection.v1','observed_at_utc':ops.iso(now),'tasks':[source]}
    projection['identity_sha256']=identity(projection)
    old=ops.task('retirement','other',state='running',observed=now-3600)
    raw={'contract':ops.CONTRACT,'observed_at_utc':ops.iso(now-3600),'tasks':[old],
         'staged_source_projection':projection}
    public=ops.public_status(raw,now=now)
    staged=next(row for row in public['tasks'] if row['kind']=='staged_cold_attribution')
    assert not staged['stale'] and staged['progress']['completed_items']==278
    assert next(row for row in public['tasks'] if row['kind']=='retirement')['stale']
    assert public['state']=='stale'  # One source did not renew the whole observer.
    projection['identity_sha256']='f'*64
    assert not any(row['kind']=='staged_cold_attribution' for row in ops.public_status(raw,now=now)['tasks'])


def test_reclaimed_summary_counts_WSL_retirements_without_D_or_vhdx_double_count():
    rows = [ops.task('handoff_source_repack', 'a', state='completed', phase='handoff_source_retired',
                     observed=NOW, proof=True, metrics={'reclaimed_allocated_bytes': 100}),
            ops.task('handoff_index_archive', 'b', state='completed', phase='handoff_source_retired',
                     observed=NOW, proof=True, metrics={'reclaimed_allocated_bytes': 200}),
            ops.task('workspace_c_compaction', 'c', state='completed', phase='windows_storage_verified',
                     observed=NOW, proof=True, metrics={'reclaimed_allocated_bytes': 1000}),
            ops.task('handoff_private_retirement', 'd', state='completed', phase='handoff_private_old_done',
                     observed=NOW, proof=True, metrics={'estimated_reclaimed_allocated_bytes': 500})]
    result = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW), 'tasks': rows}, now=NOW)
    assert result['summary']['penguin_reclaimed_allocated_bytes'] == 300
    assert result['summary']['reclaimed_scope'] == 'completed_WSL_retirements_excluding_physical_vhdx_compaction'


def test_bulk_carrier_reclaimed_bytes_remain_separate_from_WSL_total(tmp_path):
    save(tmp_path/'status.json', {'state': 'deferred', 'observed_at_epoch': NOW,
        'original_carriers_reclaimed': 1, 'original_carrier_reclaimed_allocated_bytes': 100,
        'landing_parts_reclaimed': 3, 'landing_parts_reclaimed_allocated_bytes': 200,
        'original_carrier_summary_incomplete': False})
    row, = ops.bulk_return_tasks(tmp_path)
    assert row['metrics']['D_bulk_carrier_reclaimed_allocated_bytes'] == 100
    result = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW), 'tasks': [row]}, now=NOW)
    assert result['tasks'][0]['metrics']['D_bulk_carriers_reclaimed'] == 1
    assert result['tasks'][0]['metrics']['D_bulk_landing_parts_reclaimed'] == 3
    assert result['tasks'][0]['metrics']['D_bulk_landing_parts_reclaimed_allocated_bytes'] == 200
    assert result['summary']['penguin_reclaimed_allocated_bytes'] == 0


@pytest.mark.parametrize(('status', 'state', 'reason'), [
    ('healthy', 'waiting', 'd_mount_healthy'),
    ('repaired', 'waiting', 'd_mount_healthy'),
    ('waiting_D_mount_users', 'waiting', 'd_mount_busy'),
    ('waiting_trading_priority_window', 'waiting', 'd_mount_trading'),
    ('deferred', 'blocked', 'd_mount_deferred'),
])
def test_d_mount_periodic_status_is_observed_without_claiming_data_acceptance(tmp_path, status, state, reason):
    path = tmp_path/'mount.json'
    save(path, {'contract': 'stockagent.d_root_mount_repair.v1', 'observed_at_epoch': NOW, 'state': status})
    row, = ops.d_mount_repair_tasks(path)
    assert row['state'] == state and row['reason'] == reason and not row['complete_evidence']
    result = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW), 'tasks': [row]}, now=NOW)
    assert result['tasks'][0]['kind'] == 'd_mount_repair'
    if status in ('healthy', 'repaired'):
        assert result['tasks'][0]['eta']['reason'] == 'd_mount_recurring'
        assert result['tasks'][0]['eta']['completion_at_utc'] is None
        assert result['overall_eta']['unestimated_tasks'] == 0


def _windows_maintenance_fixture(tmp_path):
    sha = 'a' * 64
    preparation = tmp_path / 'prepared.json'
    save(preparation, {'contract': 'stockagent.windows_c_compaction_e_3tib_preparation.v1',
        'state': 'native_semantic_tests_passed_apply_requires_administrator',
        'data_target_bytes': 3298534883328, 'data_uuid': 'enrolled-data-uuid',
        'native_sources': {'worker': {'sha256': sha,
            'native_path': 'C:\\Users\\private-user\\AppData\\Local\\StockAgent\\WslStorage\\worker-' + sha + '.ps1'}},
        'native_verification': {'worker_sha256': sha, 'disks_modified': False,
                                'observed_at_utc': ops.iso(NOW)}})
    value = {'contract': 'stockagent-wsl-storage-maintenance-v1', 'mode': 'Compact',
        'distro': 'Ubuntu-26.04', 'script_sha256': sha.upper(),
        'observed_at_utc': ops.iso(NOW + 60), 'state': 'compacted-and-boot-verified',
        'errors': [], 'recovery': 'original boot audit passed',
        'before': {'allocated_bytes': 100, 'virtual_bytes': 300},
        'after': {'allocated_bytes': 80, 'virtual_bytes': 300},
        'data_expansion': {'distribution': 'StockAgentData', 'target_bytes': 3298534883328,
            'expected_filesystem_uuid': 'enrolled-data-uuid',
            'state': 'expanded_and_guest_filesystem_verified', 'readback': 'filesystem verified',
            'after': {'virtual_bytes': 3298534883328}}}
    return preparation, tmp_path / 'receipts', value


def test_local_migration_eta_includes_the_current_SDK_queue_phase():
    row=ops.task('offline_replay_pair','offline-workset-shioaji-sdk',state='running',
        phase='offline_working_copy',observed=NOW,done_items=50,total_items=100)
    row['subject']='offline-workset-shioaji-sdk'
    row['eta']={'state':'estimated','completion_at_utc':ops.iso(NOW+600),
                'remaining_seconds':600,'rate_per_second':1,'unit':'items'}
    result=view(row)
    assert result['local_migration_eta']['estimated_tasks']==1
    assert result['local_migration_eta']['known_completion_at_utc']==ops.iso(NOW+600)
    assert result['local_migration_eta']['state']=='partial'


@pytest.mark.parametrize('stage,expected',[('waiting_sdk_checkpoint','waiting'),
    ('graceful_stop_requested','running'),('new_owner_adopted','completed'),('blocked_code_changed','blocked')])
def test_offline_rollout_receipt_needs_bound_plan_and_new_original_owner(tmp_path,stage,expected):
    path=tmp_path/'service_data/operations/offline_migration_rollout/status.json'
    value={'contract':'stockagent.offline_migration_checkpoint_rollout.v1','state':stage,
        'observed_at_epoch':NOW,'next_check_at_epoch':NOW+60,'force_kill':False,
        'plan_sha256':'a'*64,'new_python_pid':123}
    save(path,value);rows=ops.offline_migration_rollout_tasks(tmp_path)
    assert len(rows)==1 and rows[0]['state']==expected
    assert rows[0]['complete_evidence']==(expected=='completed')
    if expected=='completed':
        value.pop('new_python_pid');save(path,value)
        assert not ops.offline_migration_rollout_tasks(tmp_path)[0]['complete_evidence']
    value['force_kill']=True;save(path,value)
    assert ops.offline_migration_rollout_tasks(tmp_path)==[]


@pytest.mark.parametrize('target', [3298534883328, 3435973836800, 3699998982144])
def test_windows_maintenance_v2_binds_the_selected_E_capacity(tmp_path,target):
    preparation, receipts, value = _windows_maintenance_fixture(tmp_path)
    plan = json.loads(preparation.read_text())
    plan.update(contract='stockagent.windows_c_compaction_e_preparation.v2', data_target_bytes=target)
    save(preparation,plan)
    value['data_expansion']['target_bytes']=target
    value['data_expansion']['after']['virtual_bytes']=target
    save(receipts/'latest-c-e-maintenance.json',value)
    rows=ops.windows_storage_tasks(preparation,receipt_root=receipts,now=NOW+60)
    assert len(rows)==2 and all(row['complete_evidence'] for row in rows)
    value['data_expansion']['target_bytes']=target-1048576
    save(receipts/'latest-c-e-maintenance.json',value)
    assert all(not row['complete_evidence'] for row in ops.windows_storage_tasks(
        preparation,receipt_root=receipts,now=NOW+60))


@pytest.mark.parametrize('target', [3298534883327, 3298534883329, 3700000000000, 4*1024**4])
def test_windows_maintenance_v2_rejects_outside_or_misaligned_E_capacity(tmp_path,target):
    preparation, receipts, _value = _windows_maintenance_fixture(tmp_path)
    plan=json.loads(preparation.read_text())
    plan.update(contract='stockagent.windows_c_compaction_e_preparation.v2',data_target_bytes=target)
    save(preparation,plan)
    assert ops.windows_storage_tasks(preparation,receipt_root=receipts,now=NOW+60)==[]


@pytest.mark.parametrize('target', [3699998982144, 3734358720512])
def test_online_data_growth_requires_exact_guest_proof_and_does_not_claim_C_compaction(tmp_path, target):
    preparation, receipts, value = _windows_maintenance_fixture(tmp_path)
    plan = json.loads(preparation.read_text())
    plan.update(contract='stockagent.windows_c_compaction_e_preparation.v2',
                mode='ExpandDataOnline', data_target_bytes=target)
    save(preparation, plan)
    value.update(mode='ExpandDataOnline', state='online-data-expanded-and-verified', recovery=None)
    guest = dict(device='/dev/sdf', uuid='enrolled-data-uuid', block_bytes=target,
                 filesystem_bytes=target, boot_id='fixed-original-boot', reserved_bytes=16*1024**3)
    value['data_expansion'].update(target_bytes=target, after={'virtual_bytes':target},
                                  guest_before=dict(guest), readback=dict(guest))
    save(receipts/'latest-c-e-maintenance.json', value)
    rows = ops.windows_storage_tasks(preparation, receipt_root=receipts, now=NOW+60)
    assert len(rows) == 1 and rows[0]['kind'] == 'workspace_e_resize'
    assert rows[0]['complete_evidence']
    for key, invalid in [('filesystem_bytes', target-4096), ('uuid', 'different'),
                         ('boot_id', 'different'), ('device','/dev/sdg'), ('reserved_bytes',0)]:
        value['data_expansion']['readback'] = dict(guest, **{key: invalid})
        save(receipts/'latest-c-e-maintenance.json', value)
        assert not ops.windows_storage_tasks(preparation, receipt_root=receipts,
                                            now=NOW+60)[0]['complete_evidence']


def test_minute_cache_rebind_status_is_scoped_and_never_claims_source_completion(tmp_path):
    path = tmp_path/'artifacts/operations/source_validation/tw-minute-source-cold/device-rebind-status.json'
    value = {'contract': 'stockagent.minute_validation_device_rebind.v1', 'generation': 'a'*64,
             'state': 'time_budget', 'cumulative_rebound': 7866, 'matched': 8192, 'raced': 326,
             'observed_at_epoch': NOW, 'payloads_read': False, 'source_files_deleted': 0}
    save(path, value)
    row, = ops.minute_validation_cache_tasks(tmp_path)
    assert row['state'] == 'running' and not row['complete_evidence']
    assert row['completed_items'] == 7866 and row['total_items'] is None
    public = view(row)['tasks'][0]
    assert public['metrics']['validation_cache_rebound'] == 7866
    assert '不是分鐘資料完成' in public['scope']
    value.update(state='waiting', reason='tw_day_trade_priority_window')
    save(path, value)
    row, = ops.minute_validation_cache_tasks(tmp_path)
    assert row['state'] == 'waiting' and row['reason'] == 'tw_day_trade_priority_window'
    value['state'] = 'completed'
    save(path, value)
    row, = ops.minute_validation_cache_tasks(tmp_path)
    assert row['state'] == 'completed' and row['complete_evidence']
    value['payloads_read'] = True
    save(path, value)
    assert ops.minute_validation_cache_tasks(tmp_path) == []


def test_windows_maintenance_external_prerequisite_does_not_expire_or_renew_clock(tmp_path, monkeypatch):
    preparation, receipts, _ = _windows_maintenance_fixture(tmp_path)
    monkeypatch.setattr(ops, 'children', lambda *a, **k: pytest.fail('must not scan hourly receipts'))
    monkeypatch.setattr(ops.subprocess, 'run', lambda *a, **k: pytest.fail('observer must not run Windows'))
    rows = ops.windows_storage_tasks(preparation, receipt_root=receipts, now=NOW + 86400)
    assert len(rows) == 2
    for row in rows:
        assert row['state'] == 'blocked' and not row['complete_evidence']
        assert ops.timestamp(row['observed_at_utc']) == NOW
        eta, _ = ops.estimate(row, {}, now=NOW + 86400)
        assert eta['state'] == 'blocked' and eta['reason'] == 'windows_storage_administrator'
        assert eta['completion_at_utc'] is None
    public = json.dumps(view(rows[0], now=NOW+86400), ensure_ascii=False)
    assert 'private-user' not in public and 'worker-' not in public


def test_windows_maintenance_completion_needs_original_owner_and_guest_readback(tmp_path):
    preparation, receipts, value = _windows_maintenance_fixture(tmp_path)
    save(receipts / 'latest-c-e-maintenance.json', value)
    e, c = ops.windows_storage_tasks(preparation, receipt_root=receipts, now=NOW+120)
    assert e['complete_evidence'] and c['complete_evidence']
    assert c['metrics']['reclaimed_allocated_bytes'] == 20
    assert ops.timestamp(e['observed_at_utc']) == NOW+60
    value['data_expansion']['readback'] = None
    save(receipts / 'latest-c-e-maintenance.json', value)
    e, _ = ops.windows_storage_tasks(preparation, receipt_root=receipts, now=NOW+120)
    assert not e['complete_evidence']
    value['state'] = 'needs-attention'
    value['errors'] = ['private traceback and path']
    save(receipts / 'latest-c-e-maintenance.json', value)
    e, c = ops.windows_storage_tasks(preparation, receipt_root=receipts, now=NOW+120)
    assert all(row['state'] == 'blocked' and row['reason'] == 'windows_storage_failed' for row in (e,c))
    assert 'traceback' not in json.dumps(view(e), ensure_ascii=False)
    # E capacity is a separate proof from unrelated service/source readiness.
    value['data_expansion'].update(readback='exact filesystem size and UUID verified',
                                   observed_at_utc=ops.iso(NOW+30))
    save(receipts / 'latest-c-e-maintenance.json', value)
    e, c = ops.windows_storage_tasks(preparation, receipt_root=receipts, now=NOW+120)
    assert e['complete_evidence'] and not c['complete_evidence']
    assert ops.timestamp(e['observed_at_utc']) == NOW+30
    value['data_expansion']['observed_at_utc'] = ops.iso(NOW+10000)
    save(receipts / 'latest-c-e-maintenance.json', value)
    assert not ops.windows_storage_tasks(preparation, receipt_root=receipts, now=NOW+120)[0]['complete_evidence']


def test_live_e_capacity_is_separate_from_older_failed_maintenance(tmp_path):
    preparation, receipts, value = _windows_maintenance_fixture(tmp_path)
    value.update(state='needs-attention', errors=['service boot audit failed'], recovery=None)
    value['data_expansion']['readback'] = None
    save(receipts / 'latest-c-e-maintenance.json', value)
    guest = {'filesystem_uuid': 'enrolled-data-uuid', 'virtual_bytes': 3298534883328,
             'filesystem_bytes': 3245616308224, 'observed_at_epoch': NOW + 120}
    e, c = ops.windows_storage_tasks(preparation, receipt_root=receipts, now=NOW+120,
                                     guest_e_observation=guest)
    assert e['state'] == 'completed' and e['complete_evidence']
    assert e['phase'] == 'windows_storage_capacity_observed'
    assert e['reason'] is None
    assert e['metrics']['guest_e_capacity_bytes'] == 3298534883328
    assert e['metrics']['guest_e_filesystem_capacity_bytes'] == 3245616308224
    assert ops.timestamp(e['observed_at_utc']) == NOW + 120  # Current capacity, not the old receipt.
    assert ops.timestamp(e['activity_at_utc']) == NOW + 120
    assert c['reason'] == 'windows_storage_failed' and not c['complete_evidence']
    public = view(e, now=NOW + 120)['tasks'][0]
    assert public['metrics']['guest_e_capacity_bytes'] == 3298534883328
    assert public['metrics']['guest_e_filesystem_capacity_bytes'] == 3245616308224
    assert '不代表先前 Windows 維護' in public['scope']


def test_historical_c_maintenance_failure_does_not_block_current_migration_summary(tmp_path):
    preparation, receipts, value = _windows_maintenance_fixture(tmp_path)
    value.update(state='needs-attention', errors=['old offline maintenance failed'], recovery=None)
    save(receipts/'latest-c-e-maintenance.json', value)
    _, historical = ops.windows_storage_tasks(preparation, receipt_root=receipts, now=NOW+120)
    actual_block = ops.task('workspace_source_handoff', 'current', state='blocked',
                            phase='source_handoff_root_changed', observed=NOW+120,
                            reason='source_handoff_root_changed')
    result = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW+120),
                                'tasks': [historical, actual_block]}, now=NOW+120)
    old, current = result['tasks']
    assert old['historical_only'] and old['state'] == 'blocked' and not old['complete_evidence']
    assert old['reason_code'] == 'windows_storage_failed' and old['observed_at_utc'] == ops.iso(NOW+60)
    assert not current['historical_only'] and current['state'] == 'blocked'
    assert result['summary']['historical_unresolved'] == 1 and result['summary']['blocked'] == 1
    assert result['overall_eta']['blocked_tasks'] == 1 and result['overall_eta']['unestimated_tasks'] == 1
    assert not any(item['id'] == old['id'] for item in result['attention'])
    assert any(item['id'] == current['id'] for item in result['attention'])
    # A pending or currently running operation is not hidden as history.
    pending = ops.task('workspace_c_compaction', 'pending', state='blocked',
                       phase='windows_storage_pending', observed=NOW+120,
                       reason='windows_storage_administrator')
    result = view(pending, now=NOW+120)
    assert not result['tasks'][0]['historical_only'] and result['summary']['blocked'] == 1


def test_current_larger_e_volume_satisfies_old_target_without_accepting_native_maintenance(tmp_path):
    preparation, receipts, _ = _windows_maintenance_fixture(tmp_path)
    plan = json.loads(preparation.read_text())
    target, device, filesystem = 3734358720512, 4003220946944, 3939247210496
    plan.update(contract='stockagent.windows_c_compaction_e_preparation.v2',
                mode='ExpandDataOnline', data_target_bytes=target)
    save(preparation, plan)
    guest = dict(filesystem_uuid=plan['data_uuid'], virtual_bytes=device,
                 filesystem_bytes=filesystem, observed_at_epoch=NOW+120)
    row, = ops.windows_storage_tasks(preparation, receipt_root=receipts, now=NOW+120,
                                     guest_e_observation=guest)
    public = view(row, now=NOW+120)['tasks'][0]
    assert public['complete_evidence'] and public['phase'] == 'windows_storage_capacity_observed'
    assert public['metrics']['guest_e_capacity_bytes'] == device
    assert public['metrics']['guest_e_target_bytes'] == target
    assert public['metrics']['guest_e_filesystem_capacity_bytes'] == filesystem


@pytest.mark.parametrize('change', ['uuid', 'capacity', 'filesystem', 'ungrown_filesystem',
                                   'filesystem_exceeds_device', 'missing_filesystem', 'stale', 'future'])
def test_live_e_capacity_rejects_unpaired_or_stale_observation(tmp_path, change):
    preparation, receipts, value = _windows_maintenance_fixture(tmp_path)
    value.update(state='needs-attention', errors=['old maintenance failed'], recovery=None)
    value['data_expansion']['readback'] = None
    save(receipts / 'latest-c-e-maintenance.json', value)
    guest = {'filesystem_uuid': 'enrolled-data-uuid', 'virtual_bytes': 3298534883328,
             'filesystem_bytes': 3245616308224, 'observed_at_epoch': NOW + 120}
    if change == 'uuid': guest['filesystem_uuid'] = 'another-device'
    elif change == 'capacity': guest['virtual_bytes'] = 1024**4
    elif change == 'filesystem': guest['filesystem_bytes'] = 1024**4
    elif change == 'ungrown_filesystem': guest['virtual_bytes'] = 4*1024**4
    elif change == 'filesystem_exceeds_device': guest['filesystem_bytes'] = guest['virtual_bytes'] + 1
    elif change == 'missing_filesystem': del guest['filesystem_bytes']
    elif change == 'stale': guest['observed_at_epoch'] = NOW - 1000
    else: guest['observed_at_epoch'] = NOW + 121
    e, _ = ops.windows_storage_tasks(preparation, receipt_root=receipts, now=NOW+120,
                                     guest_e_observation=guest)
    assert e['phase'] == 'windows_storage_failed'
    assert 'guest_e_capacity_bytes' not in e['metrics']
    assert not e['complete_evidence']


def test_offline_compaction_has_its_own_proof_even_if_later_boot_audit_fails(tmp_path):
    preparation, receipts, value = _windows_maintenance_fixture(tmp_path)
    value.update(state='needs-attention', errors=['boot audit unavailable'], recovery=None,
                 compaction_readback={'allocated_bytes': 70, 'virtual_bytes': 300},
                 after={'allocated_bytes': 90, 'virtual_bytes': 300},
                 events=[{'name': 'offline-compaction-verified-without-resize', 'at_utc': ops.iso(NOW+30)}])
    save(receipts / 'latest-c-e-maintenance.json', value)
    e, c = ops.windows_storage_tasks(preparation, receipt_root=receipts, now=NOW+120)
    assert c['complete_evidence'] and c['metrics']['reclaimed_allocated_bytes'] == 30
    assert ops.timestamp(c['observed_at_utc']) == NOW+30
    assert e['complete_evidence']  # independently verified guest readback


@pytest.mark.parametrize('failure', ['missing_event', 'future_event', 'virtual_size_changed'])
def test_independent_compaction_rejects_unmatched_evidence(tmp_path, failure):
    preparation, receipts, value = _windows_maintenance_fixture(tmp_path)
    value.update(state='needs-attention', errors=['boot failed'], recovery=None,
                 compaction_readback={'allocated_bytes': 70, 'virtual_bytes': 300},
                 events=[{'name': 'offline-compaction-verified-without-resize', 'at_utc': ops.iso(NOW+30)}])
    if failure == 'missing_event':
        value['events'] = []
    elif failure == 'future_event':
        value['events'][0]['at_utc'] = ops.iso(NOW+10000)
    else:
        value['compaction_readback']['virtual_bytes'] = 301
    save(receipts / 'latest-c-e-maintenance.json', value)
    _, c = ops.windows_storage_tasks(preparation, receipt_root=receipts, now=NOW+120)
    assert not c['complete_evidence']


@pytest.mark.parametrize('change', ['code', 'uuid', 'target', 'future', 'old'])
def test_windows_maintenance_rejects_unpaired_or_out_of_window_native_receipt(tmp_path, change):
    preparation, receipts, value = _windows_maintenance_fixture(tmp_path)
    if change == 'code': value['script_sha256'] = 'b' * 64
    elif change == 'uuid': value['data_expansion']['expected_filesystem_uuid'] = 'different'
    elif change == 'target': value['data_expansion']['target_bytes'] = 1024**4
    elif change == 'future': value['observed_at_utc'] = ops.iso(NOW + 10000)
    else: value['observed_at_utc'] = ops.iso(NOW - 1)
    save(receipts / 'latest-c-e-maintenance.json', value)
    assert all(not row['complete_evidence'] and row['reason'] == 'windows_storage_administrator'
               for row in ops.windows_storage_tasks(preparation, receipt_root=receipts, now=NOW+120))


def test_transport_cutover_requires_proof_of_old_copy_retirement_and_consumers(tmp_path):
    save(tmp_path / 'intent.json', {'logical_bytes': 1000, 'files': 2,
                                    'started_at_epoch': NOW - 10})
    save(tmp_path / 'progress.json', {'state': 'completed', 'observed_at_epoch': NOW})
    handoff = {'state': 'completed', 'original_sender_path_preserved': True,
               'copy': {'all_source_sha256_and_destination_readback_verified': True},
               'source_observations_deleted': 0, 'cold_objects_deleted': 0,
               'nas_objects_deleted': 0, 'observed_at_epoch': NOW}
    save(tmp_path / 'handoff.json', handoff)
    row, = ops.workspace_transport_tasks(tmp_path)
    public = view(row)['tasks'][0]
    assert row['state'] == 'blocked' and not row['complete_evidence']
    assert public['phase'] == 'workspace_retirement'
    assert public['reason_code'] == 'transport_retirement_unverified'
    assert public['eta']['completion_at_utc'] is None
    save(tmp_path / 'reconciliation.json', {'observed_at_epoch': NOW + 20,
        'reason_code': 'transport_stale_mount_namespace'})
    row, = ops.workspace_transport_tasks(tmp_path)
    assert row['reason'] == 'transport_stale_mount_namespace'
    assert ops.timestamp(row['observed_at_utc']) == NOW + 20
    handoff['old_D_copy_retirement_verified'] = True
    save(tmp_path / 'handoff.json', handoff)
    assert not ops.workspace_transport_tasks(tmp_path)[0]['complete_evidence']
    handoff.update(old_D_source_absent_confirmed=True, consumer_aliases_verified=True)
    save(tmp_path / 'handoff.json', handoff)
    row, = ops.workspace_transport_tasks(tmp_path)
    assert row['state'] == 'completed' and row['complete_evidence']


def test_transport_fixed_files_retired_reports_retained_empty_root_without_claiming_nas(tmp_path):
    save(tmp_path/'intent.json', {'logical_bytes': 1000, 'files': 2, 'started_at_epoch': NOW-10})
    save(tmp_path/'progress.json', {'state': 'completed', 'observed_at_epoch': NOW})
    save(tmp_path/'handoff.json', {'state': 'completed', 'original_sender_path_preserved': True,
        'copy': {'all_source_sha256_and_destination_readback_verified': True},
        'source_observations_deleted': 0, 'cold_objects_deleted': 0, 'nas_objects_deleted': 0})
    save(tmp_path/'comparison-status.json', {'contract': 'stockagent.transport_relocation_comparison.v1',
        'state': 'completed', 'identity_sha256': 'a'*64})
    receipt = {'contract': 'stockagent.transport_relocation_retirement.v1', 'state': 'registered_files_retired',
        'comparison_identity_sha256': 'a'*64, 'files_completed': 2, 'logical_bytes_completed': 1000,
        'old_root_and_empty_directories_retained': True, 'source_observations_deleted': 0,
        'cold_objects_deleted': 0, 'nas_objects_deleted': 0, 'observed_at_epoch': NOW+20}
    save(tmp_path/'retirement-receipt.json', receipt)
    observation = {'syncthing_alias_verified': True, 'namespace_inspection_complete': True,
        'stale_mount_namespaces': 0, 'reachable_stale_mount_namespaces': 0, 'observed_at_epoch': NOW+10}
    save(tmp_path/'reconciliation.json', observation)
    row = ops.workspace_transport_tasks(tmp_path)[0]
    assert row['state'] == 'waiting' and row['reason'] == 'transport_empty_root_pending'
    assert not row['complete_evidence']
    observation['observed_at_epoch'] = NOW+30
    save(tmp_path/'reconciliation.json', observation)
    row = ops.workspace_transport_tasks(tmp_path)[0]
    assert row['state'] == 'completed' and row['phase'] == 'workspace_transport_files_retired'
    assert row['reason'] is None
    assert row['complete_evidence'] and row['completed_bytes'] == 1000
    assert 'NAS' in view(row)['tasks'][0]['scope']
    receipt['old_root_and_empty_directories_retained'] = False
    save(tmp_path/'retirement-receipt.json', receipt)
    assert not ops.workspace_transport_tasks(tmp_path)[0]['complete_evidence']


def test_transport_comparison_is_separate_from_retirement_and_reports_differences(tmp_path):
    save(tmp_path / 'intent.json', {'logical_bytes': 1000, 'files': 3, 'started_at_epoch': NOW - 10})
    save(tmp_path / 'progress.json', {'state': 'completed', 'observed_at_epoch': NOW})
    save(tmp_path / 'handoff.json', {'state': 'completed'})
    status = {'contract': 'stockagent.transport_relocation_comparison.v1',
              'state': 'running', 'identity_sha256': 'a' * 64, 'observed_at_epoch': NOW,
              'source_names_deleted': 0, 'retirement_authorized': False, 'NAS_acceptance_claimed': False,
              'files_total': 3, 'files_completed': 2, 'logical_bytes_total': 1000,
              'logical_bytes_completed': 500, 'same_files': 1, 'different_files': 1,
              'missing_files': 0, 'unstable_files': 0, 'unavailable_files': 0}
    save(tmp_path / 'comparison-status.json', status)
    retirement, comparison = ops.workspace_transport_tasks(tmp_path)
    assert retirement['state'] == 'blocked' and not retirement['complete_evidence']
    public = view(comparison)['tasks'][0]
    assert public['state'] == 'running' and public['progress']['percent'] == 50
    assert public['metrics']['different_files'] == 1
    assert '不授權刪除' in public['scope'] and 'NAS' in public['scope']
    status.update(state='completed', files_completed=3, logical_bytes_completed=1000)
    save(tmp_path / 'comparison-status.json', status)
    retirement, comparison = ops.workspace_transport_tasks(tmp_path)
    assert comparison['complete_evidence'] and not retirement['complete_evidence']
    delta = {'contract': 'stockagent.transport_relocation_delta.v1', 'state': 'readback',
             'comparison_identity_sha256': 'a' * 64, 'observed_at_epoch': NOW,
             'files_total': 2, 'files_completed': 0, 'logical_bytes_total': 500,
             'logical_bytes_completed': 0, 'source_names_deleted': 0,
             'retirement_authorized': False, 'NAS_acceptance_claimed': False}
    save(tmp_path / 'delta-status.json', delta)
    retirement, comparison, archive = ops.workspace_transport_tasks(tmp_path)
    assert archive['phase'] == 'workspace_delta_readback' and not archive['complete_evidence']
    save(tmp_path / 'attempt.json', {'state': 'relocation_failed', 'observed_at_epoch': NOW + 1})
    assert ops.workspace_transport_tasks(tmp_path)[2]['state'] == 'blocked'
    delta['observed_at_epoch'] = NOW + 2
    delta.update(state='verified', files_completed=2, logical_bytes_completed=500)
    save(tmp_path / 'delta-status.json', delta)
    assert not ops.workspace_transport_tasks(tmp_path)[2]['complete_evidence']
    save(tmp_path / 'delta-receipt.json', {'contract': delta['contract'], 'state': 'verified',
         'comparison_identity_sha256': 'a' * 64, 'files': 2, 'logical_bytes': 500})
    retirement, comparison, archive = ops.workspace_transport_tasks(tmp_path)
    assert archive['complete_evidence'] and not retirement['complete_evidence']
    restore = {'contract': 'stockagent.transport_relocation_retirement.v1.delta_restore',
        'state': 'member_restore_verified', 'comparison_identity_sha256': 'a'*64,
        'files': 2, 'logical_bytes': 500, 'observed_at_epoch': NOW+3,
        'member_bytes_and_portable_metadata_verified': True,
        'full_tree_restore_claimed': False, 'NAS_acceptance_claimed': False}
    save(tmp_path / 'delta-restore-receipt.json', restore)
    retirement, comparison, archive, rehearsal = ops.workspace_transport_tasks(tmp_path)
    assert rehearsal['complete_evidence'] and not retirement['complete_evidence']
    assert '整棵資料樹' in view(rehearsal, now=NOW+3)['tasks'][0]['scope']
    identity = {'contract': 'stockagent.transport_relocation_retirement.v1',
                'comparison_identity_sha256': 'a'*64, 'files_completed': 3,
                'files_total': 3, 'observed_at_epoch': NOW+4,
                'source_observations_deleted': 0, 'cold_objects_deleted': 0,
                'nas_objects_deleted': 0}
    save(tmp_path/'retirement-status.json', {**identity, 'state': 'verifying_and_retiring'})
    save(tmp_path/'reconciliation.json', {'observed_at_epoch': NOW+5,
        'reason_code': 'transport_stale_mount_namespace'})
    partial = ops.workspace_transport_tasks(tmp_path)[-1]
    assert partial['state'] == 'blocked' and partial['reason'] == 'transport_stale_mount_namespace'
    assert ops.timestamp(partial['observed_at_utc']) == NOW+4  # Preserve the true counter clock.
    save(tmp_path/'retirement-status.json', {**identity, 'state': 'registered_files_retired'})
    save(tmp_path/'retirement-receipt.json', {**identity, 'state': 'registered_files_retired',
        'old_root_and_empty_directories_retained': True})
    rows = ops.workspace_transport_tasks(tmp_path)
    assert rows[-1]['complete_evidence'] and not rows[0]['complete_evidence']


def test_transport_retirement_shows_byte_fraction_without_using_file_count_as_eta():
    row = ops.task('workspace_transport_retirement', 'fixed', state='running',
                   phase='workspace_retirement', observed=NOW, generation='a' * 64,
                   done_bytes=400, total_bytes=1000, done_items=2, total_items=3)
    row['eta'], _ = ops.estimate(row, {}, now=NOW)
    public = view(row)['tasks'][0]
    assert public['progress']['metric'] == 'bytes' and public['progress']['percent'] == 40
    assert public['progress']['completed_items'] == 2
    assert public['eta']['reason'] == 'heterogeneous_workloads'
    assert row['eta']['unit'] == 'bytes' and row['eta']['remaining_seconds'] is None
    assert public['eta']['completion_at_utc'] is None


def test_worker_handoff_observation_has_no_data_counter_or_acceptance_side_effect(tmp_path):
    save(tmp_path / 'progress.json', {'state': 'completed', 'observed_at_epoch': NOW - 90})
    candidate = 'a' * 64
    worker = {'contract': 'stockagent.workspace_worker_handoff.v1',
              'state': 'waiting_for_original_owner', 'observed_at_epoch': NOW,
              'candidate_code_identity_sha256': candidate, 'failures': 0,
              'waiting_owner_lock': '/private/original/owner.lock',
              'publication_progress_renewed': False, 'original_active_owner_forced': False}
    save(tmp_path / 'worker-reload.json', worker)
    publication, handoff = ops.workspace_transport_tasks(tmp_path)
    assert ops.timestamp(publication['observed_at_utc']) == NOW - 90
    assert ops.timestamp(handoff['observed_at_utc']) == NOW
    assert handoff['state'] == 'waiting' and handoff['reason'] == 'original_owner'
    assert handoff['completed_bytes'] is handoff['completed_items'] is None
    public = view(handoff)['tasks'][0]
    assert not public['complete_evidence'] and public['eta']['completion_at_utc'] is None
    assert '/private/' not in json.dumps(public) and candidate not in json.dumps(public)
    save(tmp_path/'worker-reload.json', {**worker, 'candidate_polling':False,
        'waiting_owner_lock':'/var/lib/stockagent/lakehouse-control/activity-lease.lock'})
    queueing = ops.workspace_transport_tasks(tmp_path)[-1]
    assert queueing['reason']=='worker_activity_lease'
    observed = view(queueing)['tasks'][0]
    assert '交鎖' in observed['reason'] and '/var/lib/' not in json.dumps(observed)
    assert observed['eta']['completion_at_utc'] is None
    for verified, phase in [(False,'workspace_worker_polling'), (True,'workspace_worker_readers_verified')]:
        save(tmp_path/'worker-reload.json', {**worker,'candidate_polling':True,'polling_readers_verified':verified})
        running = ops.workspace_transport_tasks(tmp_path)[-1]
        assert running['phase']==phase and running['state']=='waiting' and not running['complete_evidence']
    worker.update(state='accepted', loaded_code_identity_sha256=candidate,
                  workflow_chains_preserved=True, postgres_and_temporal_server_not_restarted=True)
    save(tmp_path / 'worker-reload.json', worker)
    assert not ops.workspace_transport_tasks(tmp_path)[-1]['complete_evidence']
    worker['publication_owner_boundary_verified'] = True
    save(tmp_path / 'worker-reload.json', worker)
    assert ops.workspace_transport_tasks(tmp_path)[-1]['complete_evidence']
    worker['loaded_code_identity_sha256'] = 'b' * 64
    save(tmp_path / 'worker-reload.json', worker)
    assert not ops.workspace_transport_tasks(tmp_path)[-1]['complete_evidence']
    worker.update(state='worker_reload_failed', failures=3)
    save(tmp_path / 'worker-reload.json', worker)
    failed = ops.workspace_transport_tasks(tmp_path)[-1]
    assert failed['state'] == 'blocked' and failed['reason'] == 'owner_retry_limit'


def test_sqlite_workspace_move_reports_distinct_copy_readback_and_acceptance(tmp_path):
    save(tmp_path / 'journal.json', {'snapshot_sha256': 'f' * 64, 'snapshot_bytes': 1000})
    save(tmp_path / 'stream-progress.json', {'state': 'copy', 'bytes_completed': 500,
        'bytes_total': 1000, 'observed_at_epoch': NOW})
    first, = ops.workspace_private_scratch_tasks(tmp_path)
    public = view(first)['tasks'][0]
    assert public['phase'] == 'scratch_copy' and public['progress']['percent'] == 50
    assert public['complete_evidence'] is False
    save(tmp_path / 'stream-progress.json', {'state': 'readback', 'bytes_completed': 1000,
        'bytes_total': 1000, 'observed_at_epoch': NOW + 1})
    second, = ops.workspace_private_scratch_tasks(tmp_path)
    assert second['phase'] == 'scratch_readback' and second['complete_evidence'] is False
    assert first['generation'] != second['generation']  # Copy speed cannot estimate readback.
    save(tmp_path / 'attempt.json', {'reason_code': 'scratch_error', 'observed_at_epoch': NOW + 2})
    failed, = ops.workspace_private_scratch_tasks(tmp_path)
    assert failed['state'] == 'blocked' and failed['reason'] == 'scratch_error'
    save(tmp_path / 'complete.json', {'contract': 'private_sqlite_workspace_relocation_v1',
        'state': 'completed', 'owned_scratch_files_deleted': 1, 'source_files_deleted': 0,
        'cold_objects_deleted': 0, 'nas_files_deleted': 0, 'observed_at_epoch': NOW + 3})
    done, = ops.workspace_private_scratch_tasks(tmp_path)
    assert done['state'] == 'completed' and done['complete_evidence'] is True
    assert 'NAS' in view(done, now=NOW + 3)['tasks'][0]['scope']


@pytest.mark.parametrize('batch,label', [(1, '台股公開資料'), (4, 'FinLab')])
def test_control_workspace_move_tracks_fixed_identity_and_phase(tmp_path, batch, label):
    root = tmp_path / 'control'
    identity = 'a' * 64
    candidate = {'batch_number': batch, 'state_root': str(root), 'controls_identity': identity,
                 'files': 2, 'logical_bytes': 1000}
    waiting, = ops.workspace_controls_tasks([candidate])
    assert waiting['state'] == 'waiting' and waiting['complete_evidence'] is False
    save(root / 'journal.json', {'controls_identity': identity, 'state': 'planned'})
    save(root / 'copy/progress.json', {'state': 'copying_and_independent_sha_readback',
        'files_completed': 1, 'bytes_completed': 500, 'observed_at_epoch': NOW})
    copying, = ops.workspace_controls_tasks([candidate])
    public = view(copying)['tasks'][0]
    assert public['phase'] == 'workspace_copy' and public['progress']['percent'] == 50
    assert public['label'] == f'WSL → E · {label}準備副本'
    save(root / 'stream-progress.json', {'state': 'checking_binding', 'observed_at_epoch': NOW + 1})
    binding, = ops.workspace_controls_tasks([candidate])
    assert binding['phase'] == 'scratch_binding' and binding['total_bytes'] is None
    assert binding['generation'] != copying['generation']
    save(root / 'complete.json', {'contract': 'private_controls_workspace_relocation_v1',
        'controls_identity': identity, 'state': 'completed', 'source_files_deleted': 0,
        'cold_objects_deleted': 0, 'nas_files_deleted': 0, 'observed_at_epoch': NOW + 2})
    complete, = ops.workspace_controls_tasks([candidate])
    assert complete['state'] == 'completed' and complete['complete_evidence'] is True
    assert 'NAS' in view(complete, now=NOW + 2)['tasks'][0]['scope']
    candidate['controls_identity'] = 'b' * 64
    changed, = ops.workspace_controls_tasks([candidate])
    assert changed['state'] == 'blocked' and changed['complete_evidence'] is False


def test_bulk_return_capacity_deferral_is_visible_without_claiming_acceptance(tmp_path):
    save(tmp_path / 'status.json', {'state': 'waiting_cold_physical_capacity',
        'available_bytes': 0, 'observed_at_epoch': NOW, 'source_deleted': False})
    row, = ops.bulk_return_tasks(tmp_path)
    public = view(row)['tasks'][0]
    assert public['state'] == 'blocked' and public['reason_code'] == 'physical_capacity'
    assert public['metrics']['admission_available_bytes'] == 0
    assert public['complete_evidence'] is False and 'NAS' in public['scope']


def test_live_pack_recovery_reports_actual_node_work_without_acceptance(tmp_path):
    operation = tmp_path / 'operations' / ('a' * 20)
    save(tmp_path / 'current.json', {'operation_directory': str(operation), 'updated_at_utc': ops.iso(NOW)})
    save(operation / 'progress.json', {'contract': 'all_catalog_incremental_migration_v1',
        'source_count': 1, 'runtime_owner': {'active_dataset': 'tw-index-futures'},
        'datasets': {'tw-index-futures': {'state': 'recovery', 'attempt_id': 'current',
                                         'snapshot_id': 'fixed', 'manifest_sha256': 'a' * 64}}})
    path = operation / 'recovery/tw-index-futures.progress.json'
    progress = {'attempt_id': 'current', 'stage': 'parallel-pack-reconstruction',
        'updated_at_utc': ops.iso(NOW), 'completed_items': 10, 'total_items': 100,
        'completed_bytes': 40, 'total_bytes': 1000,
        'worker_nodes': {'local': 2, 'vast': 3}, 'pending_local_packs': 1, 'pending_remote_packs': 1}
    save(path, progress)
    row = ops.migration_tasks(tmp_path)[-1]
    public = view(row)['tasks'][0]
    assert public['phase'] == 'pack_reconstruction' and public['node_id'] == 'penguin_vast'
    assert public['metrics']['penguin_packs'] == 2 and public['metrics']['vast_packs'] == 3
    assert public['metrics']['active_jobs'] == 2
    assert public['state'] == 'running' and not public['complete_evidence']
    for stage, label in [('validate-packed-inventory', '核對固定封存清冊'),
                         ('capture-retained-pack-generations', '記錄已驗證封閉包'),
                         ('revalidate-completed-pack-bytes', '重新讀取已驗證封閉包'),
                         ('verify-owned-preparation-scratch', '核對本次作業的準備暫存檔'),
                         ('unlink-owned-preparation-scratch', '回收已驗證的本次準備暫存檔')]:
        progress['stage'] = stage
        save(path, progress)
        row = ops.migration_tasks(tmp_path)[-1]
        public = view(row)['tasks'][0]
        assert public['phase'] == stage
        assert label in public['phase_label'] and not public['complete_evidence']
    progress['stage'] = 'check-owned-scratch-process-references'
    progress['completed_items'] = progress['total_items']
    save(path, progress)
    row = ops.migration_tasks(tmp_path)[-1]
    public = view(row)['tasks'][0]
    assert public['phase'] == progress['stage'] and not public['complete_evidence']
    assert public['progress']['completed_items'] is None and public['progress']['total_items'] is None
    assert public['progress']['completed_bytes'] is None and public['progress']['total_bytes'] is None
    assert public['eta']['completion_at_utc'] is None
    progress['attempt_id'] = 'old'
    save(path, progress)
    assert len(ops.migration_tasks(tmp_path)) == 1


def test_control_copy_byte_bar_keeps_slower_file_tail_eta_in_its_own_units():
    row = ops.task('workspace_controls', 4, state='running', phase='workspace_copy',
                   generation='fixed-controls', observed=NOW - 60,
                   done_bytes=2500, total_bytes=10000, done_items=20, total_items=100)
    _, history = ops.estimate(row, {}, now=NOW - 60)
    row.update(observed_at_utc=ops.iso(NOW), completed_bytes=5000, completed_items=30)
    row['eta'], _ = ops.estimate(row, history, now=NOW)
    public = view(row)['tasks'][0]
    assert public['progress']['metric'] == 'bytes' and public['progress']['percent'] == 50
    assert public['progress']['completed_items'] == 30
    assert public['eta']['unit'] == 'items' and public['eta']['remaining_seconds'] == 420
    assert public['eta']['rate_per_second'] == pytest.approx(1 / 6, abs=0.0001)


def test_disposable_cleanup_progress_is_bound_and_keeps_local_deletion_separate_from_nas(tmp_path):
    from stockagent.data_sync.testing_disposition import LOCAL_TESTING_CONTRACT, identity
    policy = dict(contract=LOCAL_TESTING_CONTRACT, authority_node_id='penguin', origin_node_id='penguin',
        authorization='user explicitly discards old performance work copies', decision='discard_without_preservation',
        targets=[dict(base='artifact', relative='benchmarks/old-case', kind='directory', reason='benchmark')])
    policy['identity_sha256'] = identity(policy)
    save(tmp_path/'configs/data_sync/local_testing_artifact_disposition_20261102.json', policy)
    status = dict(contract='stockagent.local_testing_cleanup.v1',
        policy_identity_sha256=policy['identity_sha256'], state='discarding_exact_target',
        observed_at_epoch=NOW, targets_total=1, targets_completed=0, targets_blocked=0,
        apply=True, preservation_waived_by_user=True, recovery_claimed=False,
        cold_objects_deleted=False, nas_objects_deleted=False, reclaimed_allocated_bytes=4096)
    status_path = tmp_path/'service_data/storage-discard/performance-20261102/status.json'
    save(status_path, status)
    row, = ops.local_testing_cleanup_tasks(tmp_path)
    public = view(row)['tasks'][0]
    assert public['state'] == 'running' and public['complete_evidence'] is False
    assert public['metrics']['discarded_allocated_bytes'] == 4096
    assert 'reclaimed_allocated_bytes' not in public['metrics']
    assert 'NAS' in public['scope'] and '不代表' in public['scope']
    assert ops.TASK_SCHEDULES['local_testing_cleanup'] == ('retirement',)
    estimate, history = ops.estimate(row, {}, now=NOW)
    assert estimate['state'] == 'unknown' and estimate['reason'] == 'heterogeneous_workloads'
    row.update(completed_items=1, total_items=20, observed_at_utc=ops.iso(NOW+60))
    assert ops.estimate(row, history, now=NOW+60)[0]['completion_at_utc'] is None
    status.update(state='completed', targets_completed=1)
    save(status_path, status)
    row, = ops.local_testing_cleanup_tasks(tmp_path)
    assert row['complete_evidence'] is True and view(row)['tasks'][0]['eta']['state'] == 'completed'
    status['policy_identity_sha256'] = 'wrong'
    save(status_path, status)
    row, = ops.local_testing_cleanup_tasks(tmp_path)
    assert row['state'] == 'unknown' and row['complete_evidence'] is False
    assert not row['metrics']


def test_disposable_cleanup_generations_do_not_replace_earlier_receipts(tmp_path):
    from stockagent.data_sync.testing_disposition import LOCAL_TESTING_CONTRACT, identity
    for generation in ('20261102', '20261103', '20261106'):
        policy = dict(contract=LOCAL_TESTING_CONTRACT, authority_node_id='penguin', origin_node_id='penguin',
            authorization='user approved', decision='discard_without_preservation',
            targets=[dict(base='artifact', relative=f'benchmarks/case-{generation}', kind='directory', reason='benchmark')])
        policy['identity_sha256'] = identity(policy)
        save(tmp_path/f'configs/data_sync/local_testing_artifact_disposition_{generation}.json', policy)
        save(tmp_path/f'service_data/storage-discard/performance-{generation}/status.json', {
            'contract': 'stockagent.local_testing_cleanup.v1', 'policy_identity_sha256': policy['identity_sha256'],
            'state': 'completed', 'observed_at_epoch': NOW, 'targets_total': 1, 'targets_completed': 1,
            'apply': True, 'preservation_waived_by_user': True, 'recovery_claimed': False,
            'cold_objects_deleted': False, 'nas_objects_deleted': False})
    rows = ops.local_testing_cleanup_tasks(tmp_path)
    assert len(rows) == 3 and all(row['complete_evidence'] for row in rows)
    assert len({row['id'] for row in rows}) == 3


@pytest.mark.parametrize(('generation', 'suffix'), [('20261108', 'v1'), ('20261108_v2', 'v2')])
def test_disposable_cleanup_can_observe_the_E_receipt_without_claiming_a_timer(tmp_path, generation, suffix):
    from stockagent.data_sync.testing_disposition import LOCAL_TESTING_CONTRACT, identity
    policy = dict(contract=LOCAL_TESTING_CONTRACT, authority_node_id='penguin', origin_node_id='penguin',
        authorization='user approved', decision='discard_without_preservation',
        targets=[dict(base='artifact', relative='benchmarks/old', kind='directory', reason='benchmark')])
    policy['identity_sha256'] = identity(policy)
    save(tmp_path/f'configs/data_sync/local_testing_artifact_disposition_{generation}.json', policy)
    workspace = tmp_path/'workspace'
    save(workspace/f'migration/local-testing-cleanup-20261108-{suffix}/status.json', {
        'contract': 'stockagent.local_testing_cleanup.v1', 'policy_identity_sha256': policy['identity_sha256'],
        'state': 'completed', 'observed_at_epoch': NOW, 'targets_total': 1, 'targets_completed': 1,
        'apply': True, 'preservation_waived_by_user': True, 'recovery_claimed': False,
        'cold_objects_deleted': False, 'nas_objects_deleted': False, 'reclaimed_allocated_bytes': 1234})
    row, = ops.local_testing_cleanup_tasks(tmp_path, workspace)
    public = view(row)['tasks'][0]
    assert public['complete_evidence'] and public['metrics']['discarded_allocated_bytes'] == 1234
    assert public['continuation']['automatic'] is False
    missing, = ops.local_testing_cleanup_tasks(tmp_path)
    assert not missing['complete_evidence'] and missing['state'] == 'unknown'


def test_vast_testing_cleanup_requires_exact_policy_and_complete_matching_receipt(tmp_path, monkeypatch):
    from stockagent.data_sync.testing_disposition import CONTRACT, identity
    policy = dict(contract=CONTRACT, authority_node_id='penguin', origin_node_id='vastai1T',
                  authorization='user approved', decision='discard_without_preservation',
                  targets=[dict(base='artifact', relative=f'benchmarks/trial_{i}',
                                kind='directory', reason='benchmark') for i in range(3)])
    policy['identity_sha256'] = identity(policy)
    monkeypatch.setattr(ops, 'VAST_CAPACITY_TEST_POLICY_SHA256', policy['identity_sha256'])
    root = tmp_path/'verify/vast-old-capacity-bench-20261108-v1'
    save(root/'policy.json', policy)
    results = [dict(target=t, policy_identity_sha256=policy['identity_sha256'],
                    state='discarded-without-preservation', deleted=True, recovery_claimed=False,
                    external_shared_names_deleted=False, reclaimed_allocated_bytes=i+1)
               for i, t in enumerate(policy['targets'])]
    receipt = dict(policy_identity_sha256=policy['identity_sha256'], targets=3, deleted_targets=3,
                   failed_or_protected_targets=0, cold_deletion_claimed=False,
                   reclaimed_allocated_bytes=6, observed_at_epoch=NOW, results=results)
    save(root/'apply.json', receipt)
    row, = ops.vast_testing_cleanup_tasks(tmp_path)
    public = view(row)['tasks'][0]
    assert public['complete_evidence'] and public['node_id'] == 'vastai1T'
    assert public['metrics']['discarded_allocated_bytes'] == 6
    assert 'WSL' in public['scope'] and 'NAS' in public['scope']
    assert 'benchmarks/trial_' not in json.dumps(public)
    receipt['reclaimed_allocated_bytes'] = 7
    save(root/'apply.json', receipt)
    row, = ops.vast_testing_cleanup_tasks(tmp_path)
    assert row['state'] == 'unknown' and not row['complete_evidence'] and not row['metrics']
    receipt['reclaimed_allocated_bytes'] = 6
    receipt['results'][0]['target'] = receipt['results'][1]['target']
    save(root/'apply.json', receipt)
    row, = ops.vast_testing_cleanup_tasks(tmp_path)
    assert row['state'] == 'unknown' and not row['complete_evidence'] and not row['metrics']


def test_original_rescue_manifest_monitor_distinguishes_missing_mismatch_and_unavailable_mount(tmp_path):
    from types import SimpleNamespace
    state = tmp_path/'rescue'
    spec = {'contract':'stockagent.training_rescue.v1', 'schema_version':1,
            'run_id':'tw-v6-embedding-d128', 'data_sources':[
                {'dataset':'dataset-one', 'snapshot_id':'snapshot-one', 'manifest_sha256':'a'*64},
                {'dataset':'dataset-two', 'snapshot_id':'snapshot-two', 'manifest_sha256':'b'*64}]}
    save(state/'runs/tw-v6-embedding-d128/spec.json', spec)
    save(tmp_path/'manifests/dataset-one/snapshot-one.json', {'fixture': True})
    def resolver(_cold, _dataset, snapshot, *, require_objects):
        assert require_objects is False
        if snapshot == 'snapshot-two':
            raise FileNotFoundError('not on D')
        return SimpleNamespace(manifest_sha256='a'*64)
    row, = ops.tw_rescue_original_manifest_tasks(now=NOW, state_root=state, cold=tmp_path,
                                                 mount_check=lambda _: None, resolve=resolver)
    public = view(row)['tasks'][0]
    assert public['state'] == 'blocked' and public['reason_code'] == 'rescue_original_manifest_missing'
    assert (public['progress']['completed_items'], public['progress']['total_items']) == (1, 2)
    assert not public['complete_evidence'] and 'runtime' in public['scope']
    assert 'snapshot-one' not in json.dumps(public) and 'dataset-one' not in json.dumps(public)
    save(tmp_path/'manifests/dataset-two/snapshot-two.json', {'fixture': True})
    row, = ops.tw_rescue_original_manifest_tasks(now=NOW, state_root=state, cold=tmp_path,
        mount_check=lambda _: None, resolve=lambda *_a, **_kw: SimpleNamespace(manifest_sha256='c'*64))
    assert row['reason'] == 'rescue_original_manifest_mismatch' and not row['complete_evidence']
    def unavailable(_):
        raise RuntimeError('D mount unavailable')
    row, = ops.tw_rescue_original_manifest_tasks(now=NOW, state_root=state, cold=tmp_path,
                                                 mount_check=unavailable, resolve=resolver)
    assert row['state'] == 'unknown' and row['reason'] == 'metadata_unavailable'
    assert row['total_items'] is None and not row['complete_evidence']
    checks = []
    def mount_lost_after_read(_):
        checks.append(True)
        if len(checks) == 2:
            raise RuntimeError('D mount lost after read')
    row, = ops.tw_rescue_original_manifest_tasks(now=NOW, state_root=state, cold=tmp_path,
                                                 mount_check=mount_lost_after_read, resolve=resolver)
    assert row['state'] == 'unknown' and row['reason'] == 'metadata_unavailable'
    big = tmp_path/'manifests/dataset-one/snapshot-one.json'
    with big.open('wb') as stream:
        stream.truncate(ops.MAX_METADATA_BYTES+1)
    row, = ops.tw_rescue_original_manifest_tasks(now=NOW, state_root=state, cold=tmp_path,
                                                 mount_check=lambda _: None, resolve=resolver)
    assert row['state'] == 'unknown' and row['reason'] == 'metadata_unavailable'


def test_training_rescue_displays_capacity_block_and_separate_fixed_references(tmp_path):
    from stockagent.data_sync import rescue_source_references as refs
    cold, retention, state = tmp_path/'cold', tmp_path/'retention', tmp_path/'rescue'
    (cold/'.local-state/locks').mkdir(parents=True)
    (cold/'.local-state/locks/publish-retention-global.lock').touch()
    retention.mkdir()
    binding = {'dataset':'dataset-one', 'snapshot_id':'snapshot-one', 'manifest_sha256':'a'*64}
    refs.protect(cold, retention, [binding], guard=lambda _:None)
    save(state/'rescue-source-reference-status.json', {
        'contract':'stockagent.rescue_source_reconciliation.v1', 'state':'completed',
        'observed_at_epoch':NOW, 'protected_unique_bindings':1, 'source_objects_checked':False,
        'fixed_bindings':[binding],
        'recovery_or_nas_acceptance_claimed':False})
    save(state/'rescue-source-reference-completed.json', {
        'contract':'stockagent.rescue_source_reconciliation.v1', 'state':'completed',
        'observed_at_epoch':NOW, 'protected_unique_bindings':1, 'source_objects_checked':False,
        'fixed_bindings':[binding], 'recovery_or_nas_acceptance_claimed':False})
    save(state/'rescue-cycle-status.json', {
        'contract':'stockagent.rescue_capture_cycle.v1', 'state':'waiting_d_capacity',
        'observed_at_epoch':NOW, 'D_available_bytes':500, 'D_reserve_bytes':640,
        'source_retirement':False, 'recovery_or_nas_acceptance_claimed':False})
    capture, reference = ops.training_rescue_operational_tasks(state, retention)
    assert capture['state'] == 'blocked' and capture['reason'] == 'rescue_capture_D_capacity'
    assert capture['metrics']['D_observed_free_bytes'] == 500
    assert reference['state'] == 'completed' and reference['complete_evidence']
    assert '可能仍然缺失' in view(reference)['tasks'][0]['scope']
    save(state/'rescue-source-reference-status.json', {
        'contract':'stockagent.rescue_source_reconciliation.v1', 'state':'waiting',
        'observed_at_epoch':NOW+1, 'source_objects_checked':False,
        'recovery_or_nas_acceptance_claimed':False})
    _, reference = ops.training_rescue_operational_tasks(state, retention)
    assert reference['state'] == 'waiting' and not reference['complete_evidence']
    assert reference['metrics']['rescue_protected_bindings'] == 1
    assert reference['metrics']['rescue_last_reconciled_epoch'] == NOW
    (retention/refs.REGISTRY_NAME).unlink()
    _, reference = ops.training_rescue_operational_tasks(state, retention)
    assert reference['state'] == 'unknown' and not reference['complete_evidence']


def test_registered_rescue_manifest_audit_distinguishes_missing_from_mount_unavailable(tmp_path):
    from types import SimpleNamespace
    from stockagent.data_sync import rescue_source_references as refs
    cold, retention = tmp_path/'cold', tmp_path/'retention'
    (cold/'.local-state/locks').mkdir(parents=True)
    (cold/'.local-state/locks/publish-retention-global.lock').touch()
    retention.mkdir()
    sources = [{'dataset':'dataset-one', 'snapshot_id':'snapshot-one', 'manifest_sha256':'a'*64},
               {'dataset':'dataset-two', 'snapshot_id':'snapshot-two', 'manifest_sha256':'b'*64}]
    refs.protect(cold, retention, sources, guard=lambda _:None)
    save(cold/'manifests/dataset-one/snapshot-one.json', {'fixture':True})
    row, = ops.training_rescue_registered_manifest_tasks(now=NOW, retention_state=retention, cold=cold,
        mount_check=lambda _:None, resolve=lambda *_a, **_k:SimpleNamespace(manifest_sha256='a'*64))
    public = view(row)['tasks'][0]
    assert public['state'] == 'blocked' and public['reason_code'] == 'rescue_registered_manifest_missing'
    assert (public['progress']['completed_items'], public['progress']['total_items']) == (1, 2)
    assert not public['complete_evidence'] and 'E／NAS' in public['scope']
    def unavailable(_):
        raise RuntimeError('mount unavailable')
    row, = ops.training_rescue_registered_manifest_tasks(now=NOW, retention_state=retention,
        cold=cold, mount_check=unavailable)
    assert row['state'] == 'unknown' and row['reason'] == 'metadata_unavailable'


def test_round21_disposable_cleanup_uses_its_own_bound_evidence(tmp_path):
    from stockagent.data_sync.testing_disposition import LOCAL_TESTING_CONTRACT, identity
    policy = dict(contract=LOCAL_TESTING_CONTRACT, authority_node_id='penguin', origin_node_id='penguin',
        authorization='user approved', decision='discard_without_preservation',
        targets=[dict(base='artifact', relative='operations/test/trial.json', kind='file', reason='benchmark')])
    policy['identity_sha256'] = identity(policy)
    save(tmp_path/'configs/data_sync/testing_discard_opening_r21_20261108.json', policy)
    workspace = tmp_path/'workspace'
    save(workspace/'verify/testing-discard-opening-r21-20261108-v1/status.json', {
        'contract': 'stockagent.local_testing_cleanup.v1', 'policy_identity_sha256': policy['identity_sha256'],
        'state': 'completed', 'observed_at_epoch': NOW, 'targets_total': 1, 'targets_completed': 1,
        'apply': True, 'preservation_waived_by_user': True, 'recovery_claimed': False,
        'cold_objects_deleted': False, 'nas_objects_deleted': False, 'reclaimed_allocated_bytes': 1234})
    row, = ops.local_testing_cleanup_tasks(tmp_path, workspace)
    public = view(row)['tasks'][0]
    assert public['complete_evidence'] and public['metrics']['discarded_allocated_bytes'] == 1234
    assert public['continuation']['automatic'] is False


def test_opening_round_cleanup_uses_its_actual_timer(tmp_path, monkeypatch):
    from stockagent.data_sync.testing_disposition import LOCAL_TESTING_CONTRACT, identity
    policy = dict(contract=LOCAL_TESTING_CONTRACT, authority_node_id='penguin', origin_node_id='penguin',
        authorization='user approved', decision='discard_without_preservation',
        targets=[dict(base='artifact', relative='operations/test/trial.json', kind='file', reason='benchmark')])
    policy['identity_sha256'] = identity(policy)
    monkeypatch.setattr(ops, 'OPENING_ROUNDS_POLICY_SHA256', policy['identity_sha256'])
    save(tmp_path/'configs/data_sync/testing_discard_opening_rounds_20261108.json', policy)
    workspace = tmp_path/'workspace'
    save(workspace/'verify/testing-discard-opening-rounds-20261108-v1/status.json', {
        'contract': 'stockagent.local_testing_cleanup.v1', 'policy_identity_sha256': policy['identity_sha256'],
        'state': 'completed', 'observed_at_epoch': NOW, 'targets_total': 1, 'targets_completed': 1,
        'apply': True, 'preservation_waived_by_user': True, 'recovery_claimed': False,
        'cold_objects_deleted': False, 'nas_objects_deleted': False, 'reclaimed_allocated_bytes': 1234})
    row, = ops.local_testing_cleanup_tasks(tmp_path, workspace)
    public = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW), 'tasks': [row],
        'schedules': [{'id': 'opening_perf_cleanup', 'registered': True, 'timer_active': True,
                       'owner_running': False, 'owner_state': 'inactive'}]}, now=NOW)['tasks'][0]
    assert public['complete_evidence'] and public['metrics']['discarded_allocated_bytes'] == 1234
    assert public['continuation']['automatic'] is True
    assert public['continuation']['schedule_labels'] == ['舊效能測試副本回收']


def test_opening_round_cleanup_eta_uses_completed_file_checks(tmp_path):
    row = ops.task('local_testing_cleanup', 'fixed', state='running', phase='opening_perf_cleanup_working',
                   observed=NOW, generation='fixed', done_items=2, total_items=21)
    row['_opening_perf_timer'] = True
    first, history = ops.estimate(row, {}, now=NOW)
    assert first['state'] == 'sampling'
    row.update(completed_items=5, observed_at_utc=ops.iso(NOW+60))
    estimate, _ = ops.estimate(row, history, now=NOW+60)
    assert estimate['state'] == 'estimated' and estimate['unit'] == 'items'
    assert estimate['remaining_seconds'] == 320 and estimate['scope'] == 'current_phase_only'


@pytest.mark.parametrize(('pin', 'policy_file', 'status_dir'), [
    ('OPENING_REVIEWED_POLICY_SHA256', 'testing_discard_opening_reviewed_20261108.json',
     'testing-discard-opening-reviewed-20261108-v1'),
    ('MONITOR_IMAGES_POLICY_SHA256', 'testing_discard_monitor_images_20261108.json',
     'testing-discard-monitor-images-20261108-v1'),
])
def test_reviewed_opening_cleanup_shares_timer_without_file_rate_forecast(tmp_path, monkeypatch, pin, policy_file, status_dir):
    from stockagent.data_sync.testing_disposition import LOCAL_TESTING_CONTRACT, identity
    policy = dict(contract=LOCAL_TESTING_CONTRACT, authority_node_id='penguin', origin_node_id='penguin',
        authorization='user approved', decision='discard_without_preservation',
        targets=[dict(base='artifact', relative=f'operations/test/trial{n}.json', kind='file', reason='benchmark')
                 for n in range(2)])
    policy['identity_sha256'] = identity(policy)
    monkeypatch.setattr(ops, pin, policy['identity_sha256'])
    save(tmp_path/'configs/data_sync'/policy_file, policy)
    workspace = tmp_path/'workspace'
    save(workspace/'verify'/status_dir/'status.json', {
        'contract': 'stockagent.local_testing_cleanup.v1', 'policy_identity_sha256': policy['identity_sha256'],
        'state': 'checking_consumers', 'observed_at_epoch': NOW, 'targets_total': 2, 'targets_completed': 1,
        'apply': True, 'preservation_waived_by_user': True, 'recovery_claimed': False,
        'cold_objects_deleted': False, 'nas_objects_deleted': False, 'reclaimed_allocated_bytes': 1234})
    row, = ops.local_testing_cleanup_tasks(tmp_path, workspace)
    assert row['_opening_perf_timer'] and row['state'] == 'running'
    assert row['phase'] != 'opening_perf_cleanup_working'
    eta, _ = ops.estimate(row, {}, now=NOW)
    assert eta['state'] == 'unknown' and eta['reason'] == 'heterogeneous_workloads'


def test_d_cleanup_observes_its_own_fixed_policy_without_counting_wsl(tmp_path):
    from stockagent.data_sync.testing_disposition import D_WORKFLOW_TESTING_CONTRACT, identity
    policy = dict(contract=D_WORKFLOW_TESTING_CONTRACT, authority_node_id='penguin', origin_node_id='penguin',
        authorization='user approved old trial copies', decision='discard_without_preservation',
        targets=[dict(base='d-workflow-benchmark', relative='benchmarks/round69/full_trial_0_baseline',
                      kind='directory', reason='benchmark')])
    policy['identity_sha256'] = identity(policy)
    save(tmp_path/'configs/data_sync/d_workflow_trial_directories_disposition_20261106.json', policy)
    state = tmp_path/'d-state'
    save(state/'status.json', dict(contract='stockagent.local_testing_cleanup.v1',
        policy_identity_sha256=policy['identity_sha256'], state='discarding_exact_target',
        observed_at_epoch=NOW, targets_total=1, targets_completed=0, targets_blocked=0,
        apply=True, preservation_waived_by_user=True, recovery_claimed=False,
        cold_objects_deleted=False, nas_objects_deleted=False, reclaimed_allocated_bytes=4096))
    row, = ops.d_testing_cleanup_tasks(tmp_path, state)
    public = view(row)['tasks'][0]
    assert public['kind'] == 'd_testing_cleanup' and public['metrics']['discarded_allocated_bytes'] == 4096
    assert public['complete_evidence'] is False and 'D 槽' in public['label']
    assert ops.TASK_SCHEDULES['d_testing_cleanup'] == ('d_testing_cleanup',)
    estimate, _ = ops.estimate(row, {}, now=NOW)
    assert estimate['state'] == 'unknown' and estimate['reason'] == 'heterogeneous_workloads'
    save(state/'status.json', {'policy_identity_sha256': 'other'})
    assert ops.d_testing_cleanup_tasks(tmp_path, state)[0]['state'] == 'unknown'


def test_duplicate_benchmark_dry_run_and_retirement_have_separate_progress(tmp_path):
    from stockagent.data_sync import benchmark_duplicates
    root = tmp_path / 'd-workflow-verified-duplicates-20261119'
    plan = {'contract':benchmark_duplicates.CONTRACT, 'targets':[{'bytes':8193}]}
    plan['identity_sha256'] = benchmark_duplicates.identity(plan)
    save(root/'plan.json',plan)
    receipt = {'contract':benchmark_duplicates.CONTRACT+'.progress','policy_identity_sha256':plan['identity_sha256'],
               'apply':False,'targets_total':1,'removed':0,'protected':0,'absent_after_intent':0,'qualified':1,
               'logical_bytes':8193,'processed_logical_bytes':8193,'state':'qualified','reclaimed_allocated_bytes':0,
               'observed_at_epoch':NOW}
    save(root/'status.json',receipt)
    dry, = ops.d_testing_cleanup_tasks(tmp_path,tmp_path/'prior')
    assert dry['completed_bytes']==8193 and dry['metrics']['discarded_allocated_bytes']==0
    assert dry['state']=='waiting' and not dry['complete_evidence']
    save(root/'status.json',{**receipt,'apply':True,'state':'complete','removed':1,'qualified':0,
                             'reclaimed_allocated_bytes':12288})
    applied, = ops.d_testing_cleanup_tasks(tmp_path,tmp_path/'prior')
    assert applied['state']=='completed' and applied['complete_evidence']
    assert applied['generation'] != dry['generation'] and applied['metrics']['discarded_allocated_bytes']==12288
    save(root/'status.json',{**receipt,'policy_identity_sha256':'changed'})
    bad, = ops.d_testing_cleanup_tasks(tmp_path,tmp_path/'prior')
    assert bad['state']=='unknown'


@pytest.mark.parametrize('version', [1, 2, 3])
def test_E_benchmark_cleanup_is_separate_from_C_reclaimed_space(tmp_path,version):
    from stockagent.data_sync.testing_disposition import WORKSPACE_TESTING_CONTRACT,identity
    policy=dict(contract=WORKSPACE_TESTING_CONTRACT,authority_node_id='penguin',origin_node_id='penguin',
        authorization='old performance copies discarded by user',decision='discard_without_preservation',
        targets=[dict(base='workspace-benchmark',relative=(
            'performance_cleanup_20261115/maps_flow' if version==3 else 'performance_upgrade_20261114'),
                      kind='directory',reason='benchmark')])
    policy['identity_sha256']=identity(policy)
    suffix='' if version==1 else f'_v{version}'
    save(tmp_path/f'configs/data_sync/workspace_benchmark_disposition_20261116{suffix}.json',policy)
    suffix='' if version==1 else f'-v{version}'
    state=tmp_path/f'service_data/operations/workspace-benchmark-discard-20261116{suffix}/status.json'
    save(state,dict(contract='stockagent.local_testing_cleanup.v1',policy_identity_sha256=policy['identity_sha256'],
        state='completed',observed_at_epoch=NOW,targets_total=1,targets_completed=1,targets_blocked=0,
        apply=True,preservation_waived_by_user=True,recovery_claimed=False,
        cold_objects_deleted=False,nas_objects_deleted=False,reclaimed_allocated_bytes=8192))
    row,=ops.workspace_testing_cleanup_tasks(tmp_path)
    public=view(row)
    actual,=public['tasks']
    assert actual['kind']=='workspace_testing_cleanup' and actual['complete_evidence']
    assert actual['metrics']['discarded_allocated_bytes']==8192
    assert 'E ' in actual['label'] and public['summary']['penguin_reclaimed_allocated_bytes']==0


def test_backup_retry_observation_does_not_renew_or_relabel_prior_scan(tmp_path):
    root = tmp_path / 'backup'
    save(root/'transport-scan-status.json', {
        'contract': 'backup_transport_scan_notification_v1', 'observed_at_epoch': NOW - 600,
        'pending_batch_scans': 7})
    retry = tmp_path/'retry.json'
    save(retry, {'schema_version': 1, 'observed_at_epoch': NOW,
                 'requested_scan_policy': {'backup_transport': True},
                 'backup_transport': {'state': 'existing_source_owner_busy', 'NAS_backup_verified': False}})
    row = next(row for row in ops.backup_tasks(root, retry) if row['kind'] == 'transport')
    assert row['state'] == 'waiting' and row['reason'] == 'original_owner'
    assert ops.timestamp(row['observed_at_utc']) == NOW
    assert ops.timestamp(row['last_scan_observed_at_utc']) == NOW - 600
    assert row['metrics']['pending_batches'] is None and row['complete_evidence'] is False
    assert view(row)['tasks'][0]['notification_observation'] == 'retry'
    bad = json.loads(retry.read_text())
    bad['backup_transport']['state'] = 'notification_retry_failed'
    save(retry, bad)
    assert next(row for row in ops.backup_tasks(root, retry) if row['kind'] == 'transport')['state'] == 'blocked'
    bad['requested_scan_policy'] = None
    save(retry, bad)
    row = next(row for row in ops.backup_tasks(root, retry) if row['kind'] == 'transport')
    assert ops.timestamp(row['observed_at_utc']) == NOW - 600


def test_fixed_encoding_progress_is_phase_scoped_and_requires_exact_prune_receipt(tmp_path):
    dataset = 'legacy-artifact-markets-crypto'
    binding = {'relative_root': 'markets/crypto', 'snapshot_id': 'fixed-original',
               'manifest_sha256': 'a'*64, 'retirement_receipt_sha256': 'b'*64}
    save(tmp_path/'configs/data_sync/legacy_stage_retirement.json', {
        'schema_version': 1, 'contract': 'reviewed_retired_legacy_d_encoding_v1',
        'authority_node_id': 'penguin', 'datasets': {dataset: binding}})
    root = tmp_path/'state'
    progress = {'contract': 'manual-stage-prune-progress-v1', 'dataset': dataset,
                'snapshot_id': binding['snapshot_id'], 'manifest_sha256': binding['manifest_sha256'],
                'acceptance_proof': False, 'checked_at_epoch': NOW,
                'state': 'running', 'prune_step': 'plan-check-receipts',
                'completed_items': 15, 'total_items': 90}
    save(root/dataset/'stage-prune-progress.json', progress)
    row, = ops.encoding_stage_tasks(tmp_path, root)
    assert row['state'] == 'running' and row['completed_items'] == 15
    assert row['complete_evidence'] is False
    result = {'dataset': dataset, 'snapshot_id': 'wrong', 'manifest_sha256': binding['manifest_sha256'],
              'action': 'encoding-stage-pruned', 'deleted': True, 'prune_receipt_sha256': 'c'*64,
              'cold_objects_deleted': 0, 'nas_snapshots_deleted': 0,
              'reclaimed_allocated_file_bytes': 1000, 'checked_at_epoch': NOW+60}
    save(root/dataset/'result.json', result)
    assert ops.encoding_stage_tasks(tmp_path, root)[0]['complete_evidence'] is False
    result['snapshot_id'] = binding['snapshot_id']
    save(root/dataset/'result.json', result)
    row, = ops.encoding_stage_tasks(tmp_path, root)
    assert row['state'] == 'completed' and row['complete_evidence'] is True
    assert row['completed_bytes'] == 1000 and row['observed_at_utc'] == ops.iso(NOW+60)
    assert ops.TASK_SCHEDULES['encoding_stage_retirement'] == ('artifact_retirement',)
    assert view(row)['tasks'][0]['complete_evidence'] is True


def test_fixed_encoding_retry_limit_and_unbound_observation_remain_visible(tmp_path):
    dataset = 'legacy-artifact-markets-us'
    binding = {'snapshot_id': 'original', 'manifest_sha256': 'a'*64}
    save(tmp_path/'configs/data_sync/legacy_stage_retirement.json', {
        'schema_version': 1, 'contract': 'reviewed_retired_legacy_d_encoding_v1',
        'authority_node_id': 'penguin', 'datasets': {dataset: binding}})
    save(tmp_path/'state'/dataset/'retry.json', {'binding': binding, 'attempts': 3, 'checked_at_epoch': NOW})
    row, = ops.encoding_stage_tasks(tmp_path, tmp_path/'state')
    assert row['state'] == 'blocked' and row['reason'] == 'owner_retry_limit'
    assert row['complete_evidence'] is False


def test_encoding_content_eta_uses_bytes_and_keeps_metadata_as_separate_phase():
    first = ops.task('encoding_stage_retirement', 'fixed', state='running',
        phase='verify-encoding-stage-files', generation='release', observed=NOW-60,
        done_bytes=0, total_bytes=1000, done_items=0, total_items=100)
    _eta, history = ops.estimate(first, {}, now=NOW-60)
    row = {**first, 'observed_at_utc': ops.iso(NOW), 'completed_bytes': 900, 'completed_items': 10}
    eta, _history = ops.estimate(row, history, now=NOW)
    assert eta['state'] == 'estimated' and eta['unit'] == 'bytes'
    assert eta['remaining_seconds'] < 10


@pytest.mark.parametrize(('kind', 'phase'), [('handoff_index_archive', 'handoff_source_packing'),
    ('handoff_source_repack', 'handoff_source_packing'), ('handoff_private_d', 'handoff_source_D_installing'),
    ('handoff_index_D_storage', 'handoff_source_D_installing'),
    ('source_local_repack_queue', 'source_local_D_installing'),
    ('source_local_repack_queue', 'source_local_E_packing')])
def test_handoff_sequential_pack_progress_and_eta_use_bytes(kind, phase):
    first = ops.task(kind, 'fixed', state='running', phase=phase, generation='release', observed=NOW-60,
                     done_bytes=0, total_bytes=1000, done_items=0, total_items=100)
    _eta, history = ops.estimate(first, {}, now=NOW-60)
    row = {**first, 'observed_at_utc': ops.iso(NOW), 'completed_bytes': 900, 'completed_items': 10}
    row['eta'], _history = ops.estimate(row, history, now=NOW)
    public = view(row)['tasks'][0]
    assert public['progress']['metric'] == 'bytes' and public['progress']['percent'] == 90
    assert public['eta']['unit'] == 'bytes' and public['eta']['remaining_seconds'] < 10


@pytest.mark.parametrize(('done_bytes', 'done_items', 'expected'), [
    (100_000_000, 100, 'unknown'),      # Large leading files, tiny remaining files.
    (100_000_000, 0, 'unknown'),        # One unfinished large file, no item rate yet.
    (10_000_000, 10000, 'estimated'),   # Representative byte and item mix.
])
@pytest.mark.parametrize('source_kind', ['source_local', 'futures_725'])
def test_large_source_pack_eta_does_not_extrapolate_an_unrepresentative_file_mix(
        done_bytes, done_items, expected, source_kind):
    futures = source_kind == 'futures_725'
    first = ops.task('handoff_index_archive' if futures else 'source_local_repack_queue', 'large-source', state='running',
        phase='handoff_source_packing' if futures else 'source_local_E_packing', generation='release', observed=NOW-60,
        done_bytes=0, total_bytes=100_000_000, done_items=0, total_items=100_000)
    if futures:
        first['subject'] = 'tw-futures-universe725-workspace'
    _, history = ops.estimate(first, {}, now=NOW-60)
    row = {**first, 'observed_at_utc': ops.iso(NOW), 'completed_bytes': done_bytes,
           'completed_items': done_items}
    # Keep a nonzero byte remainder in the two heterogeneous examples.
    if done_bytes == 100_000_000:
        row['total_bytes'] = 1_000_000_000
        first['total_bytes'] = 1_000_000_000
        _, history = ops.estimate(first, {}, now=NOW-60)
    eta, _ = ops.estimate(row, history, now=NOW)
    assert eta['state'] == expected
    if expected == 'unknown':
        assert eta['reason'] == 'heterogeneous_workloads' and eta['completion_at_utc'] is None
    else:
        assert eta['remaining_seconds'] > 0


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value))


def work(**changes):
    return ops.task("retirement", "round", state="running", phase="decode-originals",
        observed=NOW, generation="fixed-original-sha", done_bytes=100, total_bytes=1000,
        done_items=2, total_items=10, **changes)


def view(row, *, now=NOW):
    return ops.public_status({"contract": ops.CONTRACT, "observed_at_utc": ops.iso(now), "tasks": [row]}, now=now)


def provider_workspace_fixture(tmp_path, name='finmind'):
    repo, workspace = tmp_path / 'repo', tmp_path / 'e'
    generation = 'provider-state-temporary-20261103'
    root = workspace / 'migration' / generation / name
    destination = workspace / 'downloads' / generation / name / 'data'
    entry = {'alias': str(repo / ('data_' + name)), 'destination': str(destination),
             'backup': str(repo / ('.data_' + name + '.pre-e-20261103')),
             'evidence': str(root), 'state': 'copying', 'filesystem_uuid': 'fixed-e-uuid'}
    registry = tmp_path / 'registry.json'
    value = {'contract': 'temporary_provider_e_workspace_v1', 'providers': {name: entry}}
    save(registry, value)
    intent = {'contract': 'workspace_scoped_relocation_v1', 'source': entry['alias'],
              'destination': str(destination), 'files': 100, 'logical_bytes': 1000,
              'started_at_epoch': NOW - 1000, 'excluded_subtrees': ['excluded-us-history']}
    save(root / 'intent.json', intent)
    save(root / 'progress.json', {'state': 'copying_and_independent_sha_readback',
        'files_completed': 90, 'files_total': 100, 'bytes_completed': 500,
        'bytes_total': 1000, 'observed_at_epoch': NOW})
    return repo, workspace, registry, root, value, intent


def test_provider_workspace_byte_bar_and_slow_file_tail_use_distinct_units(tmp_path):
    repo, workspace, registry, root, _, _ = provider_workspace_fixture(tmp_path)
    row, = ops.provider_workspace_tasks(repo, registry, workspace)
    assert row['state'] == 'running' and not row['complete_evidence']
    assert row['completed_bytes'] == 500 and row['completed_items'] == 90
    save(root / 'progress.json', {'state': 'copying_and_independent_sha_readback',
        'files_completed': 91, 'bytes_completed': 900, 'observed_at_epoch': NOW + 60})
    _, history = ops.estimate(row, {}, now=NOW)
    later, = ops.provider_workspace_tasks(repo, registry, workspace)
    later['eta'], _ = ops.estimate(later, history, now=NOW + 60)
    public = view(later, now=NOW + 60)['tasks'][0]
    assert public['progress']['metric'] == 'bytes' and public['progress']['percent'] == 90
    assert public['eta']['unit'] == 'items' and public['eta']['remaining_seconds'] == 540
    assert 'FinMind' in public['label']
    assert 'C 原件已回收' in public['scope'] and '排除子樹不計入' in public['scope']
    encoded = json.dumps(public)
    assert str(repo) not in encoded and str(workspace) not in encoded and 'fixed-e-uuid' not in encoded


def provider_runtime_failure_fixture(tmp_path, monkeypatch):
    repo, workspace, registry, root, _, intent = provider_workspace_fixture(tmp_path)
    progress = json.loads((root / 'progress.json').read_bytes())
    digest = lambda value: hashlib.sha256(json.dumps(value, sort_keys=True,
        separators=(',', ':'), ensure_ascii=True).encode()).hexdigest()
    owner = {'pid': 1234, 'start_ticks': 10, 'boot_id': 'fixed-boot'}
    child = {'pid': 2345, 'start_ticks': 20, 'boot_id': 'fixed-boot'}
    value = {'contract': 'stockagent.provider_runtime_observation.v1', 'owner': owner,
             'acceptance': False, 'source_files_deleted': 0, 'providers': {'finmind': {
                 'process': child, 'intent_sha256': digest(intent), 'progress_sha256': digest(progress),
                 'observed_at_epoch': NOW, 'reason_code': 'provider_source_drift',
                 'private_exception': 'TOKEN_MUST_NOT_BE_PUBLISHED'}}}
    path = tmp_path / 'runtime-diagnostic.json'
    save(path, value)
    monkeypatch.setattr(ops, '_process_identity_matches', lambda identity: identity in (owner, child))
    return repo, workspace, registry, root, path, value


def test_failed_provider_child_is_not_running_or_finite_eta_and_retains_original_clocks(tmp_path, monkeypatch):
    repo, workspace, registry, root, path, value = provider_runtime_failure_fixture(tmp_path, monkeypatch)
    value['providers']['finmind']['observed_at_epoch'] = NOW + 60
    save(path, value)
    row, = ops.provider_workspace_tasks(repo, registry, workspace, diagnostic_path=path, now=NOW + 60)
    assert row['state'] == 'blocked' and not row['complete_evidence']
    assert row['observed_at_utc'] == ops.iso(NOW)
    assert row['failure_observed_at_utc'] == ops.iso(NOW + 60)
    row['checked_at_utc'] = ops.iso(NOW + 60)
    public = view(row, now=NOW + 60)['tasks'][0]
    assert public['eta']['state'] == 'blocked' and public['eta']['completion_at_utc'] is None
    assert public['reason_code'] == 'provider_source_drift'
    assert '來源清冊' in public['reason']
    encoded = json.dumps(public)
    assert 'TOKEN_MUST_NOT_BE_PUBLISHED' not in encoded
    assert '2345' not in encoded and str(workspace) not in encoded
    assert view(row, now=NOW + 500)['tasks'][0]['eta']['state'] == 'stale'


@pytest.mark.parametrize('changed', ['progress', 'intent', 'owner', 'child', 'clock', 'reason'])
def test_provider_runtime_failure_cannot_cross_attempt_or_process_boundaries(tmp_path, monkeypatch, changed):
    repo, workspace, registry, root, path, value = provider_runtime_failure_fixture(tmp_path, monkeypatch)
    if changed in ('progress', 'intent'):
        target = root / ('progress.json' if changed == 'progress' else 'intent.json')
        data = json.loads(target.read_bytes())
        data['new_attempt_marker'] = True
        save(target, data)
    elif changed in ('owner', 'child'):
        # Process identity includes start ticks, not merely a reused PID.
        monkeypatch.setattr(ops, '_process_identity_matches', lambda identity:
            identity is not None and identity.get('pid') != (1234 if changed == 'owner' else 2345))
    elif changed == 'clock':
        value['providers']['finmind']['observed_at_epoch'] = NOW + 1000
        save(path, value)
    else:
        value['providers']['finmind']['reason_code'] = 'arbitrary_private_reason'
        save(path, value)
    row, = ops.provider_workspace_tasks(repo, registry, workspace, diagnostic_path=path, now=NOW)
    assert row['state'] == 'running' and not row.get('failure_observed_at_utc')


def test_provider_failure_is_diagnostic_and_never_overrides_real_copy_or_handoff(tmp_path, monkeypatch):
    repo, workspace, registry, root, path, value = provider_runtime_failure_fixture(tmp_path, monkeypatch)
    value['providers']['finmind']['reason_code'] = 'provider_namespace_registry'
    save(path, value)
    copied = {'contract': 'workspace_scoped_relocation_v1', 'state': 'exact_destination_readback_verified',
        'selected_source_sha256_and_destination_readback_verified': True, 'source_namespace_unchanged': True,
        'source_files_deleted': 0, 'files': 100, 'logical_bytes': 1000,
        'excluded_subtrees': ['excluded-us-history'], 'observed_at_epoch': NOW}
    save(root / 'copy-result.json', copied)
    copy_row, handoff = ops.provider_workspace_tasks(repo, registry, workspace, diagnostic_path=path, now=NOW)
    assert copy_row['complete_evidence'] and copy_row['state'] == 'completed'
    assert handoff['state'] == 'blocked' and not handoff['complete_evidence']
    assert handoff['reason'] == 'provider_namespace_registry'
    value = json.loads(registry.read_bytes())
    entry = value['providers']['finmind']
    entry.update(state='active', copy_result_sha256='a' * 64, activated_at_epoch=NOW)
    save(registry, value)
    save(root / 'placement-result.json', {**entry, 'provider': 'finmind', 'original_files_deleted': 0})
    save(root / 'namespace-readback.json', {'provider': 'finmind', 'copy_result_sha256': 'a' * 64,
        'namespace_readbacks': [{'independent_stat': [1, 2]}], 'service_code_mounts_changed': 0})
    copy_row, handoff = ops.provider_workspace_tasks(repo, registry, workspace, diagnostic_path=path, now=NOW)
    assert handoff['state'] == 'completed' and not handoff.get('failure_observed_at_utc')


def test_runtime_diagnostic_rejects_reused_pid_and_previous_boot(tmp_path):
    identity = {'pid': 1234, 'start_ticks': 5678, 'boot_id': 'same-boot'}
    path = tmp_path / 'sys/kernel/random/boot_id'
    path.parent.mkdir(parents=True)
    path.write_text('same-boot\n')
    path = tmp_path / '1234/stat'
    path.parent.mkdir()
    fields = ['S'] + ['0'] * 18 + ['5678', '0']
    path.write_text('1234 (name with spaces) ' + ' '.join(fields))
    assert ops._process_identity_matches(identity, proc_root=tmp_path)
    assert not ops._process_identity_matches({**identity, 'start_ticks': 5679}, proc_root=tmp_path)
    assert not ops._process_identity_matches({**identity, 'boot_id': 'old-boot'}, proc_root=tmp_path)


def test_additional_sqlite_scratch_observations_bind_their_fixed_sha_and_keep_distinct_ids(tmp_path):
    save(tmp_path / 'journal.json', {'snapshot_sha256': 'a' * 64, 'snapshot_bytes': 1000})
    save(tmp_path / 'complete.json', {'contract': 'private_sqlite_workspace_relocation_v1',
        'state': 'completed', 'snapshot_sha256': 'a' * 64, 'owned_scratch_files_deleted': 1,
        'source_files_deleted': 0, 'cold_objects_deleted': 0, 'nas_files_deleted': 0,
        'observed_at_epoch': NOW})
    old, = ops.workspace_private_scratch_tasks(tmp_path)
    new, = ops.workspace_private_scratch_tasks(tmp_path, identity='second-exact-root',
        expected_sha256='a' * 64, subject='finlab')
    assert old['id'] != new['id'] and new['complete_evidence']
    assert 'FinLab' in view(new)['tasks'][0]['label']
    with pytest.raises(ValueError, match='identity differs'):
        ops.workspace_private_scratch_tasks(tmp_path, expected_sha256='b' * 64)


def test_provider_copy_completion_waits_for_actual_alias_and_namespace_receipts(tmp_path):
    repo, workspace, registry, root, value, intent = provider_workspace_fixture(tmp_path)
    copied = {'contract': intent['contract'], 'state': 'exact_destination_readback_verified',
              'selected_source_sha256_and_destination_readback_verified': True,
              'all_source_sha256_and_destination_readback_verified': False,
              'source_namespace_unchanged': True, 'source_files_deleted': 0,
              'files': 100, 'logical_bytes': 1000, 'excluded_subtrees': intent['excluded_subtrees'],
              'observed_at_epoch': NOW}
    save(root / 'copy-result.json', copied)
    copied_row, row = ops.provider_workspace_tasks(repo, registry, workspace)
    assert copied_row['state'] == 'completed' and copied_row['phase'] == 'workspace_copy'
    assert copied_row['complete_evidence']
    assert row['state'] == 'waiting' and row['phase'] == 'workspace_handoff'
    assert row['completed_bytes'] is None and row['completed_items'] is None
    assert not row['complete_evidence']
    assert view(row)['tasks'][0]['eta']['completion_at_utc'] is None
    row['checked_at_utc'] = ops.iso(NOW)
    public = view(row)['tasks'][0]
    assert public['eta']['reason'] == 'provider_workspace_handoff'
    assert public['observed_at_utc'] is None
    assert not public['progress_stale']
    assert 'C 原件仍保留' in public['eta']['message']
    assert view(row, now=NOW + 400)['tasks'][0]['eta']['state'] == 'stale'
    entry = value['providers']['finmind']
    entry.update(state='active', copy_result_sha256='a' * 64, activated_at_epoch=NOW)
    save(registry, value)
    placed = {**entry, 'provider': 'finmind', 'original_files_deleted': 0}
    save(root / 'placement-result.json', placed)
    _, row = ops.provider_workspace_tasks(repo, registry, workspace)
    assert not row['complete_evidence']  # Registry/placement alone is insufficient.
    ns = {'provider': 'finmind', 'copy_result_sha256': 'a' * 64,
          'namespace_readbacks': [{'independent_stat': [1, 2]}], 'service_code_mounts_changed': 0}
    save(root / 'namespace-readback.json', ns)
    _, row = ops.provider_workspace_tasks(repo, registry, workspace)
    assert row['complete_evidence'] and row['phase'] == 'provider_workspace_completed'
    assert view(row, now=NOW + 10000)['tasks'][0]['state'] == 'completed'
    ns['copy_result_sha256'] = 'b' * 64
    save(root / 'namespace-readback.json', ns)
    assert not ops.provider_workspace_tasks(repo, registry, workspace)[-1]['complete_evidence']
    ns['copy_result_sha256'] = 'a' * 64
    save(root / 'namespace-readback.json', ns)
    copied['excluded_subtrees'] = []
    save(root / 'copy-result.json', copied)
    assert ops.provider_workspace_tasks(repo, registry, workspace)[0]['state'] == 'blocked'


def test_provider_workspace_replan_rejects_old_progress_and_resets_estimate(tmp_path):
    repo, workspace, registry, root, _, intent = provider_workspace_fixture(tmp_path)
    row, = ops.provider_workspace_tasks(repo, registry, workspace)
    _, history = ops.estimate(row, {}, now=NOW)
    intent['started_at_epoch'] = NOW + 1
    save(root / 'intent.json', intent)
    later, = ops.provider_workspace_tasks(repo, registry, workspace)
    assert later['state'] == 'waiting' and later['completed_bytes'] is None
    assert later['observed_at_utc'] is None
    eta, _ = ops.estimate(later, history, now=NOW + 1)
    assert eta['completion_at_utc'] is None


def test_provider_workspace_never_reads_unenrolled_paths_or_walks_payloads(tmp_path, monkeypatch):
    repo, workspace, registry, root, value, _ = provider_workspace_fixture(tmp_path)
    reads = []
    original = ops.metadata
    def tracked(path, **kw):
        reads.append(path)
        return original(path, **kw)
    monkeypatch.setattr(ops, 'metadata', tracked)
    monkeypatch.setattr(Path, 'iterdir', lambda _: pytest.fail('no payload walk'))
    row, = ops.provider_workspace_tasks(repo, registry, workspace)
    assert row['state'] == 'running' and len(reads) == 6
    value['providers']['finmind']['evidence'] = str(tmp_path / 'private-unknown')
    save(registry, value)
    reads.clear()
    row, = ops.provider_workspace_tasks(repo, registry, workspace)
    assert row['state'] == 'blocked' and reads == [registry]
    value['providers']['arbitrary-provider'] = {}
    save(registry, value)
    with pytest.raises(ValueError, match='registry differs'):
        ops.provider_workspace_tasks(repo, registry, workspace)


def accepted_provider_workspaces(tmp_path):
    providers = {}
    for name in ('finlab', 'finmind', 'tej'):
        repo, workspace, registry, root, value, intent = provider_workspace_fixture(tmp_path, name)
        entry = value['providers'][name]
        entry.update(state='active', copy_result_sha256='a' * 64, activated_at_epoch=NOW)
        Path(entry['backup']).mkdir(parents=True)
        providers[name] = entry
        save(root / 'copy-result.json', {
            'contract': intent['contract'], 'state': 'exact_destination_readback_verified',
            'selected_source_sha256_and_destination_readback_verified': True,
            'source_namespace_unchanged': True, 'source_files_deleted': 0,
            'files': intent['files'], 'logical_bytes': intent['logical_bytes'],
            'excluded_subtrees': intent['excluded_subtrees'], 'observed_at_epoch': NOW})
        save(root / 'placement-result.json', {**entry, 'provider': name, 'original_files_deleted': 0})
        save(root / 'namespace-readback.json', {'provider': name, 'copy_result_sha256': 'a' * 64,
            'namespace_readbacks': [{'independent_stat': [1, 2]}], 'service_code_mounts_changed': 0})
    save(registry, {'contract': 'temporary_provider_e_workspace_v1', 'providers': providers})
    return repo, workspace, registry, providers


def test_e_copy_and_alias_acceptance_never_report_c_retirement_or_its_eta(tmp_path, monkeypatch):
    repo, workspace, registry, _ = accepted_provider_workspaces(tmp_path)
    monkeypatch.setattr(Path, 'iterdir', lambda _: pytest.fail('no payload census'))
    rows = ops.provider_workspace_tasks(repo, registry, workspace)
    assert len(rows) == 7 and sum(row['complete_evidence'] for row in rows) == 6
    retained = rows[-1]
    assert retained['kind'] == 'provider_originals' and retained['state'] == 'waiting'
    assert not retained['complete_evidence']
    assert retained['metrics'] == {'retained_original_roots': 3, 'total_original_roots': 3,
                                   'selected_copy_bytes': 3000}
    retained['checked_at_utc'] = ops.iso(NOW)
    public = view(retained)['tasks'][0]
    assert public['progress']['completed_bytes'] is None
    assert public['progress']['total_bytes'] is None
    assert public['observed_at_utc'] is None and not public['progress_stale']
    assert public['eta']['state'] == 'unknown' and public['eta']['completion_at_utc'] is None
    assert public['eta']['reason'] == 'provider_originals_pending'
    assert '不是 C 實際配置量或可回收量' in public['scope']
    assert view(retained, now=NOW + 400)['tasks'][0]['eta']['state'] == 'stale'


def test_missing_or_redirected_c_root_is_presence_only_not_retirement_proof(tmp_path):
    repo, workspace, registry, providers = accepted_provider_workspaces(tmp_path)
    root = Path(providers['finlab']['backup'])
    root.rmdir()  # An absent name is not proof that its bytes were safely reclaimed.
    row = ops.provider_workspace_tasks(repo, registry, workspace)[-1]
    assert row['metrics']['retained_original_roots'] == 2 and not row['complete_evidence']
    root.symlink_to(tmp_path / 'outside', target_is_directory=True)
    row = ops.provider_workspace_tasks(repo, registry, workspace)[-1]
    assert row['metrics']['retained_original_roots'] is None and not row['complete_evidence']
    assert row['state'] == 'waiting' and row['completed_bytes'] is None


def test_completed_retirement_cohort_does_not_hide_retained_c_sources():
    completed = ops.task('retirement', 'one-cohort', state='completed',
                         phase='done', observed=NOW, proof=True)
    retained = ops.task('provider_originals', 'source-handoff-retained', state='waiting',
                        phase='provider_originals_pending', reason='provider_originals_pending',
                        metrics={'retained_original_roots': 9, 'total_original_roots': 9,
                                 'selected_copy_bytes': 1000})
    retained['subject'] = 'source-originals'
    result = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW),
                                'tasks': [completed, retained]}, now=NOW)
    stage = next(row for row in result['flow'] if row['id'] == 'retire')
    assert stage['state'] == 'waiting'
    assert (stage['completed_tasks'], stage['pending_tasks']) == (1, 1)
    assert stage['known_current_step_completion_at_utc'] is None
    row = next(row for row in result['tasks'] if row['kind'] == 'provider_originals')
    assert '已交接的一般來源' in row['label']
    assert row['metrics']['retained_original_roots'] == 9
    assert row['progress']['completed_bytes'] is None and not row['complete_evidence']
    unassessed = ops.task('workspace_source_staging', 'unassessed', state='completed',
                          phase='workspace_source_copy_verified', observed=NOW, proof=True)
    unassessed['subject'] = 'tw-futures-prepared'
    result = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW),
                                'tasks': [completed, unassessed]}, now=NOW)
    stage = next(row for row in result['flow'] if row['id'] == 'retire')
    assert stage['state'] == 'blocked' and stage['unassessed_source_count'] == 1


def test_paired_lake_relay_memory_failure_is_visible_without_nas_acceptance(tmp_path):
    pairing = {'producer_device_id': 'producer', 'receiver_device_id': 'receiver'}
    job = {'delivery': 'lake-' + 'a' * 64, 'state': 'deferred',
           'failed_phase': 'native_DuckLake_full_table_SHA',
           'original_error_type': 'OutOfMemoryException', 'attempts': 189,
           'last_failure_at_utc': ops.iso(NOW - 10), 'next_retry_at_utc': ops.iso(NOW + 590),
           'completed_stages': ['independent_NAS_readback_full_SHA']}
    relay = {**pairing, 'observed_at_utc': ops.iso(NOW), 'single_owner_verified': True,
             'runtime_lock_verified': True, 'nas_mount_guard_verified': True, 'jobs': [job]}
    path = tmp_path / 'lakehouse/relay-status.json'
    save(path, relay)
    row, = ops.lake_relay_tasks(tmp_path, pairing, now=NOW)
    assert row['kind'] == 'lake_relay' and row['state'] == 'blocked'
    assert row['reason'] == 'lake_relay_memory_exhausted' and not row['complete_evidence']
    assert row['diagnosis_at_utc'] == ops.iso(NOW - 10)
    assert row['next_attempt_at_utc'] == ops.iso(NOW + 590)
    result = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW),
                                'tasks': [row]}, now=NOW)
    assert result['tasks'][0]['reason_code'] == 'lake_relay_memory_exhausted'
    assert result['tasks'][0]['diagnosis_at_utc'] == ops.iso(NOW - 10)
    assert next(stage for stage in result['flow'] if stage['id'] == 'nas')['state'] == 'blocked'
    assert result['tasks'][0]['eta']['completion_at_utc'] is None
    assert 'lake-' + 'a' * 64 not in json.dumps(result)
    for key in ('producer_device_id', 'runtime_lock_verified', 'nas_mount_guard_verified'):
        changed = {**relay, key: False}
        save(path, changed)
        assert ops.lake_relay_tasks(tmp_path, pairing, now=NOW) == []
    save(path, {**relay, 'jobs': [{**job, 'state': 'accepted'}]})
    assert ops.lake_relay_tasks(tmp_path, pairing, now=NOW) == []  # no ACK inferred


def test_fixed_binance_inventory_difference_does_not_become_restore_or_reclaim(tmp_path, monkeypatch):
    from scripts import run_workspace_source_staging as queue
    monkeypatch.setattr(queue, 'ROOT', tmp_path)
    names = {'binance-market-e-primary-20261104-v1': 'binance',
             'binance-archive-e-primary-20261104-v1': 'binance-public-archive'}
    monkeypatch.setattr(queue, 'load_sources', lambda: [{'name': name} for name in names])
    monkeypatch.setattr(queue, 'verified_report', lambda item, workspace:
                        {'files': 3, 'logical_bytes': 60, 'observed_at_epoch': NOW - 100})
    counts = {'exact_files': 1, 'changed_files': 1, 'e_only_files': 1, 'd_only_files': 0,
              'exact_bytes': 10, 'changed_bytes': 20, 'e_only_bytes': 30}
    sources = [{'name': name, 'dataset': dataset, 'state': 'inventory_compared',
                'D_recovery_verified': False, 'retirement_authorized': False,
                'source_files_deleted': 0, 'D_snapshot_id': 'fixed-snapshot',
                'D_inventory_sha256': 'a' * 64, 'counts': counts.copy(),
                'staged_files': 3, 'staged_bytes': 60, 'staged_proof_at_epoch': NOW - 100}
               for name, dataset in names.items()]
    value = {'contract': 'stockagent.e_stage_d_inventory_comparison.v2',
             'observed_at_epoch': NOW, 'D_independent_restore_verified': False,
             'NAS_acceptance': False, 'retirement_authorized': False,
             'source_writes': 0, 'source_deletes': 0, 'sources': sources}
    receipt = tmp_path / 'verify/binance-e-cold-inventory-20261106-evening.json'
    save(receipt, value)
    rows = ops.workspace_cold_comparison_snapshot_tasks(tmp_path, tmp_path)
    assert len(rows) == 2 and all(row['complete_evidence'] for row in rows)
    public = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW),
                                'tasks': rows}, now=NOW)
    for row in public['tasks']:
        assert row['metrics']['inventory_changed_bytes'] == 20
        assert '不是 D 讀回' in row['scope'] and '區塊去重後容量' in row['scope']
        assert not row['continuation']['automatic']
    value['sources'][0]['counts']['changed_bytes'] = 21
    save(receipt, value)
    assert len(ops.workspace_cold_comparison_snapshot_tasks(tmp_path, tmp_path)) == 1
    value['retirement_authorized'] = True
    save(receipt, value)
    assert ops.workspace_cold_comparison_snapshot_tasks(tmp_path, tmp_path) == []


def test_partial_cold_readback_is_bound_to_comparison_and_never_authorizes_retirement(tmp_path):
    control, workspace = tmp_path / 'control', tmp_path / 'workspace'
    identity = 'a' * 64
    save(control / 'comparison-status.json', {'state': 'completed', 'identity_sha256': identity})
    save(control / 'delta-restore-receipt.json', {'state': 'member_restore_verified',
        'comparison_identity_sha256': identity, 'member_bytes_and_portable_metadata_verified': True})
    records = [{'object_sha256': 'b' * 64, 'partial_sha256': 'b' * 64,
                'object_bytes': 8, 'partial_bytes': 8, 'partial_matches_full_object': True},
               {'object_sha256': 'c' * 64, 'partial_sha256': hashlib.sha256(b'').hexdigest(),
                'object_bytes': 8, 'partial_bytes': 0, 'partial_matches_full_object': False}]
    value = {'contract': 'stockagent.transport_partial_cold_readback.v1',
             'comparison_identity_sha256': identity, 'observed_at_utc': ops.iso(NOW),
             'archive_sha256_verified': True, 'earlier_e_independent_member_restore_verified': True,
             'retirement_authorized': False, 'nas_acceptance_claimed': False,
             'source_files_deleted': 0, 'cold_objects_deleted': 0, 'objects_verified': 2,
             'partial_exact_full_objects': 1, 'empty_partial_count': 1,
             'object_logical_bytes': 16, 'records': records}
    receipt = workspace / 'verify/transport-retained-partial-cold-readback-20261106-v1.json'
    save(receipt, value)
    row, = ops.workspace_partial_cold_readback_tasks(control, workspace)
    assert row['complete_evidence'] and row['phase'] == 'partial_cold_verified'
    public = view(row)['tasks'][0]
    assert public['metrics']['partial_exact_full_files'] == 1
    assert public['metrics']['partial_empty_files'] == 1
    assert '不授權刪除' in public['scope'] and '不是 NAS 驗收' in public['scope']
    value['retirement_authorized'] = True
    save(receipt, value)
    assert ops.workspace_partial_cold_readback_tasks(control, workspace) == []


def test_partial_name_restore_is_a_separate_bound_stage(tmp_path, monkeypatch):
    from stockagent.data_sync import transport_restore_held_partials as restore
    monkeypatch.setattr(restore, 'FILES', 2)
    monkeypatch.setattr(restore, 'BYTES', 8)
    assert ops.workspace_partial_name_restore_tasks(tmp_path) == []
    body = {'contract': restore.CONTRACT, 'comparison_identity_sha256': restore.COMPARISON,
            'archive_sha256': restore.ARCHIVE_SHA, 'wave_intent_sha256': restore.WAVE,
            'files': 2, 'logical_bytes': 8, 'restore_to_sender_staging': True,
            'retirement_authorized_by_restore': False}
    body['identity_sha256'] = hashlib.sha256(json.dumps(body, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    save(tmp_path / 'partial-name-restore-enrollment.json', body)
    save(tmp_path / 'comparison-status.json', {'state': 'completed', 'identity_sha256': restore.COMPARISON})
    row, = ops.workspace_partial_name_restore_tasks(tmp_path)
    assert row['state'] == 'waiting' and not row['complete_evidence'] and row['total_items'] == 2
    status = {'contract': restore.CONTRACT, 'state': 'restoring',
              'comparison_identity_sha256': restore.COMPARISON, 'files_completed': 1, 'files_total': 2,
              'logical_bytes_completed': 8, 'logical_bytes_total': 8, 'observed_at_epoch': NOW,
              'source_files_deleted': 0, 'NAS_acceptance_claimed': False, 'retirement_authorized': False}
    path = tmp_path / 'partial-name-restore-status.json'
    save(path, status)
    row, = ops.workspace_partial_name_restore_tasks(tmp_path)
    assert row['state'] == 'running' and row['completed_items'] == 1 and not row['complete_evidence']
    status.update(state='restored', files_completed=2, members=[
        {'relative': f'.staging/lake-raw-{restore.WAVE}/payload/blobs-{i:064x}.partial',
         'signature': [1] * 9} for i in range(2)])
    save(path, status)
    row, = ops.workspace_partial_name_restore_tasks(tmp_path)
    assert row['state'] == 'completed' and row['complete_evidence']
    public = view(row)['tasks'][0]
    assert '不表示 D 回收完成或 NAS 已驗收' in public['scope']
    status['members'][1]['relative'] = status['members'][0]['relative']
    save(path, status)
    row, = ops.workspace_partial_name_restore_tasks(tmp_path)
    assert row['state'] == 'blocked' and not row['complete_evidence']


def forecast(**changes):
    return {'state': 'estimated', 'scope': 'current_delivery', 'basis': 'recent_complete_workflows',
            'generated_at_utc': ops.iso(NOW), 'completion_at_utc': ops.iso(NOW+100),
            'fastest_completion_at_utc': ops.iso(NOW+50), 'slowest_completion_at_utc': ops.iso(NOW+200),
            'sample_count': 1, 'confidence': 'low', **changes}


def test_sql_capacity_wait_and_delivery_keep_separate_evidence(tmp_path):
    save(tmp_path/'control-backup-capacity.json', {
        'contract': 'stockagent.lifecycle_sql_capacity.v1', 'state': 'waiting_capacity',
        'observed_at_utc': ops.iso(NOW), 'preserved_staging_root': '/private/staging'})
    row, = ops.lifecycle_backup_tasks(tmp_path)
    assert row['state'] == 'blocked' and row['phase'] == 'capacity-preflight'
    assert row['complete_evidence'] is False
    assert '/private' not in json.dumps(view(row))
    save(tmp_path/'traditional-backup-status.json', {
        'state': 'waiting_encrypted_nas_backup', 'observed_at_utc': ops.iso(NOW+60),
        'dispatch': {'envelope_identity_sha256': 'a'*64, 'complete_bytes': 123, 'complete_files': 11},
        'last_nas_acceptance': {'independent_restore_verified': True}})
    row, = ops.lifecycle_backup_tasks(tmp_path)
    assert row['state'] == 'waiting' and row['phase'] == 'control_sql_delivery'
    assert row['total_bytes'] == 123 and row['total_items'] == 11
    assert row['complete_evidence'] is False  # Earlier ACK cannot accept this delivery.


def test_sql_backup_observer_rejects_unsupported_capacity_receipt(tmp_path):
    save(tmp_path/'control-backup-capacity.json', {'contract': 'unknown', 'state': 'admitted'})
    row, = ops.lifecycle_backup_tasks(tmp_path)
    assert row['state'] == 'unknown' and row['reason'] == 'metadata_unavailable'


def test_whole_batch_forecast_has_explicit_scope_and_whitelisted_actual_deadline():
    row = work(); row['completion_forecast'] = forecast(private_path='/secret', message='private error')
    actual = view(row)['tasks'][0]['completion_forecast']
    assert actual['state'] == 'estimated' and actual['remaining_seconds'] == 100
    assert actual['scope'] == 'current_delivery' and actual['confidence'] == 'low'
    assert '/secret' not in json.dumps(actual) and 'private error' not in json.dumps(actual)
    assert view(row)['overall_eta']['known_completion_at_utc'] == ops.iso(NOW+100)
    assert view(row)['overall_eta']['state'] == 'partial'  # Not all future phases.


@pytest.mark.parametrize('changes', [dict(state='blocked'), dict(observed_at_utc=ops.iso(NOW-301))])
def test_failed_or_stale_work_cannot_keep_a_future_completion_promise(changes):
    row = work(); row.update(changes); row['completion_forecast'] = forecast()
    assert view(row)['tasks'][0]['completion_forecast']['completion_at_utc'] is None


def test_missed_forecast_retains_original_time_without_countdown_reset():
    value = forecast()
    actual = ops.public_forecast(value, now=NOW+101)
    assert actual['state'] == 'overdue' and actual['completion_at_utc'] is None
    assert actual['previous_completion_at_utc'] == ops.iso(NOW+100)
    assert ops.public_forecast(forecast(slowest_completion_at_utc=ops.iso(NOW+1)), now=NOW)['state'] == 'unknown'


def test_packing_eta_uses_member_progress_even_when_bucket_count_does_not_change():
    source = {'stage': 'packing_changed_small_files', 'files_total': 1000, 'files_hashed': 100,
              'files_routed': 1000, 'logical_bytes_processed': 10000, 'logical_bytes_total': 100000}
    row = ops.task('migration_publication', 'fixed', state='running', phase=source['stage'],
        generation='fixed-source', observed=NOW, done_items=2, total_items=16)
    row['eta_work'] = ops.publication_eta_work(source)
    eta, history = ops.estimate(row, {}, now=NOW)
    assert eta['state'] == 'sampling'
    source.update(files_hashed=200, logical_bytes_processed=20000)
    row.update(observed_at_utc=ops.iso(NOW+60), eta_work=ops.publication_eta_work(source))
    row['eta'], _ = ops.estimate(row, history, now=NOW+60)
    actual = view(row, now=NOW+60)['tasks'][0]
    assert actual['progress']['completed_items'] == 2 and actual['progress']['total_items'] == 16
    assert actual['eta']['state'] == 'estimated' and actual['eta']['remaining_seconds'] == 480
    assert actual['eta']['scope'] == 'remaining_source_content'
    assert actual['eta']['unit'] == 'bytes'
    source['stage'] = 'routing_and_hashing'
    assert ops.publication_eta_work(source) is None
    source.update(stage='packing_changed_small_files', files_routed=999)
    assert ops.publication_eta_work(source) is None


def test_packing_counts_only_the_current_small_files_when_the_writer_measures_them():
    source = {'stage':'packing_changed_small_files','files_routed':1000,'files_total':1000,
              'files_hashed':990,'logical_bytes_processed':90000,'logical_bytes_total':100000,
              'small_pack_work':{'completed_items':4,'total_items':10,'completed_bytes':200,'total_bytes':1000}}
    assert ops.publication_counters(source) == {'done_items':4,'total_items':10,'done_bytes':200,'total_bytes':1000}
    assert ops.publication_eta_work(source) is None
    source['small_pack_work']['completed_items'] = 11
    assert ops.publication_counters(source)['done_items'] == 990
    assert ops.publication_eta_work(source)['completed_items'] == 990


def test_loose_publication_uses_observed_bytes_for_unequal_file_sizes():
    def sample(items, processed, stamp):
        value = {'stage': 'packing_changed_loose_files',
                 'phase_completed_items': items, 'phase_total_items': 1000,
                 'loose_file_work': {'processed_bytes': processed, 'total_bytes': 4000}}
        return ops.task('migration_publication', 'binance', phase=value['stage'], state='running',
                        observed=stamp, **ops.publication_counters(value))

    first = sample(1, 1000, NOW-60)
    _, history = ops.estimate(first, {}, now=NOW-60)
    second = sample(2, 2000, NOW)
    eta, _ = ops.estimate(second, history, now=NOW)
    assert (second['completed_items'], second['total_items']) == (2, 1000)
    assert (eta['unit'], eta['remaining_seconds']) == ('bytes', 120)
    assert ops.publication_counters({'stage': 'packing_changed_loose_files', 'phase_completed_items': 2,
        'phase_total_items': 1000, 'loose_file_work': {'processed_bytes': 5000, 'total_bytes': 4000}}) == {
            'done_items': 2, 'total_items': 1000}


@pytest.mark.parametrize('same_attempt', [True,False])
def test_staging_wait_preserves_only_its_own_finished_inventory_and_small_pack_counts(tmp_path, same_attempt):
    op = tmp_path/'operations'/('a'*16)
    name = 'finmind-free'
    save(tmp_path/'current.json', {'operation_directory':str(op)})
    save(op/'progress.json', {'contract':'all_catalog_incremental_migration_v1','source_count':1,
        'datasets':{name:{'state':'waiting_retry','attempt_id':'active','E_capacity_wait':{
            'minimum_free_bytes':96,'available_bytes':94,'requested_growth_bytes':2,
            'reserved_and_requested_growth_bytes':2,'observed_at_utc':ops.iso(NOW)}}}})
    ident = {'dataset':name,'attempt_id':'active' if same_attempt else 'expired'}
    save(op/'publication'/(name+'.json'), {**ident,'stage':'packing_changed_small_files','files_routed':20,'new_objects':5,
        'small_pack_work':{'completed_items':0,'total_items':8,'completed_bytes':0,'total_bytes':120}})
    save(op/'publication'/(name+'.phases.json'), {**ident,'contract':'stockagent.catalog_publication_phases.v1',
        'phases':{'packing_changed_small_files':{'first_observed_at_utc':ops.iso(NOW-10)},
                  'loading_previous_inventory':{'first_observed_at_utc':ops.iso(NOW-40),'counter_completed_at_utc':ops.iso(NOW-20),
                                                'phase_total_items':17,'phase_completed_items':17}}})
    row = next(r for r in ops.migration_tasks(tmp_path, now=NOW) if r.get('subject') == name)
    assert row['state'] == 'blocked' and row['reason'] == 'staging_capacity' and not row['complete_evidence']
    if same_attempt:
        assert (row['phase'],row['completed_items'],row['total_items']) == ('packing_changed_small_files',0,8)
        assert row['metrics']['previous_sealed_objects'] == 5
        assert (row['metrics']['previous_inventory_rows'],row['metrics']['previous_inventory_seconds']) == (17,20)
        funding = {'state':'measured','available_bytes':120,'observed_at_utc':ops.iso(NOW+1)}
        ops._apply_source_capacity_recheck([row], None, now=NOW+1, workspace=funding, backing=funding)
        assert row['phase'] == 'source_capacity_recheck' and row['total_items'] is None
        assert row['metrics']['previous_small_pack_total'] == 8
    else:
        assert row['phase'] != 'packing_changed_small_files' and 'previous_sealed_objects' not in row['metrics']


@pytest.mark.parametrize(('same_attempt', 'wait_seconds'), [(True, -60), (False, 60)])
def test_control_capture_capacity_uses_bound_phase_and_future_backoff(tmp_path, same_attempt, wait_seconds):
    name = 'finmind-free'
    operation = tmp_path/'operations'/('f'*20)
    save(tmp_path/'current.json', {'operation_directory': str(operation)})
    save(operation/'progress.json', {'contract': 'all_catalog_incremental_migration_v1',
        'datasets': {name: {'state': 'waiting_retry', 'attempt_id': 'active',
            'retry_at_unix': NOW + wait_seconds,
            'E_capacity_wait': {'minimum_free_bytes': 100, 'available_bytes': 99,
                'requested_growth_bytes': 1, 'reserved_and_requested_growth_bytes': 1}}}})
    identity = {'dataset': name, 'attempt_id': 'active' if same_attempt else 'older'}
    stage = 'freezing_mutable_controls'
    save(operation/'publication'/(name+'.json'), {**identity, 'stage': stage})
    save(operation/'publication'/(name+'.phases.json'), {**identity, 'phase': stage,
                                                        'contract': 'stockagent.catalog_publication_phases.v1'})
    row = next(row for row in ops.migration_tasks(tmp_path, now=NOW) if row.get('subject') == name)
    assert row['reason'] == 'staging_capacity'
    assert row['phase'] == (stage if same_attempt else 'source_dependency')
    assert row['next_attempt_at_utc'] == (None if wait_seconds < 0 else ops.iso(NOW + wait_seconds))


def test_pressure_receipt_keeps_last_verified_action_visible_after_idle_poll(tmp_path):
    save(tmp_path/'finlab-capture-sharing.json', {'contract':'stockagent.finlab_capture_sharing.v1',
        'state':'target_met','available_bytes':120,'target_bytes':96,'released_allocation_bytes':0,
        'last_recovery':{'observed_at_epoch':NOW-60,'candidate_files':8,'examined_files':8,'released_allocation_bytes':25}})
    row, = ops.capture_relief_tasks(tmp_path)
    assert row['state'] == 'completed' and row['completed_items'] == row['total_items'] == 8
    assert row['metrics']['archive_E_reclaimed_bytes'] == 25 and row['observed_at_utc'] == ops.iso(NOW-60)


def test_small_file_cycle_keeps_one_clock_while_the_owner_installs_different_D_packs():
    name = 'finmind-free'
    phases = {'packing_changed_small_files':{},'packing_changed_loose_files':{
        'counter_completed_at_utc':ops.iso(NOW),'files_completed':850,'files_total':1000}}
    milestones = {'contract':'stockagent.catalog_publication_phases.v1','dataset':name,'attempt_id':'a','phases':phases}
    sample = {'stage':'packing_changed_small_files','attempt_id':'a','files_total':1000,
              'files_routed':1000,'files_hashed':865,'observed_at_utc':ops.iso(NOW)}
    publishing = {'state':'running','subject':name}
    one = ops.small_pack_cycle(name,sample,milestones,publishing)
    assert (one['completed_items'],one['total_items']) == (15,150)
    second = {**sample,'stage':'installing_sealed_source_batch','batch_D_generation':'new-pack',
              'files_hashed':895,'observed_at_utc':ops.iso(NOW+60)}
    two = ops.small_pack_cycle(name,second,milestones,publishing)
    assert (one['id'],one['phase'],one['generation']) == (two['id'],two['phase'],two['generation'])
    _, history = ops.estimate(one,{},now=NOW)
    eta, _ = ops.estimate(two,history,now=NOW+60)
    assert eta['remaining_seconds'] == 210
    exact = {**second,'small_pack_work':{'completed_items':70,'total_items':99,'completed_bytes':123,'total_bytes':127}}
    result = ops.small_pack_cycle(name,exact,milestones,publishing)
    assert result['completed_bytes'] == 123 and result['generation'] != two['generation']
    light = ops.small_pack_cycle(name,{**sample,'logical_bytes_total':100000,'logical_bytes_processed':10000},
                                 milestones,publishing)
    heavy = ops.small_pack_cycle(name,{**second,'logical_bytes_total':100000,'logical_bytes_processed':11000},
                                 milestones,publishing)
    _, history = ops.estimate(light,{},now=NOW)
    slow, _ = ops.estimate(heavy,history,now=NOW+60)
    assert slow['unit']=='bytes' and slow['remaining_seconds']==5340
    assert heavy['metrics']['source_pack_remaining_logical_bytes']==89000
    assert (heavy['completed_items'],heavy['total_items'])==(45,150)
    assert ops.small_pack_cycle(name,second,{**milestones,'attempt_id':'b'},publishing) is None
    assert ops.small_pack_cycle(name,second,{**milestones,'phases':{**phases,'verifying_complete_file_storage':{}}},publishing) is None


def test_frozen_capacity_eta_uses_net_E_availability_including_concurrent_writes(tmp_path):
    import json
    receipt, space = tmp_path/'pressure.json', tmp_path/'space.json'
    receipt.write_text(json.dumps({'contract':'stockagent.frozen_preparation_retirement.v1','observed_at_epoch':NOW,
                                  'state':'retiring','completed_items':4,'cycle_reclaimed_allocated_bytes':4000}))
    demand = {'contract':'stockagent.packed_archive_headroom.v1','apply':True,'requested_at_epoch':NOW-900,
              'required_available_bytes':9600,'available_bytes':8200,'observed_at_epoch':NOW}
    space.write_text(json.dumps(demand))
    _, first = ops.frozen_preparation_retirement_tasks(receipt,headroom_path=space,now=NOW)
    assert first['completed_bytes']==8200 and first['state']=='running'
    _,history = ops.estimate(first,{},now=NOW)
    space.write_text(json.dumps({**demand,'available_bytes':8500,'observed_at_epoch':NOW+60}))
    _, second = ops.frozen_preparation_retirement_tasks(receipt,headroom_path=space,now=NOW+60)
    eta,_ = ops.estimate(second,history,now=NOW+60)
    assert eta['remaining_seconds'] == 220
    space.write_text(json.dumps({**demand,'available_bytes':9700,'observed_at_epoch':NOW+120}))
    _, final = ops.frozen_preparation_retirement_tasks(receipt,headroom_path=space,now=NOW+120)
    assert final['complete_evidence'] and final['completed_bytes']==final['total_bytes']==9600
    assert len(ops.frozen_preparation_retirement_tasks(receipt,headroom_path=space,now=NOW+500))==1
    space.write_text(json.dumps({**demand,'observed_at_epoch':NOW+500}))
    _, unattended = ops.frozen_preparation_retirement_tasks(receipt,headroom_path=space,now=NOW+500)
    assert unattended['state']=='waiting' and not unattended['complete_evidence']


def test_e_headroom_target_tracks_live_guest_and_windows_capacity(tmp_path):
    owner, placement = tmp_path/'owner.json', tmp_path/'placement.json'
    save(owner,{'contract':'stockagent.frozen_preparation_retirement.v1','state':'headroom_met',
                'observed_at_epoch':NOW})
    save(placement,{'contract':'stockagent.packed_archive_headroom.v1','apply':True,'available_bytes':10200,
                    'required_available_bytes':9600,'requested_at_epoch':NOW-10,'observed_at_epoch':NOW})
    capacity = {'penguin-workspace':{'state':'measured','observed_at_epoch':NOW,'available_bytes':10500},
                'penguin-e':{'state':'measured','observed_at_epoch':NOW,'available_bytes':9400}}
    _,row = ops.frozen_preparation_retirement_tasks(owner,headroom_path=placement,now=NOW,capacities=capacity)
    assert row['state']=='waiting' and row['completed_bytes']==9400 and not row['complete_evidence']
    assert row['metrics']['archive_headroom_guest_available_bytes']==10500
    assert row['metrics']['archive_headroom_physical_available_bytes']==9400
    capacity['penguin-e']['available_bytes']=10000
    _,row = ops.frozen_preparation_retirement_tasks(owner,headroom_path=placement,now=NOW,capacities=capacity)
    assert row['complete_evidence'] and row['completed_bytes']==9600


def test_closed_control_cohort_eta_is_for_remaining_E_files_across_waves(tmp_path):
    receipt=tmp_path/'owner.json'
    cohort={'stage':'closed_control_cohort','dataset':'finlab-research','manifest_sha256':'c'*64,
            'scope_sha256':'d'*64,'completed_items':1,'total_items':4,
            'completed_bytes':100,'total_bytes':400,'observed_at_epoch':NOW}
    base={'contract':'stockagent.frozen_preparation_retirement.v1','observed_at_epoch':NOW,'state':'retiring'}
    receipt.write_text(json.dumps({**base,'closed_control_cohort':cohort}))
    _, first=ops.frozen_preparation_retirement_tasks(receipt,now=NOW)
    _, history=ops.estimate(first,{},now=NOW)
    receipt.write_text(json.dumps({**base,'closed_control_cohort':{**cohort,'observed_at_epoch':NOW+60,
                                 'completed_bytes':200,'completed_items':3}}))
    _, second=ops.frozen_preparation_retirement_tasks(receipt,now=NOW+60)
    assert ops.estimate(second,history,now=NOW+60)[0]['remaining_seconds']==120
    receipt.write_text(json.dumps({**base,'state':'headroom_met','closed_control_cohort':{
        **cohort,'completed_bytes':400,'completed_items':4}}))
    _,last=ops.frozen_preparation_retirement_tasks(receipt,now=NOW)
    assert last['phase']=='closed_control_cohort' and last['complete_evidence']


def test_rate_uses_actual_phase_deltas_not_other_phase_elapsed():
    row = work(); row["elapsed_seconds"] = 100000
    eta, history = ops.estimate(row, {}, now=NOW)
    assert eta["state"] == "sampling"
    row.update(observed_at_utc=ops.iso(NOW+60), completed_bytes=220)
    eta, history = ops.estimate(row, history, now=NOW+60)
    assert eta["state"] == "estimated" and eta["rate_per_second"] == 2
    assert eta["remaining_seconds"] == 390 and eta["scope"] == "current_phase_only"
    row["eta"] = eta
    projected = view(row, now=NOW+60)["tasks"][0]["eta"]
    assert projected["state"] == "estimated" and projected["message"] is None and projected["reason"] is None
    row["phase"] = "verify-cold-objects"
    assert ops.estimate(row, history, now=NOW+60)[0]["state"] == "sampling"


@pytest.mark.parametrize("change", [{"generation": "different"}, {"total_bytes": 1200}, {"completed_bytes": 50}])
def test_changed_generation_denominator_or_counter_resets_rate(change):
    row = work(); _, h = ops.estimate(row, {}, now=NOW)
    row.update(observed_at_utc=ops.iso(NOW+60), **change)
    assert ops.estimate(row, h, now=NOW+60)[0]["state"] == "sampling"


def test_duplicate_receipt_does_not_invent_samples_or_countdown():
    row = work(); _, h = ops.estimate(row, {}, now=NOW)
    _, h = ops.estimate(row, h, now=NOW+60)
    assert len(h["points"]) == 1
    eta, _ = ops.estimate(row, h, now=NOW+301)
    assert eta["state"] == "stale" and eta["completion_at_utc"] is None


def test_reobserving_estimated_receipt_counts_down_to_same_absolute_deadline():
    row = work()
    _, history = ops.estimate(row, {}, now=NOW)
    row.update(observed_at_utc=ops.iso(NOW+60), completed_bytes=220)
    first, history = ops.estimate(row, history, now=NOW+60)
    later, updated = ops.estimate(row, history, now=NOW+120)
    assert first['completion_at_utc'] == later['completion_at_utc']
    assert later['remaining_seconds'] == first['remaining_seconds']-60
    assert len(updated['points']) == len(history['points']) == 2


def test_waiting_stops_projection_and_resumption_resamples_speed():
    row = work()
    _, history = ops.estimate(row, {}, now=NOW)
    row.update(observed_at_utc=ops.iso(NOW + 60), completed_bytes=220)
    eta, history = ops.estimate(row, history, now=NOW + 60)
    assert eta['state'] == 'estimated'
    row.update(state='waiting', observed_at_utc=ops.iso(NOW + 120))
    waiting, history = ops.estimate(row, history, now=NOW + 120)
    assert waiting['state'] == 'unknown' and waiting['completion_at_utc'] is None
    # Gateway also rejects a stale forecast from an older observer.
    row['eta'] = eta
    assert view(row, now=NOW + 120)['tasks'][0]['eta']['completion_at_utc'] is None
    row.update(state='running', observed_at_utc=ops.iso(NOW + 180), completed_bytes=240)
    resumed, _ = ops.estimate(row, history, now=NOW + 180)
    assert resumed['state'] == 'sampling' and resumed['completion_at_utc'] is None


@pytest.mark.parametrize('counts,expected', [([0, 9500, 9560, 9620], 1.0), ([0, 9500, 9500, 9500], None)])
def test_source_routing_eta_tracks_measured_large_file_tail(counts, expected):
    row = ops.task('migration_publication', 'local-tw-public', state='running', phase='routing_and_hashing',
                   observed=NOW, generation='attempt')
    history = {}
    for index, count in enumerate(counts):
        at = NOW+60*index
        row.update(observed_at_utc=ops.iso(at), completed_items=count, total_items=10000)
        eta, history = ops.estimate(row, history, now=at)
    assert eta['rate_per_second'] == expected
    if expected:
        assert eta['remaining_seconds'] == 380 and eta['completion_at_utc'] == ops.iso(at+380)
    else:
        assert eta['state'] == 'sampling' and eta['completion_at_utc'] is None


def test_multiday_source_eta_needs_more_than_the_first_two_minutes():
    row = ops.task('migration_publication','binance',state='running',phase='routing_and_hashing',
                   observed=NOW,generation='one')
    history = {}
    for i in range(4):
        row.update(completed_items=100*i,total_items=2_700_000,observed_at_utc=ops.iso(NOW+60*i))
        eta,history = ops.estimate(row,history,now=NOW+60*i)
        if i in (1,2):
            assert eta['state']=='sampling' and eta['completion_at_utc'] is None
    assert eta['state']=='estimated' and eta['slowest_seconds']==eta['fastest_seconds']
    row['metrics'] = {'processed_source_bytes':120, 'total_source_bytes':950}
    eta,_ = ops.estimate(row,history,now=NOW+180)
    assert eta['state']=='sampling' and eta['completion_at_utc'] is None


def test_minute_metadata_checks_do_not_replace_progress_clock_or_invent_rate(monkeypatch, tmp_path):
    source = work()
    monkeypatch.setattr(ops, 'backup_tasks', lambda root, retry_path=None: [dict(source)])
    monkeypatch.setattr(ops, 'migration_tasks', lambda root, **_kwargs: [])
    monkeypatch.setattr(ops, 'retirement_tasks', lambda *args: [])
    monkeypatch.setattr(ops, 'receiver_task', lambda root, **_: ops.task('receiver', 'missing'))
    monkeypatch.setattr(ops, 'schedules', lambda: [])
    history = {}
    for delay in (0, 60, 360):
        result, history = ops.collect(tmp_path, {}, history, now=NOW+delay)
        row = result['tasks'][0]
        assert row['checked_at_utc'] == ops.iso(NOW+delay)
        assert row['observed_at_utc'] == ops.iso(NOW)
        assert row['completed_bytes'] == source['completed_bytes']
        assert len(history['tasks'][row['id']]['points']) == 1
    public = ops.public_status(result, now=NOW+360)['tasks'][0]
    assert public['stale'] is False and public['progress_stale'] is True
    assert public['eta']['reason'] == 'progress_pending'
    assert public['eta']['completion_at_utc'] is None


def test_observer_keeps_more_than_256_enrolled_operations_visible(monkeypatch, tmp_path):
    rows = [ops.task('registered_backup', f'fixture-{number}', state='completed',
                     phase='working', observed=NOW, proof=True) for number in range(300)]
    monkeypatch.setattr(ops, 'backup_tasks', lambda root, retry_path=None: rows)
    monkeypatch.setattr(ops, 'migration_tasks', lambda root, **_kwargs: [])
    monkeypatch.setattr(ops, 'retirement_tasks', lambda *args: [])
    monkeypatch.setattr(ops, 'receiver_task', lambda root, **_: ops.task('receiver', 'missing'))
    monkeypatch.setattr(ops, 'schedules', lambda: [])
    observation, _ = ops.collect(tmp_path, {}, {}, now=NOW)
    assert observation['omitted_task_count'] == 0
    public = ops.public_status(observation, now=NOW)
    assert sum(row['kind'] == 'registered_backup' for row in public['tasks']) == 300
    assert public['summary']['omitted_task_count'] == 0


@pytest.mark.parametrize('free,age,expected', [(0, 0, 'blocked'), (1, 0, 'blocked'),
    (64*1024**2, 0, 'running'), (0, 301, 'running')])
def test_full_physical_cold_volume_suspends_publication_forecast_only_with_fresh_measurement(
        monkeypatch, tmp_path, free, age, expected):
    row = ops.task('migration_publication', 'source', state='running', phase='routing_and_hashing',
        observed=NOW-10, generation='attempt', done_items=10, total_items=20)
    monkeypatch.setattr(ops, 'migration_tasks', lambda root, **_kwargs: [dict(row)])
    monkeypatch.setattr(ops, 'schedules', lambda: [])
    observation, _ = ops.collect(tmp_path, {}, {}, now=NOW, capacities={'penguin-d': {
        'state': 'measured', 'available_bytes': free, 'observed_at_utc': ops.iso(NOW-age)}})
    projected = next(item for item in observation['tasks'] if item['kind'] == 'migration_publication')
    assert projected['state'] == expected
    assert projected['observed_at_utc'] == ops.iso(NOW-10)
    assert projected['completed_items'] == 10
    if expected == 'blocked':
        assert projected['reason'] == 'physical_capacity'
        assert projected['eta']['completion_at_utc'] is None


def test_confirmed_fixed_acceptance_keeps_its_original_time_without_expiring():
    row = work()
    row.update(state='completed', complete_evidence=True, completed_bytes=1000,
               completed_items=10, checked_at_utc=ops.iso(NOW+86400))
    public = view(row, now=NOW+86400)['tasks'][0]
    assert public['checked_at_utc'] == ops.iso(NOW+86400)
    assert public['observed_at_utc'] == ops.iso(NOW)
    assert public['stale'] is False and public['progress_stale'] is False
    assert public['complete_evidence'] is True and public['eta']['state'] == 'completed'


@pytest.mark.parametrize('checked', [None, 'invalid', ops.iso(NOW+1000), ops.iso(NOW-301)])
def test_unread_or_invalid_check_clock_cannot_become_fresh(checked):
    row = work(); row['checked_at_utc'] = checked
    assert view(row)['tasks'][0]['stale'] is True


def test_observer_failure_cannot_be_hidden_by_a_fresh_check_clock():
    row = work(); row['checked_at_utc'] = ops.iso(NOW+301)
    raw = {'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW), 'tasks': [row]}
    public = ops.public_status(raw, now=NOW+301)
    assert public['state'] == 'stale' and public['tasks'][0]['stale'] is True


def test_owner_observation_is_reused_without_refreshing_the_counter(monkeypatch, tmp_path):
    row = ops.task('migration', 'fixed', state='running', observed=NOW-1000)
    monkeypatch.setattr(ops, 'backup_tasks', lambda root, retry_path=None: [])
    monkeypatch.setattr(ops, 'migration_tasks', lambda root, **_kwargs: [dict(row)])
    monkeypatch.setattr(ops, 'retirement_tasks', lambda *args: [])
    monkeypatch.setattr(ops, 'receiver_task', lambda root, **_: ops.task('receiver', 'missing'))
    monkeypatch.setattr(ops, 'schedules', lambda: [])
    runtime = {'contract': 'stockagent.storage_runtime.v1', 'nodes': {'penguin': {
        'observed_at_utc': ops.iso(NOW), 'services': [{'id': 'lakehouse', 'state': 'active'}]}}}
    raw, _ = ops.collect(tmp_path, {}, {}, now=NOW, runtime=runtime)
    actual = ops.public_status(raw, now=NOW)['tasks'][0]
    assert actual['owner_state'] == 'active' and actual['observed_at_utc'] == row['observed_at_utc']
    runtime['nodes']['penguin']['observed_at_utc'] = ops.iso(NOW-301)
    raw, _ = ops.collect(tmp_path, {}, {}, now=NOW, runtime=runtime)
    assert raw['tasks'][0]['owner_state'] == 'unknown'


def test_liveness_without_progress_stops_eta_and_missed_estimate_expires():
    row = work(); _, h = ops.estimate(row, {}, now=NOW)
    for i in range(1, 7):
        row.update(observed_at_utc=ops.iso(NOW+i*60), completed_bytes=200)
        eta, h = ops.estimate(row, h, now=NOW+i*60)
    assert eta["state"] == "stalled" and eta["remaining_seconds"] is None
    row["eta"] = eta
    assert view(row, now=NOW+360)["tasks"][0]["eta"]["state"] == "stalled"
    row["eta"] = {"state": "estimated", "remaining_seconds": 1, "completion_at_utc": ops.iso(NOW+359)}
    assert view(row, now=NOW+360)["tasks"][0]["eta"]["state"] == "sampling"


def test_zero_interval_rate_is_not_silently_excluded_from_slow_estimate():
    row = work(); _, h = ops.estimate(row, {}, now=NOW)
    row.update(observed_at_utc=ops.iso(NOW+60), completed_bytes=200)
    _, h = ops.estimate(row, h, now=NOW+60)
    row.update(observed_at_utc=ops.iso(NOW+120))
    eta, _ = ops.estimate(row, h, now=NOW+120)
    assert eta["state"] == "estimated" and eta["slowest_seconds"] is None
    assert eta["remaining_seconds"] == 960  # Includes the minute with no work.


def test_full_counter_does_not_imply_acceptance_or_reclamation():
    row = work(); row.update(completed_bytes=1000, completed_items=10)
    row["metrics"] = {"reclaimed_allocated_bytes": 999999}
    row["eta"], _ = ops.estimate(row, {}, now=NOW)
    value = view(row)
    assert value["tasks"][0]["eta"]["state"] == "finalizing"
    assert value["summary"]["penguin_reclaimed_allocated_bytes"] == 0
    assert value["summary"]["completed"] == 0


@pytest.mark.parametrize('benchmark_cohort', [False, True])
def test_small_file_tail_uses_slower_observed_item_rate_and_bar(benchmark_cohort):
    row = work()
    if benchmark_cohort:
        row.update(kind='d_testing_cleanup',_duplicate_benchmark_cohort=True)
    _, history = ops.estimate(row, {}, now=NOW)
    row.update(observed_at_utc=ops.iso(NOW+60), completed_bytes=990, completed_items=3)
    eta, history = ops.estimate(row, history, now=NOW+60)
    assert eta['unit'] == 'items' and eta['remaining_seconds'] == 420
    row['eta'] = eta
    public = view(row, now=NOW+60)['tasks'][0]
    assert public['eta']['unit'] == 'items' and public['progress']['percent'] == 30
    assert public['progress']['completed_bytes'] == 990 and public['progress']['completed_items'] == 3
    row.update(observed_at_utc=ops.iso(NOW+120), completed_bytes=1000, completed_items=4)
    eta, history = ops.estimate(row, history, now=NOW+120)
    assert eta['state'] == 'estimated' and eta['unit'] == 'items'
    assert eta['remaining_seconds'] == 360


def test_full_bytes_without_item_rate_does_not_invent_tail_finish_time():
    row = work()
    row['completed_bytes'] = 1000
    eta, _ = ops.estimate(row, {}, now=NOW)
    assert eta['unit'] == 'items' and eta['state'] == 'sampling'
    assert eta['completion_at_utc'] is None


@pytest.mark.parametrize('change', [{'generation': 'other'}, {'phase': 'verify-cold-objects'},
                                   {'total_items': 20}, {'completed_items': 1}])
def test_small_file_tail_resets_its_own_changed_identity_or_counter(change):
    row = work()
    _, history = ops.estimate(row, {}, now=NOW)
    row.update(observed_at_utc=ops.iso(NOW+60), completed_bytes=990, completed_items=3)
    _, history = ops.estimate(row, history, now=NOW+60)
    row.update(observed_at_utc=ops.iso(NOW+120), completed_bytes=1000, **change)
    eta, _ = ops.estimate(row, history, now=NOW+120)
    assert eta['unit'] == 'items' and eta['state'] == 'sampling'


def test_owner_wait_retains_current_capacity_cause_without_refreshing_coverage(tmp_path):
    save(tmp_path/'private-status.json', {
        'contract': 'stockagent.private_cold_NAS_enrollment.v1',
        'state': 'private_backup_waiting_publication_owner', 'observed_at_utc': ops.iso(NOW),
        'wave_budget': {'transport_detail_bounds_bytes': {
            'staging': 1000, 'retained_transport': 2000, 'physical': -100}}})
    row = ops.backup_tasks(tmp_path)[1]
    assert row['reason'] == 'physical_capacity'
    assert row['activity_at_utc'] == ops.iso(NOW) and row['completed_bytes'] is None


def test_deferred_catalog_reports_physical_budget_without_refreshing_coverage(tmp_path):
    old = ops.iso(NOW-3600)
    save(tmp_path/'status.json', {'observed_at_utc': old, 'activity_at_utc': ops.iso(NOW),
        'combined_nas_coverage': {'contract': 'deduplicated_nas_file_coverage_v1',
            'available_bytes': 200, 'nas_covered_bytes': 100,
            'available_file_count': 2, 'nas_covered_file_count': 1},
        'catalog_refresh': {'contract': 'stockagent.backup_catalog_refresh.v1',
            'state': 'deferred_physical_capacity', 'coverage_recomputed': False,
            'source_free_bytes': 100, 'source_reserve_bytes': 200}})
    row = ops.backup_tasks(tmp_path)[0]
    assert row['reason'] == 'physical_capacity' and row['observed_at_utc'] == old
    assert row['activity_at_utc'] == ops.iso(NOW) and row['completed_bytes'] == 100
    public = view(row)['tasks'][0]
    assert public['metrics'] == {'source_free_bytes': 100, 'source_reserve_bytes': 200}
    assert public['progress_stale'] is True and public['eta']['completion_at_utc'] is None
    assert public['complete_evidence'] is False


def test_queued_placement_preserves_nas_coverage_clock_and_has_a_distinct_wait(tmp_path):
    old = ops.iso(NOW - 3600)
    save(tmp_path / 'status.json', {'observed_at_utc': old, 'activity_at_utc': ops.iso(NOW),
        'combined_nas_coverage': {'contract': 'deduplicated_nas_file_coverage_v1',
            'available_bytes': 200, 'nas_covered_bytes': 100,
            'available_file_count': 2, 'nas_covered_file_count': 1},
        'catalog_refresh': {'contract': 'stockagent.backup_catalog_refresh.v1',
            'state': 'deferred_transport_placement', 'coverage_recomputed': False}})
    row = ops.backup_tasks(tmp_path)[0]
    assert row['reason'] == 'transport_placement_priority' and row['observed_at_utc'] == old
    assert row['activity_at_utc'] == ops.iso(NOW) and row['completed_bytes'] == 100
    public = view(row)['tasks'][0]
    assert public['progress_stale'] is True and public['eta']['completion_at_utc'] is None
    assert public['complete_evidence'] is False
    assert '安全交接' in public['reason'] and '舊 D 副本回收另計' in public['reason']


def test_private_readiness_clock_projection_never_publishes_unknown_fields(tmp_path):
    old = ops.iso(NOW-3600)
    save(tmp_path/'private-status.json', {
        'contract': 'stockagent.private_cold_NAS_enrollment.v1',
        'state': 'private_backup_waiting_receiver_readiness', 'observed_at_utc': old,
        'activity_at_utc': ops.iso(NOW), 'available_bytes': 200, 'nas_covered_bytes': 100,
        'receiver_readiness': {'state': 'expired', 'observed_at_utc': old,
            'valid_until_utc': ops.iso(NOW-2700), 'checked_at_utc': ops.iso(NOW),
            'private_secret': 'must-never-appear'}})
    row = ops.backup_tasks(tmp_path)[1]
    public = view(row)['tasks'][0]
    lease = public['receiver_readiness']
    assert lease['observed_at_utc'] == old and lease['valid_until_utc'] == ops.iso(NOW-2700)
    assert lease['checked_at_utc'] == ops.iso(NOW) and lease['state'] == 'expired'
    assert public['observed_at_utc'] == old and public['progress_stale'] is True
    assert 'must-never-appear' not in json.dumps(public)


@pytest.mark.parametrize('finished', [False, True])
def test_transport_retirement_is_its_own_phase_and_never_WSL_reclamation(tmp_path, finished):
    save(tmp_path/'transport-cache-progress.json', {
        'contract': 'stockagent.transport_cache_retirement_progress.v1',
        'scope': 'fixed_accepted_transport_candidates', 'generation_sha256': 'a'*64,
        'state': 'completed' if finished else 'running', 'observed_at_utc': ops.iso(NOW),
        'completed_items': 4 if finished else 2, 'total_items': 4,
        'completed_bytes': 200 if finished else 100, 'total_bytes': 200,
        'all_candidate_retirements_verified': finished,
        'source_objects_deleted': 0, 'NAS_snapshots_deleted': 0,
        'logical_transport_bytes_not_allocated_WSL_reclamation': True})
    row = next(r for r in ops.backup_tasks(tmp_path) if r['kind'] == 'transport_retirement')
    assert row['complete_evidence'] is finished
    result = view(row)
    assert result['tasks'][0]['progress']['percent'] == (100 if finished else 50)
    assert result['summary']['penguin_reclaimed_allocated_bytes'] == 0


def test_missing_transport_byte_total_cannot_claim_reclamation_completed(tmp_path):
    save(tmp_path/'transport-cache-progress.json', {
        'contract': 'stockagent.transport_cache_retirement_progress.v1',
        'scope': 'fixed_accepted_transport_candidates', 'generation_sha256': 'a'*64,
        'state': 'completed', 'observed_at_utc': ops.iso(NOW), 'completed_items': 1, 'total_items': 1,
        'all_candidate_retirements_verified': True,
        'source_objects_deleted': 0, 'NAS_snapshots_deleted': 0,
        'logical_transport_bytes_not_allocated_WSL_reclamation': True})
    row = next(r for r in ops.backup_tasks(tmp_path) if r['kind'] == 'transport_retirement')
    assert not row['complete_evidence'] and row['state'] == 'unknown'


def test_old_transport_owner_without_progress_receipt_shows_unknown_instead_of_zero(tmp_path):
    row = next(r for r in ops.backup_tasks(tmp_path) if r['kind'] == 'transport_retirement')
    assert row['state'] == 'unknown' and row['completed_bytes'] is None
    assert not row['complete_evidence'] and row['observed_at_utc'] is None
    assert view(row)['tasks'][0]['eta']['completion_at_utc'] is None


@pytest.mark.parametrize('reason', ['retirement_source_changed', 'retirement_process_references',
                                   '/private/error=password'])
def test_retirement_blocker_is_projected_as_a_safe_reason_without_exception_text(tmp_path, reason):
    save(tmp_path/'transport-cache-progress.json', {
        'contract': 'stockagent.transport_cache_retirement_progress.v1',
        'scope': 'fixed_accepted_transport_candidates', 'generation_sha256': 'a'*64,
        'state': 'blocked', 'observed_at_utc': ops.iso(NOW),
        'completed_items': 0, 'total_items': 2, 'completed_bytes': 0, 'total_bytes': 200,
        'source_objects_deleted': 0, 'NAS_snapshots_deleted': 0,
        'logical_transport_bytes_not_allocated_WSL_reclamation': True,
        'blocked_items': 2, 'reason_code': reason, 'detail': '/private/error=password'})
    row = next(r for r in ops.backup_tasks(tmp_path) if r['kind'] == 'transport_retirement')
    actual = view(row)['tasks'][0]
    assert actual['reason_code'] == (reason if reason in ops.REASONS else None)
    assert actual['metrics']['blocked_items'] == 2
    assert '/private/' not in json.dumps(view(row)) and 'password' not in json.dumps(view(row))
    assert actual['eta']['completion_at_utc'] is None and not actual['complete_evidence']


def test_lake_transport_retry_is_distinct_from_envelope_gc_and_retains_real_retry_time(tmp_path):
    save(tmp_path/'transport-gc-status.json', {
        'contract': 'stockagent.lake_transport_gc_status.v1', 'state': 'waiting_transport_retry',
        'observed_at_utc': ops.iso(NOW), 'next_retry_at_epoch': NOW+600,
        'reason_code': 'retirement_retry', 'retry_wait_count': 2, 'ready_candidate_count': 0,
        'retirement': {'detail': '/private/original'}})
    row = ops.lake_transport_tasks(tmp_path)[0]
    actual = view(row)['tasks'][0]
    assert row['kind'] == 'lake_transport_retirement' and row['state'] == 'waiting'
    assert actual['next_attempt_at_utc'] == ops.iso(NOW+600)
    assert actual['reason_code'] == 'retirement_retry' and actual['metrics']['retry_jobs'] == 2
    assert actual['progress']['percent'] is None and not actual['complete_evidence']
    assert '/private/' not in json.dumps(view(row))
    save(tmp_path/'transport-gc-status.json', {'contract': 'unbound', 'state': 'retired'})
    assert ops.lake_transport_tasks(tmp_path) == []


def test_minute_collection_reads_gc_from_its_own_root_and_preserves_each_original_owner(monkeypatch, tmp_path):
    gc_root = tmp_path/'lakehouse'
    save(gc_root/'transport-gc-status.json', {
        'contract': 'stockagent.lake_transport_gc_status.v1', 'state': 'waiting_transport_retry',
        'observed_at_utc': ops.iso(NOW-600), 'next_retry_at_epoch': NOW+600})
    envelope = ops.task('transport_retirement', 'envelope', observed=NOW-1000, state='blocked')
    monkeypatch.setattr(ops, 'spool_tasks', lambda root: [])
    monkeypatch.setattr(ops, 'backup_tasks', lambda root, retry_path=None: [dict(envelope)])
    monkeypatch.setattr(ops, 'migration_tasks', lambda root, **_kwargs: [])
    monkeypatch.setattr(ops, 'retirement_tasks', lambda *args: [])
    monkeypatch.setattr(ops, 'receiver_task', lambda root, **_: ops.task('receiver', 'missing'))
    monkeypatch.setattr(ops, 'schedules', lambda: [
        {'id': 'transport_gc', 'owner_state': 'activating'},
        {'id': 'registered_backup', 'owner_state': 'inactive'},
        {'id': 'private_backup', 'owner_state': 'inactive'}])
    raw, _ = ops.collect(tmp_path, {'operations': {'transport_gc_state_root': str(gc_root),
        'migration_state_root': str(tmp_path/'different-migration-root')}}, {}, now=NOW)
    rows = {row['kind']: row for row in raw['tasks']}
    assert rows['transport_retirement']['owner_state'] == 'inactive'
    assert rows['lake_transport_retirement']['owner_state'] == 'activating'
    assert rows['lake_transport_retirement']['observed_at_utc'] == ops.iso(NOW-600)
    assert rows['lake_transport_retirement']['checked_at_utc'] == ops.iso(NOW)


def test_private_activity_never_refreshes_old_coverage(tmp_path):
    private = {"contract": "stockagent.private_cold_NAS_enrollment.v1", "catalog_identity_sha256": "fixed",
        "available_bytes": 1000, "nas_covered_bytes": 200, "observed_at_utc": ops.iso(NOW-1000)}
    save(tmp_path/"status.json", {"private_history_backup": private})
    save(tmp_path/"private-status.json", {"contract": private["contract"], "catalog_identity_sha256": "fixed",
        "available_bytes": 1000, "state": "private_original_owner_acquired", "observed_at_utc": ops.iso(NOW)})
    row = ops.backup_tasks(tmp_path)[1]
    assert row["observed_at_utc"] == ops.iso(NOW-1000) and row["activity_at_utc"] == ops.iso(NOW)
    assert view(row)["tasks"][0]["stale"] is True
    save(tmp_path/"private-status.json", {"contract": private["contract"], "catalog_identity_sha256": "new",
        "available_bytes": 2000, "observed_at_utc": ops.iso(NOW)})
    assert ops.backup_tasks(tmp_path)[1]["completed_bytes"] is None


def test_private_coverage_does_not_regress_when_next_activity_overwrites_status(tmp_path):
    contract = "stockagent.private_cold_NAS_enrollment.v1"
    save(tmp_path/"status.json", {"private_history_backup": {"contract": contract,
        "catalog_identity_sha256": "fixed", "available_bytes": 1000, "nas_covered_bytes": 200,
        "observed_at_utc": ops.iso(NOW-1000)}})
    save(tmp_path/"private-status.json", {"contract": contract, "catalog_identity_sha256": "fixed",
        "state": "private_original_owner_acquired", "observed_at_utc": ops.iso(NOW)})
    retained = {"contract": "stockagent.private_cold_NAS_coverage.v1", "catalog_identity_sha256": "fixed",
        "available_bytes": 1000, "nas_covered_bytes": 400, "observed_at_utc": ops.iso(NOW-60)}
    save(tmp_path/"private-coverage.json", retained)
    row = ops.backup_tasks(tmp_path)[1]
    assert row["completed_bytes"] == 400 and row["observed_at_utc"] == ops.iso(NOW-60)
    assert row["activity_at_utc"] == ops.iso(NOW) and not row["complete_evidence"]
    retained["catalog_identity_sha256"] = "other"
    save(tmp_path/"private-coverage.json", retained)
    assert ops.backup_tasks(tmp_path)[1]["completed_bytes"] == 200


def test_empty_lab_queue_does_not_mean_full_nas_acceptance(tmp_path):
    save(tmp_path/"pipeline-status.json", {"contract": "parallel_nas_backup_relay_status_v1",
        "observed_at_utc": ops.iso(NOW), "jobs": []})
    row = ops.receiver_task(tmp_path)
    assert row["state"] == "waiting" and row["complete_evidence"] is False


def test_lab_cycle_results_do_not_masquerade_as_running_workers(tmp_path):
    save(tmp_path/"pipeline-status.json", {"contract": "parallel_nas_backup_relay_status_v1",
        "observed_at_utc": ops.iso(NOW), "jobs": [{"state": "queued"}] * 17 + [{"state": "accepted"}] * 4})
    row = ops.receiver_task(tmp_path)
    projected = view(row)["tasks"][0]
    assert projected["state"] == "waiting" and projected["complete_evidence"] is False
    assert projected["metrics"]["queued_jobs"] == 17
    assert projected["metrics"]["last_cycle_accepted_jobs"] == 4
    assert "active_jobs" not in projected["metrics"]


def test_lab_owner_readiness_and_lock_diagnostic_keep_separate_clocks(tmp_path, monkeypatch):
    from scripts.backup_delivery_receipt import READY, READY_FIELDS, signed
    pairing = {'producer_device_id': 'producer', 'receiver_device_id': 'receiver', 'repository_id': 'repository'}
    ready = signed({**{key: None for key in READY_FIELDS if key != 'identity_sha256'},
                    'contract': READY, **pairing, 'observed_at_utc': ops.iso(NOW-1000)})
    schedule = signed({'contract': 'stockagent.lab203_owner_schedule_observation.v1',
        'observer_node_id': 'lab203', 'pairing': pairing, 'observed_at_utc': ops.iso(NOW),
        'owners': [{'role': 'backup', 'installed': True, 'enabled': True, 'timer_active': True,
                    'currently_executing': True, 'systemd_active_state': 'activating',
                    'systemd_sub_state': 'start-pre'}],
        'original_readiness_reference': {'source_state': 'waiting_original_owner_recheck',
            'original_receipt_identity_sha256': ready['identity_sha256']}})
    diagnostic = signed({'contract': 'lab203.original_restic_lock_diagnostic_handoff.v1',
        'pairing': pairing, 'observed_at_utc': ops.iso(NOW-600), 'is_batch_acceptance_ACK': False,
        'diagnosis': {'readiness_identity_sha256': ready['identity_sha256'],
                      'restic_reported_exclusive_lock': True}, 'private': 'do not publish'})
    monkeypatch.setattr(ops, 'RECEIVER_LOCK_DIAGNOSTIC', diagnostic['identity_sha256'])
    path = tmp_path / f"lab203-restic-exclusive-lock-diagnostic-v1-{diagnostic['identity_sha256']}.json"
    save(path, diagnostic)
    save(tmp_path / 'readiness.json', ready)
    save(tmp_path / 'lab203-owner-schedule-v1.json', schedule)

    row = ops.receiver_task(tmp_path, now=NOW)
    public = view(row)['tasks'][0]
    assert public['state'] == 'blocked' and not public['complete_evidence']
    assert public['reason_code'] == 'receiver_readiness_lock_diagnosis'
    assert public['observed_at_utc'] == ops.iso(NOW)
    assert public['diagnosis_at_utc'] == ops.iso(NOW-600)
    assert public['continuation']['automatic'] is True
    assert public['continuation']['owner_running'] is False  # start-pre is not backup work.
    assert 'do not publish' not in json.dumps(public, ensure_ascii=False)

    # Re-reading the same schedule cannot renew its clock or assert a live lock.
    assert not ops.receiver_owner_diagnostic(tmp_path, now=NOW+ops.STALE_SECONDS+1)
    diagnostic['diagnosis']['restic_reported_exclusive_lock'] = False  # Invalid identity.
    save(path, diagnostic)
    assert ops.receiver_task(tmp_path, now=NOW)['reason'] == 'receiver_readiness'
    save(path, signed({k: v for k, v in diagnostic.items() if k != 'identity_sha256'}))
    updated = signed({**{k: v for k, v in ready.items() if k != 'identity_sha256'},
                      'observed_at_utc': ops.iso(NOW+1)})
    save(tmp_path / 'readiness.json', updated)
    assert not ops.receiver_owner_diagnostic(tmp_path, now=NOW+1).get('waiting')


def test_retirement_requires_exact_enrollment_and_original_acceptance(tmp_path):
    config = {"state_root": "queue", "cohorts": [{"id": "workflow-round12-20261031", "inventory_sha256": "fixed",
        "receipt_directory": "receipts"}]}
    save(tmp_path/"config.json", config)
    accepted = {"state": "accepted", "acceptance": {"inventory_sha256": "fixed", "items": 1, "reclaimed_allocated_bytes": 4096}}
    save(tmp_path/"queue/status.json", {"cohorts": {"workflow-round12-20261031": accepted}})
    save(tmp_path/"receipts/progress.json", {"inventory_sha256": "fixed", "all_selected_retired": True,
        "reclaimed_allocated_bytes": 4096, "checked_at_epoch": NOW-2000})
    row = ops.retirement_tasks(tmp_path, tmp_path/"config.json")[0]
    assert row["complete_evidence"] is True
    assert view(row)["summary"]["penguin_reclaimed_allocated_bytes"] == 4096
    accepted["acceptance"]["inventory_sha256"] = "different"
    save(tmp_path/"queue/status.json", {"cohorts": {"workflow-round12-20261031": accepted}})
    assert ops.retirement_tasks(tmp_path, tmp_path/"config.json")[0]["complete_evidence"] is False


@pytest.mark.parametrize("state,reason", [("blocked_identity_or_proof", "retirement_identity"),
    ("needs_attention", "owner_retry_limit")])
def test_retirement_proof_failure_is_a_current_blocker_not_old_running_work(tmp_path, state, reason):
    save(tmp_path/"config.json", {"state_root": "queue", "cohorts": [{"id": "wave", "inventory_sha256": "fixed",
        "receipt_directory": "receipts"}]})
    save(tmp_path/"receipts/progress.json", {"inventory_sha256": "fixed"})
    save(tmp_path/"receipts/dataset/phase.json", {"state": "completed", "phase": "prune-verified-encoding-stage",
        "started_at_epoch": NOW-4000})
    save(tmp_path/"queue/status.json", {"observed_at_utc": ops.iso(NOW), "cohorts": {"wave": {"state": state}}})
    row = view(ops.retirement_tasks(tmp_path, tmp_path/"config.json")[0])["tasks"][0]
    assert row["state"] == "blocked" and not row["stale"]
    assert row["phase"] == "retirement-proof-reconciliation"
    assert row["reason"] == ops.REASONS[reason] and not row["complete_evidence"]


@pytest.mark.parametrize('state', ['waiting_capacity', 'waiting_preflight', 'ready', 'enrolled'])
def test_enrolled_preflight_without_execution_receipt_is_a_real_wait(tmp_path, state):
    import hashlib
    enrolled = {'id': 'workflow-round15-20261101', 'inventory_sha256': 'fixed',
        'receipt_directory': 'receipts'}
    save(tmp_path/'config.json', {'state_root': 'queue', 'cohorts': [enrolled]})
    queue_row = {**enrolled, 'state': state,
        'enrollment_sha256': hashlib.sha256(json.dumps(enrolled, sort_keys=True).encode()).hexdigest(),
        'source_summary': {'allocated_unique_file_bytes_frozen': 4096, 'files_frozen': 3}}
    save(tmp_path/'queue/status.json', {'contract': 'stockagent.frozen_retirement_queue.v1',
        'observed_at_utc': ops.iso(NOW), 'cohorts': {enrolled['id']: queue_row}})
    result = view(ops.retirement_tasks(tmp_path, tmp_path/'config.json')[0])
    row = result['tasks'][0]
    assert row['state'] == 'waiting' and not row['stale'] and not row['complete_evidence']
    assert row['phase'] == ('capacity-preflight' if state == 'waiting_capacity' else 'waiting_preflight')
    assert row['metrics']['planned_reclaim_allocated_bytes'] == 4096
    assert row['progress']['completed_bytes'] is None and row['progress']['completed_items'] is None
    assert row['eta']['completion_at_utc'] is None
    assert result['summary']['penguin_reclaimed_allocated_bytes'] == 0


@pytest.mark.parametrize('defect', ['enrollment', 'inventory', 'target', 'contract'])
def test_preflight_observation_must_match_current_enrollment(tmp_path, defect):
    import hashlib
    enrolled = {'id': 'wave', 'inventory_sha256': 'fixed', 'receipt_directory': 'receipts'}
    save(tmp_path/'config.json', {'state_root': 'queue', 'cohorts': [enrolled]})
    row = {**enrolled, 'state': 'waiting_capacity',
        'enrollment_sha256': hashlib.sha256(json.dumps(enrolled, sort_keys=True).encode()).hexdigest()}
    if defect == 'enrollment': row['enrollment_sha256'] = 'other'
    elif defect == 'inventory': row['inventory_sha256'] = 'other'
    elif defect == 'target': row['receipt_directory'] = 'other'
    queue = {'contract': 'other' if defect == 'contract' else 'stockagent.frozen_retirement_queue.v1',
        'observed_at_utc': ops.iso(NOW), 'cohorts': {'wave': row}}
    save(tmp_path/'queue/status.json', queue)
    projected = view(ops.retirement_tasks(tmp_path, tmp_path/'config.json')[0])['tasks'][0]
    assert projected['state'] == 'unknown' and projected['metrics'] == {}


def test_old_completed_audit_not_reused_during_new_recovery(tmp_path):
    save(tmp_path/"config.json", {"state_root": "queue", "cohorts": [{"id": "wave", "inventory_sha256": "fixed", "receipt_directory": "receipts"}]})
    save(tmp_path/"receipts/progress.json", {"inventory_sha256": "fixed"})
    save(tmp_path/"receipts/dataset/phase.json", {"state": "running", "phase": "independent-D-original-recovery-for-quarantine", "started_at_epoch": NOW})
    save(tmp_path/"receipts/dataset/quarantine-audit-progress.json", {"checked_at_epoch": NOW-60,
        "state": "verified", "completed_items": 10, "total_items": 10})
    save(tmp_path/"receipts/dataset/recovery-progress.json", {"checked_at_epoch": NOW+60,
        "stage": "verify-materialized-files", "completed_items": 1, "total_items": 10})
    row = ops.retirement_tasks(tmp_path, tmp_path/"config.json")[0]
    assert row["completed_items"] == 1 and not row["complete_evidence"]


@pytest.mark.parametrize('stage', ['routing_and_hashing', 'packing_changed_small_files'])
def test_retirement_publication_uses_same_phase_counters_as_catalog_publication(tmp_path, stage):
    save(tmp_path/'config.json', {'state_root': 'queue', 'cohorts': [{
        'id': 'wave', 'inventory_sha256': 'fixed', 'receipt_directory': 'receipts'}]})
    save(tmp_path/'receipts/progress.json', {'inventory_sha256': 'fixed'})
    save(tmp_path/'receipts/dataset/phase.json', {'state': 'running',
        'phase': 'publish-under-shared-owner', 'started_at_epoch': NOW-10})
    publication = {'contract': 'manual-retirement-publication-progress-v1', 'stage': stage,
        'observed_at_epoch': NOW, 'acceptance': False, 'files_completed': 38,
        'files_routed': 25393, 'files_total': 30074,
        'logical_bytes_processed': 463660689, 'logical_bytes_total': 1003317197}
    save(tmp_path/'receipts/dataset/publication-progress.json', publication)
    row = ops.retirement_tasks(tmp_path, tmp_path/'config.json')[0]
    assert row['completed_items'] == (25393 if stage == 'routing_and_hashing' else 38)
    if stage == 'routing_and_hashing':
        assert row['completed_bytes'] is None and row['total_bytes'] is None
    else:
        assert row['completed_bytes'] == 463660689 and row['total_bytes'] == 1003317197
    assert row['phase'] == stage and row['observed_at_utc'] == ops.iso(NOW)
    assert not row['complete_evidence']
    publication['observed_at_epoch'] = NOW-60
    save(tmp_path/'receipts/dataset/publication-progress.json', publication)
    row = ops.retirement_tasks(tmp_path, tmp_path/'config.json')[0]
    assert row['completed_items'] is None and row['completed_bytes'] is None


def stage_prune_work(tmp_path, **changes):
    save(tmp_path/"config.json", {"state_root": "queue", "cohorts": [{"id": "wave", "inventory_sha256": "fixed",
        "manifest_sha256": "cold-sha", "receipt_directory": "receipts"}]})
    save(tmp_path/"receipts/progress.json", {"inventory_sha256": "fixed"})
    save(tmp_path/"receipts/dataset/phase.json", {"state": "running", "phase": "apply-encoding-stage-prune",
        "started_at_epoch": NOW-60})
    save(tmp_path/"receipts/dataset/retirement.json", {"dataset": "dataset", "manifest_sha256": "cold-sha",
        "snapshot_id": "cold-snapshot", "deleted": True, "cold_primary_verified": True})
    observation = {"contract": "manual-stage-prune-progress-v1", "dataset": "dataset", "manifest_sha256": "cold-sha",
        "snapshot_id": "cold-snapshot", "acceptance_proof": False, "checked_at_epoch": NOW,
        "prune_step": "apply-verify-quarantine-archive", "stage": "scan-encoded-tree", "state": "running",
        "completed_items": 50, "total_items": 100, **changes}
    save(tmp_path/"receipts/dataset/stage-prune-progress.json", observation)
    return ops.retirement_tasks(tmp_path, tmp_path/"config.json")[0]


def test_stage_prune_counts_are_visible_without_claiming_retirement_acceptance(tmp_path):
    row = stage_prune_work(tmp_path)
    projected = view(row)["tasks"][0]
    assert projected["phase_label"] == "逐檔核對編碼暫存內容"
    assert projected["progress"]["percent"] == 50 and projected["state"] == "running"
    row = stage_prune_work(tmp_path, completed_items=100)
    row["eta"], _ = ops.estimate(row, {}, now=NOW)
    result = view(row)
    assert result["tasks"][0]["eta"]["state"] == "finalizing"
    assert not result["tasks"][0]["complete_evidence"]
    assert result["summary"]["penguin_reclaimed_allocated_bytes"] == 0


@pytest.mark.parametrize("changes", [
    {"manifest_sha256": "other-cold-version"}, {"snapshot_id": "other-snapshot"}, {"dataset": "other-dataset"},
    {"contract": "unbound-observation"}, {"acceptance_proof": True}, {"checked_at_epoch": NOW-120},
    {"prune_step": "unknown-step"}, {"prune_step": []}, {"prune_step": "plan-verify-archive"},
])
def test_stage_prune_rejects_foreign_or_old_observations(tmp_path, changes):
    row = stage_prune_work(tmp_path, **changes)
    assert row["completed_items"] is None and row["complete_evidence"] is False


def test_stage_prune_measurements_do_not_cross_substeps_or_item_scopes(tmp_path):
    row = stage_prune_work(tmp_path, prune_step="apply-reconstruct-cold")
    changed_step = stage_prune_work(tmp_path, prune_step="apply-reconstruct-expired-cold-proof")
    assert row["phase"] == changed_step["phase"]
    assert row["generation"] != changed_step["generation"]
    changed_scope = stage_prune_work(tmp_path, prune_step="apply-reconstruct-cold",
        item_scope="full-content-files", metadata_only=False)
    assert row["generation"] != changed_scope["generation"]
    failed = stage_prune_work(tmp_path, state="failed")
    assert view(failed)["tasks"][0]["eta"]["state"] == "blocked"


@pytest.mark.parametrize("phase", ["wait-for-retirement-owner", "wait-for-transport-convergence"])
def test_retirement_waiting_phase_is_not_displayed_as_active_hash_work(tmp_path, phase):
    save(tmp_path/"config.json", {"state_root": "queue", "cohorts": [{"id": "wave", "inventory_sha256": "fixed", "receipt_directory": "receipts"}]})
    save(tmp_path/"receipts/progress.json", {"inventory_sha256": "fixed"})
    save(tmp_path/"receipts/dataset/phase.json", {"state": "running", "phase": phase, "started_at_epoch": NOW})
    row = ops.retirement_tasks(tmp_path, tmp_path/"config.json")[0]
    assert row["state"] == "waiting" and row["phase"] == phase
    assert not row["complete_evidence"] and row["completed_bytes"] is None
    assert view(row)["tasks"][0]["phase_label"] == ops.PHASES[phase]


def test_migration_reads_bounded_real_progress_and_rejects_pointer_escape(tmp_path):
    operation = tmp_path/"operations"/("a"*20)
    save(tmp_path/"current.json", {"operation_directory": str(operation), "updated_at_utc": ops.iso(NOW)})
    save(operation/"progress.json", {"contract": "all_catalog_incremental_migration_v1", "source_count": 2,
        "padding": "x"*(ops.MAX_METADATA_BYTES+10), "datasets": {"one": {"state": "verified"},
        "two": {"state": "waiting_retry", "error": "absolute symlink is not snapshot-safe: /secret"}}})
    rows = ops.migration_tasks(tmp_path)
    assert rows[0]["completed_items"] == 1 and rows[0]["state"] == "blocked"
    assert rows[1]["reason"] == "source_link"
    save(tmp_path/"current.json", {"operation_directory": str(tmp_path/"outside")})
    assert ops.migration_tasks(tmp_path)[0]["state"] == "unknown"


def test_historical_source_stays_visible_after_E_preparation_requeues_it(tmp_path):
    op = tmp_path/'operations'/('a'*20)
    save(tmp_path/'current.json',{'operation_directory':str(op)})
    save(op/'progress.json',{'contract':'all_catalog_incremental_migration_v1','source_count':2,'datasets':{
        'finmind-free':{'domain':'host_private','state':'pending','attempt_id':'a'*32,'attempts':6,'retry_at_unix':0},
        'tej-research':{'domain':'host_private','state':'pending','attempts':0}}})
    rows = [r for r in ops.migration_tasks(tmp_path,now=NOW) if r['kind']=='migration_publication']
    assert {(r['subject'],r['phase']) for r in rows} == {
        ('finmind-free','source_preparation_queued'),('tej-research','source_publication_queued')}
    assert all(r['state']=='waiting' and not r['complete_evidence'] and r['completed_items'] is None for r in rows)


def test_current_refresh_keeps_the_exact_accepted_baseline_visible(tmp_path):
    from stockagent.data_sync import dataset_migration as migration
    op=tmp_path/'operations'/('a'*20)
    name='binance'
    old={'state':'migration_committed','domain':'shared','source':'data_binance','snapshot_id':'old',
         'manifest_sha256':'b'*64,'migration_commit_receipt':str(op/'migration-commits'/f'{name}.json')}
    proof={'contract':migration.MIGRATION_COMMIT_CONTRACT,'dataset':name,'snapshot_id':'old','manifest_sha256':'b'*64,
           'encoded_members_present_at_expected_size':True,'full_original_file_reconstruction_verified':False}
    save(Path(old['migration_commit_receipt']),proof)
    doc={'contract':migration.CONTRACT,'source_count':2,'datasets':{name:old,'finmind-free':{'state':'pending'}}}
    migration._arm_whole_root_refresh(op,doc,(NOW,name,'data_binance'),observed=NOW)
    save(op/'progress.json',doc)
    save(tmp_path/'current.json',{'operation_directory':str(op)})
    rows=ops.migration_tasks(tmp_path,now=NOW,continuous_migration=True)
    assert rows[0]['completed_items']==1 and rows[0]['metrics']['catalog_daily_refreshes']==1
    daily=next(t for t in rows if t.get('subject')==name)
    assert daily['state']=='waiting' and daily['phase']=='source_daily_refresh_queued' and not daily['complete_evidence']
    save(Path(old['migration_commit_receipt']),{**proof,'manifest_sha256':'d'*64})
    assert ops.migration_tasks(tmp_path,now=NOW,continuous_migration=True)[0]['completed_items']==0


@pytest.mark.parametrize(('stamp','worker_sha','expected'), [
    (NOW-2,'a'*64,'archive_reader_ready_retry'), (NOW-20,'a'*64,'archive_reader_rollout'),
    (NOW-2,'b'*64,'archive_reader_rollout')])
def test_reader_failure_rechecks_the_accepted_running_generation(tmp_path,monkeypatch,stamp,worker_sha,expected):
    from stockagent.data_sync import packed_object_placement as placement
    root=tmp_path/'dataset-versions'
    op=root/'operations'/('a'*20)
    save(root/'current.json',{'operation_directory':str(op)})
    save(root.parent/'worker-ready.json',{'state':'polling','code_identity_sha256':worker_sha})
    save(op/'progress.json',{'contract':'all_catalog_incremental_migration_v1','source_count':1,'datasets':{
        'finmind-free':{'state':'waiting_retry','domain':'host_private','started_at_utc':ops.iso(NOW-10),
            'error_type':'SnapshotError','error':'placed archive reader rollout is missing or changed'}}})
    monkeypatch.setattr(placement,'load_policy',lambda:{'state_root':str(tmp_path)})
    monkeypatch.setattr(placement,'require_reader_rollout',lambda _: {
        'verified_at_epoch':stamp,'loaded_worker_code_identity':'a'*64})
    row=next(r for r in ops.migration_tasks(root,now=NOW) if r['kind']=='migration_dependency')
    assert row['reason']==expected and not row['complete_evidence']
    assert row['state']==('waiting' if expected=='archive_reader_ready_retry' else 'blocked')


def test_interrupted_attempt_is_queued_only_with_its_own_recovery_receipt(tmp_path):
    op = tmp_path/'operations'/('a'*20)
    name, attempt = 'finlab-research', 'b'*32
    path = op/'interruptions'/name/('c'*32+'.json')
    old = {'state':'processing','attempt_id':attempt,'started_at_utc':ops.iso(NOW-50),
           'detected_at_utc':ops.iso(NOW-10),'reason':'previous_activity_released_exclusive_operation_owner'}
    save(tmp_path/'current.json',{'operation_directory':str(op)})
    row = {'domain':'host_private','state':'waiting_retry','attempt_id':attempt,'started_at_utc':old['started_at_utc'],
           'retry_at_unix':0,'last_interruption':{**old,'receipt':str(path)}}
    save(op/'progress.json',{'contract':'all_catalog_incremental_migration_v1','source_count':1,'datasets':{name:row}})
    def projected():
        return next(v for v in ops.migration_tasks(tmp_path,now=NOW) if v['kind']=='migration_dependency')
    assert projected()['state']=='blocked'
    save(path,{**old,'attempt_id':'d'*32,'source_retirement':False})
    assert projected()['state']=='blocked'
    save(path,{**old,'source_retirement':False})
    result = projected()
    assert (result['state'],result['reason'],result['complete_evidence'])==('waiting','source_interruption_requeued',False)
    assert result['next_attempt_at_utc'] is None


def test_source_sqlite_byte_progress_and_rate_are_scoped_to_one_file_and_pass(tmp_path):
    op = tmp_path/'operations'/('a'*20)
    name = 'finmind-free'
    save(tmp_path/'current.json',{'operation_directory':str(op)})
    save(op/'progress.json',{'contract':'all_catalog_incremental_migration_v1','source_count':1,
        'runtime_owner':{'active_dataset':name},'datasets':{name:{'state':'processing','attempt_id':'this-attempt'}}})
    def projected(identity, substage, done):
        save(op/'publication'/(name+'.json'),{'attempt_id':'this-attempt','stage':'publishing_sqlite_state',
            'sqlite_substage':substage,'sqlite_state_identity':identity,'completed_bytes':done,'total_bytes':4096,
            'observed_at_utc':ops.iso(NOW)})
        return next(v for v in ops.migration_tasks(tmp_path,now=NOW) if v['kind']=='migration_publication')
    base, encoding = projected('one','reading_base',2048), projected('one','encoding',1024)
    next_file = projected('two','encoding',100)
    assert (base['phase'],base['completed_bytes'],base['total_bytes'])==('source_sqlite_read_base',2048,4096)
    assert (encoding['phase'],encoding['completed_bytes'],encoding['total_bytes'])==('source_sqlite_encode',1024,4096)
    sha = projected('one','checking_sqlite_encoded_objects',1024)
    restored = projected('one','reconstructing_sqlite_blocks',256)
    assert sha['phase']=='checking_sqlite_encoded_objects' and sha['completed_bytes']==1024
    assert restored['phase']=='reconstructing_sqlite_blocks' and restored['completed_bytes']==256
    assert all(v['phase'] in ops.PHASES for v in (base,encoding,sha,restored))
    assert len({v['generation'] for v in (base,encoding,next_file,sha,restored)})==5
    assert all(not v['complete_evidence'] for v in (base,encoding,next_file))
    assert projected('two','encoding',4097)['completed_bytes'] is None


def test_armed_daily_publication_remains_visible_between_local_preparation_and_D_install(tmp_path):
    subject = 'local-taifex-public-history'
    operation = tmp_path/'operations'/('a'*20)
    save(tmp_path/'current.json', {'operation_directory': str(operation)})
    save(operation/'progress.json', {'contract': 'all_catalog_incremental_migration_v1', 'source_count': 1,
        'updated_at_utc': ops.iso(NOW), 'whole_root_refresh': {'resuming_armed_sources': [subject]},
        'datasets': {subject: {'state': 'pending', 'freshness_refresh': {'source_root':'data_taifex_public_history'}}}})
    row = next(row for row in ops.migration_tasks(tmp_path, now=NOW) if row.get('subject') == subject)
    assert row['kind'] == 'migration_publication' and row['state'] == 'waiting'
    assert row['reason'] == 'original_owner' and not row['complete_evidence']


@pytest.mark.parametrize(('error', 'error_type', 'expected'), [
    ('[Errno 5] Input/output error: /private/source', 'OSError', 'io_error'),
    ('[Errno 50] /private/source', 'OSError', None),
    ('[Errno 5] /private/source', 'OtherError', None),
])
def test_migration_reports_prior_io_error_separately_from_current_capacity(tmp_path, error, error_type, expected):
    operation = tmp_path / 'operations' / ('a' * 20)
    save(tmp_path / 'current.json', {'operation_directory': str(operation), 'updated_at_utc': ops.iso(NOW)})
    save(operation / 'progress.json', {'contract': 'all_catalog_incremental_migration_v1', 'source_count': 1,
        'datasets': {'tw-index-futures': {'state': 'waiting_retry', 'error': error, 'error_type': error_type,
            'capacity_wait': {'contract': 'source_publication_capacity_v1'}}}})
    row = ops.migration_tasks(tmp_path)[1]
    assert row['reason'] == 'physical_capacity' and row.get('previous_source_failure') == expected
    public = view(row)['tasks'][0]
    assert (public['previous_source_failure'] or {}).get('code') == expected
    assert '/private/source' not in json.dumps(public)


@pytest.mark.parametrize(('available', 'observed', 'minimum', 'expected'), [
    (101, NOW, 100, 'capacity_recheck_due'),
    (99, NOW, 100, 'physical_capacity'),
    (101, NOW-1000, 100, 'physical_capacity'),
    (101, NOW, None, 'physical_capacity'),
])
def test_old_source_capacity_failure_needs_a_fresh_matching_measurement_for_recheck(available, observed, minimum, expected):
    row = ops.task('migration_dependency', 'example', state='blocked', reason='physical_capacity')
    row.update(_capacity_recheck_minimum=minimum, _capacity_recheck_observed=NOW-100)
    ops._apply_source_capacity_recheck([row], {'state': 'measured', 'available_bytes': available,
                                               'observed_at_utc': ops.iso(observed)}, now=NOW)
    assert row['reason'] == expected
    assert row['state'] == ('waiting' if expected == 'capacity_recheck_due' else 'blocked')
    if expected == 'capacity_recheck_due':
        assert row['phase'] == 'source_capacity_recheck'
    assert '_capacity_recheck_minimum' not in row
    assert not row['complete_evidence']


def test_funded_source_retry_reports_the_original_workers_live_other_attempt(tmp_path, monkeypatch):
    operation = tmp_path/'operations'/('a'*20)
    save(tmp_path/'current.json', {'operation_directory': str(operation)})
    save(operation/'progress.json', {'contract': 'all_catalog_incremental_migration_v1',
        'source_count': 2, 'runtime_owner': {'active_dataset': 'finmind-free', 'active_attempt_id': 'live'},
        'datasets': {'finmind-free': {'state': 'processing', 'attempt_id': 'live'},
                     'local-bybit': {'state': 'waiting_retry', 'attempt_id': 'old', 'capacity_wait': {
                         'contract': 'source_publication_capacity_v2', 'available_bytes': 99,
                         'minimum_write_headroom_bytes': 100, 'pending_D_object_bytes': 20,
                         'observed_at_utc': ops.iso(NOW-100)}}}})
    monkeypatch.setattr(ops, '_process_identity_matches', lambda _owner: True)
    row = next(item for item in ops.migration_tasks(tmp_path, now=NOW) if item.get('subject')=='local-bybit')
    ops._apply_source_capacity_recheck([row], {'state':'measured', 'available_bytes':110,
                                               'observed_at_utc':ops.iso(NOW)}, now=NOW)
    assert row['state']=='waiting' and row['reason']=='capacity_recheck_source_busy'
    assert not row['complete_evidence'] and '_capacity_recheck_source_busy' not in row


@pytest.mark.parametrize('guest, physical, clock, expected', [
    (130, 120, NOW, 'workspace_capacity_recheck_due'),
    (99, 120, NOW, 'staging_capacity'),
    (130, 99, NOW, 'staging_capacity'),
    (130, 120, NOW - 500, 'staging_capacity'),
])
def test_finmind_e_capacity_recheck_keeps_original_index_failure(
        tmp_path, guest, physical, clock, expected):
    operation = tmp_path / 'operations' / ('a' * 20)
    save(tmp_path / 'current.json', {'operation_directory': str(operation)})
    save(operation / 'progress.json', {'contract': 'all_catalog_incremental_migration_v1',
        'updated_at_utc': ops.iso(NOW), 'source_count': 1, 'datasets': {'finmind-free': {
            'state': 'waiting_retry', 'volatile_metadata_limit_reached': True,
            'E_capacity_wait': {'available_bytes': 90, 'minimum_free_bytes': 90,
                'reserved_and_requested_growth_bytes': 10, 'observed_at_utc': ops.iso(NOW - 100),
                'workspace_phase': 'reading_source_census_checkpoint'}}}})
    row = next(row for row in ops.migration_tasks(tmp_path, now=NOW) if row.get('subject') == 'finmind-free')
    ops._apply_source_capacity_recheck([row], None, now=NOW,
        workspace={'state': 'measured', 'available_bytes': guest, 'observed_at_utc': ops.iso(NOW)},
        backing={'state': 'measured', 'available_bytes': physical, 'observed_at_utc': ops.iso(clock)})
    assert row['reason'] == expected
    assert row['state'] == ('blocked' if expected == 'staging_capacity' else 'waiting')
    public = view(row)['tasks'][0]
    assert public['previous_source_failure']['code'] == 'finmind_sqlite_memory_limit'
    if expected == 'staging_capacity':
        assert public['phase'] == 'reading_source_census_checkpoint'
    assert not public['complete_evidence']


def test_migration_user_deferred_recovery_is_waiting_not_verified(tmp_path):
    operation = tmp_path / 'operations' / ('a' * 20)
    save(tmp_path / 'current.json', {'operation_directory': str(operation), 'updated_at_utc': ops.iso(NOW)})
    save(operation / 'progress.json', {'contract': 'all_catalog_incremental_migration_v1', 'source_count': 2,
        'datasets': {'tw-index-futures': {'state': 'verified'},
                     'tw-futures': {'state': 'recovery_deferred_user_migration',
                                    'manifest_sha256': 'b' * 64}}})
    aggregate, deferred = ops.migration_tasks(tmp_path)
    assert aggregate['state'] == 'waiting' and aggregate['completed_items'] == 1
    assert aggregate['complete_evidence'] is False
    aggregate['checked_at_utc'] = ops.iso(NOW)
    public_aggregate = view(aggregate)['tasks'][0]
    assert public_aggregate['eta']['state'] == 'unknown'
    assert public_aggregate['eta']['reason'] == 'recovery_deferred_user_migration'
    assert public_aggregate['eta']['completion_at_utc'] is None
    assert deferred['state'] == 'waiting' and deferred['reason'] == 'recovery_deferred_user_migration'
    public = view(deferred)['tasks'][0]
    assert public['reason_code'] == 'recovery_deferred_user_migration'
    assert public['phase'] == 'recovery_deferred_user_migration'
    assert public['complete_evidence'] is False


def test_source_packaging_does_not_claim_independent_recovery_is_running(tmp_path):
    operation = tmp_path / 'operations' / ('a' * 20)
    save(tmp_path / 'current.json', {'operation_directory': str(operation), 'updated_at_utc': ops.iso(NOW)})
    value = {'contract': 'all_catalog_incremental_migration_v1', 'source_count': 3,
        'runtime_owner': {'active_dataset': 'openbb'},
        'datasets': {'verified': {'state': 'verified'}, 'openbb': {'state': 'processing'},
                     'deferred': {'state': 'recovery_deferred_user_migration'}}}
    save(operation / 'progress.json', value)
    aggregate = ops.migration_tasks(tmp_path)[0]
    assert aggregate['state'] == 'waiting'
    assert aggregate['phase'] == 'recovery_deferred_user_migration'
    assert aggregate['reason'] == 'recovery_deferred_user_migration'
    assert aggregate['completed_items'] == 1 and not aggregate['complete_evidence']
    value['datasets']['openbb']['state'] = 'recovery'
    save(operation / 'progress.json', value)
    aggregate = ops.migration_tasks(tmp_path)[0]
    assert aggregate['state'] == 'running' and aggregate['phase'] == 'dataset_reconstruction'


def test_unenrolled_staged_source_is_visible_and_does_not_claim_automatic_cutover():
    name = 'tw-futures-prepared-e-primary-20261104-v1'
    stage = ops.task('workspace_source_staging', name, state='completed', observed=NOW,
                     done_bytes=1000, total_bytes=1000, done_items=10, total_items=10, proof=True)
    stage['subject'] = 'tw-futures-prepared'
    row, = ops.unenrolled_source_handoff_tasks([{'name': name}], set(), [stage])
    assert row['state'] == 'blocked' and not row['complete_evidence']
    assert row['total_bytes'] is None and row['total_items'] is None
    assert row['completed_bytes'] is None
    assert not ops.unenrolled_source_handoff_tasks([{'name': name}], {name}, [stage])
    stage['complete_evidence'] = False
    assert not ops.unenrolled_source_handoff_tasks([{'name': name}], set(), [stage])
    row['checked_at_utc'] = ops.iso(NOW)
    result = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW),
        'tasks': [row], 'schedules': [{'id': 'workspace_source_handoff', 'registered': True,
            'mode': 'timer', 'timer_active': True, 'owner_running': False}]}, now=NOW)
    public, = result['tasks']
    assert public['reason_code'] == 'source_handoff_unenrolled'
    assert public['continuation']['automatic'] is False
    assert public['continuation']['next_check_at_utc'] is None
    assert public['next_observation_at_utc'] == ops.iso(NOW+60)


def test_unenrolled_source_reports_changed_root_without_claiming_child_completeness(tmp_path):
    from stockagent.data_sync.workspace_relocation import signature
    source = tmp_path/'source'
    source.mkdir()
    original = signature(source)
    assert ops.staged_source_root_changed(source, original) is False
    rebound = list(original)
    rebound[0] += 1  # WSL device renumbering alone is not a source change.
    assert ops.staged_source_root_changed(source, rebound) is False
    (source/'new-member').write_text('new')
    assert ops.staged_source_root_changed(source, original) is True
    assert ops.staged_source_root_changed(source, None) is None
    link = tmp_path/'alias'
    link.symlink_to(source, target_is_directory=True)
    assert ops.staged_source_root_changed(link, original) is None
    name = 'tw-minute-source-e-primary-20261104-v1'
    stage = ops.task('workspace_source_staging', name, state='completed', observed=NOW,
                     done_bytes=1000, total_bytes=1000, done_items=10, total_items=10, proof=True)
    stage.update(subject='tw-minute-source', _staged_source_root_changed=True)
    row, = ops.unenrolled_source_handoff_tasks([{'name': name}], set(), [stage])
    assert row['state'] == 'blocked' and row['reason'] == 'source_handoff_root_changed'
    row['checked_at_utc'] = ops.iso(NOW)
    result = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW),
        'tasks': [row], 'schedules': [{'id': 'workspace_source_handoff', 'registered': True,
          'mode': 'timer', 'timer_active': True, 'owner_running': False}]}, now=NOW)
    public, = result['tasks']
    assert public['reason_code'] == 'source_handoff_root_changed'
    assert public['continuation']['automatic'] is False


def test_older_minute_copy_stops_looking_like_a_second_blocked_handoff_only_after_new_enrollment():
    old, new = 'tw-minute-source-e-primary-20261104-v1', 'tw-minute-source-stream-e-20261108-v1'
    entry = {'name': old, 'source': 'data_tw_minute/shioaji_1m'}
    old_stage = ops.task('workspace_source_staging', old, state='completed', proof=True)
    old_stage.update(subject='tw-minute-source', _staged_source_root_changed=True)
    new_stage = ops.task('workspace_source_staging', new, state='completed', proof=True)
    new_stage['subject'] = 'tw-minute-source'
    assert ops.unenrolled_source_handoff_tasks([entry], set(), [old_stage, new_stage])
    assert ops.unenrolled_source_handoff_tasks([entry], {new}, [old_stage])
    assert not ops.unenrolled_source_handoff_tasks([entry], {new}, [old_stage, new_stage])


def test_options_new_copy_supersedes_only_the_old_handoff_candidate():
    old = 'tw-index-options-daily-e-primary-20261104-v1'
    new = 'tw-index-options-daily-stream-e-20261108-v1'
    entries = [{'name': old, 'source': 'data_tw_index_options_daily'},
               {'name': new, 'source': 'data_tw_index_options_daily'}]
    rows = []
    for name in (old, new):
        stage = ops.task('workspace_source_staging', name, state='completed', observed=NOW, proof=True)
        stage['subject'] = 'tw-index-options-daily'
        if name == old:
            stage['_staged_source_root_changed'] = True
        rows.append(stage)
    result = ops.unenrolled_source_handoff_tasks(entries, set(), rows)
    assert len(result) == 1 and result[0]['reason'] == 'source_handoff_unenrolled'
    assert result[0]['id'] == ops.key(('workspace_source_handoff', new))
    rows[1]['_staged_source_root_changed'] = True
    result = ops.unenrolled_source_handoff_tasks(entries, set(), rows)
    assert len(result) == 1 and result[0]['reason'] == 'source_handoff_root_changed'


def test_offline_stream_observation_counts_bound_inflight_inodes_only(tmp_path):
    evidence, destination = tmp_path/'evidence', tmp_path/'destination'
    evidence.mkdir(); destination.mkdir()
    partial_name = '.source-stream-'+'a'*24+'.partial'
    final_temp = '.source-stream-'+'b'*24+'.partial'
    partial = destination/partial_name; partial.write_bytes(b'abc')
    final = destination/'complete'; final.write_bytes(b'defg')
    with sqlite3.connect(evidence/'files.sqlite') as db:
        db.execute('CREATE TABLE files(path TEXT, bytes INTEGER, state TEXT)')
        db.execute('CREATE TABLE stream_files(path TEXT, temp_name TEXT, device INTEGER, inode INTEGER, state TEXT)')
        for path, length, temporary, file in [('part', 10, partial_name, partial),
                                               ('complete', 4, final_temp, final)]:
            info = file.stat()
            db.execute('INSERT INTO files VALUES (?,?,?)', (path, length, 'pending'))
            db.execute('INSERT INTO stream_files VALUES (?,?,?,?,?)',
                       (path, temporary, info.st_dev, info.st_ino, 'copying'))
    assert ops.offline_stream_inflight_bytes(evidence, destination) == 7
    final.unlink()
    assert ops.offline_stream_inflight_bytes(evidence, destination) is None
    with sqlite3.connect(evidence/'files.sqlite') as db:
        db.execute("UPDATE stream_files SET path='../outside' WHERE path='part'")
        db.execute("UPDATE files SET path='../outside' WHERE path='part'")
    assert ops.offline_stream_inflight_bytes(evidence, destination) is None


def test_vast_sealed_copy_status_separates_copy_from_handoff(tmp_path):
    from scripts.run_dedup_candidate_queue import process_identity
    status = tmp_path/'migration/vast-pre-stop-sealed-e-v1/status.json'
    value = {'contract': 'stockagent.vast_sealed_e_handoff.v1', 'state': 'copying',
             'observed_at_epoch': NOW, 'owner_identity': process_identity(),
             'source_deleted': False, 'destination_readback': False, 'mount_handoff_completed': False,
             'progress': {'files_completed': 1, 'files_total': 2, 'bytes_completed': 10, 'bytes_total': 30}}
    save(status, value)
    row, = ops.vast_sealed_e_handoff_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == 'running' and row['phase'] == 'vast_sealed_copy'
    assert (row['completed_bytes'], row['total_bytes']) == (10, 30)
    value.update(state='copied_waiting_handoff', files_completed=2, bytes_completed=30)
    save(status, value)
    row, = ops.vast_sealed_e_handoff_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == 'waiting' and row['reason'] == 'vast_sealed_handoff_pending'
    assert not row['complete_evidence']
    public = view(row)['tasks'][0]
    assert public['reason_code'] == 'vast_sealed_handoff_pending'
    assert public['progress']['percent'] == 100
    value.update(state='copying', owner_identity={'pid': 999999999, 'start_ticks': 1, 'boot_id': 'old'})
    save(status, value)
    row, = ops.vast_sealed_e_handoff_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == 'blocked' and row['reason'] == 'vast_sealed_copy_retry'
    value.update(state='completed', source_deleted=True, mount_handoff_completed=True)
    save(status, value)
    row, = ops.vast_sealed_e_handoff_tasks(tmp_path, workspace_checked=True)
    assert row['state'] == 'completed' and row['complete_evidence']
    assert row['phase'] == 'vast_sealed_completed'


def test_interrupted_native_read_displays_the_matching_attempt_and_actual_queue(tmp_path, monkeypatch):
    operation = tmp_path/'operations'/('a'*20)
    dataset, attempt = 'finmind-free', 'd'*32
    save(tmp_path/'current.json', {'operation_directory':str(operation),'updated_at_utc':ops.iso(NOW)})
    save(operation/'progress.json', {'contract':'all_catalog_incremental_migration_v1','source_count':2,
        'runtime_owner':{'active_dataset':'another-source','active_attempt_id':'running'},
        'datasets':{'another-source':{'state':'processing','attempt_id':'running'},
            dataset:{'state':'waiting_retry','attempt_id':attempt,'retry_at_unix':NOW-60,'error_type':'SnapshotError',
                     'error':'Native batch failed (startup-eof, output_bytes=0); no metadata sent'}}})
    monkeypatch.setattr(ops,'_process_identity_matches',lambda _:True)
    for identity in (attempt, 'e'*32):
        save(operation/'publication'/(dataset+'.json'), {'dataset':dataset,'attempt_id':identity,
            'stage':'packing_changed_loose_files','files_completed':12,'files_total':33,
            'logical_bytes_processed':44,'acceptance':False})
        row = next(r for r in ops.migration_tasks(tmp_path, now=NOW) if r.get('subject')==dataset)
        result, = view(row)['tasks']
        if identity == attempt:
            assert result['state']=='waiting' and result['reason_code']=='source_catalog_turn_in_progress'
            assert result['previous_source_failure']['code']=='native_read_interrupted'
            assert result['metrics']['previous_attempt_files']==12 and result['metrics']['previous_attempt_total']==33
            assert result['metrics']['previous_attempt_bytes']==44 and result['next_attempt_at_utc'] is None
        else:
            assert 'previous_attempt_files' not in result['metrics']


def test_failed_sponsor_pack_shows_only_matching_attempt_work(tmp_path,monkeypatch):
    operation = tmp_path/'operations'/('a'*20)
    dataset,attempt = 'finmind-free','d'*32
    save(tmp_path/'current.json',{'operation_directory':str(operation),'updated_at_utc':ops.iso(NOW)})
    save(operation/'progress.json',{'contract':'all_catalog_incremental_migration_v1','source_count':2,
        'runtime_owner':{'active_dataset':'another-source','active_attempt_id':'running'},
        'datasets':{'another-source':{'state':'processing','attempt_id':'running'},
            dataset:{'state':'waiting_retry','attempt_id':attempt,'retry_at_unix':NOW-60,
            'error':'source file changed while packing: /private/data_finmind/sponsor/parquet/test/history.parquet.manifest.json'}}})
    monkeypatch.setattr(ops,'_process_identity_matches',lambda _:True)
    save(operation/'publication'/(dataset+'.json'),{'attempt_id':attempt,'dataset':dataset,'files_routed':40,'new_objects':3})
    phases = {'contract':'stockagent.catalog_publication_phases.v1','dataset':dataset,
              'phases':{'packing_changed_small_files':{'first_observed_at_utc':ops.iso(NOW-80)},
                        'packing_changed_loose_files':{'first_observed_at_utc':ops.iso(NOW-100)}}}
    for identity in ('b'*32,attempt):
        save(operation/'publication'/(dataset+'.phases.json'),{**phases,'attempt_id':identity})
        row = next(r for r in ops.migration_tasks(tmp_path,now=NOW) if r.get('subject')==dataset)
        assert row['reason']=='source_catalog_turn_in_progress' and row['observed_at_utc']==ops.iso(NOW)
        result,=view(row)['tasks']
        assert result['previous_source_failure']['code']=='finmind_sponsor_manifest_advanced'
        assert result['state']=='waiting' and result['next_attempt_at_utc'] is None
        assert '/private' not in json.dumps(result) and not result['complete_evidence']
        if identity==attempt:
            assert result['metrics']['previous_packing_started_epoch']==int(NOW-100)
            assert result['metrics']['previous_routed_files']==40 and result['metrics']['previous_sealed_objects']==3
        else:
            assert 'previous_packing_started_epoch' not in result['metrics']


def test_migration_public_view_rejects_malformed_prior_error_value():
    row = ops.task('migration_dependency', 'tw-index-futures', state='blocked',
                   phase='source_dependency', observed=ops.iso(NOW), reason='physical_capacity')
    row['previous_source_failure'] = ['/private/source']
    public = view(row)['tasks'][0]
    assert public['previous_source_failure'] is None
    assert '/private/source' not in json.dumps(public)


@pytest.mark.parametrize(('error', 'expected'), [
    ('source file changed while packing: /private/source', 'source_changed'),
    ('E workspace is not its enrolled shared ext4 mount', 'source_workspace_mount'),
])
def test_migration_wait_reports_prior_change_without_exposing_source_path(tmp_path, error, expected):
    operation = tmp_path / 'operations' / ('a' * 20)
    save(tmp_path / 'current.json', {'operation_directory': str(operation), 'updated_at_utc': ops.iso(NOW)})
    save(operation / 'progress.json', {'contract': 'all_catalog_incremental_migration_v1', 'source_count': 1,
        'datasets': {'local-tw-index-derivatives-ticks': {'state': 'waiting_retry', 'error': error}}})
    row = ops.migration_tasks(tmp_path)[1]
    assert row['reason'] == expected and row['subject'] == 'local-tw-index-derivatives-ticks'
    public, = view(row)['tasks']
    assert public['reason_code'] == expected and '/private/source' not in json.dumps(public)


def test_catalog_export_observation_keeps_failure_and_live_attempt_separate(tmp_path):
    path = tmp_path / 'catalog-observation.json'
    receipt = {'contract': 'stockagent.catalog_export_observation.v1', 'read_only': True,
        'observed_at_utc': ops.iso(NOW), 'phase': 'exporting', 'snapshot_id': 1061, 'workflow_run_id': 'run-1',
        'activity': {'id': '30', 'state': 'started', 'attempt': 32,
                     'failure': 'native_command_rejected', 'failure_at_utc': ops.iso(NOW - 120),
                     'started_at_utc': ops.iso(NOW - 60), 'detail': '/private/path'}}
    save(path, receipt)
    row, = ops.catalog_export_tasks(path)
    assert row['state'] == 'running' and not row['complete_evidence']
    public = view(row)
    item, = public['tasks']
    assert item['metrics']['attempt_number'] == 32
    assert item['previous_source_failure']['code'] == 'native_command_rejected'
    assert ops.timestamp(item['failure_observed_at_utc']) == NOW - 120
    assert item['eta']['completion_at_utc'] is None and '/private/path' not in json.dumps(public)
    assert any(entry['id'] == item['id'] + '-previous-failure' for entry in public['attention'])
    progress_path = tmp_path / 'catalog-progress.json'
    progress = {'contract': 'stockagent.catalog_export_progress.v1', 'workflow_run_id': 'run-1',
        'snapshot_id': 1061, 'activity_id': '30', 'attempt': 32, 'observed_at_utc': ops.iso(NOW - 5),
        'phase': 'catalog_copy', 'completed_items': 40, 'total_items': 100}
    save(progress_path, progress)
    bound, = ops.catalog_export_tasks(path, progress_path)
    assert bound['phase'] == 'catalog_copy' and bound['completed_items'] == 40
    assert ops.timestamp(bound['observed_at_utc']) == NOW - 5
    for key, mismatch in (('workflow_run_id', 'run-2'), ('snapshot_id', 1062), ('activity_id', '31'), ('attempt', 31)):
        changed = {**progress, key: mismatch}
        save(progress_path, changed)
        unbound, = ops.catalog_export_tasks(path, progress_path)
        assert unbound['phase'] == 'catalog_export' and unbound['completed_items'] is None
    receipt['activity'] = None
    save(path, receipt)
    assert ops.catalog_export_tasks(path) == []  # No pending job is not acceptance.


@pytest.mark.parametrize('nodes,accepted,retained_only', [
    ({'local': 3}, True, False),  # Remote startup failed; exact local fallback finished.
    ({'vast': 3}, True, False),
    ({'local': 1, 'vast': 2}, True, False),
    ({'retained': 3}, True, True),
    ({'local': 1, 'retained': 2}, True, False),
    ({}, False, False),
    ({'local': 2}, False, False),
    ({'local': 3, 'vast': 1}, False, False),
    ({'other': 3}, False, False),
    ({'local': 3, 'vast': None}, False, False),
    ({'local': True, 'vast': 2}, False, False),
    ({'local': '3'}, False, False),
    ({'local': 3.0}, False, False),
    ({'local': -1, 'vast': 4}, False, False),
])
@pytest.mark.parametrize('full_reconstruction,manifest', [(True, 'fixed'), (False, 'fixed'), (True, 'other')])
def test_cooperative_projection_requires_complete_fixed_recovery_and_closed_lane_counts(
        tmp_path, nodes, accepted, retained_only, full_reconstruction, manifest):
    operation = tmp_path/'operations'/('a'*20)
    save(tmp_path/'current.json', {'operation_directory': str(operation)})
    save(operation/'progress.json', {'contract': 'all_catalog_incremental_migration_v1',
        'source_count': 1, 'datasets': {'local-tw-futures': {
            'state': 'verified', 'manifest_sha256': 'fixed', 'verified_at_utc': ops.iso(NOW)}}})
    save(operation/'recovery/local-tw-futures.json', {
        'full_original_file_reconstruction_verified': full_reconstruction,
        'manifest_sha256': manifest,
        'pack_reconstruction_execution': {'contract': 'exact_pack_reconstruction_lanes_v1',
            'jobs': 3, 'nodes': nodes, 'remote_initialization_failure': 'TimeoutError'}})
    row = ops.migration_tasks(tmp_path)[1]
    proof = accepted and full_reconstruction and manifest == 'fixed'
    assert row['state'] == ('completed' if proof else 'unknown')
    assert row['complete_evidence'] is proof
    assert row['completed_items'] == (3 if proof else None)
    assert row['kind'] == ('retained_verification' if retained_only else 'cooperative')
    assert row['metrics']['vast_packs'] == nodes.get('vast', 0) or not accepted
    assert 'TimeoutError' not in json.dumps(view(row))


@pytest.mark.parametrize(('error_type', 'message', 'reason'), [
    ('SourceCoordinationLockTimeout', 'timed out on private lock', 'source_coordination_previous'),
    ('SnapshotError', 'native E workspace operation failed: private details', 'source_native_bridge_previous'),
    ('SnapshotError', 'cannot resolve exact packed pin: private path', 'source_exact_pin_missing'),
    ('SnapshotError', 'published mutable source changed during capture: private path', 'source_changed'),
])
def test_migration_dependency_explains_previous_failure_without_exposing_paths(tmp_path, error_type, message, reason):
    operation = tmp_path/'operations'/('a'*20)
    save(tmp_path/'current.json', {'operation_directory': str(operation), 'updated_at_utc': ops.iso(NOW)})
    save(operation/'progress.json', {'contract': 'all_catalog_incremental_migration_v1', 'source_count': 1,
        'datasets': {'local-openbb': {'state': 'waiting_retry', 'attempts': 1,
                                      'error_type': error_type, 'error': message}}})
    row = next(row for row in ops.migration_tasks(tmp_path) if row['kind'] == 'migration_dependency')
    assert row['reason'] == reason
    public = view(row)['tasks'][0]
    assert public['reason_code'] == reason and 'private' not in json.dumps(public)


def test_fred_repaired_pin_waits_for_retry_only_when_bound_to_failed_attempt(tmp_path):
    state, repo, workspace = tmp_path/'state', tmp_path/'repo', tmp_path/'workspace'
    operation = state/'operations'/('a'*20)
    snapshot, digest = 'fred-original', 'a'*64
    save(state/'current.json', {'operation_directory': str(operation)})
    save(operation/'progress.json', {'contract': 'all_catalog_incremental_migration_v1', 'source_count': 1,
        'datasets': {'fred-crypto-macro': {'state': 'waiting_retry', 'started_at_utc': ops.iso(NOW-20),
            'error': 'cannot resolve exact packed pin: /private/'+snapshot+'.json'}}})
    marker = repo/'data_fred_crypto_macro/state/retained-raw.json'
    binding = {'contract': 'bounded_raw_history_v1', 'dataset': 'fred-crypto-macro',
               'manifest_sha256': digest, 'snapshot_id': snapshot}
    save(marker, binding)
    repair_path = workspace/'migration/fred-exact-pin-recovery-v1/status.json'
    repair = {'contract': 'stockagent.fred_exact_pin_recovery.v1', 'dataset': 'fred-crypto-macro',
        'state': 'exact_pin_restored', 'original_manifest_sha256': digest, 'original_snapshot_id': snapshot,
        'expected_objects': 65, 'installed_objects': 65, 'exact_pin_resolved': True,
        'current_head_changed': False, 'source_deleted': False, 'observed_at_epoch': NOW-10}
    save(repair_path, repair)
    def dependency():
        return next(row for row in ops.migration_tasks(state, repo=repo, recovery_workspace=workspace, now=NOW)
                    if row['kind'] == 'migration_dependency')
    assert dependency()['state'] == 'waiting'
    assert dependency()['reason'] == 'source_exact_pin_repaired_retry'
    binding['manifest_sha256'] = 'b'*64
    save(marker, binding)
    assert dependency()['reason'] == 'source_exact_pin_missing'
    binding['manifest_sha256'] = digest
    save(marker, binding)
    repair['observed_at_epoch'] = NOW-30
    save(repair_path, repair)
    assert dependency()['reason'] == 'source_exact_pin_missing'


def test_refresh_eta_yields_at_actual_trading_priority_boundary(tmp_path, monkeypatch):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from scripts import check_outside_tw_opening_resource_window as gate
    tz = ZoneInfo('Asia/Taipei')
    monkeypatch.setattr(gate, 'evaluate', lambda day, **_: {'protected': day.weekday() < 5})
    saturday = datetime(2026, 11, 7, 12, 0, tzinfo=tz).timestamp()
    monday = datetime(2026, 11, 9, 6, 20, tzinfo=tz).timestamp()
    assert ops.next_refresh_priority_boundary(saturday, tmp_path) == monday
    def row(finish, guarded=True):
        return {'_whole_root_refresh_yields': guarded, 'eta': {'state': 'estimated',
            'completion_at_utc': ops.iso(finish), 'remaining_seconds': 100,
            'fastest_seconds': 80, 'slowest_seconds': 120, 'rate_per_second': 2}}
    before = row(monday-1)
    ops.apply_refresh_priority_boundary(before, now=saturday, repo=tmp_path)
    assert before['eta']['state'] == 'estimated'
    crossing = row(monday+1)
    ops.apply_refresh_priority_boundary(crossing, now=saturday, repo=tmp_path)
    assert crossing['eta']['state'] == 'unknown'
    assert crossing['eta']['reason'] == 'refresh_priority_boundary'
    assert crossing['eta']['completion_at_utc'] is None
    unguarded = row(monday+1, guarded=False)
    ops.apply_refresh_priority_boundary(unguarded, now=saturday, repo=tmp_path)
    assert unguarded['eta']['state'] == 'estimated'


def test_pending_futures_dependency_explains_wait_without_inventing_a_failure(tmp_path):
    operation = tmp_path / 'operations' / ('a' * 20)
    save(tmp_path / 'current.json', {'operation_directory': str(operation), 'updated_at_utc': ops.iso(NOW)})
    save(operation / 'progress.json', {'contract': 'all_catalog_incremental_migration_v1', 'source_count': 2,
        'datasets': {'local-tw-index-futures': {'state': 'waiting_retry', 'error': 'private error'},
                     'local-tw-futures': {'state': 'waiting_retry', 'attempts': 0,
                         'dependency_wait': {'dataset': 'local-tw-index-futures', 'state': 'waiting_retry'}}}})
    rows = ops.migration_tasks(tmp_path)
    dependent = next(row for row in rows if row.get('subject') == 'local-tw-futures')
    assert dependent['reason'] == 'source_predecessor' and dependent['state'] == 'blocked'
    assert 'error' not in dependent and 'dependency_wait' not in dependent


def test_daily_refresh_wait_reports_trading_gate_and_keeps_original_failure(tmp_path, monkeypatch):
    operation = tmp_path/'operations'/('a'*20)
    save(tmp_path/'current.json', {'operation_directory': str(operation)})
    save(operation/'progress.json', {'contract': 'all_catalog_incremental_migration_v1', 'source_count': 1,
        'whole_root_refresh': {'contract': 'stockagent.whole_root_refresh_queue.v1', 'window_allowed': False},
        'datasets': {'local-openbb': {'state': 'waiting_retry', 'error_type': 'FileNotFoundError',
            'error': "missing /private/manifests/local-openbb-state-abcdefabcdef/fixed.json",
            'freshness_refresh': {'contract': 'stockagent.whole_root_refresh.v1'},
            'retry_at_unix': NOW-100}}})
    monkeypatch.setattr(ops, '_storage_priority_window_end', lambda _: NOW+100)
    def row():
        return next(r for r in ops.migration_tasks(tmp_path, now=NOW) if r['kind'] == 'migration_dependency')
    deferred = row()
    assert deferred['state'] == 'waiting' and deferred['phase'] == 'source_refresh_trading_wait'
    assert deferred['reason'] == 'source_sqlite_binding_previous'
    assert deferred['next_attempt_at_utc'] == ops.iso(NOW+100)
    eta, _ = ops.estimate(deferred, {}, now=NOW)
    assert eta['reason'] == 'tw_day_trade_priority_window' and eta['completion_at_utc'] is None
    monkeypatch.setattr(ops, '_storage_priority_window_end', lambda _: None)
    assert row()['state'] == 'blocked' and row()['reason'] == 'source_sqlite_binding_previous'


def test_repaired_sqlite_reference_is_waiting_only_for_its_unchanged_attempt_and_preparation(tmp_path):
    operation = tmp_path/'operations'/('a'*20)
    save(tmp_path/'current.json', {'operation_directory': str(operation)})
    repair = {'contract': 'stockagent.migration_dependency_reference_repair.v1', 'dataset': 'local-openbb',
        'attempt_id': 'a'*32, 'state': 'references_reconciled', 'source_publication_complete': False,
        'source_payload_read': False, 'original_failure_preserved': True,
        'fixed_bindings': {'local-openbb-state-abcdefabcdef': 'b'*64}}
    data = {'state': 'waiting_retry', 'attempt_id': 'a'*32, 'dependency_reference_repair': repair,
        'error_type': 'FileNotFoundError', 'error': '/private/manifests/local-openbb-state-x/old.json'}
    progress = {'contract': 'all_catalog_incremental_migration_v1', 'source_count': 1,
                'datasets': {'local-openbb': data}}
    save(operation/'progress.json', progress)
    prep_path = operation/'preparations/local-openbb.json'
    prep = {'contract': progress['contract'], 'dataset': 'local-openbb', 'sqlite_states': [
        {'dataset': 'local-openbb-state-abcdefabcdef', 'manifest_sha256': 'b'*64}]}
    save(prep_path, prep)
    def row():
        return next(r for r in ops.migration_tasks(tmp_path, now=NOW) if r['kind'] == 'migration_dependency')
    assert row()['state'] == 'waiting' and row()['reason'] == 'source_dependencies_repaired_retry'
    data['attempt_id'] = 'c'*32
    save(operation/'progress.json', progress)
    assert row()['state'] == 'blocked'
    data['attempt_id'] = 'a'*32
    save(operation/'progress.json', progress)
    prep['sqlite_states'][0]['manifest_sha256'] = 'c'*64
    save(prep_path, prep)
    assert row()['state'] == 'blocked'


def test_publication_owner_busy_is_a_retry_not_a_permanent_block(tmp_path):
    operation = tmp_path/'operations'/('a'*20)
    save(tmp_path/'current.json', {'operation_directory': str(operation)})
    save(operation/'progress.json', {'contract': 'all_catalog_incremental_migration_v1', 'source_count': 1,
        'datasets': {'tw-minute-train': {'state': 'waiting_retry', 'attempt_id': 'current',
            'error_type': 'PackedPublicationBusy', 'error': 'publication owner busy: private-lock-name',
            'retry_at_unix': NOW-10}}})
    row = next(row for row in ops.migration_tasks(tmp_path) if row['kind'] == 'migration_dependency')
    assert row['state'] == 'waiting' and row['reason'] == 'source_publication_owner_busy'
    assert row['next_attempt_at_utc'] == ops.iso(NOW-10)
    assert 'private-lock-name' not in json.dumps(view(row))


def test_waiting_for_lease_registry_is_not_capacity_exhaustion(tmp_path, monkeypatch):
    operation = tmp_path / 'operations' / ('a' * 20)
    save(tmp_path / 'current.json', {'operation_directory': str(operation)})
    save(operation / 'progress.json', {'contract': 'all_catalog_incremental_migration_v1', 'source_count': 1,
        'runtime_owner': {'active_dataset': 'finmind-free', 'active_attempt_id': 'current'},
        'datasets': {'finmind-free': {'state': 'processing', 'attempt_id': 'current'}}})
    save(operation / 'publication/finmind-free.json', {'attempt_id': 'current', 'stage': 'waiting_E_reservation_lock',
        'observed_at_utc': ops.iso(NOW), 'files_total': 10, 'files_completed': 7, 'batch_E_growth_bytes': 17})
    monkeypatch.setattr(ops, '_process_identity_matches', lambda _: True)
    row = next(row for row in ops.migration_tasks(tmp_path, now=NOW) if row['kind'] == 'migration_publication')
    assert row['state'] == 'waiting' and row['reason'] == 'workspace_reservation_busy'
    assert row['completed_items'] is None
    assert row['metrics']['source_batch_E_growth_bytes'] == 17
    assert row['metrics'].get('source_E_required_bytes') is None


def test_live_source_progress_with_old_heartbeat_keeps_routed_and_sha_counts_and_suppresses_eta(tmp_path, monkeypatch):
    operation = tmp_path / 'operations' / ('a' * 20)
    save(tmp_path / 'current.json', {'operation_directory': str(operation)})
    save(operation / 'progress.json', {'contract': 'all_catalog_incremental_migration_v1', 'source_count': 1,
        'runtime_owner': {'active_dataset': 'finmind-free', 'active_attempt_id': 'current'},
        'datasets': {'finmind-free': {'state': 'processing', 'attempt_id': 'current'}}})
    save(operation / 'publication/finmind-free.json', {'attempt_id': 'current', 'stage': 'routing_and_hashing',
        'observed_at_utc': ops.iso(NOW-ops.STALE_SECONDS-1), 'files_total': 3, 'files_routed': 3,
        'files_completed': 1, 'files_hashed': 1})
    monkeypatch.setattr(ops, '_process_identity_matches', lambda _: True)
    row = next(row for row in ops.migration_tasks(tmp_path, now=NOW) if row['kind'] == 'migration_publication')
    assert row['state'] == 'waiting' and row['completed_items'] == 3
    assert row['metrics']['processed_source_files'] == 1
    row['checked_at_utc'] = ops.iso(NOW)
    public = view(row)['tasks'][0]
    assert public['eta']['state'] == 'stalled'
    assert public['eta']['reason'] == 'source_publication_no_heartbeat'
    assert public['eta']['completion_at_utc'] is None
    assert public['progress_stale'] and not public['stale']


@pytest.mark.parametrize(('waiting', 'active'), [('local-bybit', 'finmind-free'), ('finmind-free', 'local-bybit')])
def test_live_queue_owner_has_fresh_wait_observation_without_renewing_progress(tmp_path, monkeypatch, waiting, active):
    operation = tmp_path / 'operations' / ('a' * 20)
    save(tmp_path / 'current.json', {'operation_directory': str(operation)})
    progress = {'contract': 'all_catalog_incremental_migration_v1',
        'updated_at_utc': ops.iso(NOW-900), 'source_count': 2,
        'runtime_owner': {'active_dataset': active, 'active_attempt_id': 'running'},
        'datasets': {active: {'state':'processing','attempt_id':'running'}, waiting: {'state':'waiting_retry',
            'attempt_id':'old', 'error_type':'PackedPublicationBusy',
            'error':'publication owner busy: source-local-retirement-intent.lock'}}}
    save(operation / 'progress.json', progress)
    monkeypatch.setattr(ops, '_process_identity_matches', lambda _owner: True)
    item = next(row for row in ops.migration_tasks(tmp_path, now=NOW) if row.get('subject') == waiting)
    assert item['observed_at_utc'] == ops.iso(NOW)
    assert item['state'] == 'waiting' and item['reason'] == 'source_catalog_turn_in_progress'
    assert item['completed_items'] is None and not item['complete_evidence']
    progress['runtime_owner']['active_attempt_id'] = 'stale-attempt'
    save(operation / 'progress.json', progress)
    item = next(row for row in ops.migration_tasks(tmp_path, now=NOW) if row.get('subject') == waiting)
    assert item['reason'] == 'source_publication_owner_busy' and item['observed_at_utc'] == ops.iso(NOW-900)


@pytest.mark.parametrize('phase', ['censusing_source', 'routing_and_hashing', 'packing_changed_small_files', 'committing_complete_inventory'])
def test_current_publication_explains_source_work_without_claiming_reconstruction(tmp_path, phase):
    operation = tmp_path / 'operations' / ('a' * 20)
    save(tmp_path / 'current.json', {'operation_directory': str(operation), 'updated_at_utc': ops.iso(NOW)})
    progress = {'contract': 'all_catalog_incremental_migration_v1', 'source_count': 2,
        'runtime_owner': {'active_dataset': 'local-tw-index-futures'},
        'datasets': {'one': {'state': 'verified'}, 'local-tw-index-futures': {'state': 'processing', 'attempt_id': 'current'}}}
    save(operation / 'progress.json', progress)
    publication = {'attempt_id': 'current', 'stage': phase, 'observed_at_utc': ops.iso(NOW),
        'files_completed': 230, 'files_total': None if phase == 'censusing_source' else 300,
        'logical_bytes_processed': 1000, 'logical_bytes_total': None if phase == 'censusing_source' else 2000}
    if phase == 'routing_and_hashing':
        publication.update(files_routed=260, files_hashed=230)
    if phase in {'committing_complete_inventory', 'packing_changed_small_files'}:
        publication.update(phase_completed_items=9, phase_total_items=10)
    save(operation / 'publication/local-tw-index-futures.json', publication)
    rows = ops.migration_tasks(tmp_path)
    assert rows[0]['completed_items'] == 1
    row = next(row for row in rows if row['kind'] == 'migration_publication')
    assert row['phase'] == phase and row['complete_evidence'] is False
    assert row['metrics']['processed_source_files'] == 230
    assert row['metrics']['processed_source_bytes'] == 1000
    if phase == 'committing_complete_inventory':
        assert row['completed_items'] == 9 and row['total_items'] == 10
        assert row['completed_bytes'] is None
    else:
        assert row['completed_items'] == (260 if phase == 'routing_and_hashing' else 230)
        assert row['completed_bytes'] == (None if phase == 'routing_and_hashing' else 1000)
    if phase == 'packing_changed_small_files':
        publication.update(phase_completed_items=10, phase_total_items=10,
                           files_hashed=240, files_routed=300)
        save(operation / 'publication/local-tw-index-futures.json', publication)
        active = next(r for r in ops.migration_tasks(tmp_path) if r['kind'] == 'migration_publication')
        public = view(active)['tasks'][0]
        assert active['completed_items'] == 240 and active['total_items'] == 300
        assert public['progress']['percent'] < 100
        assert not public['complete_evidence']
    if phase == 'routing_and_hashing':
        publication['files_routed'] = 300
        save(operation / 'publication/local-tw-index-futures.json', publication)
        routed = next(r for r in ops.migration_tasks(tmp_path) if r['kind'] == 'migration_publication')
        assert routed['completed_items'] == 300 and routed['metrics']['processed_source_files'] == 230
        assert ops.estimate(routed, {}, now=NOW)[0]['state'] == 'finalizing'
        publication.pop('files_routed')
        save(operation / 'publication/local-tw-index-futures.json', publication)
        legacy = next(r for r in ops.migration_tasks(tmp_path) if r['kind'] == 'migration_publication')
        assert legacy['completed_items'] is None  # Hash count excludes deferred small files.
        assert legacy['completed_bytes'] is None  # Bytes belong to content hashing and packing.
    if phase == 'censusing_source':
        eta, _ = ops.estimate(row, {}, now=NOW)
        assert eta['state'] == 'unknown' and eta['reason'] == 'no_counter'
    # Prior-attempt counters and a committed release's old publication are
    # never shown as current source work or added to recovery acceptance.
    publication['attempt_id'] = 'old'
    save(operation / 'publication/local-tw-index-futures.json', publication)
    assert not any(row['kind'] == 'migration_publication' for row in ops.migration_tasks(tmp_path))
    publication['attempt_id'] = 'current'
    save(operation / 'publication/local-tw-index-futures.json', publication)
    progress['datasets']['local-tw-index-futures']['snapshot_id'] = 'fixed'
    save(operation / 'progress.json', progress)
    assert not any(row['kind'] == 'migration_publication' for row in ops.migration_tasks(tmp_path))


def test_local_capture_observation_keeps_its_actual_lock_and_attempt(tmp_path):
    from stockagent.data_sync import dataset_migration as migration

    operation = tmp_path/'operations'/('a'*20)
    save(tmp_path/'current.json', {'operation_directory':str(operation)})
    save(operation/'progress.json', {'contract':migration.CONTRACT, 'source_count':1,
        'runtime_owner':{**migration.migration_process_identity(), 'active_dataset':None, 'activity_id':'active'},
        'datasets':{'finmind-free':{'state':'preparing_local_controls', 'owner_activity_id':'active', 'attempt_id':'a'}}})
    save(operation/'publication/finmind-free.json', {'attempt_id':'a', 'stage':'freezing_mutable_controls',
        'observed_at_utc':ops.iso(NOW), 'files_examined':1372810, 'controls_frozen':56, 'control_bytes_frozen':30})
    with migration._operation_owner(operation):
        raw = next(row for row in ops.migration_tasks(tmp_path) if row['kind']=='migration_publication')
        assert raw['phase']=='freezing_mutable_controls' and not raw['complete_evidence']
        assert raw['metrics']['control_files_examined']==1372810
        assert view(raw)['tasks'][0]['metrics']['controls_frozen']==56
    assert all(row['kind']!='migration_publication' for row in ops.migration_tasks(tmp_path))


def test_finmind_old_census_offset_needs_the_original_reader_and_matching_inode(tmp_path):
    from stockagent.data_sync import dataset_migration as migration
    checkpoint = tmp_path/'census'
    checkpoint.mkdir(mode=0o700)
    index = checkpoint/'census.sqlite'
    index.write_bytes(b'abcdef')
    save(checkpoint/'census.json', {'state':'sealed','bytes':6,'sha256':hashlib.sha256(b'abcdef').hexdigest()})
    owner = migration.migration_process_identity()
    with index.open('rb',buffering=0) as handle:
        handle.read(2)
        assert ops._finmind_cached_census_read(owner,checkpoint) is None
        with migration._operation_owner(checkpoint):
            assert ops._finmind_cached_census_read(owner,checkpoint) == (2,12)
            assert ops._finmind_cached_census_read({**owner,'start_ticks':0},checkpoint) is None
            index.rename(checkpoint/'superseded')
            index.write_bytes(b'abcdef')
            assert ops._finmind_cached_census_read(owner,checkpoint) is None


def test_live_minute_cache_observation_requires_exact_manifest_and_generation(tmp_path, monkeypatch):
    import os
    import sqlite3

    dependencies = ('scripts/audit_shioaji_tw_minute_dataset.py',
                    'stockagent/data/tw_price_rules.py', 'downloader/stock_volume_units.py',
                    'scripts/build_shioaji_tw_minute_dataset.py',
                    'stockagent/data/tw_exchange_price_classification.py',
                    'stockagent/data_sync/source_validation.py')
    hashes = []
    for name in dependencies:
        path = tmp_path/name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(name)
        hashes.append(hashlib.sha256(path.read_bytes()).hexdigest())
    contract = hashlib.sha256(''.join(hashes).encode()).hexdigest()
    root = tmp_path/'data_tw_minute/research_dataset'
    parts = []
    for day in ('2020-03-02', '2020-03-03'):
        relative = f'trade_date={day}/data.parquet'
        path = root/relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(day.encode())
        parts.append({'trade_date': day, 'output': relative, 'output_sha256': 'a'*64})
    save(root/'manifest.json', {'partitions': parts})
    cache = tmp_path/'artifacts/operations/source_validation/tw-minute-train/files.sqlite3'
    cache.parent.mkdir(parents=True)
    db = sqlite3.connect(cache)
    db.execute('CREATE TABLE verified (path TEXT PRIMARY KEY, signature TEXT, contract TEXT, sha256 TEXT, result TEXT)')
    for i, part in enumerate(parts):
        path = root/part['output']
        st = path.stat()
        sig = [st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns]
        db.execute('INSERT INTO verified VALUES (?,?,?,?,?)',
                   (str(path), json.dumps(sig), contract, 'a'*64 if i == 0 else 'b'*64, '{}'))
    db.commit()
    db.close()
    fields = Path('/proc/self/stat').read_text().rsplit(')', 1)[1].split()
    auditor = {'pid': os.getpid(), 'start_ticks': int(fields[19]), 'started_at_epoch': time.time()+1}
    monkeypatch.setattr(ops, '_live_tw_minute_auditor', lambda _repo, _owner: auditor)
    monkeypatch.setattr(ops, '_process_identity_matches', lambda _owner: True)
    result = ops._tw_minute_validation_progress(tmp_path, {}, now=NOW)
    assert (result['completed'], result['total']) == (1, 2)
    # An unchanged file name with a changed generation is not a cache hit.
    (root/parts[0]['output']).write_bytes(b'changed')
    assert ops._tw_minute_validation_progress(tmp_path, {}, now=NOW)['completed'] == 0
    # A validator changed after the live child started cannot borrow old rows.
    os.utime(tmp_path/dependencies[0], (time.time()+10, time.time()+10))
    assert ops._tw_minute_validation_progress(tmp_path, {}, now=NOW) is None


def test_minute_validation_counter_is_attempt_scoped_not_a_completion(tmp_path, monkeypatch):
    operation = tmp_path/'operations'/('a'*20)
    save(tmp_path/'current.json', {'operation_directory': str(operation)})
    save(operation/'progress.json', {'contract': 'all_catalog_incremental_migration_v1', 'source_count': 1,
        'runtime_owner': {'active_dataset': 'tw-minute-train'},
        'datasets': {'tw-minute-train': {'state': 'processing', 'attempt_id': 'current'}}})
    publication = {'attempt_id': 'current', 'stage': 'preparing_source', 'observed_at_utc': ops.iso(NOW)}
    save(operation/'publication/tw-minute-train.json', publication)
    monkeypatch.setattr(ops, '_tw_minute_validation_progress', lambda *_a, **_k: {
        'completed': 9, 'total': 10, 'observed_at_epoch': NOW, 'manifest_sha256': 'a'*64,
        'validator_sha256': 'b'*64, 'auditor_start_ticks': 123})
    row = next(row for row in ops.migration_tasks(tmp_path, repo=tmp_path, now=NOW)
               if row['kind'] == 'migration_publication')
    assert row['phase'] == 'source_semantic_validation'
    assert (row['completed_items'], row['total_items']) == (9, 10)
    assert row['complete_evidence'] is False
    publication['attempt_id'] = 'different'
    save(operation/'publication/tw-minute-train.json', publication)
    assert not any(row['kind'] == 'migration_publication'
                   for row in ops.migration_tasks(tmp_path, repo=tmp_path, now=NOW))


@pytest.mark.parametrize('defect', ['missing_attempt', 'list_stage', 'dict_stage'])
def test_unbound_or_malformed_publication_never_crashes_or_invents_source_progress(tmp_path, defect):
    operation = tmp_path / 'operations' / ('a' * 20)
    save(tmp_path / 'current.json', {'operation_directory': str(operation)})
    row = {'state': 'processing', 'attempt_id': 'current'}
    publication = {'attempt_id': 'current', 'stage': 'censusing_source', 'files_completed': 100}
    if defect == 'missing_attempt':
        row.pop('attempt_id')
        publication.pop('attempt_id')
    else:
        publication['stage'] = [] if defect == 'list_stage' else {}
    save(operation / 'progress.json', {'contract': 'all_catalog_incremental_migration_v1',
        'source_count': 1, 'runtime_owner': {'active_dataset': 'local-tw-index-futures'},
        'datasets': {'local-tw-index-futures': row}})
    save(operation / 'publication/local-tw-index-futures.json', publication)
    assert not any(row['kind'] == 'migration_publication' for row in ops.migration_tasks(tmp_path))


def test_public_whitelist_rejects_paths_raw_errors_nonfinite_and_future_clock():
    row = work(); row["observed_at_utc"] = ops.iso(NOW+1000)
    row.update(path="/private/secret", error="password=secret", label="<script>alert(1)</script>")
    row["metrics"] = {"raw": "secret", "pending_bytes": float("inf")}
    row["eta"], _ = ops.estimate(row, {}, now=NOW)
    result = view(row)
    text = json.dumps(result)
    assert not any(word in text for word in ("/private", "password", "<script>", "Infinity"))
    assert result["tasks"][0]["eta"]["completion_at_utc"] is None
    assert result["tasks"][0]["stale"] is True


def test_missing_receipt_clock_is_unknown_rather_than_a_retained_old_receipt():
    row = ops.task("transport_retirement", "transport-retirement",
                   phase="retire-verified-transport", reason="metadata_unavailable")
    row["eta"], _ = ops.estimate(row, {}, now=NOW)
    public = ops.public_status({"contract": ops.CONTRACT,
                               "observed_at_utc": ops.iso(NOW), "tasks": [row]}, now=NOW)
    actual = public["tasks"][0]
    assert actual["eta"]["state"] == "unknown"
    assert actual["eta"]["reason"] == "metadata_unavailable"
    assert actual["observed_at_utc"] is None
    assert actual["progress"]["percent"] is None
    assert actual["eta"]["remaining_seconds"] is None


def test_missing_operations_do_not_hide_capacity_and_stale_snapshot_disables_eta():
    value = fleet({"contract": STORAGE_CONTRACT}, now=NOW)
    assert len(value["nodes"]) == 4 and value["operations"]["state"] == "stale"
    row = work(); row["eta"] = {"state": "estimated", "completion_at_utc": ops.iso(NOW+1000), "remaining_seconds": 1000}
    value = ops.public_status({"contract": ops.CONTRACT, "observed_at_utc": ops.iso(NOW-301), "tasks": [row]}, now=NOW)
    assert value["tasks"][0]["eta"]["state"] == "stale"


def test_metadata_rejects_symlinks_and_oversized_inputs(tmp_path):
    save(tmp_path/"real.json", {"state": "okay"})
    (tmp_path/"alias.json").symlink_to(tmp_path/"real.json")
    assert ops.metadata(tmp_path/"alias.json") == {}
    assert ops.metadata(tmp_path/"real.json", limit=1) == {}
    import os
    os.mkfifo(tmp_path/"pipe")
    assert ops.metadata(tmp_path/"pipe") == {}


def test_invalid_public_enum_shapes_cannot_crash_projection():
    row = work()
    row.update(phase=[], state={}, reason=[], subject=[], node_id=[], eta={"state": [], "reason": {}})
    result = view(row)
    assert result["tasks"][0]["phase"] == "working"
    assert result["tasks"][0]["state"] == "unknown"


def test_timer_projection_does_not_mislabel_next_poll_as_job_completion(monkeypatch):
    from types import SimpleNamespace
    monkeypatch.setattr(ops.subprocess, "run", lambda *a, **k: SimpleNamespace(stdout=json.dumps([
        {"unit": "stockagent-wsl-retirement-queue.timer", "next": int((NOW+60)*1e6), "last": int((NOW-60)*1e6)},
        {"unit": "stockagent-private-cold-backup.timer", "next": None, "last": int(NOW*1e6)}])))
    plan = ops.schedules()
    assert plan[0]["next_check_at_utc"] == ops.iso(NOW+60)
    assert plan[1]["next_check_at_utc"] is None
    assert "completion_at_utc" not in json.dumps(plan)


def test_vast_speculative_work_is_bounded_metadata_and_never_recovery_acceptance(tmp_path):
    path = tmp_path/'service_data/pack_compute_spool/status.json'
    save(path, {'contract': 'stockagent.pack_compute_spool.v1', 'state': 'running',
                'context_sha256': 'a'*64, 'observed_at_utc': ops.iso(NOW),
                'completed_items': 8, 'total_items': 10, 'completed_bytes': 80, 'total_bytes': 100})
    row = ops.spool_tasks(tmp_path)[0]
    assert row['node_id'] == 'penguin_vast' and row['completed_items'] == 8
    assert row['complete_evidence'] is False and row['phase'] == 'sealed_pack_staging'
    row['eta'], _ = ops.estimate(row, {}, now=NOW)
    public = view(row)['tasks'][0]
    assert '完整清冊' in public['scope'] and public['state'] == 'running'
    assert public['progress']['percent'] == 80


def test_vast_retry_deferrals_are_visible_without_exposing_object_identity(tmp_path):
    save(tmp_path/'service_data/pack_compute_spool/status.json', {
        'contract': 'stockagent.pack_compute_spool.v1', 'observed_at_utc': ops.iso(NOW),
        'scopes': [{'context_sha256': 'a'*64, 'dataset': 'local-tw-index-futures',
                    'observed_at_utc': ops.iso(NOW), 'state': 'blocked',
                    'completed_items': 8, 'total_items': 10, 'failed_items': 1,
                    'retry_deferred_items': 2}]})
    row = ops.spool_tasks(tmp_path)[0]
    row['eta'], _ = ops.estimate(row, {}, now=NOW)
    public = view(row)['tasks'][0]
    assert public['metrics']['blocked_items'] == 2
    assert public['state'] == 'blocked' and public['complete_evidence'] is False
    assert 'a'*64 not in json.dumps(public)


def test_vast_capacity_wait_is_not_misreported_as_a_missing_source(tmp_path):
    save(tmp_path/'service_data/pack_compute_spool/status.json', {
        'contract': 'stockagent.pack_compute_spool.v1', 'observed_at_utc': ops.iso(NOW),
        'scopes': [{'context_sha256': 'a'*64, 'dataset': 'local-tw-index-futures',
                    'observed_at_utc': ops.iso(NOW), 'state': 'blocked', 'capacity_wait': True,
                    'remote_spool_available_bytes': 31*1024**3, 'remote_spool_reserve_bytes': 32*1024**3,
                    'completed_items': 8, 'total_items': 10, 'retry_deferred_items': 2}]})
    row = ops.spool_tasks(tmp_path)[0]
    row['eta'], _ = ops.estimate(row, {}, now=NOW)
    public = view(row)['tasks'][0]
    assert public['reason_code'] == 'physical_capacity'
    assert public['metrics']['source_free_bytes'] == 31*1024**3
    assert public['metrics']['source_reserve_bytes'] == 32*1024**3
    assert public['eta']['completion_at_utc'] is None


@pytest.mark.parametrize('timer_active,owner_state,valid_marker,paused', [
    (False, 'inactive', True, True),
    (True, 'inactive', True, False),
    (False, 'active', True, False),
    (None, 'unknown', True, False),
    (False, 'inactive', False, False),
])
def test_user_paused_spool_never_projects_old_capacity_as_current(timer_active, owner_state, valid_marker, paused):
    row = ops.task('vast_spool', 'scope', state='blocked', phase='sealed_pack_staging',
        observed=NOW-900, done_items=8, total_items=10, reason='physical_capacity',
        metrics={'source_free_bytes': 31, 'source_reserve_bytes': 32, 'blocked_items': 2})
    row['next_attempt_at_utc'] = ops.iso(NOW+60)
    marker = {'contract': 'stockagent.migration_timer_pause.v1',
              'unit': 'stockagent-pack-compute-spool.timer' if valid_marker else 'other.timer'}
    ops.apply_spool_user_pause([row], marker, [{'id': 'vast_spool', 'timer_active': timer_active,
                                                'owner_state': owner_state}])
    if not paused:
        assert row['state'] == 'blocked' and row['reason'] == 'physical_capacity'
        return
    assert row['state'] == 'waiting' and row['phase'] == 'spool_paused_user'
    assert row['observed_at_utc'] == ops.iso(NOW-900) and row['completed_items'] == 8
    assert 'source_free_bytes' not in row['metrics'] and 'next_attempt_at_utc' not in row
    row['checked_at_utc'] = ops.iso(NOW)
    row['eta'], _ = ops.estimate(row, {}, now=NOW)
    public = view(row)['tasks'][0]
    assert public['eta']['reason'] == 'user_paused_extra_verification'
    assert public['eta']['completion_at_utc'] is None and not public['complete_evidence']


@pytest.mark.parametrize('field', ['valid', 'timer_returned', 'verification_enabled', 'spool_enabled', 'marker_invalid'])
def test_user_removed_spool_is_reported_only_with_current_disabled_evidence(field):
    row = ops.task('vast_spool', 'scope', state='blocked', phase='sealed_pack_staging',
                   observed=NOW-900, done_items=8, total_items=10, reason='physical_capacity',
                   metrics={'source_free_bytes': 31, 'blocked_items': 2})
    marker = {'contract': 'stockagent.vast_verification_decommission.v1', 'state': 'removed',
              'unit': 'stockagent-pack-compute-spool.timer', 'training_data_removed': False,
              'observed_at_epoch': NOW-10}
    plan = [{'id': 'vast_spool', 'registered': False, 'timer_active': False, 'owner_state': 'inactive'}]
    verification, spool = {'enabled': False}, {'enabled': False}
    if field == 'timer_returned':
        plan[0]['registered'] = True
    elif field == 'verification_enabled':
        verification['enabled'] = True
    elif field == 'spool_enabled':
        spool['enabled'] = True
    elif field == 'marker_invalid':
        marker['training_data_removed'] = True
    ops.apply_spool_user_removal([row], marker, plan, verification, spool)
    if field != 'valid':
        assert row['state'] == 'blocked' and row['reason'] == 'physical_capacity'
        return
    assert row['state'] == 'waiting' and row['phase'] == 'spool_removed_user'
    assert row['reason'] == 'user_removed_vast_verification' and row['completed_items'] is None
    assert row['metrics'] == {} and not row['complete_evidence']
    row['checked_at_utc'] = ops.iso(NOW)
    row['eta'], _ = ops.estimate(row, {}, now=NOW)
    public = view(row)['tasks'][0]
    assert public['eta']['reason'] == 'user_removed_vast_verification'
    assert not public['progress_stale'] and not public['complete_evidence']


def test_user_removed_legacy_backup_is_not_projected_as_an_active_failure():
    row = ops.task('bulk_return', 'coordinator', state='blocked', phase='working',
                   observed=NOW-900, reason='bulk_return_failed', metrics={'blocked_items': 4})
    marker = {'contract': 'stockagent.vast_verification_decommission.v1', 'state': 'removed',
              'legacy_backup_units_removed': True, 'training_data_removed': False,
              'observed_at_epoch': NOW-10}
    plan = [{'id': 'bulk_return', 'registered': False, 'timer_active': False, 'owner_state': 'inactive'}]
    ops.apply_legacy_vast_backup_user_removal([row], marker, plan)
    assert row['state'] == 'waiting' and row['phase'] == 'spool_removed_user' and row['metrics'] == {}
    row['checked_at_utc'] = ops.iso(NOW)
    row['eta'], _ = ops.estimate(row, {}, now=NOW)
    public = view(row)['tasks'][0]
    assert public['eta']['reason'] == 'user_removed_vast_verification' and not public['progress_stale']
    row['state'], row['reason'] = 'blocked', 'bulk_return_failed'
    plan[0]['registered'] = True
    ops.apply_legacy_vast_backup_user_removal([row], marker, plan)
    assert row['state'] == 'blocked' and row['reason'] == 'bulk_return_failed'


def test_vast_pressure_verification_exposes_only_current_batch(tmp_path):
    save(tmp_path/'service_data/pack_compute_spool/status.json', {
        'contract': 'stockagent.pack_compute_spool.v1', 'observed_at_utc': ops.iso(NOW),
        'scopes': [{'context_sha256':'a'*64, 'dataset':'local-tw-index-futures',
                    'observed_at_utc':ops.iso(NOW), 'state':'running',
                    'completed_items':200, 'total_items':400, 'completed_bytes':900, 'total_bytes':1000,
                    'pressure_state':'verify_fixed_d_originals', 'pressure_plan':'b'*32,
                    'pressure_done_bytes':40, 'pressure_total_bytes':100}]})
    row = ops.spool_tasks(tmp_path)[0]
    row['eta'], _ = ops.estimate(row, {}, now=NOW)
    public = view(row)['tasks'][0]
    assert public['phase'] == 'verify_primary_sources'
    assert public['progress']['completed_bytes'] == 40 and public['progress']['percent'] == 40
    assert public['progress']['completed_items'] is None and public['complete_evidence'] is False
    assert 'b'*32 not in json.dumps(public)


@pytest.mark.parametrize('total_bytes,expected', [(10000, 'unknown'), (2000, 'estimated')])
def test_vast_eta_does_not_extrapolate_a_different_pack_size_mix(total_bytes, expected):
    row = ops.task('vast_spool', 'test', state='running', phase='sealed_pack_staging',
        observed=NOW-60, generation='same', done_bytes=100, total_bytes=total_bytes,
        done_items=1, total_items=20)
    _, history = ops.estimate(row, {}, now=NOW-60)
    row.update(observed_at_utc=ops.iso(NOW), completed_bytes=200, completed_items=2)
    eta, _ = ops.estimate(row, history, now=NOW)
    assert eta['state'] == expected
    if expected == 'unknown':
        assert eta['reason'] == 'heterogeneous_workloads' and eta['completion_at_utc'] is None


def test_vast_unknown_pressure_outcome_is_visible_without_claiming_reclamation(tmp_path):
    save(tmp_path/'service_data/pack_compute_spool/status.json', {
        'contract':'stockagent.pack_compute_spool.v1', 'observed_at_utc':ops.iso(NOW),
        'scopes':[{'context_sha256':'a'*64, 'dataset':'local-tw-index-futures',
                   'observed_at_utc':ops.iso(NOW), 'state':'blocked', 'capacity_wait':True,
                   'pressure_state':'blocked_unknown_prior_result', 'completed_items':2, 'total_items':3}]})
    row = ops.spool_tasks(tmp_path)[0]
    row['eta'], _ = ops.estimate(row, {}, now=NOW)
    public = view(row)['tasks'][0]
    assert public['metrics']['rejected_jobs'] == 1
    assert public['complete_evidence'] is False and public['eta']['state'] == 'blocked'


def test_vast_separate_cold_scopes_show_candidate_wait_without_finalizing(tmp_path):
    save(tmp_path/'service_data/pack_compute_spool/status.json', {
        'contract': 'stockagent.pack_compute_spool.v1', 'observed_at_utc': ops.iso(NOW),
        'scopes': [
            {'context_sha256': 'a'*64, 'dataset': 'local-tw-index-futures',
             'observed_at_utc': ops.iso(NOW), 'state': 'waiting_for_new_sealed_packs',
             'completed_items': 192, 'total_items': 192, 'active_jobs': 0},
            {'context_sha256': 'b'*64, 'dataset': 'tw-index-futures',
             'observed_at_utc': ops.iso(NOW), 'state': 'running',
             'completed_items': 1, 'total_items': 10, 'active_jobs': 2}]})
    rows = ops.spool_tasks(tmp_path)
    assert len(rows) == 2 and rows[0]['id'] != rows[1]['id']
    for row in rows:
        row['eta'], _ = ops.estimate(row, {}, now=NOW)
    public = ops.public_status({'contract': ops.CONTRACT, 'read_only': True,
        'observed_at_utc': ops.iso(NOW), 'tasks': rows}, now=NOW)
    first, second = public['tasks']
    assert first['phase'] == 'waiting_new_sealed_packs'
    assert first['eta']['reason'] == 'upstream_publication'
    assert first['eta']['state'] == 'unknown' and first['complete_evidence'] is False
    assert '本機歷史' in first['label'] and '台灣指數期貨歷史' in second['label']
    assert second['metrics']['active_jobs'] == 2 and second['progress']['percent'] == 10


def test_idle_spool_keeps_original_counter_clock_and_uses_real_queue_liveness(tmp_path):
    old = ops.iso(NOW-900)
    save(tmp_path/'service_data/pack_compute_spool/status.json', {
        'contract': 'stockagent.pack_compute_spool.v1', 'observed_at_utc': ops.iso(NOW),
        'scopes': [{'context_sha256': 'a'*64, 'dataset': 'local-tw-index-futures',
            'observed_at_utc': old, 'inventory_observed_at_utc': old,
            'state': 'waiting_for_new_sealed_packs', 'completed_items': 192, 'total_items': 192}]})
    row = ops.spool_tasks(tmp_path)[0]
    row['eta'], _ = ops.estimate(row, {}, now=NOW)
    public = view(row)['tasks'][0]
    assert public['observed_at_utc'] == old and public['inventory_at_utc'] == old
    assert public['activity_at_utc'] == ops.iso(NOW)
    assert public['progress_stale'] is False and public['eta']['reason'] == 'upstream_publication'
    row['activity_at_utc'] = old
    row['eta'], _ = ops.estimate(row, {}, now=NOW)
    public = view(row)['tasks'][0]
    assert public['progress_stale'] is True and public['eta']['state'] == 'stale'


def test_counter_rounding_cannot_claim_full_progress_before_target():
    row = work(); row.update(completed_bytes=9999999, total_bytes=10000000)
    assert view(row)["tasks"][0]["progress"]["percent"] == 99.99


def test_malformed_rate_history_is_resampled():
    eta, _ = ops.estimate(work(), [], now=NOW)
    assert eta["state"] == "sampling"


def test_remaining_time_and_bounds_age_with_the_snapshot_clock():
    row = work()
    row["eta"] = {"state": "estimated", "completion_at_utc": ops.iso(NOW+600),
        "remaining_seconds": 600, "fastest_seconds": 300, "slowest_seconds": 900}
    public = ops.public_status({"contract": ops.CONTRACT, "observed_at_utc": ops.iso(NOW), "tasks": [row]}, now=NOW+60)
    eta = public["tasks"][0]["eta"]
    assert eta["remaining_seconds"] == 540
    assert eta["fastest_seconds"] == 240 and eta["slowest_seconds"] == 840


def test_schedule_distinguishes_disabled_timer_from_active_owner(monkeypatch):
    from types import SimpleNamespace
    def query(args, **kwargs):
        if "list-timers" in args:
            return SimpleNamespace(stdout=json.dumps([{"unit": "stockagent-wsl-retirement-queue.timer", "next": None}]))
        return SimpleNamespace(stdout="Id=stockagent-wsl-retirement-queue.timer\nActiveState=inactive\nSubState=dead\n\nId=stockagent-wsl-retirement-queue.service\nActiveState=activating\nSubState=start\n")
    monkeypatch.setattr(ops.subprocess, "run", query)
    row = ops.schedules()[0]
    assert row["timer_active"] is False and row["owner_running"] is True


def test_full_schedule_uses_two_queries_and_includes_continuous_owner(monkeypatch):
    from types import SimpleNamespace
    calls = []
    def query(args, **kwargs):
        calls.append(args)
        if 'list-timers' in args:
            return SimpleNamespace(stdout=json.dumps([{'unit': unit} for unit in ops.TIMERS]))
        return SimpleNamespace(stdout='\n\n'.join(
            f'Id={unit}\nLoadState=loaded\nActiveState=active\nResult=success\nMainPID=123\nExecMainStatus=0'
            for unit in (*ops.TIMERS, *ops.CONTINUOUS)))
    monkeypatch.setattr(ops.subprocess, 'run', query)
    plan = ops.schedules()
    assert len(calls) == 2 and len(plan) == len(ops.SCHEDULE_LABELS)
    assert {'release_verification', 'lifecycle_backup', 'control_backup', 'bulk_return', 'packed_transport'} <= {p['id'] for p in plan}
    owner = next(p for p in plan if p['id'] == 'lakehouse')
    assert owner['mode'] == 'continuous' and owner['owner_running'] is True
    assert 'completion_at_utc' not in json.dumps(plan)


def test_truncated_schedule_keeps_only_fully_observed_owners(monkeypatch):
    def query(args, **kwargs):
        if "list-timers" in args:
            assert set(ops.TIMERS).issubset(args)
            raise ops.subprocess.TimeoutExpired(args, 3)
        assert args[2]=="stockagent-storage-lifecycle.service"
        raise ops.subprocess.TimeoutExpired(args, 8, output=(
            b"Id=stockagent-storage-lifecycle.service\nLoadState=loaded\nActiveState=active\nMainPID=1234\n\n"
            b"Id=stockagent-wsl-retirement-queue.timer\nLoadState=loaded\nActiveState=active\n\n"
            b"Id=stockagent-storage-monitor.service\nLoadState=loaded\nActiveState=active\nMainPID=12"))
    monkeypatch.setattr(ops.subprocess,"run",query)
    plan = {row["id"]:row for row in ops.schedules()}
    task = plan[ops.TIMERS['stockagent-wsl-retirement-queue.timer'][0]]
    assert task['registered'] and task['timer_active'] and task['next_check_at_utc'] is None
    assert plan["lakehouse"]["owner_running"] is True
    assert plan["lakehouse"]["owner_pid"] == 1234
    assert plan["cold_metadata_observation"]["owner_state"] == "unknown"
    assert plan["cold_metadata_observation"]["owner_pid"] is None


def test_truncated_schedule_retries_only_small_unobserved_tail(monkeypatch):
    from types import SimpleNamespace
    calls = []
    def query(args, **kwargs):
        if 'list-timers' in args:
            return SimpleNamespace(stdout='[]')
        requested = args[2:args.index('-p')]
        calls.append(requested)
        if len(calls) == 1:
            raise ops.subprocess.TimeoutExpired(args, 8, output=(
                b'Id=first.service\nLoadState=loaded\nActiveState=active\nMainPID=20\n\nId=sec'))
        return SimpleNamespace(stdout='Id=second.service\nLoadState=loaded\nActiveState=inactive\nMainPID=0\n')
    monkeypatch.setattr(ops, 'TIMERS', {})
    monkeypatch.setattr(ops, 'CONTINUOUS', {'first.service':('first','A'), 'second.service':('second','B')})
    monkeypatch.setattr(ops.subprocess, 'run', query)
    a,b = ops.schedules()
    assert calls == [['first.service','second.service'],['second.service']]
    assert a['owner_pid'] == 20 and b['owner_state'] == 'inactive'


def test_start_conditions_and_zero_main_pid_are_not_running_data_work():
    assert ops._owner_is_working({'ActiveState':'activating','SubState':'condition','MainPID':'0'}) is False
    assert ops._owner_is_working({'ActiveState':'active','SubState':'exited','MainPID':'0'}) is False
    assert ops._owner_is_working({'ActiveState':'active','SubState':'running','MainPID':'123'}) is True
    assert ops._owner_is_working({}) is None


@pytest.mark.parametrize('runway',[120,20,10])
def test_exact_skipped_storage_condition_uses_official_guard_without_promising_completion(monkeypatch,runway):
    from types import SimpleNamespace
    timer = 'stockagent-packed-object-placement.timer' if runway==10 else 'stockagent-staged-cold-attribution.timer'
    kind = 'packed_archive_placement' if runway==10 else 'staged_cold_attribution'
    service = timer.removesuffix('.timer')+'.service'
    condition = ('{ path=/bin/bash ; argv[]=/bin/bash -c source scripts/runtime_env.sh; run_fintech_python '
                 f'scripts/check_outside_tw_opening_resource_window.py --minimum-runway-minutes {runway} '
                 '--protected-until 13:30 --official-calendar-root data_tw_public ; '
                 'ignore_errors=no ; code=exited ; status=1 }')
    def query(args, **kwargs):
        if 'list-timers' in args:
            return SimpleNamespace(stdout=json.dumps([{'unit': timer, 'next': (NOW+60)*1_000_000}]))
        return SimpleNamespace(stdout=f'Id={timer}\nActiveState=active\n\n'
            f'Id={service}\nActiveState=inactive\nResult=exec-condition\nExecCondition={condition}\n'
            'ExecCondition={ argv[]=/bin/bash -c other-check ; code=(null) ; status=0/0 }\n')
    monkeypatch.setattr(ops, 'TIMERS', {timer: (kind, 'test')})
    monkeypatch.setattr(ops, 'CONTINUOUS', {})
    monkeypatch.setattr(ops.subprocess, 'run', query)
    monkeypatch.setattr(ops, '_storage_priority_window_end', lambda now, **_kw: now+3600)
    row, = ops.schedules(now=NOW)
    assert row['owner_result'] == 'exec-condition'
    assert row['window_guard_reason'] == 'tw_day_trade_priority_window'
    assert row['work_not_before_utc'] == ops.iso(NOW+3600)
    assert row['next_check_at_utc'] == ops.iso(NOW+60)
    assert 'completion_at_utc' not in row
    assert not ops._is_storage_priority_condition({'Result': 'exec-condition',
        'ExecCondition': condition.replace('--protected-until 13:30', '--protected-until 09:10')})
    assert not ops._is_storage_priority_condition({'Result': 'exec-condition',
        'ExecCondition': condition.replace('status=1', 'status=2')})


def test_paused_mover_keeps_last_counters_without_live_work_or_a_completion_eta():
    row=ops.task('packed_archive_placement','fixed',state='running',phase='archive_tier_copy',
        observed=NOW-1000,done_bytes=40,total_bytes=100)
    row.update(checked_at_utc=ops.iso(NOW),owner_state='inactive',
        eta={'state':'estimated','completion_at_utc':ops.iso(NOW+10),'rate_per_second':10})
    schedule={'id':'packed_archive_placement','registered':True,'timer_active':True,
        'owner_running':False,'owner_state':'inactive','owner_result':'exec-condition',
        'window_guard_reason':'tw_day_trade_priority_window','work_not_before_utc':ops.iso(NOW+3600)}
    value=ops.public_status({'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW),
        'tasks':[row],'schedules':[schedule]},now=NOW)
    actual=value['tasks'][0]
    assert actual['state']=='waiting' and actual['reason_code']=='tw_day_trade_priority_window'
    assert actual['observed_at_utc']==ops.iso(NOW-1000) and actual['progress']['completed_bytes']==40
    assert actual['continuation']['owner_running'] is False
    assert actual['continuation']['work_not_before_utc']==ops.iso(NOW+3600)
    assert actual['eta']['completion_at_utc'] is None and actual['eta']['rate_per_second'] is None
    assert value['summary']['running']==0
    stage=next(stage for stage in value['flow'] if stage['id']=='d_old_to_e')
    assert stage['work_not_before_utc']==ops.iso(NOW+3600)
    # A new admission command has not finished its guard yet. It still has
    # no data worker, but cannot claim the earlier pause was re-verified.
    schedule.update(owner_state='activating',owner_result='success',window_guard_reason=None,
                    work_not_before_utc=None)
    checking=ops.public_status({'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW),
        'tasks':[row],'schedules':[schedule]},now=NOW)['tasks'][0]
    assert checking['state']=='waiting' and checking['reason_code']=='archive_tier_wait'
    assert 'work_not_before_utc' not in checking['continuation']


def test_bounded_minute_owner_pause_uses_its_exact_wrapper_and_maintenance_calendar(monkeypatch):
    from datetime import datetime
    from types import SimpleNamespace
    from zoneinfo import ZoneInfo
    from scripts import run_bounded_storage_maintenance as bounded
    now = datetime(2026, 11, 16, 8, 5, tzinfo=ZoneInfo('Asia/Taipei')).timestamp()
    end = datetime(2026, 11, 16, 13, 30, tzinfo=ZoneInfo('Asia/Taipei')).timestamp()
    timer = 'stockagent-offline-replay-pair-migration.timer'
    start = ('{ path=/bin/bash ; argv[]=/bin/bash -c source scripts/runtime_env.sh; run_fintech_python '
             'scripts/run_bounded_storage_maintenance.py scripts/run_offline_replay_pair_migration.py ; '
             'ignore_errors=no ; code=exited ; status=75 }')
    fields = {'ActiveState':'inactive', 'Result':'success', 'MainPID':'0',
              'ExecMainStatus':'75', 'ExecStart':start}
    monkeypatch.setattr(bounded, 'session_requires_protection', lambda _day: True)
    def query(args, **_kwargs):
        if 'list-timers' in args:
            return SimpleNamespace(stdout=json.dumps([{'unit':timer, 'next':(now+60)*1e6}]))
        assert 'ExecStart' in args
        return SimpleNamespace(stdout=f'Id={timer}\nActiveState=active\n\n'
            f'Id={timer.removesuffix(".timer")}.service\n'
            + '\n'.join(f'{k}={v}' for k,v in fields.items()))
    monkeypatch.setattr(ops, 'TIMERS', {timer:('offline_replay_pair','test')})
    monkeypatch.setattr(ops, 'CONTINUOUS', {})
    monkeypatch.setattr(ops.subprocess, 'run', query)
    schedule, = ops.schedules(now=now)
    assert schedule['work_not_before_utc'] == ops.iso(end)
    assert ops.scheduled_priority_resume('offline_replay_pair',[schedule],now=now) == end
    row = ops.task('offline_replay_pair', 'offline-workset-minute-parity',
        state='waiting', phase='offline_minute_images', observed=now-300,
        done_items=4, total_items=16)
    row.update(checked_at_utc=ops.iso(now), owner_state='inactive')
    public = ops.public_status({'contract':ops.CONTRACT, 'observed_at_utc':ops.iso(now),
        'tasks':[row], 'schedules':[schedule]}, now=now)
    actual, = public['tasks']
    assert actual['reason_code'] == 'tw_day_trade_priority_window'
    assert actual['progress']['completed_items'] == 4
    assert actual['continuation']['automatic'] is True
    assert actual['continuation']['work_not_before_utc'] == ops.iso(end)
    assert actual['eta']['completion_at_utc'] is None
    assert public['attention'] == []
    # Neither a timed-out worker nor an unrelated 75 may become a normal pause.
    for change in ({'ExecMainStatus':'124'}, {'Result':'exit-code'}, {'MainPID':'8'},
                   {'ExecStart':start.replace('run_bounded_storage_maintenance.py','other.py')},
                   {'ExecStart':start.replace('status=75','status=124')}):
        assert ops._bounded_maintenance_pause_end({**fields,**change},'offline_replay_pair',now=now) is None
    assert ops._bounded_maintenance_pause_end(fields,'other-owner',now=now) is None
    with monkeypatch.context() as override:
        override.setattr(bounded,'window_override',lambda _owner:{'enabled':True})
        assert ops._bounded_maintenance_pause_end(fields,'offline_replay_pair',now=now) is None
    monkeypatch.setattr(bounded, 'session_requires_protection', lambda _day: False)
    assert ops._bounded_maintenance_pause_end(fields,'offline_replay_pair',now=now) is None


@pytest.mark.parametrize('overridden',[False,True])
def test_offline_forecast_matches_current_user_window_override(monkeypatch,overridden):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from scripts import run_bounded_storage_maintenance as bounded
    start=datetime(2026,11,16,10,0,tzinfo=ZoneInfo('Asia/Taipei')).timestamp()
    monkeypatch.setattr(bounded,'window_override',lambda _owner:{'enabled':True} if overridden else None)
    monkeypatch.setattr(bounded,'session_requires_protection',lambda _day:True)
    row=ops.task('offline_replay_pair','fixed',state='running',phase='offline_replay_pack',
        observed=start,done_bytes=0,total_bytes=100)
    _,history=ops.estimate(row,{},now=start)
    row.update(observed_at_utc=ops.iso(start+60),completed_bytes=10)
    eta,_=ops.estimate(row,history,now=start+60)
    assert eta['state']=='estimated'
    expected=datetime(2026,11,16,10,10,tzinfo=ZoneInfo('Asia/Taipei')) if overridden else datetime(
        2026,11,16,13,39,tzinfo=ZoneInfo('Asia/Taipei'))
    assert eta['completion_at_utc']==ops.iso(expected.timestamp())
    assert (row['metrics']['candidate_forecast_pause_seconds']==0) is overridden


@pytest.mark.parametrize('kind,schedule_id',[
    ('packed_archive_placement','packed_archive_placement'),
    ('ordinary_archive','source_repack_retirement')])
def test_failed_owner_probe_cannot_reanimate_a_historical_work_receipt(kind,schedule_id):
    row=ops.task(kind,'fixed',state='running',observed=NOW-1000,done_bytes=40,total_bytes=100)
    row.update(checked_at_utc=ops.iso(NOW),
        eta={'state':'estimated','completion_at_utc':ops.iso(NOW+10),'rate_per_second':10})
    schedule={'id':schedule_id,'registered':True,'timer_active':None,
        'owner_running':None,'owner_state':'unknown'}
    result=ops.public_status({'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW),
        'tasks':[row],'schedules':[schedule]},now=NOW)
    actual=result['tasks'][0]
    assert actual['state']=='unknown' and actual['reason_code']=='archive_owner_unobserved'
    assert actual['progress']['completed_bytes']==40 and actual['observed_at_utc']==ops.iso(NOW-1000)
    assert actual['eta']['completion_at_utc'] is None and actual['eta']['rate_per_second'] is None
    assert actual['continuation']['mode']=='unconfirmed' and not actual['continuation']['automatic']
    assert 'work_not_before_utc' not in actual['continuation']
    # The collector may already have downgraded this receipt. A cached ETA
    # still cannot survive the public boundary or be re-sampled as live work.
    row.update(state='unknown',reason='archive_owner_unobserved')
    row['eta'],_=ops.estimate(row,{},now=NOW)
    assert row['eta']['state']=='unknown' and row['eta']['reason']=='archive_owner_unobserved'
    row['eta'].update(state='estimated',completion_at_utc=ops.iso(NOW+10),rate_per_second=10)
    again=ops.public_status({'contract':ops.CONTRACT,'observed_at_utc':ops.iso(NOW),
        'tasks':[row],'schedules':[schedule]},now=NOW)['tasks'][0]
    assert again['state']=='unknown' and again['eta']['completion_at_utc'] is None


def test_owner_query_budget_fits_the_complete_enrolled_unit_roster(monkeypatch):
    from types import SimpleNamespace
    budgets=[]
    def query(args,**kwargs):
        budgets.append(kwargs['timeout'])
        if 'list-timers' in args:
            return SimpleNamespace(stdout='[]')
        raise ops.subprocess.TimeoutExpired(args,kwargs['timeout'])
    monkeypatch.setattr(ops.subprocess,'run',query)
    plan=ops.schedules(now=NOW)
    assert budgets==[3,8]
    assert all(row.get('owner_running') is None for row in plan)
    assert all(not row.get('work_not_before_utc') for row in plan)


def test_one_read_only_collection_shares_workspace_check_but_next_cycle_rechecks(tmp_path,monkeypatch):
    checks=[]; consumers=[]; available=[True]
    workspace=tmp_path/'workspace'
    def checked(path):
        checks.append(path)
        return available[0]
    def observe(*args,**kwargs):
        if 'workspace_checked' in kwargs:
            consumers.append(kwargs['workspace_checked'])
        return []
    for name,value in list(vars(ops).items()):
        if name.endswith('_tasks') and callable(value):
            monkeypatch.setattr(ops,name,observe)
    monkeypatch.setattr(ops,'_source_local_workspace_checked',checked)
    monkeypatch.setattr(ops,'receiver_task',lambda *_args,**_kwargs:ops.task('receiver','missing'))
    monkeypatch.setattr(ops,'schedules',lambda:[])
    monkeypatch.setattr(ops,'owner_locks',lambda *_args,**_kwargs:[])
    config={'operations':{'provider_workspace_root':str(workspace)}}
    ops.collect(tmp_path,config,{},now=NOW)
    assert checks==[workspace] and len(consumers)>1 and set(consumers)=={True}
    available[0]=False;consumers.clear()
    ops.collect(tmp_path,config,{},now=NOW+60)
    assert checks==[workspace,workspace] and set(consumers)=={False}


def test_independent_receipt_sources_overlap_without_waiting_for_a_slow_first_source(tmp_path,monkeypatch):
    from threading import Event
    first,second=Event(),Event()
    for name,value in list(vars(ops).items()):
        if name.endswith('_tasks') and callable(value):
            monkeypatch.setattr(ops,name,lambda *_args,**_kwargs:[])
    def before(*_args,**_kwargs):
        first.set();assert second.wait(2),'independent source was serialized behind the first'
        return [ops.task('ordinary_archive','first',observed=NOW)]
    def after(*_args,**_kwargs):
        second.set();assert first.wait(2)
        return [ops.task('packed_archive_placement','second',observed=NOW)]
    monkeypatch.setattr(ops,'ordinary_archive_tasks',before)
    monkeypatch.setattr(ops,'packed_archive_placement_tasks',after)
    monkeypatch.setattr(ops,'receiver_task',lambda *_args,**_kwargs:ops.task('receiver','missing'))
    monkeypatch.setattr(ops,'schedules',lambda:[])
    monkeypatch.setattr(ops,'owner_locks',lambda *_args,**_kwargs:[])
    config={'operations':{'ordinary_archive_state_root':str(tmp_path/'ordinary'),
        'packed_archive_placement_state_root':str(tmp_path/'placement')}}
    result,_=ops.collect(tmp_path,config,{},now=NOW)
    kinds=[row['kind'] for row in result['tasks']]
    assert first.is_set() and second.is_set()
    assert kinds.index('ordinary_archive')<kinds.index('packed_archive_placement')


def test_background_source_reuse_cannot_refresh_its_metadata_check_clock(tmp_path,monkeypatch):
    for name,value in list(vars(ops).items()):
        if name.endswith('_tasks') and callable(value):
            monkeypatch.setattr(ops,name,lambda *_args,**_kwargs:[])
    monkeypatch.setattr(ops,'receiver_task',lambda *_args,**_kwargs:ops.task('receiver','missing'))
    monkeypatch.setattr(ops,'schedules',lambda:[])
    monkeypatch.setattr(ops,'owner_locks',lambda *_args,**_kwargs:[])
    old=ops.task('ordinary_archive','cached',state='waiting',observed=NOW-1000)
    old['_source_metadata_observed_at_utc']=ops.iso(NOW-600)
    def reader(kind,read,*,now):return [dict(old)] if kind=='ordinary_archive' else []
    result,_=ops.collect(tmp_path,{'operations':{'ordinary_archive_state_root':str(tmp_path)}},{},
        now=NOW,source_reader=reader)
    row=next(row for row in result['tasks'] if row['kind']=='ordinary_archive')
    assert row['checked_at_utc']==ops.iso(NOW-600) and row['observed_at_utc']==ops.iso(NOW-1000)
    assert '_source_metadata_observed_at_utc' not in row


def test_long_task_list_cannot_hide_current_archive_totals(monkeypatch,tmp_path):
    monkeypatch.setattr(ops,'MAX_TASKS',12)
    rows=[ops.task('registered_backup',f'pending-{i}',state='waiting',observed=NOW) for i in range(8)]
    rows += [ops.task('registered_backup',f'history-{i}',state='completed',observed=NOW,proof=True)
             for i in range(20)]
    rows += [ops.task('packed_archive_total','sum',state='completed',phase='archive_tier_totals',
        observed=NOW,proof=True,done_bytes=100,total_bytes=100,metrics={'archive_D_reclaimed_bytes':8192})]
    rows += [ops.task('retirement','old-reclaimed',state='completed',observed=NOW,proof=True,
        metrics={'reclaimed_allocated_bytes':4096})]
    rows += [ops.task('workspace_e_resize','verified-expansion',state='completed',
                     phase='windows_storage_verified',observed=NOW,proof=True)]
    rows += [ops.task('archive_workspace_headroom','verified-SDK-space',state='completed',
                     phase='archive_return_ready',observed=NOW,proof=True,
                     metrics={'archive_E_reclaimed_bytes':16384})]
    bybit = ops.task('source_local_repack_queue', 'bybit-retained', state='completed',
                     phase='source_local_D_existing_retained', observed=NOW, proof=True)
    bybit['subject'] = 'local-bybit'
    rows.append(bybit)
    missing_manifest = ops.task('migration_dependency', 'free-public-context', state='blocked',
        phase='source_dependency', observed=NOW, reason='incremental_base_missing')
    missing_manifest['subject'] = 'free-public-context'
    migration = ops.task('migration', 'migration', state='waiting', observed=NOW,
                         done_items=42, total_items=66)
    monkeypatch.setattr(ops,'backup_tasks',lambda *_args,**_kw:rows)
    monkeypatch.setattr(ops,'migration_tasks',lambda *_args,**_kw:[migration, missing_manifest])
    monkeypatch.setattr(ops,'retirement_tasks',lambda *_args,**_kw:[])
    monkeypatch.setattr(ops,'receiver_task',lambda *_args,**_kw:ops.task('receiver','missing'))
    monkeypatch.setattr(ops,'schedules',lambda:[])
    value,_=ops.collect(tmp_path,{}, {},now=NOW)
    totals=[r for r in value['tasks'] if r['kind']=='packed_archive_total']
    assert len(totals)==1 and totals[0]['metrics']['archive_D_reclaimed_bytes']==8192
    assert any(row['kind']=='retirement' and row['metrics']['reclaimed_allocated_bytes']==4096
               for row in value['tasks'])
    assert any(row['kind']=='workspace_e_resize' and row['complete_evidence'] for row in value['tasks'])
    assert any(row['kind']=='archive_workspace_headroom' and row['complete_evidence'] for row in value['tasks'])
    public_rows = ops.public_status(value,now=NOW)['tasks']
    assert any(row['kind']=='archive_workspace_headroom' for row in public_rows)
    assert any(row['phase']=='source_local_D_existing_retained' and row['complete_evidence']
               for row in public_rows)
    assert any(row['kind']=='migration' and row['progress']['completed_items']==42 for row in public_rows)
    assert any(row['subject']=='free-public-context' and row['reason_code']=='incremental_base_missing'
               and row['state']=='blocked' for row in public_rows)
    assert value['omitted_task_count']>0 and len(value['tasks'])==12


def test_priority_window_schedule_and_task_distinguish_checks_from_work():
    row = ops.task('staged_cold_attribution', 'fixed', state='blocked', phase='staged_cold_attributed',
                   observed=NOW, reason='staged_cold_unresolved')
    row['checked_at_utc'] = ops.iso(NOW)
    schedule = {'id': 'staged_cold_attribution', 'registered': True, 'timer_active': True,
        'owner_running': False, 'owner_state': 'inactive', 'owner_result': 'exec-condition',
        'next_check_at_utc': ops.iso(NOW+60), 'window_guard_reason': 'tw_day_trade_priority_window',
        'work_not_before_utc': ops.iso(NOW+3600)}
    raw = {'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW), 'tasks': [row], 'schedules': [schedule]}
    public = ops.public_status(raw, now=NOW)
    assert public['schedules'][0]['work_not_before_utc'] == ops.iso(NOW+3600)
    assert public['tasks'][0]['continuation']['next_check_at_utc'] == ops.iso(NOW+60)
    assert public['tasks'][0]['continuation']['work_not_before_utc'] == ops.iso(NOW+3600)
    assert public['tasks'][0]['eta']['state'] == 'blocked'
    assert public['tasks'][0]['eta']['completion_at_utc'] is None
    assert not any(item['id'] == 'staged_cold_attribution' for item in public['attention'])
    assert any(item['id'] == row['id'] for item in public['attention'])
    schedule['work_not_before_utc'] = ops.iso(NOW+90000)
    assert ops.public_status(raw, now=NOW)['schedules'][0]['work_not_before_utc'] is None
    schedule.update(work_not_before_utc=ops.iso(NOW+3600), owner_running=True)
    assert 'work_not_before_utc' not in ops.public_status(raw, now=NOW)['tasks'][0]['continuation']


@pytest.mark.parametrize('change', [
    {'window_guard_reason': None},
    {'work_not_before_utc': ops.iso(NOW)},
    {'work_not_before_utc': ops.iso(NOW+90000)},
    {'owner_state': 'failed'},
    {'owner_state': 'unknown'},
    {'owner_running': True},
    {'owner_result': 'exit-code'},
])
def test_only_current_verified_inactive_priority_pause_suppresses_owner_failure(change):
    schedule = {'id': 'source_local_repack_queue', 'registered': True, 'timer_active': True,
        'owner_running': False, 'owner_state': 'inactive', 'owner_result': 'exec-condition',
        'window_guard_reason': 'tw_day_trade_priority_window', 'work_not_before_utc': ops.iso(NOW+3600)}
    raw = {'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW), 'tasks': [], 'schedules': [schedule]}
    assert ops.public_status(raw, now=NOW)['attention'] == []
    schedule.update(change)
    issue, = ops.public_status(raw, now=NOW)['attention']
    skipped = (schedule['owner_state'] == 'inactive' and schedule['owner_running'] is False
               and schedule['owner_result'] == 'exec-condition')
    assert issue['id'] == schedule['id'] and issue['level'] == ('waiting' if skipped else 'blocked')
    if skipped:
        assert '前置條件未通過' in issue['message'] and '失敗' not in issue['message']
    else:
        assert '失敗' in issue['message'] or '未成功' in issue['message']


def test_priority_pause_does_not_hide_disabled_timer_or_stale_observer():
    schedule = {'id': 'source_local_repack_queue', 'registered': True, 'timer_active': False,
        'owner_running': False, 'owner_state': 'inactive', 'owner_result': 'exec-condition',
        'window_guard_reason': 'tw_day_trade_priority_window', 'work_not_before_utc': ops.iso(NOW+3600)}
    raw = {'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW), 'tasks': [], 'schedules': [schedule]}
    issue, = ops.public_status(raw, now=NOW)['attention']
    assert issue['id'] == schedule['id'] and '未啟用' in issue['message']
    issue, = ops.public_status(raw, now=NOW+ops.STALE_SECONDS+1)['attention']
    assert issue['id'] == 'observer'


def test_partial_associated_schedule_cannot_claim_all_work_is_time_gated():
    row = ops.task('source_local_repack_queue', 'fixed', state='waiting', observed=NOW)
    row['checked_at_utc'] = ops.iso(NOW)
    schedule = {'id': 'source_local_repack_queue', 'registered': True, 'timer_active': True,
        'owner_running': False, 'owner_state': 'inactive', 'owner_result': 'exec-condition',
        'next_check_at_utc': ops.iso(NOW+60), 'window_guard_reason': 'tw_day_trade_priority_window',
        'work_not_before_utc': ops.iso(NOW+3600)}
    raw = {'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW), 'tasks': [row], 'schedules': [schedule]}
    assert 'work_not_before_utc' not in ops.public_status(raw, now=NOW)['tasks'][0]['continuation']


def test_short_timer_due_time_and_next_minute_observation_do_not_become_a_retry_or_finish():
    row = work()
    row.update(state='waiting', checked_at_utc=ops.iso(NOW), observed_at_utc=ops.iso(NOW-1000),
               next_attempt_at_utc=ops.iso(NOW+600), continuation={'automatic': False, 'secret': '/private'})
    raw = {'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW), 'tasks': [row],
           'schedules': [{'id': 'retirement', 'registered': True, 'timer_active': True,
                          'next_check_at_utc': ops.iso(NOW-5), 'owner_running': False}]}
    public = ops.public_status(raw, now=NOW)
    actual = public['tasks'][0]
    assert actual['continuation'] == {
        'automatic': True, 'owner_running': False, 'schedule_labels': ['WSL 回收佇列'],
        'next_check_at_utc': None, 'check_due': True, 'mode': 'scheduled'}
    assert actual['next_observation_at_utc'] == ops.iso(NOW+60)
    assert actual['next_attempt_at_utc'] == ops.iso(NOW+600)
    assert actual['observed_at_utc'] == ops.iso(NOW-1000)
    assert actual['eta']['completion_at_utc'] is None
    assert public['schedules'][0]['scheduled_check_at_utc'] == ops.iso(NOW-5)
    assert public['schedules'][0]['check_due'] is True
    assert '/private' not in json.dumps(public)
    stale = ops.public_status(raw, now=NOW+301)['tasks'][0]
    assert stale['continuation']['automatic'] is False and not stale['continuation']['check_due']
    assert stale['next_observation_at_utc'] is None


def test_disabled_timer_cannot_promise_automatic_continuation_or_worker_activity():
    row = work(); row['checked_at_utc'] = ops.iso(NOW)
    raw = {'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW), 'tasks': [row],
           'schedules': [{'id': 'retirement', 'registered': True, 'timer_active': False,
                          'next_check_at_utc': None, 'owner_running': False}]}
    actual = ops.public_status(raw, now=NOW)['tasks'][0]
    assert actual['continuation']['mode'] == 'unconfirmed'
    assert actual['continuation']['automatic'] is False
    assert actual['continuation']['owner_running'] is False


def test_kernel_lock_waits_match_inodes_and_original_service_ancestry(tmp_path):
    import os
    backup = tmp_path/'backup'; backup.mkdir()
    versions = tmp_path/'versions'; versions.mkdir()
    lock = backup/'owner.lock'; lock.touch()
    # A lock file merely existing is not a busy lock.
    (versions/'owner.lock').touch()
    proc = tmp_path/'proc'; proc.mkdir()
    info = lock.stat()
    inode = f'{os.major(info.st_dev):02x}:{os.minor(info.st_dev):02x}:{info.st_ino}'
    (proc/'locks').write_text(f'4: FLOCK ADVISORY WRITE 89 {inode} 0 EOF\n4: -> FLOCK ADVISORY WRITE 99 {inode} 0 EOF\n')
    (proc/'89').mkdir(); (proc/'89'/'stat').write_text('89 (backup child) S 88 0 0')
    plan = [{'id': 'registered_backup', 'owner_pid': 88}, {'id': 'private_backup', 'owner_pid': 99}]
    result = ops.owner_locks({'operations': {'backup_state_root': str(backup), 'migration_state_root': str(versions)}}, plan, proc=proc)
    actual = next(r for r in result if r['id'] == 'backup_owner')
    assert actual == {'id': 'backup_owner', 'held': True, 'holder': 'registered_backup',
                      'waiter_count': 1, 'waiting': ['private_backup']}
    assert next(r for r in result if r['id'] == 'dataset_owner')['held'] is False
    assert str(tmp_path) not in json.dumps(result) and '89' not in json.dumps(result)


def test_lock_observation_rejects_redirected_or_unbounded_metadata(tmp_path):
    proc = tmp_path/'proc'; proc.mkdir()
    backup = tmp_path/'backup'; backup.mkdir()
    target = tmp_path/'real'; target.touch(); (backup/'owner.lock').symlink_to(target)
    config = {'operations': {'backup_state_root': str(backup), 'migration_state_root': str(tmp_path/'none')}}
    (proc/'locks').write_text('')
    assert ops.owner_locks(config, [], proc=proc) == []
    (proc/'locks').write_text('x'*(256*1024+1))
    assert ops.owner_locks(config, [], proc=proc) == []


def test_fresh_observer_keeps_real_blocker_ahead_of_old_counter_warning():
    row = work()
    row.update(state='blocked', reason='source_predecessor', checked_at_utc=ops.iso(NOW+1000))
    public = view(row, now=NOW+1000)
    actual = public['tasks'][0]
    assert actual['eta']['state'] == 'blocked' and actual['eta']['reason'] == 'source_predecessor'
    assert actual['progress_stale'] is True and actual['stale'] is False
    assert '前一來源' in public['attention'][0]['message']


def test_schedule_failures_disabled_and_continuous_owners_are_actionable():
    raw = {'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW), 'schedules': [
        {'id': 'private_backup', 'registered': True, 'timer_active': True, 'owner_state': 'failed', 'owner_result': 'exit-code', 'exit_code': 7},
        {'id': 'registered_backup', 'registered': True, 'timer_active': False, 'owner_state': 'inactive'},
        {'id': 'lakehouse', 'registered': True, 'mode': 'continuous', 'owner_running': False, 'owner_state': 'inactive'},
        {'id': 'cold_tiers', 'registered': True, 'timer_active': True, 'owner_state': 'inactive', 'owner_result': 'success'}]}
    result = ops.public_status(raw, now=NOW)
    assert {r['id'] for r in result['attention']} == {'private_backup', 'registered_backup', 'lakehouse'}
    assert result['schedules'][0]['exit_code'] == 7
    assert '重新啟動' not in json.dumps(result, ensure_ascii=False)


def test_publication_veto_keeps_old_receipt_clock_and_never_exports_raw_errors(tmp_path):
    path = tmp_path / 'latest.json'
    save(path, {'schema_version': 1, 'dataset': 'tw-public', 'status': 'failed', 'return_code': 75,
        'completed_at_taipei': ops.iso(NOW - 14400), 'materialization_performed': False,
        'runtime_link_changed': False, 'error': '/private/secret',
        'blocking_findings': ['stale_official_symbol_build_receipt', ['/private/secret']]})
    receipt = ops.public_cold_publication_observation(path)
    assert receipt['reason_codes'] == ['stale_official_symbol_build_receipt']
    raw = {'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW),
        'public_cold_publication': receipt, 'schedules': [{
            'id': 'public_cold_publish', 'registered': True, 'timer_active': True,
            'owner_state': 'failed', 'owner_result': 'exit-code', 'exit_code': 75}]}
    issue = ops.public_status(raw, now=NOW)['attention'][0]
    assert issue['last_report_at_utc'] == ops.iso(NOW - 14400)
    assert '最近一次發布收據' in issue['message'] and '原建置器' in issue['message']
    assert '/private/secret' not in json.dumps(receipt) + json.dumps(issue)
    receipt['observed_at_utc'] = ops.iso(NOW + 121)
    issue = ops.public_status(raw, now=NOW)['attention'][0]
    assert issue['last_report_at_utc'] is None and '最近一次發布收據' not in issue['message']
    receipt['observed_at_utc'] = ops.iso(NOW - 14400)
    raw['schedules'][0].update(owner_state='inactive', owner_result='success', exit_code=0)
    assert not ops.public_status(raw, now=NOW)['attention']


@pytest.mark.parametrize('field,value', [('schema_version', 2), ('dataset', 'unknown'),
    ('status', 'ok'), ('return_code', 1), ('runtime_link_changed', True),
    ('materialization_performed', True), ('local_publication_committed', True)])
def test_publication_failure_projection_requires_original_veto_scope(tmp_path, field, value):
    data = {'schema_version': 1, 'dataset': 'tw-public', 'status': 'failed', 'return_code': 75,
        'completed_at_taipei': ops.iso(NOW), 'materialization_performed': False,
        'runtime_link_changed': False, 'blocking_findings': ['stale_official_symbol_build_receipt']}
    data[field] = value
    save(tmp_path / 'latest.json', data)
    assert ops.public_cold_publication_observation(tmp_path / 'latest.json') == {}


def test_boot_audit_reports_bounded_failure_causes_with_original_clock(tmp_path):
    path = tmp_path / 'latest.json'
    save(path, {'observed_at_utc': ops.iso(NOW - 15), 'boot_recovery': {
        'unavailable_critical_owners': ['stockagent-finmind-sponsor.service', '/private/secret'],
        'lakehouse_control': {'required': True, 'receipts_fresh': False,
            'loaded_worker_matches_current_code': False, 'workflow_queries_verified': False}}})
    audit = ops.boot_audit_observation(path)
    assert audit['observed_at_utc'] == ops.iso(NOW - 15)
    raw = {'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW), 'boot_audit': audit,
           'schedules': [{'id': 'boot_recovery', 'registered': True, 'timer_active': True,
                          'owner_state': 'failed', 'owner_result': 'exit-code'}]}
    issue = ops.public_status(raw, now=NOW)['attention'][0]
    assert issue['last_report_at_utc'] == ops.iso(NOW - 15)
    assert 'FinMind' in issue['message'] and '回執過期' in issue['message']
    assert '版本' in issue['message'] and '尚未驗證' in issue['message']
    assert '/private/secret' not in json.dumps(issue)
    raw['boot_audit']['reason_codes'].append(['/private/secret'])
    assert '/private/secret' not in json.dumps(ops.public_status(raw, now=NOW))
    raw['boot_audit']['observed_at_utc'] = ops.iso(NOW - 721)
    old = ops.public_status(raw, now=NOW)['attention'][0]
    assert 'FinMind' not in old['message'] and old['last_report_at_utc'] is None


@pytest.mark.parametrize('mode', ['disabled', 'enabled', 'missing', 'failed'])
def test_disabled_legacy_finmind_is_not_misreported_as_failed_replacement(tmp_path, mode):
    units = ('stockagent-finmind-free.service', 'stockagent-finmind-sponsor.service',
             'stockagent-finmind-complement.service')
    states = {unit: {'UnitFileState': 'disabled', 'ActiveState': 'inactive'} for unit in units}
    if mode == 'enabled':
        states[units[0]]['UnitFileState'] = 'enabled'
    elif mode == 'missing':
        states.pop(units[0])
    elif mode == 'failed':
        states[units[0]]['ActiveState'] = 'failed'
    path = tmp_path / 'latest.json'
    save(path, {'observed_at_utc': ops.iso(NOW - 15), 'boot_recovery': {
        'unavailable_critical_owners': list(units), 'production_owner_states': states,
        'lakehouse_control': {'required': True, 'receipts_fresh': False}}})
    audit = ops.boot_audit_observation(path)
    assert audit['observed_at_utc'] == ops.iso(NOW - 15)
    expected = 'finmind_disabled' if mode == 'disabled' else 'finmind_inactive'
    assert expected in audit['reason_codes'] and 'lakehouse_receipts_stale' in audit['reason_codes']
    raw = {'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW), 'boot_audit': audit,
           'schedules': [{'id': 'boot_recovery', 'registered': True, 'timer_active': True,
                          'owner_state': 'failed', 'owner_result': 'exit-code'}]}
    issue = ops.public_status(raw, now=NOW)['attention'][0]
    assert issue['level'] == 'blocked' and '回執過期' in issue['message']
    if mode == 'disabled':
        assert '常駐服務目前停用' in issue['message'] and '有限任務' in issue['message']
        assert '下載服務有未運行項目' not in issue['message']


def test_public_lock_projection_and_stale_observer_do_not_leak_or_invent_facts():
    raw = {'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW), 'owner_locks': [
        {'id': 'backup_owner', 'held': True, 'holder': 'registered_backup', 'waiter_count': 1,
         'waiting': ['private_backup', '/private/secret'], 'pid': 998877, 'path': '/secret/path'},
        {'id': '/secret/path', 'held': True}], 'schedules': [
        {'id': 'private_backup', 'owner_pid': 998877, 'owner_result': [], 'exit_code': 'SECRET'}]}
    result = ops.public_status(raw, now=NOW)
    assert 'private/secret' not in json.dumps(result) and '998877' not in json.dumps(result)
    assert result['owner_locks'][0]['waiting_labels'] == ['私有冷庫備份']
    assert result['attention'][0]['level'] == 'waiting'
    assert '死鎖' in result['attention'][0]['message']
    stale = ops.public_status(raw, now=NOW+301)
    assert stale['attention'][0]['id'] == 'observer'
    assert stale['owner_locks'][0]['held'] is None and stale['owner_locks'][0]['waiter_count'] is None


def test_flow_reports_only_enrolled_work_and_cannot_promote_liveness_to_acceptance():
    row = work(); row.update(kind='migration', state='running', owner_state='active')
    result = view(row)
    recovery = next(r for r in result['flow'] if r['id'] == 'recover')
    assert recovery['state'] == 'running' and recovery['depends_on'] == ['publish']
    assert all(r['scope'] == 'enrolled_current_work_only' for r in result['flow'])
    assert '未知' in result['remote_schedule_message']


def test_source_publication_blockers_remain_visible_during_another_sources_recovery():
    recovery = work(); recovery.update(kind='migration', state='running', owner_state='active')
    blocked = ops.task('migration_dependency', 'mutable-source', state='blocked',
                       phase='source_inventory', observed=NOW, reason='source_changed')
    result = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW),
                                'tasks': [recovery, blocked]}, now=NOW)
    publish = next(row for row in result['flow'] if row['id'] == 'publish')
    assert publish['state'] == 'blocked' and publish['blocked_tasks'] == 1
    assert publish['known_current_step_completion_at_utc'] is None
    assert next(row for row in result['flow'] if row['id'] == 'recover')['state'] == 'running'


def test_flow_estimate_is_scoped_to_measured_steps_and_keeps_unknown_work():
    measured = work(); measured.update(kind='migration', state='running', owner_state='active')
    _, history = ops.estimate(measured, {}, now=NOW)
    measured['completed_bytes'] += 100
    measured['observed_at_utc'] = ops.iso(NOW + 60)
    measured['checked_at_utc'] = ops.iso(NOW + 60)
    measured['eta'], _ = ops.estimate(measured, history, now=NOW + 60)
    waiting = ops.task('migration', 'another', state='waiting', phase='dataset_reconstruction', observed=NOW + 60)
    waiting.update(checked_at_utc=ops.iso(NOW + 60), owner_state='active')
    waiting['eta'], _ = ops.estimate(waiting, {}, now=NOW + 60)
    result = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW + 60),
                                'tasks': [measured, waiting]}, now=NOW + 60)
    recovery = next(r for r in result['flow'] if r['id'] == 'recover')
    assert recovery['pending_tasks'] == 2 and recovery['estimated_current_steps'] == 1
    assert recovery['unestimated_tasks'] == 1 and recovery['known_current_step_completion_at_utc']
    assert 'completion_at_utc' not in recovery  # This is not a whole-stage forecast.


def test_completed_enrolled_handoff_does_not_hide_other_source_coverage():
    staged = ops.task('workspace_source_staging', 'one', state='completed',
                      phase='workspace_source_copy_verified', observed=NOW, proof=True)
    staged['subject'] = 'crypto-etf-history'
    other = ops.task('workspace_source_staging', 'two', state='waiting', observed=NOW)
    other['subject'] = 'tw-futures-prepared'
    handoff = ops.task('workspace_source_handoff', 'one', state='completed',
                       phase='provider_workspace_completed', observed=NOW, proof=True)
    handoff['subject'] = 'crypto-etf-history'
    result = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW),
                                'tasks': [staged, other, handoff]}, now=NOW)
    flow = next(row for row in result['flow'] if row['id'] == 'e_handoff')
    assert flow['completed_tasks'] == 1 and flow['pending_tasks'] == 0
    assert flow['unassessed_source_count'] == 1 and flow['state'] == 'blocked'
    assert flow['unassessed_source_labels'] == [ops.SUBJECTS['tw-futures-prepared']]
    assert '未由此交接器' in flow['condition'] or '尚未登錄交接' in flow['condition']


def test_handoff_remains_running_when_registered_source_is_actively_advancing():
    staged = ops.task('workspace_source_staging', 'one', state='completed',
                      phase='workspace_source_copy_verified', observed=NOW, proof=True)
    staged['subject'] = 'crypto-etf-history'
    other = ops.task('workspace_source_staging', 'two', state='waiting', observed=NOW)
    other['subject'] = 'tw-futures-prepared'
    handoff = ops.task('workspace_source_handoff', 'one', state='running',
                       phase='source_handoff_initial', observed=NOW, done_items=3, total_items=10)
    handoff.update(subject='crypto-etf-history', owner_state='active')
    result = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW),
                                'tasks': [staged, other, handoff]}, now=NOW)
    flow = next(row for row in result['flow'] if row['id'] == 'e_handoff')
    assert flow['state'] == 'running' and flow['unassessed_source_count'] == 1


def test_previous_copy_recheck_uses_real_file_counter_when_byte_work_is_unknown():
    row = ops.task('workspace_source_staging', 'fixed', state='running', phase='workspace_seed_recheck',
                   observed=NOW, generation='fixed', done_items=100, total_items=1000,
                   total_bytes=100000)
    _, history = ops.estimate(row, {}, now=NOW)
    row.update(completed_items=220, observed_at_utc=ops.iso(NOW+60), checked_at_utc=ops.iso(NOW+60))
    row['eta'], _ = ops.estimate(row, history, now=NOW+60)
    assert row['eta']['state'] == 'estimated' and row['eta']['unit'] == 'items'
    assert row['eta']['remaining_seconds'] == 390
    public = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW+60),
                                'tasks': [row]}, now=NOW+60)['tasks'][0]
    assert public['progress']['metric'] == 'items' and public['progress']['percent'] == 22.0
    assert public['eta']['completion_at_utc'] and not public['complete_evidence']


def test_missed_estimate_does_not_claim_the_owner_made_no_progress():
    row = work()
    row.update(checked_at_utc=ops.iso(NOW), observed_at_utc=ops.iso(NOW),
               eta={'state': 'estimated', 'unit': 'bytes', 'completion_at_utc': ops.iso(NOW-1)})
    public = ops.public_status({'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW),
                                 'tasks': [row]}, now=NOW)['tasks'][0]
    assert public['eta']['state'] == 'sampling'
    assert public['eta']['reason'] == 'forecast_overdue'
    assert '原預估時間已過' in public['eta']['message']


def test_elapsed_forecast_requires_new_sample_before_declaring_stall():
    row = ops.task('source_repack_retirement', 'fixed', state='running',
                   phase='source_repack_retirement_unlink', generation='fixed-plan',
                   observed=NOW, done_items=100, total_items=300)
    _, history = ops.estimate(row, {}, now=NOW)
    row.update(observed_at_utc=ops.iso(NOW+60), completed_items=200)
    eta, history = ops.estimate(row, history, now=NOW+60)
    assert eta['state'] == 'estimated' and eta['remaining_seconds'] == 60
    eta, history = ops.estimate(row, history, now=NOW+121)
    assert eta['state'] == 'sampling' and eta['reason'] == 'forecast_overdue'
    assert eta['remaining_seconds'] is None
    row.update(observed_at_utc=ops.iso(NOW+360))
    eta, _ = ops.estimate(row, history, now=NOW+360)
    assert eta['state'] == 'stalled' and eta['reason'] == 'no_recent_progress'


def test_d_cold_tier_reserve_warning_is_fresh_scoped_and_not_a_restore_failure():
    gib = 1024**3
    raw = {'contract': ops.CONTRACT, 'observed_at_utc': ops.iso(NOW), 'tasks': [],
           'cold_capacity_check': {'observed_at_utc': ops.iso(NOW), 'available_bytes': 30*gib,
                                   'cold_tier_reserve_bytes': 64*gib}}
    notice, = [entry for entry in ops.public_status(raw, now=NOW)['attention']
               if entry['id'] == 'd_cold_tier_capacity']
    assert '尚差 34.00 GiB' in notice['message'] and '冷區壓縮整理' in notice['message']
    assert '不代表已開始的 D 讀取還原停止' in notice['message']
    assert 'E 傳輸' in notice['message']
    raw['cold_capacity_check']['observed_at_utc'] = ops.iso(NOW-301)
    assert not any(entry['id'] == 'd_cold_tier_capacity'
                   for entry in ops.public_status(raw, now=NOW)['attention'])
    raw['cold_capacity_check'].update(observed_at_utc=ops.iso(NOW), available_bytes=64*gib)
    assert not any(entry['id'] == 'd_cold_tier_capacity'
                   for entry in ops.public_status(raw, now=NOW)['attention'])
