import json
import time

from stockagent.data_sync import storage_progress as progress


def receipt(tmp_path, entry):
    value = {'contract': 'stockagent.packed_object_placement.v1.queue',
             'observed_at_epoch': time.time(), 'entries': [entry],
             'totals': {'datasets': [{'dataset': 'local-tw-minute',
                 'retired_D_allocated_bytes': 4096}]}}
    (tmp_path/'status.json').write_text(json.dumps(value))


def test_wave_progress_stays_separate_from_the_whole_head_and_private_details(tmp_path):
    receipt(tmp_path, {'dataset': 'local-tw-minute', 'state': 'running',
        'manifest_sha256': 'a'*64, 'current_head_bytes': 500, 'already_placed_bytes': 50,
        'progress': {'stage': 'copying_old_D_archive_to_E', 'completed_bytes': 40,
                     'total_bytes': 100, 'completed_objects': 2, 'total_objects': 5,
                     'wave_identity': 'b'*64}, 'reason': '/private/source/no-public-path'})
    row, = progress.packed_archive_placement_tasks(tmp_path)
    assert row['total_bytes'] == 100 and not row['complete_evidence']
    public = progress.public_status({'contract': progress.CONTRACT,
        'observed_at_utc': progress.iso(time.time()), 'tasks': [row]})
    published, = public['tasks']
    assert published['progress']['percent'] == 40
    assert published['metrics']['archive_head_bytes'] == 500
    assert published['metrics']['archive_D_reclaimed_bytes'] == 4096
    assert '/private' not in json.dumps(public)
    assert '不代表全部遷移完成' in published['scope']


def test_only_the_completed_bound_wave_claims_completion(tmp_path):
    entry = {'dataset': 'local-tw-minute', 'state': 'wave_completed',
             'progress': {'completed_bytes': 100, 'total_bytes': 100,
                          'completed_objects': 5, 'total_objects': 5}}
    receipt(tmp_path, entry)
    row, = progress.packed_archive_placement_tasks(tmp_path)
    assert row['complete_evidence'] and row['state'] == 'completed'
    entry['progress']['completed_bytes'] = 99
    receipt(tmp_path, entry)
    row, = progress.packed_archive_placement_tasks(tmp_path)
    assert not row['complete_evidence']


def test_a_fully_placed_fixed_head_is_not_a_permanent_wait_or_whole_history_completion(tmp_path):
    entry={'dataset':'local-tw-minute','state':'current_head_placed_or_shared',
        'current_head_objects':2,'already_placed_objects':2,'current_head_bytes':100,
        'already_placed_bytes':100,'remaining_objects':0,'remaining_bytes':0,'pending_handoffs':0,
        'shared_D_names_retained':0,'oversized_objects_retained':0,'historical_missing_objects':0}
    receipt(tmp_path,entry)
    row,=progress.packed_archive_placement_tasks(tmp_path)
    assert row['complete_evidence'] and row['phase']=='archive_head_done' and row['completed_bytes']==100
    public=progress.public_status({'contract':progress.CONTRACT,'observed_at_utc':progress.iso(time.time()),
        'tasks':[row]})['tasks'][0]
    assert '不代表全部遷移完成' in public['scope']
    entry.update(shared_D_names_retained=1,remaining_objects=1,remaining_bytes=50,already_placed_objects=1)
    receipt(tmp_path,entry)
    row,=progress.packed_archive_placement_tasks(tmp_path)
    assert not row['complete_evidence']


def test_reader_rollout_and_capacity_wait_are_visible_without_invented_eta(tmp_path):
    (tmp_path/'status.json').write_text(json.dumps({
        'contract': 'stockagent.packed_object_placement.v1.queue',
        'state': 'waiting_reader_rollout', 'observed_at_epoch': time.time()}))
    row, = progress.packed_archive_placement_tasks(tmp_path)
    assert row['reason'] == 'archive_reader_rollout' and row['completed_bytes'] is None
    receipt(tmp_path, {'dataset': 'local-tw-minute', 'state': 'blocked',
                       'error_type': 'CapacityDeferred', 'bytes_in_wave': 100})
    row, = progress.packed_archive_placement_tasks(tmp_path)
    assert row['reason'] == 'archive_tier_capacity' and not row['complete_evidence']


def test_retired_E_copy_does_not_erase_cumulative_D_reclamation(tmp_path, monkeypatch):
    from stockagent.data_sync.packed_object_placement import Locations
    (tmp_path/'status.json').write_text(json.dumps({
        'contract':'stockagent.packed_object_placement.v1.queue',
        'observed_at_epoch':time.time(),'entries':[]}))
    states = [{'dataset':'local-tw-minute','state':'E_authoritative',
               'files':2,'bytes':100,'retired_D_allocated_bytes':8192},
              {'dataset':'local-tw-minute','state':'E_retired',
               'files':1,'bytes':50,'retired_D_allocated_bytes':4096}]
    monkeypatch.setattr(Locations,'totals',lambda _self:{'datasets':states})
    row,=progress.packed_archive_placement_tasks(tmp_path)
    assert row['completed_bytes']==100 and row['completed_items']==2
    assert row['metrics']['archive_D_reclaimed_bytes']==12288
    states[0]['state']='E_retired'
    row,=progress.packed_archive_placement_tasks(tmp_path)
    assert row['completed_bytes']==0 and row['completed_items']==0
    assert row['metrics']['archive_D_reclaimed_bytes']==12288


def test_daily_archive_slot_reports_its_next_start_without_a_completion_estimate(tmp_path):
    from datetime import datetime
    repo=tmp_path/'repo'
    (repo/'configs').mkdir(parents=True)
    (repo/'configs/columnar_storage.json').write_text(json.dumps({'dataset_version_lifecycle':{
        'daily_merge_window':{'timezone':'Asia/Taipei','start_hour':3,'end_hour':7},
        'ordinary_history_retention':'current-and-research-pins'}}))
    stamp=datetime.fromisoformat('2026-11-10T21:00:00+08:00').timestamp()
    row,=progress.ordinary_archive_tasks(repo,tmp_path/'state',now=stamp)
    assert row['state']=='waiting' and not row['complete_evidence']
    assert progress.timestamp(row['next_attempt_at_utc'])==datetime.fromisoformat('2026-11-11T03:00:00+08:00').timestamp()
    assert row['total_items'] is None


def test_switching_cohorts_keeps_other_dataset_blockers_and_original_clocks(tmp_path):
    stamp=time.time()
    value={'contract':'stockagent.packed_object_placement.v1.queue','observed_at_epoch':stamp,
        'dataset_observations':{'local-tw-public':{
            'dataset':'local-tw-public','state':'blocked','reason':'/private/no-public-path',
            'observed_at_epoch':stamp-600,'bytes_in_wave':100}},
        'entries':[{'dataset':'finlab-research','state':'running','observed_at_epoch':stamp-10,
            'progress':{'completed_bytes':20,'total_bytes':200,'completed_objects':1,'total_objects':10}}]}
    (tmp_path/'status.json').write_text(json.dumps(value))
    rows={row['subject']:row for row in progress.packed_archive_placement_tasks(tmp_path)}
    old,current=rows['local-tw-public'],rows['finlab-research']
    assert old['state']=='blocked' and old['reason']=='archive_tier_failed'
    assert old['observed_at_utc']==progress.iso(stamp-600)
    assert current['state']=='running' and current['observed_at_utc']==progress.iso(stamp-10)
    public=progress.public_status({'contract':progress.CONTRACT,'observed_at_utc':progress.iso(stamp),
        'tasks':list(rows.values())},now=stamp)
    assert '/private' not in json.dumps(public)


def test_previous_running_cohort_does_not_borrow_the_current_owner_activity(tmp_path):
    stamp=time.time()
    retained={'dataset':'local-tw-minute','state':'running','observed_at_epoch':stamp-600,
        'progress':{'completed_bytes':40,'total_bytes':100,'completed_objects':2,'total_objects':5}}
    value={'contract':'stockagent.packed_object_placement.v1.queue','observed_at_epoch':stamp,
        'dataset_observations':{'local-tw-minute':retained},'entries':[]}
    (tmp_path/'status.json').write_text(json.dumps(value))
    row,=progress.packed_archive_placement_tasks(tmp_path)
    assert row['state']=='waiting' and row['phase']=='archive_tier_wait'
    assert not row['complete_evidence'] and row['completed_bytes']==40
    assert row['observed_at_utc']==progress.iso(stamp-600)
    value['entries']=[{**retained,'observed_at_epoch':stamp,'state':'checking','progress':{}}]
    (tmp_path/'status.json').write_text(json.dumps(value))
    row,=progress.packed_archive_placement_tasks(tmp_path)
    assert row['state']=='running' and row['phase']=='archive_tier_check'
    assert row['completed_bytes'] is None and row['observed_at_utc']==progress.iso(stamp)


def test_daily_archive_public_receipt_has_reclaimed_space_and_no_private_error(tmp_path):
    from datetime import datetime
    repo=tmp_path/'repo'
    (repo/'configs').mkdir(parents=True)
    (repo/'configs/columnar_storage.json').write_text(json.dumps({'dataset_version_lifecycle':{
        'daily_merge_window':{'timezone':'Asia/Taipei','start_hour':3,'end_hour':7},
        'ordinary_history_retention':'current-and-research-pins','ordinary_history_migration_catchup':True}}))
    state=tmp_path/'state';state.mkdir()
    stamp=datetime.fromisoformat('2026-11-10T21:00:00+08:00').timestamp()
    (state/'status.json').write_text(json.dumps({'contract':'stockagent.ordinary_archive_cycle.v1',
        'day':'migration-catchup','state':'waiting','observed_at_epoch':stamp,
        'owners':[{'dataset':'one'}],'completed':{'one':{'coverage_protected_versions':2}},
        'reason':'/private/raw-secret.csv','totals':{'versions_removed':4,
        'estimated_allocated_bytes_reclaimed':8192}}))
    rows=progress.ordinary_archive_tasks(repo,state,now=stamp)
    public=progress.public_status({'contract':progress.CONTRACT,'observed_at_utc':progress.iso(stamp),'tasks':rows},now=stamp)
    row,=public['tasks']
    assert row['metrics']['ordinary_history_versions_removed']==4
    assert row['metrics']['ordinary_history_coverage_protected']==2
    assert 'raw-secret' not in json.dumps(public)
    assert row['reason']==progress.REASONS['ordinary_archive_retry'] and not row['complete_evidence']


def test_current_retirement_lock_wait_is_not_replaced_by_another_sources_protected_history(tmp_path):
    repo=tmp_path/'repo';(repo/'configs').mkdir(parents=True)
    (repo/'configs/columnar_storage.json').write_text(json.dumps({'dataset_version_lifecycle':{
        'daily_merge_window':{'timezone':'Asia/Taipei','start_hour':3,'end_hour':7},
        'ordinary_history_retention':'current-and-research-pins','ordinary_history_migration_catchup':True}}))
    (tmp_path/'status.json').write_text(json.dumps({'contract':'stockagent.ordinary_archive_cycle.v1',
        'state':'waiting','observed_at_epoch':time.time(),'reason':'retirement owner busy: cycle.lock',
        'owners':[{'dataset':'current'},{'dataset':'other'}],
        'completed':{'other':{'coverage_protected_versions':1}}}))
    row,=progress.ordinary_archive_tasks(repo,tmp_path,now=time.time())
    assert row['reason']=='ordinary_archive_owner_busy'
    assert row['metrics']['ordinary_history_coverage_protected']==1
