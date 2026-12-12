import copy
import json

import pytest

from stockagent.data_sync import offline_sdk_forecast as forecast


NOW=1794895200.0


def fixture():
    model={'contract':forecast.CONTRACT,'boot_id':'current-boot','source_identity':'a'*64,
        'index_sha256':'b'*64,'measured_at_epoch':NOW-60,'valid_for_seconds':21600,
        'sample_count':3,'files':1000,'logical_bytes':10000,'sealed_pack_files':200,
        'encoded_upper_bytes':20000,'rates':{key:{'slow':10,'typical':20,'fast':30}
            for key in ('pack','namespace','metadata','inventory','d_bytes','c_plan','c_retire')},
        'reader_seconds':30,'handoff_seconds':60,'cleanup_seconds':60}
    owner={'dataset':'offline-workset-shioaji-sdk','files':999,'logical_bytes':10000,
        'source_identity':'a'*64,'index_sha256':'b'*64}
    row={'state':'running','phase':'offline_replay_pack','observed_at_utc':forecast.iso(NOW),
         'completed_items':400,'metrics':{'candidate_sdk_writer_ready':1,'candidate_source_indexed':1},
         'eta':{'state':'estimated','remaining_seconds':30,'fastest_seconds':20,'slowest_seconds':50}}
    return model,owner,row


@pytest.mark.parametrize('field,value',[('boot_id','old-boot'),('index_sha256','c'*64),
    ('source_identity','c'*64),('measured_at_epoch',NOW-86401),('files',2000),('sealed_pack_files',-1),
    ('reader_seconds',float('nan')),('valid_for_seconds',0)])
def test_calibration_requires_current_exact_owner_generation(field,value):
    model,owner,_=fixture();model[field]=value
    assert forecast.bound_model(model,owner,boot_id='current-boot',now=NOW) is None


def test_calibration_rejects_invalid_or_inverted_rates():
    model,owner,_=fixture()
    for bad in ({'slow':30,'typical':20,'fast':10},{'slow':1,'typical':True,'fast':3},[]):
        value=copy.deepcopy(model);value['rates']['pack']=bad
        assert forecast.bound_model(value,owner,boot_id='current-boot',now=NOW) is None


def test_whole_forecast_includes_downstream_work_and_ordered_intervals():
    model,owner,row=fixture()
    bound=forecast.bound_model(model,owner,boot_id='current-boot',now=NOW)
    result=forecast.estimate(row,bound,owner_stage='streaming_source_into_E_packs',now=NOW)
    assert result['state']=='estimated' and result['remaining_seconds']>row['eta']['remaining_seconds']
    assert result['fastest_seconds']<=result['remaining_seconds']<=result['slowest_seconds']
    stages=result['stages']
    assert all(x['state']=='completed' and x['completion_at_utc'] is None for x in stages[:2])
    ends=[forecast.stamp(x['completion_at_utc']) for x in stages[2:]]
    assert ends==sorted(ends) and stages[-1]['id']=='retire'
    assert result['uses_current_phase_rate'] is True


@pytest.mark.parametrize('stage,phase,seconds',[
    ('rechecking_source_namespace','offline_working_namespace_recheck',80),
    ('writing_E_inventory','offline_working_archive_inventory',30),
])
def test_distinct_pack_substages_still_use_their_measured_remaining_work(stage,phase,seconds):
    model,_,row=fixture();row['phase']=phase
    result=forecast.estimate(row,model,owner_stage=stage,now=NOW)
    repack=next(value for value in result['stages'] if value['id']=='repack')
    assert repack['state']=='running'
    assert forecast.stamp(repack['completion_at_utc'])==pytest.approx(NOW+seconds)


@pytest.mark.parametrize('owner_stage,phase,seconds',[
    ('retirement_source_namespace','offline_retirement_recheck',130),
    ('retirement_planning','offline_retirement_recheck',80),
    ('retirement_plan_recheck','offline_retirement_recheck',80),
    ('retiring_C_payload','offline_replay_retire',30),
])
def test_C_namespace_and_plan_are_counted_once_and_use_their_own_remaining_work(owner_stage,phase,seconds):
    model,owner,row=fixture()
    row['phase']=phase
    row['metrics'].update({flag:1 for key,flag in forecast.STAGES if key!='retire'})
    result=forecast.estimate(row,model,owner_stage=owner_stage,now=NOW)
    assert forecast.stamp(result['stages'][-1]['completion_at_utc'])==pytest.approx(NOW+seconds)


def test_resume_forecast_only_charges_pending_C_files_after_plan_check():
    model, _, row = fixture()
    row['phase'] = 'offline_retirement_recheck'
    row['metrics'].update({flag:1 for key,flag in forecast.STAGES if key!='retire'})
    row['metrics'].update(candidate_C_files_reclaimed=400,candidate_C_files_total=998)
    projected = forecast.estimate(row,model,owner_stage='retirement_plan_recheck',now=NOW)
    assert forecast.stamp(projected['completion_at_utc']) == pytest.approx(NOW+30+598/20)


def test_dependency_recheck_and_expired_calibration_keep_correct_SDK_status():
    model, _, row = fixture()
    row['metrics'].update({flag:1 for key,flag in forecast.STAGES if key!='retire'})
    row['phase'] = 'offline_retirement_dependencies'
    checking = forecast.estimate(row,model,owner_stage='checking_C_retirement_dependencies',now=NOW)
    assert checking['state'] == 'sampling' and 'completion_at_utc' not in checking
    row['phase'] = 'offline_replay_retire'
    live = forecast.estimate(row,None,owner_stage='retiring_C_payload',now=NOW)
    assert forecast.public(live,now=NOW)['state'] == 'estimated'
    assert live['uses_current_phase_rate'] and live['remaining_seconds'] == 30
    row.update(complete_evidence=True,state='completed')
    assert forecast.estimate(row,None,owner_stage='retiring_C_payload',now=NOW)['state'] == 'completed'


@pytest.mark.parametrize('remaining',[0,None,-1,True,float('nan')])
def test_finished_or_invalid_current_duration_cannot_break_the_whole_projection(remaining):
    model,owner,row=fixture();row['eta']['remaining_seconds']=remaining
    result=forecast.estimate(row,model,owner_stage='checking_source_namespace',now=NOW)
    assert result['state']=='estimated' and result['remaining_seconds']>=0
    assert result['uses_current_phase_rate'] is (remaining == 0 and type(remaining) is int)


@pytest.mark.parametrize('state',['waiting','blocked'])
def test_waits_never_invent_a_start_or_whole_completion_date(state):
    model,_,row=fixture();row['state']=state
    result=forecast.estimate(row,model,owner_stage='streaming_source_into_E_packs',now=NOW)
    assert result['state']==state and not result.get('completion_at_utc')


def test_stale_and_stalled_progress_invalidates_whole_projection():
    model,_,row=fixture();row['observed_at_utc']=forecast.iso(NOW-301)
    assert forecast.estimate(row,model,owner_stage='streaming_source_into_E_packs',now=NOW)['state']=='stale'
    row['observed_at_utc']=forecast.iso(NOW);row['eta']['state']='stalled'
    assert forecast.estimate(row,model,owner_stage='streaming_source_into_E_packs',now=NOW)['state']=='stalled'


def test_public_whitelist_hides_calibration_and_absolute_source_paths():
    model,_,row=fixture()
    result=forecast.estimate(row,model,owner_stage='streaming_source_into_E_packs',now=NOW)
    result.update(source_path='/private/source',pid=1234,model=model)
    result['stages'][2]['path']='/private/archive'
    public=forecast.public(result,now=NOW)
    text=json.dumps(public)
    assert public['state']=='estimated' and len(public['stages'])==len(forecast.STAGES)
    assert '/private' not in text and 'index_sha256' not in text and 'pid' not in text
    again=forecast.public(public,now=NOW+30)
    assert again['state']=='estimated' and again['completion_at_utc']==public['completion_at_utc']
    assert again['slowest_completion_at_utc']==public['slowest_completion_at_utc']
    assert again['fastest_completion_at_utc']==public['fastest_completion_at_utc']
    assert again['remaining_seconds']==public['remaining_seconds']-30
    assert forecast.public(result,now=NOW+301)['state']=='stale'
    assert forecast.public(result,now=NOW,blocked=True)['state']=='blocked'


def test_public_rejects_reordered_or_unknown_stages():
    model,_,row=fixture()
    result=forecast.estimate(row,model,owner_stage='streaming_source_into_E_packs',now=NOW)
    result['stages'][0]['id']='private-path'
    assert forecast.public(result,now=NOW) is None
