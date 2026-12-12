import hashlib
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from scripts import migrate_source_working_storage as maintenance
from stockagent.data.source_working_progress import estimate,load_cohort,summarize
from stockagent.data.working_parquet import reference_path,store_table


def inventory(tmp_path,rows):
    path = tmp_path/'cohort.json'
    path.write_text(json.dumps({'contract':'all_source_working_storage_census_v1',
        'code_stable':True,'observed_at_utc':'2026-11-16T00:00:00+00:00','roots':rows}))
    return path


def fixture_root(tmp_path,monkeypatch,count=3):
    from scripts import check_outside_tw_opening_resource_window as gate
    monkeypatch.setattr(maintenance,'REPO',tmp_path)
    monkeypatch.setattr(gate,'evaluate',lambda *_a,**_k:{'allowed':True})
    root=tmp_path/'data_coinmetrics_community';root.mkdir()
    (root/'.download.lock').touch()
    paths=[]
    for index in range(count):
        path=root/f'{index}.parquet'
        pq.write_table(pa.table({'raw':[-1,None,index]}),path)
        paths.append(path)
    census=inventory(tmp_path,[{'root':root.name,'state':'local_migration_pending',
        'mutable_heads':count,'incremental_heads':0,'issues':[],
        'legacy_mutable_heads':[p.name for p in paths]}])
    return root,paths,census


def test_fixed_cohort_continues_beyond_rounds_and_resume_does_not_repeat(tmp_path,monkeypatch):
    root,paths,census=fixture_root(tmp_path,monkeypatch)
    original=[p.read_bytes() for p in paths]
    output=tmp_path/'progress.json'
    # This checks resumable cursor semantics, not an I/O latency SLA. Shared
    # host initialization/fsync can consume the old 15-second test budget.
    args=['--apply','--inventory',str(census),'--roots',root.name,'--until-complete',
          '--rounds','1','--workers','1','--max-runtime-seconds','120','--output',str(output)]
    assert maintenance.main(args)==0
    report=json.loads(output.read_bytes())
    assert report['cohort_complete'] and report['roots'][0]['remaining']==0
    assert report['roots'][0]['incremental']==3
    assert report['provider_calls']==report['source_files_removed']==0
    assert [p.read_bytes() for p in paths]==original
    refs=[reference_path(p).read_bytes() for p in paths]
    monkeypatch.setattr(maintenance,'RUNTIME_PROFILE','new-qualified-implementation')
    monkeypatch.setattr(maintenance,'convert',lambda *_a,**_k:pytest.fail('completed cohort must not run again'))
    assert maintenance.main(args)==0
    assert [reference_path(p).read_bytes() for p in paths]==refs
    resumed=json.loads(output.read_bytes())['resume'][root.name]
    assert resumed['samples']==[] and resumed['completed']==3
    assert output.with_suffix('.csv').is_file() and output.with_suffix('.md').is_file()


def test_capacity_wait_never_consumes_or_completes_a_cohort_item(tmp_path,monkeypatch):
    root,paths,census=fixture_root(tmp_path,monkeypatch,count=1)
    monkeypatch.setattr(maintenance,'convert',lambda *_a,**_k:{
        'state':'capacity_deferred','deferred':{'reason':'filesystem_reserve'}})
    output=tmp_path/'progress.json'
    assert maintenance.main(['--apply','--inventory',str(census),'--roots',root.name,
        '--until-complete','--workers','1','--max-runtime-seconds','1',
        '--capacity-wait-seconds','1','--output',str(output)])==75
    report=json.loads(output.read_bytes())
    assert not report['cohort_complete'] and report['roots'][0]['remaining']==1
    assert report['resume'][root.name]['offset']==0
    assert not reference_path(paths[0]).exists()


def test_error_item_keeps_retry_debt_while_other_items_progress(tmp_path,monkeypatch):
    root,paths,census=fixture_root(tmp_path,monkeypatch,count=2)
    original=maintenance.convert
    def convert(root,**kwargs):
        if kwargs['candidates'][0].name==paths[0].name:
            return {'state':'deferred','issues':[{'error_type':'ValueError'}]}
        return original(root,**kwargs)
    monkeypatch.setattr(maintenance,'convert',convert)
    output=tmp_path/'progress.json'
    assert maintenance.main(['--apply','--inventory',str(census),'--roots',root.name,
        '--rounds','2','--workers','1','--max-runtime-seconds','15','--output',str(output)])==75
    row=json.loads(output.read_bytes())['roots'][0]
    assert row['remaining']==row['failed_items']==1
    assert reference_path(paths[1]).is_file() and not reference_path(paths[0]).exists()


def test_unreadable_source_preflight_is_an_item_retry_and_does_not_stop_its_neighbors(tmp_path,monkeypatch):
    from contextlib import contextmanager
    root,paths,census=fixture_root(tmp_path,monkeypatch,count=2)
    @contextmanager
    def capacity(root,path,**_kw):
        if path.name==paths[0].name:raise pa.ArrowInvalid('unreadable source footer')
        yield
    monkeypatch.setattr(maintenance,'migration_capacity',capacity)
    output=tmp_path/'progress.json'
    assert maintenance.main(['--apply','--inventory',str(census),'--roots',root.name,
        '--rounds','2','--workers','1','--max-runtime-seconds','15','--output',str(output)])==75
    row=json.loads(output.read_bytes())['roots'][0]
    assert row['remaining']==row['failed_items']==1
    assert reference_path(paths[1]).is_file()


def test_unchanged_corrupt_legacy_waits_without_another_conversion_and_resumes_on_new_head(tmp_path,monkeypatch):
    root,paths,census=fixture_root(tmp_path,monkeypatch,count=1)
    path=paths[0]
    path.write_bytes(b'\0'*32)
    calls=[]
    convert=maintenance.convert

    def observe(*args, **kwargs):
        calls.append(kwargs['candidates'][0])
        return convert(*args, **kwargs)

    monkeypatch.setattr(maintenance,'convert',observe)
    output=tmp_path/'progress.json'
    args=['--apply','--inventory',str(census),'--roots',root.name,'--until-complete','--workers','1',
          '--max-runtime-seconds','8','--output',str(output)]
    assert maintenance.main(args)==75
    assert maintenance.main(args)==75
    assert calls==[path]
    row=json.loads(output.read_bytes())['roots'][0]
    assert row['remaining']==row['source_wait_items']==1
    assert row['state']==row['estimate']['state']=='waiting_verified_source'
    assert row['estimate']['wall_completion_utc'] is None
    store_table(path,pa.table({'raw':[1,2,3]}),source_identity={'provider':'verified test source'})
    assert maintenance.main(args)==0
    assert calls==[path,path]
    assert path.read_bytes()==b'\0'*32
    assert estimate(0,[],blocked=True,remaining_items=1)['state']!='complete'


def test_slow_source_never_becomes_a_barrier_for_independent_fast_source(tmp_path,monkeypatch):
    import threading
    from scripts import check_outside_tw_opening_resource_window as gate
    monkeypatch.setattr(maintenance,'REPO',tmp_path)
    monkeypatch.setattr(gate,'evaluate',lambda *_a,**_k:{'allowed':True})
    rows=[]
    for name,count in [('data_coinmetrics_community',1),('data_yahoo',3)]:
        root=tmp_path/name;root.mkdir();(root/'.download.lock').touch()
        for index in range(count):pq.write_table(pa.table({'raw':[-1,None]}),root/f'{index}.parquet')
        rows.append({'root':name,'state':'local_migration_pending','mutable_heads':count,
            'incremental_heads':0,'issues':[],'legacy_mutable_heads':[f'{index}.parquet' for index in range(count)]})
    census=inventory(tmp_path,rows);release=threading.Event();calls=[]
    original=maintenance.convert
    def convert(root,**kwargs):
        if root.name=='data_coinmetrics_community':
            assert release.wait(4),'slow source blocked independent fast work'
        result=original(root,**kwargs)
        if root.name=='data_yahoo':
            calls.append(root.name)
            if len(calls)==3:release.set()
        return result
    monkeypatch.setattr(maintenance,'convert',convert)
    assert maintenance.main(['--apply','--inventory',str(census),'--until-complete',
        '--roots','data_coinmetrics_community','data_yahoo','--workers','2',
        '--max-runtime-seconds','15','--output',str(tmp_path/'progress.json')])==0
    assert len(calls)==3


@pytest.mark.parametrize('root_name',['data_yahoo','data_parquet','data_peperstone',
    'data_fred_crypto_macro','data_taifex_public_history'])
def test_new_root_migration_lanes_yield_to_original_writer_lock(tmp_path,monkeypatch,root_name):
    import fcntl
    root=tmp_path/root_name;root.mkdir()
    with (root/'.download.lock').open('a+') as writer:
        fcntl.flock(writer,fcntl.LOCK_EX)
        assert maintenance.convert(root)['state']=='original_owner_busy'


def test_bybit_root_fence_does_not_lock_itself_and_busy_minutes_do_not_block_daily(tmp_path,monkeypatch):
    import fcntl
    from stockagent.data_sync import bybit_workspace_guard as guard
    from stockagent.data_sync import workspace_source_handoff as handoff
    from downloader.dataset_lock import DatasetLockTimeout
    root=tmp_path/'data_bybit';root.mkdir();(root/'.download.lock').touch()
    for partition in ('1m','daily','funding'):
        (root/partition).mkdir();(root/partition/'.download.lock').touch()
    monkeypatch.setattr(guard,'SOURCE',root)
    monkeypatch.setattr(guard,'ALIASES',(root,))
    monkeypatch.setattr(handoff,'registered_names',lambda:(handoff.BYBIT_NAME,))
    monkeypatch.setattr(handoff,'guard_path',lambda _path:None)
    monkeypatch.setattr(handoff,'guard_locked_path',lambda *_a,**_kw:None)
    guard.ensure_dataset_locks()
    with maintenance.source_owner(root,candidate=root/'retained.parquet'):
        pass
    with guard.writer_guard(root), (root/'1m/.download.lock').open('r+') as minute:
        fcntl.flock(minute,fcntl.LOCK_EX|fcntl.LOCK_NB)
        with pytest.raises(DatasetLockTimeout):
            with maintenance.source_owner(root,candidate=root/'1m/_hot_tail/x.parquet'):
                pytest.fail('active minute owner must win')
        with pytest.raises(DatasetLockTimeout):
            with maintenance.source_owner(root):
                pytest.fail('a whole-root turn must also acquire the minute output fence')
        with maintenance.source_owner(root,candidate=root/'daily/x.parquet'):
            pass
        with maintenance.source_owner(root,candidate=root/'funding/x.parquet'):
            pass
        with maintenance.source_owner(root,candidate=root/'retained.parquet'):
            pass


def test_bybit_maintenance_queues_at_the_native_batch_boundary(tmp_path,monkeypatch):
    from contextlib import contextmanager
    from stockagent.data_sync import bybit_workspace_guard as guard
    calls=[]
    @contextmanager
    def writer(path,**kwargs):
        calls.append((path,kwargs));yield
    monkeypatch.setattr(guard,'dataset_writer_guard',writer)
    root=tmp_path/'data_bybit'
    with maintenance.source_owner(root,candidate=root/'1m/x.parquet',native_boundary_wait_seconds=60):
        pass
    assert calls==[(root/'1m',{'timeout_seconds':60,'adoption_timeout_seconds':1,'kernel_wait':True})]


@pytest.mark.parametrize('wait',[-1,61])
def test_native_batch_boundary_wait_is_bounded(tmp_path,wait):
    with pytest.raises(SystemExit):
        maintenance.main(['--native-boundary-wait-seconds',str(wait),'--output',str(tmp_path/'progress.json')])
    assert not (tmp_path/'progress.json').exists()


def test_owner_wait_is_not_a_source_failure_and_does_not_hide_later_items(tmp_path,monkeypatch):
    root,paths,census=fixture_root(tmp_path,monkeypatch,count=2)
    monkeypatch.setattr(maintenance,'owner_wait_domain',lambda name,relative:relative)
    original=maintenance.convert
    def convert(root,**kwargs):
        if kwargs['candidates'][0]==paths[0]:return {'state':'original_owner_busy'}
        return original(root,**kwargs)
    monkeypatch.setattr(maintenance,'convert',convert)
    output=tmp_path/'progress.json'
    assert maintenance.main(['--apply','--inventory',str(census),'--roots',root.name,
        '--rounds','2','--workers','1','--max-runtime-seconds','10','--output',str(output)])==75
    row=json.loads(output.read_bytes())['roots'][0]
    assert row['remaining']==row['owner_wait_items']==1 and row['failed_items']==0
    assert reference_path(paths[1]).is_file()


def test_busy_shared_domain_is_probed_once_without_creating_source_progress(tmp_path,monkeypatch):
    root,paths,census=fixture_root(tmp_path,monkeypatch,count=3)
    calls=[]
    def busy(root,**kwargs):
        calls.append(kwargs['candidates'][0]);return {'state':'original_owner_busy'}
    monkeypatch.setattr(maintenance,'convert',busy)
    output=tmp_path/'progress.json'
    assert maintenance.main(['--apply','--inventory',str(census),'--roots',root.name,
        '--rounds','3','--workers','1','--max-runtime-seconds','10','--output',str(output)])==75
    row=json.loads(output.read_bytes())['roots'][0]
    assert len(calls)==1 and row['remaining']==row['owner_wait_items']==3 and row['failed_items']==0
    assert not any(reference_path(path).exists() for path in paths)
    assert maintenance.owner_wait_domain('data_bybit','1m/_hot_tail/x.parquet')=='1m'
    assert maintenance.owner_wait_domain('data_bybit','daily/x.parquet')=='daily'
    assert maintenance.owner_wait_domain('data_bybit','funding/x.parquet')=='funding'


def test_expired_owner_retry_does_not_starve_unseen_forward_work(tmp_path,monkeypatch):
    from stockagent.data.source_working_progress import write_summary
    root,paths,census=fixture_root(tmp_path,monkeypatch,count=2)
    digest,cohort=load_cohort(census,tmp_path);output=tmp_path/'progress.json'
    state={root.name:{'offset':1,'completed':0,'completed_input_bytes':0,'samples':[],
        'retry':{'0':{'retry_after':0,'issues':[],'wait_state':'original_owner_busy'}}}}
    write_summary(output,cohort_sha256=digest,cohort=cohort,state=state)
    original=maintenance.convert
    def convert(root,**kwargs):
        assert kwargs['candidates'][0]==paths[1],'an expired early lock wait hid unseen work'
        return original(root,**kwargs)
    monkeypatch.setattr(maintenance,'convert',convert)
    assert maintenance.main(['--apply','--inventory',str(census),'--roots',root.name,
        '--rounds','1','--workers','1','--max-runtime-seconds','10','--output',str(output)])==75
    row=json.loads(output.read_bytes())['roots'][0]
    assert row['incremental']==row['remaining']==row['owner_wait_items']==1
    assert reference_path(paths[1]).is_file()


@pytest.mark.parametrize('root_name',['data_fred_crypto_macro','data_taifex_public_history'])
def test_retained_collectors_native_lock_is_required_even_without_a_shared_root_guard(tmp_path,root_name):
    import fcntl
    root=tmp_path/root_name;(root/'state').mkdir(parents=True)
    (root/'.download.lock').touch()
    with (root/'state/collector.lock').open('a+') as writer:
        fcntl.flock(writer,fcntl.LOCK_EX)
        assert maintenance.convert(root)['state']=='original_owner_busy'


def test_taifex_rule_conversion_and_public_history_keep_independent_native_locks(tmp_path):
    import fcntl
    root=tmp_path/'data_taifex_public_history'
    (root/'state').mkdir(parents=True);(root/'rules/state').mkdir(parents=True)
    (root/'.download.lock').touch();(root/'rules/state/collector.lock').touch()
    with (root/'state/collector.lock').open('a+') as public:
        fcntl.flock(public,fcntl.LOCK_EX)
        with maintenance.source_owner(root,candidate=root/'rules/normalized/documents.parquet'):
            pass
        with pytest.raises(BlockingIOError):
            with maintenance.source_owner(root,candidate=root/'normalized/positioning.parquet'):
                pytest.fail('same-table family must yield to its existing collector')


def test_parallel_local_conversions_share_existing_volume_reservations(tmp_path,monkeypatch):
    from types import SimpleNamespace
    from stockagent.data_sync import cache_capacity as capacity,workspace_volume as volume
    from stockagent.data_sync import completed_forward_capacity as reservations
    from stockagent.data.working_parquet import SourceWorkingCapacityDeferred
    root=tmp_path/'source';root.mkdir()
    files=[root/f'{index}.parquet' for index in range(2)]
    for path in files:pq.write_table(pa.table({'raw':[-1,None]}),path)
    monkeypatch.setattr(volume,'configuration',lambda:{'mount_point':str(tmp_path)})
    monkeypatch.setattr(volume,'check',lambda **_kw:None)
    monkeypatch.setattr(capacity,'load_acquisition_verification_reserve',lambda:1)
    monkeypatch.setattr(capacity,'load_capacity_policy',lambda:{'minimum_free_bytes':1})
    monkeypatch.setattr(reservations.os,'statvfs',lambda _p:SimpleNamespace(f_bavail=100*1024**2,f_frsize=1))
    monkeypatch.setattr('stockagent.data.working_parquet.admit_registered_source',
                        lambda *_a,**_kw:{'state':'admitted'})
    with maintenance.migration_capacity(root,files[0],enrolled=True):
        with pytest.raises(SourceWorkingCapacityDeferred):
            with maintenance.migration_capacity(root,files[1],enrolled=True):
                pytest.fail('independent roots must not spend the same free bytes twice')


def test_finmind_observes_exact_original_receipt_without_acquiring_account_or_database(tmp_path,monkeypatch):
    import fcntl
    from scripts import check_outside_tw_opening_resource_window as gate
    monkeypatch.setattr(maintenance,'REPO',tmp_path)
    monkeypatch.setattr(gate,'evaluate',lambda *_a,**_k:{'allowed':True})
    root=tmp_path/'data_finmind/complement';root.mkdir(parents=True)
    path=root/'history.parquet';table=pa.table({'raw':[None,-1]})
    pq.write_table(table,path)
    census=inventory(tmp_path,[{'root':'data_finmind','state':'local_migration_pending',
        'mutable_heads':1,'incremental_heads':0,'issues':[],
        'receipt_census':{'legacy_mutable_head_count':1,'legacy_mutable_bytes':path.stat().st_size,
            'legacy_receipts':[{'receipt':'receipt.json','bytes':path.stat().st_size}],'issues':[]}}])
    saved=store_table(path,table,source_identity={'provider':'finmind'})
    actual=__import__('pathlib').Path(saved['source_path'])
    body=json.dumps({'parquet_path':actual.relative_to(root).as_posix(),
        'sha256':hashlib.sha256(actual.read_bytes()).hexdigest(),'rows':2}).encode()
    (root/'receipt.json').write_bytes(body)
    with (root/'worker.lock').open('a+') as owner:
        fcntl.flock(owner,fcntl.LOCK_EX)
        assert maintenance.main(['--apply','--inventory',str(census),'--roots','data_finmind',
            '--until-complete','--workers','1','--max-runtime-seconds','10',
            '--output',str(tmp_path/'progress.json')])==0
    assert (root/'receipt.json').read_bytes()==body and not (root/'queue.sqlite3').exists()


@pytest.mark.parametrize('producer_event',[False,True])
def test_pending_first_finmind_receipt_does_not_hide_later_converted_receipts(tmp_path,monkeypatch,producer_event):
    from pathlib import Path
    from scripts import check_outside_tw_opening_resource_window as gate
    monkeypatch.setattr(maintenance,'REPO',tmp_path)
    monkeypatch.setattr(gate,'evaluate',lambda *_a,**_k:{'allowed':True})
    root=tmp_path/'data_finmind/complement';root.mkdir(parents=True)
    entries=[];table=pa.table({'raw':[None,-1]})
    for index in range(2):
        path=root/f'{index}.parquet';pq.write_table(table,path)
        receipt=root/f'{index}.json'
        receipt.write_text(json.dumps({'parquet_path':path.name,'rows':2,'sha256':hashlib.sha256(path.read_bytes()).hexdigest()}))
        entries.append({'receipt':receipt.name,'bytes':path.stat().st_size})
    census=inventory(tmp_path,[{'root':'data_finmind','state':'local_migration_pending',
        'mutable_heads':2,'incremental_heads':0,'issues':[],
        'receipt_census':{'legacy_mutable_head_count':2,'legacy_receipts':entries,'issues':[]}}])
    saved=store_table(root/'1.parquet',table,source_identity={'provider':'finmind'})
    actual=Path(saved['source_path'])
    (root/'1.json').write_text(json.dumps({'parquet_path':actual.relative_to(root).as_posix(),
        'rows':2,'sha256':hashlib.sha256(actual.read_bytes()).hexdigest()}))
    if producer_event:
        from datetime import UTC,datetime
        (root/'local_storage_migration.json').write_text(json.dumps({
            'observed_at_utc':datetime.now(UTC).isoformat(),
            'elapsed_seconds':2.,
            'migrated':[{'receipt_path':'1.json','input_bytes':entries[1]['bytes'],
                         'elapsed_seconds':1.,'new_payload_bytes':100}]}))
    output=tmp_path/'progress.json'
    assert maintenance.main(['--apply','--inventory',str(census),'--roots','data_finmind',
        '--rounds',str(1 if producer_event else 2),'--workers','1','--max-runtime-seconds','10','--output',str(output)])==75
    row=json.loads(output.read_bytes())['roots'][0]
    assert row['incremental']==row['remaining']==1 and row['failed_items']==0
    if producer_event:
        sample=json.loads(output.read_bytes())['resume']['data_finmind']['samples'][0]
        assert sample['elapsed_seconds']==2. and 'wall_interval_seconds' not in sample


@pytest.mark.parametrize('missing',[False,True])
def test_finmind_retry_clears_only_after_stable_legacy_payload_validation(tmp_path,monkeypatch,missing):
    from scripts import check_outside_tw_opening_resource_window as gate
    from stockagent.data.source_working_progress import write_summary
    monkeypatch.setattr(maintenance,'REPO',tmp_path)
    monkeypatch.setattr(gate,'evaluate',lambda *_a,**_k:{'allowed':True})
    root=tmp_path/'data_finmind/complement';root.mkdir(parents=True)
    path=root/'values.parquet';pq.write_table(pa.table({'raw':[-1,None]}),path)
    size=path.stat().st_size
    receipt=json.dumps({'parquet_path':path.name,'rows':2,'sha256':hashlib.sha256(path.read_bytes()).hexdigest()}).encode()
    (root/'receipt.json').write_bytes(receipt)
    census=inventory(tmp_path,[{'root':'data_finmind','state':'local_migration_pending',
        'mutable_heads':1,'incremental_heads':0,'issues':[],
        'receipt_census':{'legacy_mutable_head_count':1,'legacy_mutable_bytes':size,
            'legacy_receipts':[{'receipt':'receipt.json','bytes':size}],'issues':[]}}])
    digest,cohort=load_cohort(census,tmp_path)
    output=tmp_path/'progress.json'
    state={'data_finmind':{'offset':0,'completed':0,'completed_input_bytes':0,'samples':[],
        'retry':{'0':{'retry_after':0,'issues':[{'error_type':'FileNotFoundError'}]}}}}
    write_summary(output,cohort_sha256=digest,cohort=cohort,state=state)
    if missing:path.unlink()
    assert maintenance.main(['--apply','--inventory',str(census),'--roots','data_finmind',
        '--rounds','1','--workers','1','--max-runtime-seconds','10','--output',str(output)])==75
    report=json.loads(output.read_bytes());row=report['roots'][0]
    assert row['incremental']==0 and row['remaining']==1 and row['failed_items']==int(missing)
    if missing:assert report['resume']['data_finmind']['retry']['0']['issues'][0]['phase']=='payload_open'
    assert (root/'receipt.json').read_bytes()==receipt and not (root/'queue.sqlite3').exists()


def test_eta_reports_measured_range_and_does_not_invent_capacity_wait_time():
    samples=[{'input_bytes':100,'elapsed_seconds':value} for value in (1.,2.,4.)]
    result=estimate(1000,samples,blocked=True)
    assert result['active_seconds']=={'fast':10.,'central':pytest.approx(70/3),'slow':40.}
    assert result['wall_completion_utc'] is None
    assert estimate(1000,samples[:2])['active_seconds'] is None


def test_unresolved_items_keep_throughput_projection_but_no_full_completion_date():
    base={'root':'data_yahoo','observed_at_utc':'2026-11-17T00:00:00+00:00',
          'baseline_total':20,'baseline_incremental':0,'baseline_remaining':20,
          'baseline_remaining_bytes':2000,'items':[{'bytes':100}]*20,'census_issues':[]}
    value={'state':'bounded_conversion_observed','samples':[{'input_bytes':100,'elapsed_seconds':1.}]*8,
           'retry':{'0':{'retry_after':0,'issues':[{'error_type':'ArrowInvalid'}]}}}
    row=summarize({'data_yahoo':base},{'data_yahoo':value})[0]
    assert row['failed_items']==1 and row['estimate']['active_seconds'] is not None
    assert row['estimate']['wall_completion_utc'] is None


@pytest.mark.parametrize('observed_state',['original_receipt_owner_pending','bounded_conversion_observed'])
@pytest.mark.parametrize('producer_blocker',[None,'stale','yielded_to_priority','waiting_for_longer_idle'])
def test_original_owner_samples_allow_conditional_eta_without_advancing_fixed_cohort_counts(producer_blocker,observed_state):
    from datetime import UTC,datetime,timedelta
    observed=datetime.now(UTC)-(timedelta(hours=1) if producer_blocker=='stale' else timedelta(seconds=1))
    base={'root':'data_finmind','observed_at_utc':observed.isoformat(),
          'baseline_total':20,'baseline_incremental':0,'baseline_remaining':20,
          'baseline_remaining_bytes':2000,'items':[{'bytes':100}]*20,'census_issues':[]}
    producer={'observed_at_utc':observed.isoformat(),'migrated_items':8}
    if producer_blocker and producer_blocker!='stale':producer[producer_blocker]=True
    value={'state':observed_state,'completed':2,'completed_input_bytes':200,
           'producer':producer,'samples':[{'input_bytes':100,'elapsed_seconds':1.,'wall_interval_seconds':3.}]*8}
    row=summarize({'data_finmind':base},{'data_finmind':value})[0]
    assert row['incremental']==2 and row['remaining']==18
    if producer_blocker is None:
        assert row['state']=='original_owner_conversion_observed'
        assert row['estimate']['wall_completion_utc'] is not None
    else:
        assert row['state']=='original_receipt_owner_pending'
        assert row['estimate']['wall_completion_utc'] is None


def test_eta_separates_file_open_overhead_from_linear_byte_processing():
    samples=[{'input_bytes':x,'elapsed_seconds':2+.01*x} for x in range(10,130,10)]
    result=estimate(3000,samples,remaining_items=200)
    assert result['active_seconds']['central']==pytest.approx(430)
    assert estimate(3000,samples[:3],remaining_items=200)['active_seconds'] is None


def test_wall_eta_includes_observed_queue_and_yield_time():
    samples=[{'input_bytes':x,'elapsed_seconds':1.,'wall_interval_seconds':4.} for x in range(10,130,10)]
    result=estimate(3000,samples,remaining_items=100)
    assert result['active_seconds']['central']==pytest.approx(100)
    assert result['wall_seconds']['central']==pytest.approx(400)


def test_wall_eta_never_beats_processing_when_independent_size_models_cross():
    samples=[{'input_bytes':size,'elapsed_seconds':float(size),
              'wall_interval_seconds':1000. if size==1 else float(size)}
             for size in range(1,9)]
    result=estimate(100000,samples,remaining_items=100)
    for scenario in ('fast','central','slow'):
        assert result['wall_seconds'][scenario]>=result['active_seconds'][scenario]


def test_missing_workspace_is_never_reported_as_a_completed_zero(tmp_path):
    path=inventory(tmp_path,[{'root':'data_yahoo','state':'workspace_or_receipt_unavailable',
                             'error_type':'SnapshotError'}])
    _,cohort=load_cohort(path,tmp_path)
    assert summarize(cohort,{})[0]['state']=='census_needs_repair'


@pytest.mark.parametrize('unsafe',['../outside.parquet','/outside.parquet','sub/../a.parquet'])
def test_cohort_rejects_arbitrary_source_paths(tmp_path,unsafe):
    path=inventory(tmp_path,[{'root':'data_yahoo','state':'local_migration_pending',
                             'legacy_mutable_heads':[unsafe]}])
    with pytest.raises(ValueError):load_cohort(path,tmp_path)
