"""Exercise the real owner dispatcher with isolated, bounded fake byte workers."""
import json
import threading
import time
from contextlib import contextmanager
from contextlib import ExitStack

import pytest

from scripts import run_offline_replay_pair_migration as owner
from stockagent.data_sync import archived_working_sets as working
from stockagent.data_sync.desync_snapshots import atomic_write_json


def test_ready_minute_C_reclaim_has_priority_but_blocked_data_does_not_starve_SDK(tmp_path):
    path=tmp_path/'migration/offline-replay-pairs-v1/offline-workset-minute-parity/status.json'
    path.parent.mkdir(parents=True)
    base={'contract':owner.CONTRACT,'state':'D_archive_committed','D_archive_committed':True,
          'working_set_handoff':{'state':'original_path_reads_E'}}
    for change,expected in (({},True),({'C_payload_retired':True},False),
            ({'working_set_handoff':{}},False),
            ({'state':'waiting_retry','error_type':'BlockingIOError',
              'error':'[Errno 11] Resource temporarily unavailable'},True),
            ({'state':'waiting_retry','error_type':'BlockingIOError',
              'error':'active process consumer'},False),
            ({'state':'waiting_retry','error_type':'SnapshotError','error':'source differs'},False)):
        atomic_write_json(path,{**base,**change})
        assert owner._minute_retirement_has_priority(tmp_path) is expected


def test_sdk_retries_during_minute_work_and_research_cannot_delay_its_start(tmp_path,monkeypatch):
    sdk='offline-workset-finlab-sdk'
    minute='offline-workset-minute-parity'
    research='offline-workset-futures-engineering'
    names=(sdk,minute,research)
    workspace=tmp_path/'E';workspace.mkdir()
    queue=workspace/'migration/offline-replay-pairs-v1'
    clock=[1000.0];started=threading.Event();sdk_done=threading.Event();calls={name:0 for name in names}
    monkeypatch.setattr(owner,'ENROLLED',{name:name for name in names})
    monkeypatch.setattr(owner,'SOURCE_OVERRIDES',{name:tmp_path/name for name in names})
    monkeypatch.setattr(owner,'SINGLE_SOURCES',dict.fromkeys(names))
    monkeypatch.setattr(owner,'completed',lambda value,_name:value.get('state')=='completed')
    monkeypatch.setattr(owner,'audit_candidates',lambda _:None)
    monkeypatch.setattr(owner,'_check_d_primary_mount',lambda _:None)
    monkeypatch.setattr(owner,'private_history_root',lambda *_args,**_kwargs:tmp_path/'D')
    monkeypatch.setattr(owner,'version_policy',lambda _:None)
    monkeypatch.setattr(owner.workspace_volume,'configuration',lambda:{'mount_point':str(workspace)})
    monkeypatch.setattr(owner.workspace_volume,'check',lambda **_:None)
    monkeypatch.setattr(working,'ensure_source_view',lambda _:None)
    monkeypatch.setattr(owner.time,'time',lambda:clock[0])
    owner.MIGRATION_CANCEL.clear()
    for name in names:
        path=queue/name/'status.json';path.parent.mkdir(parents=True)
        atomic_write_json(path,{'contract':owner.CONTRACT,'dataset':name,'state':'queued',
            'D_archive_committed':name!=minute})

    def migrate(name,*_args):
        calls[name]+=1
        if name==sdk and calls[name]==1:
            raise BlockingIOError(11,'Resource temporarily unavailable')
        if name==minute:
            started.set()
            assert sdk_done.wait(5),'SDK retry was starved behind the entire minute job'
        if name==research:
            assert started.wait(5),'research restoration ran before the priority minute lane'
            deadline=time.monotonic()+5
            while owner._load(queue/sdk/'status.json').get('state')!='waiting_retry':
                assert time.monotonic()<deadline
                time.sleep(.005)
            # Advance past the actual queued retry, without waiting a minute
            # or changing the dispatcher's 60-second production policy.
            clock[0]=1100.0
        if name==sdk:sdk_done.set()
        value=owner._load(queue/name/'status.json');value['state']='completed'
        atomic_write_json(queue/name/'status.json',value)
        return value

    monkeypatch.setattr(owner,'migrate',migrate)
    assert owner.main()==75  # The prior deferred attempt remains in its audit.
    assert calls=={sdk:2,minute:1,research:1}
    assert all(owner._load(queue/name/'status.json')['state']=='completed' for name in names)


def test_shioaji_uses_freed_third_lane_before_finlab_C_retirement_finishes(tmp_path,monkeypatch):
    finlab='offline-workset-finlab-sdk';minute='offline-workset-minute-parity'
    shioaji='offline-workset-shioaji-sdk';research='offline-workset-futures-engineering'
    names=(finlab,minute,shioaji,research)
    workspace=tmp_path/'E';workspace.mkdir();queue=workspace/'migration/offline-replay-pairs-v1'
    research_done=threading.Event();sdk_started=threading.Event();calls=[]
    monkeypatch.setattr(owner,'ENROLLED',{name:name for name in names})
    monkeypatch.setattr(owner,'SOURCE_OVERRIDES',{name:tmp_path/name for name in names})
    monkeypatch.setattr(owner,'SINGLE_SOURCES',dict.fromkeys(names))
    monkeypatch.setattr(owner,'completed',lambda value,_name:value.get('state')=='completed')
    monkeypatch.setattr(owner,'audit_candidates',lambda _:None)
    monkeypatch.setattr(owner,'_check_d_primary_mount',lambda _:None)
    monkeypatch.setattr(owner,'private_history_root',lambda *_args,**_kwargs:tmp_path/'D')
    monkeypatch.setattr(owner,'version_policy',lambda _:None)
    monkeypatch.setattr(owner.workspace_volume,'configuration',lambda:{'mount_point':str(workspace)})
    monkeypatch.setattr(owner.workspace_volume,'check',lambda **_:None)
    monkeypatch.setattr(working,'ensure_source_view',lambda _:None)
    owner.MIGRATION_CANCEL.clear()
    for name in names:
        path=queue/name/'status.json';path.parent.mkdir(parents=True)
        atomic_write_json(path,{'contract':owner.CONTRACT,'dataset':name,'state':'queued',
            'D_archive_committed':name==research})
    def migrate(name,*_args):
        calls.append(name)
        if name in {finlab,minute}:
            assert sdk_started.wait(5),'Shioaji waited behind complete FinLab/minute lifecycles'
        if name==research:research_done.set()
        if name==shioaji:
            sdk_started.set()
        value=owner._load(queue/name/'status.json');value['state']='completed'
        atomic_write_json(queue/name/'status.json',value)
        return value
    monkeypatch.setattr(owner,'migrate',migrate)
    assert owner.main()==0
    assert sorted(calls)==sorted(names)


def test_prepared_research_cannot_hold_dispatch_before_the_SDK_third_slot(tmp_path,monkeypatch):
    sdk='offline-workset-shioaji-sdk';research='offline-workset-futures-engineering'
    workspace=tmp_path/'E';workspace.mkdir();queue=workspace/'migration/offline-replay-pairs-v1'
    started=threading.Event();names=(research,sdk);calls=[]
    monkeypatch.setattr(owner,'ENROLLED',dict.fromkeys(names))
    monkeypatch.setattr(owner,'SOURCE_OVERRIDES',{name:tmp_path/name for name in names})
    monkeypatch.setattr(owner,'SINGLE_SOURCES',dict.fromkeys(names))
    monkeypatch.setattr(owner,'completed',lambda value,_name:value.get('state')=='completed')
    monkeypatch.setattr(owner,'audit_candidates',lambda _:None)
    monkeypatch.setattr(owner,'_check_d_primary_mount',lambda _:None)
    monkeypatch.setattr(owner,'private_history_root',lambda *_a,**_kw:tmp_path/'D')
    monkeypatch.setattr(owner,'version_policy',lambda _:None)
    monkeypatch.setattr(owner.workspace_volume,'configuration',lambda:{'mount_point':str(workspace)})
    monkeypatch.setattr(owner.workspace_volume,'check',lambda **_:None)
    monkeypatch.setattr(working,'ensure_source_view',lambda _:None)
    owner.MIGRATION_CANCEL.clear()
    for name in names:
        path=queue/name/'status.json';path.parent.mkdir(parents=True)
        atomic_write_json(path,{'contract':owner.CONTRACT,'dataset':name,
            'state':'queued','D_archive_committed':name==research})
    def migrate(name,*_args):
        calls.append(name)
        if name==research:assert started.wait(5),'prepared reader prevented SDK dispatch'
        else:started.set()
        value=owner._load(queue/name/'status.json');value['state']='completed'
        atomic_write_json(queue/name/'status.json',value)
        return value
    monkeypatch.setattr(owner,'migrate',migrate)
    assert owner.main()==0 and sorted(calls)==sorted(names)


def test_unprepared_research_uses_idle_slots_during_a_long_sdk_copy(tmp_path,monkeypatch):
    minute='offline-workset-minute-parity';sdk='offline-workset-shioaji-sdk'
    research='offline-workset-futures-engineering';names=(minute,sdk,research)
    workspace=tmp_path/'E';workspace.mkdir();queue=workspace/'migration/offline-replay-pairs-v1'
    started=threading.Event();research_done=threading.Event();calls=[];active=[];maximum=[0]
    lock=threading.Lock()
    monkeypatch.setattr(owner,'ENROLLED',dict.fromkeys(names))
    monkeypatch.setattr(owner,'SOURCE_OVERRIDES',{name:tmp_path/name for name in names})
    monkeypatch.setattr(owner,'SINGLE_SOURCES',dict.fromkeys(names))
    monkeypatch.setattr(owner,'completed',lambda value,_name:value.get('state')=='completed')
    monkeypatch.setattr(owner,'audit_candidates',lambda _:None)
    monkeypatch.setattr(owner,'_check_d_primary_mount',lambda _:None)
    monkeypatch.setattr(owner,'private_history_root',lambda *_a,**_kw:tmp_path/'D')
    monkeypatch.setattr(owner,'version_policy',lambda _:None)
    monkeypatch.setattr(owner.workspace_volume,'configuration',lambda:{'mount_point':str(workspace)})
    monkeypatch.setattr(owner.workspace_volume,'check',lambda **_:None)
    monkeypatch.setattr(working,'ensure_source_view',lambda _:None)
    owner.MIGRATION_CANCEL.clear()
    for name in names:
        path=queue/name/'status.json';path.parent.mkdir(parents=True)
        atomic_write_json(path,{'contract':owner.CONTRACT,'dataset':name,'state':'queued'})
    def migrate(name,*_args):
        with lock:
            active.append(name);calls.append(name);maximum[0]=max(maximum[0],len(active))
        try:
            if name==sdk:
                started.set()
                assert research_done.wait(5),'research was starved behind the complete SDK copy'
            if name==research:
                assert started.wait(5)
                research_done.set()
            value=owner._load(queue/name/'status.json');value['state']='completed'
            atomic_write_json(queue/name/'status.json',value)
            return value
        finally:
            with lock:active.remove(name)
    monkeypatch.setattr(owner,'migrate',migrate)
    assert owner.main()==0
    assert sorted(calls)==sorted(names) and maximum[0]<=3


@pytest.mark.parametrize('enough',[False,True])
def test_SDK_capacity_retry_checks_existing_plan_before_new_source_census(tmp_path,monkeypatch,enough):
    sdk='offline-workset-shioaji-sdk';root=tmp_path/'queue';index=root/'source-index/files.sqlite'
    index.parent.mkdir(parents=True);index.write_bytes(b'unchanged original index')
    (index.parent/'intent.json').write_text('{}')
    status={'capacity_deferred':{'reason':'filesystem_headroom_exhausted'}}
    updates=[];events=[]
    monkeypatch.setattr(owner.workspace_relocation,'remaining_copy_growth',
        lambda *_a,**_kw:events.append('remaining-plan') or {'maximum_growth_bytes':100})
    @contextmanager
    def reserve(*_a,**kwargs):
        assert kwargs['maximum_growth_bytes']==100
        events.append('reserve')
        yield {'other_reserved_growth_bytes':11}
    monkeypatch.setattr(owner,'reserve_capacity',reserve)
    def admit(growth,**_kwargs):
        assert growth==111
        events.append('admit')
        if not enough:raise BlockingIOError('still short')
    monkeypatch.setattr(owner.workspace_volume,'admit',admit)
    def check():
        owner._preflight_resumed_sdk_capacity(sdk,root,tmp_path,{'minimum_free_bytes':64},status,
            save=lambda **items:updates.append(items),guard=lambda:events.append('guard'))
    if enough:
        check()
        assert updates[-1]=={'capacity_deferred':None}
    else:
        with pytest.raises(BlockingIOError,match='still short'):check()
        assert all('capacity_deferred' not in update for update in updates)
    assert events==['guard','remaining-plan','reserve','admit']
    assert index.read_bytes()==b'unchanged original index'


def test_resumed_SDK_keeps_its_original_capacity_lease_through_expensive_census(tmp_path,monkeypatch):
    sdk='offline-workset-shioaji-sdk';root=tmp_path/'queue';index=root/'source-index/files.sqlite'
    index.parent.mkdir(parents=True);index.touch();(index.parent/'intent.json').write_text('{}')
    live=[];calls=[]
    monkeypatch.setattr(owner.workspace_relocation,'remaining_copy_growth',
        lambda *_a,**_kw:{'maximum_growth_bytes':100})
    @contextmanager
    def reserve(*_a,**_kw):
        calls.append('admitted');live.append(True)
        try:yield {'maximum_growth_bytes':100,'other_reserved_growth_bytes':11}
        finally:live.pop();calls.append('released')
    monkeypatch.setattr(owner,'reserve_capacity',reserve)
    monkeypatch.setattr(owner.workspace_volume,'admit',lambda growth,**_kw:None)
    with ExitStack() as stack:
        lease=owner._preflight_resumed_sdk_capacity(sdk,root,tmp_path,{'minimum_free_bytes':64},
            {'capacity_deferred':{'reason':'filesystem_headroom_exhausted'}},save=lambda **_kw:None,
            guard=lambda:None,reservation_stack=stack)
        assert live==[True] and calls==['admitted'] and lease['maximum_growth_bytes']==100
    assert live==[] and calls==['admitted','released']


def test_resumed_SDK_reserves_before_census_even_when_the_previous_owner_was_admitted(tmp_path,monkeypatch):
    sdk='offline-workset-shioaji-sdk';root=tmp_path/'queue';index=root/'source-index/files.sqlite'
    index.parent.mkdir(parents=True);index.touch();(index.parent/'intent.json').write_text('{}')
    events=[]
    monkeypatch.setattr(owner.workspace_relocation,'remaining_copy_growth',
        lambda *_a,**_kw:{'maximum_growth_bytes':100})
    @contextmanager
    def reserve(*_a,**_kw):
        events.append('reserved')
        try:yield {'maximum_growth_bytes':100,'other_reserved_growth_bytes':0}
        finally:events.append('released')
    monkeypatch.setattr(owner,'reserve_capacity',reserve)
    monkeypatch.setattr(owner.workspace_volume,'admit',lambda *_a,**_kw:None)
    with ExitStack() as stack:
        lease=owner._preflight_resumed_sdk_capacity(sdk,root,tmp_path,{'minimum_free_bytes':64},
            {'capacity_deferred':None},save=lambda **_kw:None,guard=lambda:None,reservation_stack=stack)
        assert lease is not None and events==['reserved']
    assert events==['reserved','released']


def test_one_invalid_working_enrollment_does_not_block_other_source_transactions(tmp_path,monkeypatch):
    bad='offline-workset-finlab-sdk';good='offline-workset-minute-parity';names=(bad,good)
    workspace=tmp_path/'E';workspace.mkdir();queue=workspace/'migration/offline-replay-pairs-v1'
    monkeypatch.setattr(owner,'ENROLLED',dict.fromkeys(names))
    monkeypatch.setattr(owner,'SOURCE_OVERRIDES',{name:tmp_path/name for name in names})
    monkeypatch.setattr(owner,'SINGLE_SOURCES',dict.fromkeys(names))
    monkeypatch.setattr(owner,'completed',lambda value,_name:value.get('state')=='completed')
    monkeypatch.setattr(owner,'audit_candidates',lambda _:None)
    monkeypatch.setattr(owner,'_check_d_primary_mount',lambda _:None)
    monkeypatch.setattr(owner,'private_history_root',lambda *_a,**_kw:tmp_path/'D')
    monkeypatch.setattr(owner,'version_policy',lambda _:None)
    monkeypatch.setattr(owner.workspace_volume,'configuration',lambda:{'mount_point':str(workspace)})
    monkeypatch.setattr(owner.workspace_volume,'check',lambda **_:None)
    owner.MIGRATION_CANCEL.clear()
    for name in names:
        p=queue/name/'status.json';p.parent.mkdir(parents=True)
        atomic_write_json(p,{'contract':owner.CONTRACT,'dataset':name,'state':'queued'})
    def validate(name):
        if name==bad:raise owner.SnapshotError('fixed marker differs; source retained')
    monkeypatch.setattr(working,'ensure_source_view',validate)
    def migrate(name,*_args):
        validate(name)
        value=owner._load(queue/name/'status.json');value['state']='completed'
        atomic_write_json(queue/name/'status.json',value)
        return value
    monkeypatch.setattr(owner,'migrate',migrate)
    assert owner.main()==1
    assert owner._load(queue/good/'status.json')['state']=='completed'
    assert owner._load(queue/bad/'status.json')['error_type']=='SnapshotError'


def test_prepared_research_retries_during_a_long_sdk_without_waiting_for_its_end(tmp_path,monkeypatch):
    sdk='offline-workset-shioaji-sdk';research='offline-workset-overnight-research'
    names=(sdk,research);workspace=tmp_path/'E';workspace.mkdir()
    queue=workspace/'migration/offline-replay-pairs-v1';clock=[1000.0]
    finished=threading.Event();calls={name:0 for name in names}
    monkeypatch.setattr(owner.time,'time',lambda:clock[0])
    real_wait=owner.wait
    # The test clock jumps in a worker thread. Let the production dispatch
    # wait observe that jump without spending a real 60-second polling turn.
    monkeypatch.setattr(owner,'wait',lambda futures,**kwargs:
        real_wait(futures,timeout=.02,return_when=kwargs['return_when']))
    monkeypatch.setattr(owner,'ENROLLED',dict.fromkeys(names))
    monkeypatch.setattr(owner,'SOURCE_OVERRIDES',{name:tmp_path/name for name in names})
    monkeypatch.setattr(owner,'SINGLE_SOURCES',dict.fromkeys(names))
    monkeypatch.setattr(owner,'completed',lambda value,_:value.get('state')=='completed')
    monkeypatch.setattr(owner,'audit_candidates',lambda _:None)
    monkeypatch.setattr(owner,'_check_d_primary_mount',lambda _:None)
    monkeypatch.setattr(owner,'private_history_root',lambda *_a,**_kw:tmp_path/'D')
    monkeypatch.setattr(owner,'version_policy',lambda _:None)
    monkeypatch.setattr(owner.workspace_volume,'configuration',lambda:{'mount_point':str(workspace)})
    monkeypatch.setattr(owner.workspace_volume,'check',lambda **_:None)
    owner.MIGRATION_CANCEL.clear()
    for name in names:
        path=queue/name/'status.json';path.parent.mkdir(parents=True)
        atomic_write_json(path,{'contract':owner.CONTRACT,'dataset':name,'state':'queued',
                               'D_archive_committed':name==research})
    def migrate(name,*_args):
        calls[name]+=1
        if name==research:
            if calls[name]==1:raise BlockingIOError(11,'capacity owner still active')
            finished.set()
        else:
            limit=time.monotonic()+5
            while owner._load(queue/research/'status.json').get('state')!='waiting_retry':
                assert time.monotonic()<limit
                time.sleep(.005)
            clock[0]=1100.0
            assert finished.wait(5),'prepared research was starved until the SDK ended'
        value=owner._load(queue/name/'status.json');value['state']='completed'
        atomic_write_json(queue/name/'status.json',value)
        return value
    monkeypatch.setattr(owner,'migrate',migrate)
    assert owner.main()==75
    assert calls=={sdk:1,research:2}
