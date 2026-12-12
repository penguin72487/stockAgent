import json

import pytest

from stockagent.live.source_event_bootstrap import attest,host_boot_requires_enrollment,receipt_path
from stockagent.live.source_event_index import SourceObserver,SourceRule


@pytest.mark.parametrize(('reason', 'replacement', 'allowed'), [
    ('source event queue overflow', False, True),
    ('observer stopped; kernel queue continuity lost', False, True),
    ('SourceProofUnavailable: source mount topology changed; explicit affected-root reconciliation required', False, True),
    ('SourceProofUnavailable: source mount identity not enrolled', False, False),
    ("OSError: [Errno 19] No such device: '/proc/101/fd/3'", True, True),
    ("OSError: [Errno 19] No such device: '/proc/101/fd/3'", False, False),
    ('source checkpoint corrupt', True, False),
])
def test_recovery_is_bound_to_attested_stopped_epoch(tmp_path, monkeypatch, reason, replacement, allowed):
    from stockagent.live import source_event_bootstrap as bootstrap

    database = tmp_path/'events.sqlite3'
    with SourceObserver(database, [SourceRule('g', str(tmp_path/'*.parquet'))], repository=tmp_path) as observer:
        observer.barrier()
        receipt = attest(database, observer.head)
        observer.invalidate(reason)
        implementation = 'f'*64 if replacement else receipt['implementation']
        assert not bootstrap.same_boot_recovery_allowed(database, tmp_path, implementation)
    monkeypatch.setattr(bootstrap, 'active_owner', lambda _: False)
    assert bootstrap.same_boot_recovery_allowed(database, tmp_path, implementation) is allowed
    assert not bootstrap.same_boot_recovery_allowed(database, tmp_path/'other', implementation)


def test_only_known_live_directory_alias_can_select_a_physical_boot_receipt(tmp_path,monkeypatch):
    from stockagent.live import source_event_bootstrap as b
    from stockagent.data_sync.packed_member_stream import read_stable_bytes
    from stockagent.data_sync.desync_snapshots import SnapshotError
    monkeypatch.setattr(b,'__file__',str(tmp_path/'stockagent/live/source_event_bootstrap.py'))
    real=tmp_path/'service_data/live/data_monitor';real.mkdir(parents=True)
    artifacts=tmp_path/'artifacts';artifacts.mkdir();alias=artifacts/'live';alias.symlink_to(real.parent)
    db=alias/'data_monitor/source_events.sqlite3'; receipt=b.physical_boot_receipt(db)
    assert receipt==real/'source_events.boot.json'
    other=tmp_path/'other';other.mkdir();(other/'data_monitor').mkdir()
    token=other/'fake';token.write_bytes(b'{}');receipt.symlink_to(token)
    with pytest.raises(SnapshotError,match='redirected'):read_stable_bytes(receipt,maximum=32)
    alias.unlink();alias.symlink_to(other)
    with pytest.raises(ValueError,match='unexpected production'):b.physical_boot_receipt(db)


def test_planned_same_boot_transition_is_timed_owner_bound_and_not_reusable(tmp_path,monkeypatch):
    from stockagent.live import source_event_bootstrap as b
    db=tmp_path/'source.sqlite3';ticket=tmp_path/'ticket';rules=[SourceRule('test',str(tmp_path/'input/*.parquet'))]
    different='c'*64
    with SourceObserver(db,rules) as current:
        current.barrier();old=attest(db,current.head)
        request={'contract':'source_observer_graceful_transition_v1','boot':b.boot_id(),'database':str(db),
                 'target':different,'issued_at':100.,**{k:old[k] for k in ('epoch','observer','implementation')}}
        ticket.write_text(json.dumps(request))
        assert not b.planned_same_boot_enrollment(db,different,ticket=ticket,now=101.)
    monkeypatch.setattr(b,'active_owner',lambda _:False)
    assert b.planned_same_boot_enrollment(db,different,ticket=ticket,now=101.)
    assert not b.planned_same_boot_enrollment(db,different,ticket=ticket,now=223.)
    assert not b.planned_same_boot_enrollment(db,'another version',ticket=ticket,now=101.)
    ticket.write_text(json.dumps({**request,'epoch':'wrong'}))
    assert not b.planned_same_boot_enrollment(db,different,ticket=ticket,now=101.)
    ticket.write_text(json.dumps(request))
    with SourceObserver(db,rules,reconcile=True) as new:
        new.barrier();attest(db,new.head)
    assert not b.planned_same_boot_enrollment(db,different,ticket=ticket,now=101.)


def test_only_a_changed_host_boot_permits_cold_enrollment(tmp_path):
    with SourceObserver(tmp_path/'source.sqlite3',[SourceRule('g',str(tmp_path/'input/*.parquet'))]) as observer:
        observer.barrier();value=attest(observer.database,observer.head)
        assert not host_boot_requires_enrollment(observer.database,current_boot_id=value['boot_id'])
        assert host_boot_requires_enrollment(observer.database,current_boot_id='another-kernel-boot')
        document=json.loads(receipt_path(observer.database).read_bytes())
        document['body']['epoch']='wrong';receipt_path(observer.database).write_text(json.dumps(document))
        with pytest.raises(ValueError):host_boot_requires_enrollment(observer.database,current_boot_id='new-boot')


@pytest.mark.parametrize('changed_boot,valid,reason,sequence,active,allowed',[
    (True,False,'enrolling',0,False,True),
    (False,False,'enrolling',0,False,False),
    (True,True,None,0,False,False),
    (True,False,'queue_overflow',0,False,False),
    (True,False,'enrolling',1,False,False),
    (True,False,'enrolling',0,True,False),
])
def test_interrupted_cold_enrollment_only_retries_an_unattested_dead_owner(
        tmp_path,monkeypatch,changed_boot,valid,reason,sequence,active,allowed):
    import hashlib
    import sqlite3
    from stockagent import private_json
    from stockagent.live import source_event_bootstrap as bootstrap
    database=tmp_path/'source.sqlite3'
    with SourceObserver(database,[SourceRule('g',str(tmp_path/'input/*.parquet'))]) as observer:
        observer.barrier();value=attest(database,observer.head);head=dict(observer.head)
    head.update(epoch='unfinished-cold-epoch',valid=valid,reason=reason,sequence=sequence)
    body=private_json.compact_sorted_bytes(head)
    with sqlite3.connect(database) as connection:
        connection.execute('UPDATE source_head SET body=?,sha256=? WHERE id=1',
                           (body,hashlib.sha256(body).hexdigest()))
    monkeypatch.setattr(bootstrap,'active_owner',lambda _database:active)
    retained=receipt_path(database).read_bytes()
    current='new-kernel-boot' if changed_boot else value['boot_id']
    if allowed:
        assert host_boot_requires_enrollment(database,current_boot_id=current)
    else:
        with pytest.raises(ValueError,match='another epoch'):
            host_boot_requires_enrollment(database,current_boot_id=current)
    assert receipt_path(database).read_bytes()==retained


def test_interrupted_boot_after_event_processing_retries_with_the_attested_archive(tmp_path,monkeypatch):
    from stockagent.live import source_event_bootstrap as bootstrap
    database=tmp_path/'events.sqlite3'
    source=tmp_path/'input.parquet';source.write_bytes(b'before')
    rules=[SourceRule('g',str(source),'exact')]
    with SourceObserver(database,rules,repository=tmp_path) as old:
        old.barrier();attestation=attest(database,old.head)
    retained=receipt_path(database).read_bytes()
    with SourceObserver(database,rules,reconcile=True,repository=tmp_path) as booting:
        source.write_bytes(b'during boot');head=booting.barrier()
        assert head['sequence']>0 and head['epoch']!=attestation['epoch']
        booting.invalidate('source event queue overflow')
    monkeypatch.setattr(bootstrap,'active_owner',lambda _database:False)
    assert host_boot_requires_enrollment(database,current_boot_id='another-kernel-boot')
    with pytest.raises(ValueError,match='another epoch'):
        host_boot_requires_enrollment(database,current_boot_id=attestation['boot_id'])
    assert bootstrap.same_boot_recovery_allowed(database, tmp_path, booting.head['implementation'])
    assert not bootstrap.same_boot_recovery_allowed(database, tmp_path, 'unrelated-replacement')
    assert receipt_path(database).read_bytes()==retained
