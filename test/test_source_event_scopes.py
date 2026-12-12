from pathlib import Path

import pytest

from stockagent.live.source_event_index import SourceObserver,SourceFrame,SourceRule
from test_finmind_date_events import daemon as scope_daemon


def capture(observer):
    observer.barrier();return SourceFrame(observer.database,epoch=observer.epoch)


def test_declared_scope_watches_only_requested_files_and_stays_out_of_record_selection(tmp_path):
    folder=tmp_path/'data_finmind/sponsor';folder.mkdir(parents=True)
    selected=folder/'receipts/a.json';selected.parent.mkdir();selected.write_text('{}')
    ignored=folder/'receipts/ignored.json';ignored.write_text('{}')
    rules=[SourceRule('normal',str(tmp_path/'normal/*.parquet'),'pattern')]
    with SourceObserver(tmp_path/'events.sqlite3',rules) as observer:
        observer.head['repository']=str(tmp_path)
        info=observer.subscribe('aux:finmind:sponsor:receipts',{str(selected):True},base=None)
        with capture(observer) as frame:
            assert list(frame.selected)==['normal']
            assert list(frame.scope('aux:finmind:sponsor:receipts'))==[selected]
            assert frame.scope_info('aux:finmind:sponsor:receipts')['members']==info['members']
            sequence=frame.head['sequence']
        selected.write_text('{"updated":true}');ignored.write_text('{"ignored":true}')
        with capture(observer) as frame:
            assert frame.delta(observer.epoch,sequence)=={'aux:finmind:sponsor:receipts':{str(selected)}}
        observer.subscribe('aux:finmind:sponsor:receipts',{str(selected):False},base=info['members'])
        with capture(observer) as frame:assert len(frame.scope('aux:finmind:sponsor:receipts'))==0


def test_declared_missing_files_nested_birth_and_later_changes_have_event_coverage(tmp_path):
    file=tmp_path/'data_finmind/complement/receipts/new/nested/a.json'
    owner='aux:finmind:complement:receipts'
    with SourceObserver(tmp_path/'events.sqlite3',[SourceRule('normal',str(tmp_path/'x.parquet'),'exact')]) as observer:
        observer.head['repository']=str(tmp_path);observer.subscribe(owner,{str(file):True},base=None)
        with capture(observer) as frame:assert len(frame.scope(owner))==0
        file.parent.mkdir(parents=True)
        with capture(observer) as frame:assert len(frame.scope(owner))==0
        file.write_text('{}')
        with capture(observer) as frame:assert list(frame.scope(owner))==[file];sequence=frame.head['sequence']
        file.write_text('{"changed":1}')
        with capture(observer) as frame:assert frame.delta(observer.epoch,sequence)=={owner:{str(file)}}


def test_scope_declarations_survive_epoch_reenrollment_and_reject_other_namespaces(tmp_path):
    file=tmp_path/'data_finmind/sponsor/receipts/a.json';file.parent.mkdir(parents=True);file.write_text('{}')
    database=tmp_path/'events.sqlite3';rules=[SourceRule('normal',str(tmp_path/'x.parquet'),'exact')]
    owner='aux:finmind:sponsor:receipts'
    with SourceObserver(database,rules) as observer:
        observer.head['repository']=str(tmp_path);info=observer.subscribe(owner,{str(file):True},base=None)
        with pytest.raises(ValueError):observer.subscribe(owner,{str(tmp_path/'outside.json'):True},base=info['members'])
        with pytest.raises(ValueError):observer.subscribe('aux:unknown',{},base=None)
        with capture(observer) as frame:assert frame.scope_info(owner)['members']==info['members']
    with SourceObserver(database,rules,reconcile=True) as observer:
        observer.head['repository']=str(tmp_path)
        with capture(observer) as frame:assert list(frame.scope(owner))==[file]


@pytest.mark.parametrize('interrupted',[True,False])
def test_repository_binding_survives_reenrollment_and_interrupted_legacy_boot(tmp_path,interrupted):
    import hashlib
    import sqlite3
    from stockagent import private_json
    file=tmp_path/'data_finmind/sponsor/receipts/a.json'
    file.parent.mkdir(parents=True);file.write_text('{}')
    database=tmp_path/'events.sqlite3';rules=[SourceRule('normal',str(tmp_path/'x.parquet'),'exact')]
    owner='aux:finmind:sponsor:receipts'
    with SourceObserver(database,rules,repository=str(tmp_path)) as observer:
        observer.subscribe(owner,{str(file):True},base=None);observer.barrier()
        previous=dict(observer.head)
        assert previous['repository']==str(tmp_path)
    if interrupted:
        previous.pop('repository')
        previous.update(valid=False,reason='enrolling',sequence=0)
        body=private_json.compact_sorted_bytes(previous)
        with sqlite3.connect(database) as connection:
            connection.execute('UPDATE source_head SET body=?,sha256=? WHERE id=1',
                               (body,hashlib.sha256(body).hexdigest()))
    with pytest.raises(ValueError,match='repository differs|prefix differs'):
        with SourceObserver(database,rules,reconcile=True,repository=str(tmp_path/'other')):
            pytest.fail('foreign repository admitted')
    with SourceObserver(database,rules,reconcile=True,repository=str(tmp_path)) as observer:
        assert observer.head['repository']==str(tmp_path)
        with capture(observer) as frame:assert list(frame.scope(owner))==[file]
        assert observer.connection.execute('SELECT COUNT(*) FROM source_epochs').fetchone()[0]>0


def test_cold_recovery_verifies_legacy_node_encodings_without_implicit_repacking(tmp_path,monkeypatch):
    from stockagent.live.incremental_proof_map import ProofMap
    database=tmp_path/'events.sqlite3';rules=[SourceRule('normal',str(tmp_path/'x.parquet'),'exact')]
    owner='aux:finmind:sponsor:receipts';files=[]
    for n in range(5):
        path=tmp_path/f'data_finmind/sponsor/receipts/{n}.json'
        path.parent.mkdir(parents=True,exist_ok=True);path.write_text('{}');files.append(path)
    with SourceObserver(database,rules,repository=str(tmp_path)) as observer:
        observer.subscribe(owner,dict.fromkeys(map(str,files),True),base=None);observer.barrier()
        proof=observer.scopes.maps[owner]
        # Simulate the supported older physical JSON encoding under the same
        # authenticated root. No source values or declaration membership change.
        legacy=ProofMap(observer.connection,proof.namespace,root=proof.root,size=proof.size,storage='json')
        legacy.repack_storage();observer.connection.commit()
        original_root=proof.root
    monkeypatch.setattr(ProofMap,'repack_storage',lambda *_a,**_k:pytest.fail('cold recovery recompressed all nodes'))
    with SourceObserver(database,rules,reconcile=True,repository=str(tmp_path)) as observer:
        assert observer.scopes.maps[owner].root==original_root
        with capture(observer) as frame:assert list(frame.scope(owner))==files


def test_scope_enrollment_reuses_one_mount_generation_and_reads_each_new_identity_once(tmp_path,monkeypatch):
    from stockagent.live import source_event_index as module
    files=[]
    for n in range(80):
        path=tmp_path/f'data_finmind/sponsor/receipts/{n}.json';path.parent.mkdir(parents=True,exist_ok=True);path.write_text('{}');files.append(path)
    with SourceObserver(tmp_path/'events.sqlite3',[SourceRule('normal',str(tmp_path/'x.parquet'),'exact')]) as observer:
        observer.head['repository']=str(tmp_path)
        monkeypatch.setattr(module,'_local_filesystem',lambda path: (_ for _ in ()).throw(AssertionError('per-member mountinfo traversal')))
        observer.subscribe('aux:finmind:sponsor:receipts',dict.fromkeys(map(str,files),True),base=None)
        with capture(observer) as frame:assert len(frame.scope('aux:finmind:sponsor:receipts'))==80
        assert observer.metrics['identities_read']==80


def test_known_declaration_base_needs_one_barrier_and_recovers_unknown_delivery(tmp_path,monkeypatch,scope_daemon):
    daemon=scope_daemon
    import sqlite3
    from stockagent.live.incremental_proof_map import ProofMap,install
    from stockagent.live.source_event_scopes import MEMBER,synchronize_scope
    owner='aux:finmind:sponsor:receipts';files=[]
    for name in ('a','b'):
        path=tmp_path/f'data_finmind/sponsor/receipts/{name}.json';path.parent.mkdir(parents=True,exist_ok=True);path.write_text('{}');files.append(str(path))
    c=sqlite3.connect(':memory:');install(c);proof=ProofMap(c,'source.declared:'+owner)
    original=SourceFrame.live;calls=[]
    def live(*a,**kw):calls.append(True);return original(*a,**kw)
    monkeypatch.setattr(SourceFrame,'live',live)
    proof.update({files[0]:MEMBER})
    with synchronize_scope(tmp_path,daemon,owner,[proof.root,proof.size],{files[0]:True},lambda:[files[0]],known_base=None) as frame:
        assert list(map(str,frame.scope(owner)))==files[:1]
    assert len(calls)==1
    proof.update({files[1]:MEMBER});calls.clear()
    # The first delivery committed but the consumer lost its private commit.
    # A stale supplied base must reconcile declared SQL names, never source
    # directories, rather than invalidating the observer or losing a member.
    with synchronize_scope(tmp_path,daemon,owner,[proof.root,proof.size],dict.fromkeys(files,True),lambda:files,known_base=None) as frame:
        assert set(map(str,frame.scope(owner)))==set(files)
    assert len(calls)==2


def test_atomic_initial_stream_publishes_one_complete_scope(tmp_path,scope_daemon):
    import sqlite3
    from stockagent.live.incremental_proof_map import ProofMap,install
    from stockagent.live.source_event_scopes import MEMBER,synchronize_scope
    owner='aux:finmind:sponsor:receipts';names=[]
    folder=tmp_path/'data_finmind/sponsor/receipts';folder.mkdir(parents=True)
    for n in range(1200):
        path=folder/f'{n}.json';path.write_text('{}');names.append(str(path))
    c=sqlite3.connect(':memory:');install(c);proof=ProofMap(c,'source.declared:'+owner)
    proof.update(dict.fromkeys(names,MEMBER));cost={}
    with synchronize_scope(tmp_path,scope_daemon,owner,[proof.root,proof.size],dict.fromkeys(names,True),lambda:names,
                           metrics=cost,known_base=None) as frame:
        assert frame.scope_info(owner)['members']==[proof.root,1200]
        assert set(map(str,frame.scope(owner)))==set(names)
        assert frame.progress_messages>0
    assert cost['atomic_enrollment_streams']==1 and cost['scope_names_sent']==1200


def test_interrupted_initial_stream_rolls_back_all_declarations(tmp_path):
    owner='aux:finmind:sponsor:receipts';file=tmp_path/'data_finmind/sponsor/receipts/one.json'
    file.parent.mkdir(parents=True);file.write_text('{}')
    with SourceObserver(tmp_path/'events.sqlite3',[SourceRule('normal',str(tmp_path/'x.parquet'),'exact')]) as observer:
        observer.head['repository']=str(tmp_path)
        def disconnected():
            yield [str(file)]
            raise ValueError('source enrollment stream disconnected')
        with pytest.raises(ValueError,match='disconnected'):
            observer.subscribe_stream(owner,['a'*64,2],disconnected())
        assert observer.connection.execute('SELECT COUNT(*) FROM source_scope_members').fetchone()[0]==0
        assert observer.connection.execute('SELECT COUNT(*) FROM source_scope_heads').fetchone()[0]==0


def test_streamed_initial_scope_does_not_repeat_the_complete_identity_census(tmp_path):
    import sqlite3
    from stockagent.live.incremental_proof_map import ProofMap,install
    from stockagent.live.source_event_scopes import MEMBER
    owner='aux:finmind:sponsor:receipts';names=[]
    folder=tmp_path/'data_finmind/sponsor/receipts';folder.mkdir(parents=True)
    for n in range(80):
        path=folder/f'{n}.json';path.write_text('{}');names.append(str(path))
    c=sqlite3.connect(':memory:');install(c);proof=ProofMap(c,'source.declared:'+owner)
    proof.update(dict.fromkeys(names,MEMBER))
    with SourceObserver(tmp_path/'events.sqlite3',[SourceRule('normal',str(tmp_path/'x.parquet'),'exact')]) as observer:
        observer.head['repository']=str(tmp_path)
        observer.subscribe_stream(owner,[proof.root,80],iter([names[:40],names[40:]]))
        with capture(observer) as frame:assert len(frame.scope(owner))==80
        assert observer.metrics['identities_read']==80
