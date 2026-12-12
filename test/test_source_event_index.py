import errno
import os
from pathlib import Path
import sqlite3

import pytest

from stockagent.live import source_event_index as index
from stockagent.live.source_event_index import SourceFrame, SourceObserver, SourceProofUnavailable, SourceRule


def test_descriptor_stat_uses_pinned_fallback_after_enodev(tmp_path, monkeypatch):
    source = tmp_path/'input.parquet'
    source.write_bytes(b'input')
    with source.open('rb') as stream:
        path = f'/proc/self/fd/{stream.fileno()}'
        stat = os.stat

        def unavailable(candidate, *args, **kwargs):
            if candidate == path:
                raise OSError(errno.ENODEV, 'descriptor lookup unavailable', path)
            return stat(candidate, *args, **kwargs)

        with monkeypatch.context() as context:
            context.setattr(index.os, 'stat', unavailable)
            assert os.path.samestat(index._descriptor_stat(path), os.fstat(stream.fileno()))


def test_unobservable_descriptor_defers_only_the_barrier(tmp_path, monkeypatch):
    source = tmp_path/'input.parquet'
    source.write_bytes(b'input')
    with index.SourceObserver(tmp_path/'observer.sqlite', [index.SourceRule('source', str(source), 'exact')]) as observer:
        first = observer.barrier()
        with source.open('r+b') as stream:
            descriptor = f'/proc/{os.getpid()}/fd/{stream.fileno()}'
            current_stat = index._descriptor_stat

            def unavailable(path):
                if path == descriptor:
                    raise OSError(errno.ENODEV, 'descriptor lookup unavailable', path)
                return current_stat(path)

            with monkeypatch.context() as context:
                context.setattr(index, '_descriptor_stat', unavailable)
                observer.process_proof_dirty = True
                pending = observer.barrier()
                assert pending['valid'] is False
                assert pending['reason'] == 'source descriptors temporarily unavailable; retry barrier'
                assert observer.valid is True
        recovered = observer.barrier()
        assert recovered['valid'] is True and recovered['epoch'] == first['epoch']

def test_reenrollment_hashes_only_when_a_partition_fingerprint_has_changed(tmp_path, monkeypatch):
    from datetime import date
    import pyarrow as pa
    from stockagent.data import partitioned_parquet as parts
    from stockagent.data_sync import cache_capacity

    controls = tmp_path/'capacity-controls'
    controls.mkdir()
    monkeypatch.setattr(cache_capacity, 'CONTROL_ROOT', controls)
    monkeypatch.setattr(cache_capacity, '_admit_backing_volume', lambda *_: {})

    root = tmp_path/'input'
    root.mkdir()
    source = root/'data_features.parquet'
    table = pa.table({'date': pa.array([date(2024, 1, 2)], type=pa.date32()), 'value': [5]})
    parts.write_partitioned_table(table, source, date_column='date', period='year', source_identity={'fixture': 'v1'})
    database = tmp_path/'events.sqlite3'
    rules = [SourceRule('data', str(root/'*_features.parquet'), 'flat')]
    manifest = source.with_suffix('.parquet.manifest.json')
    with SourceObserver(database, rules, repository=tmp_path) as initial:
        with frame(initial) as snapshot:
            fingerprint = snapshot.identity(manifest)
            assert len(fingerprint) == 6 and len(fingerprint[-1]) == 64

    calls = []
    original = parts.stable_payload_hash

    def observed(path, info):
        calls.append(path)
        return original(path, info)

    monkeypatch.setattr(parts, 'stable_payload_hash', observed)
    parts.clear_source_validation_cache()
    with SourceObserver(database, rules, repository=tmp_path, reconcile=True) as restarted:
        assert restarted.retained_partition_proofs
        with frame(restarted) as snapshot:
            assert snapshot.identity(manifest) == fingerprint
    assert calls == []

    member, = manifest.with_name(manifest.name+'.parts').glob('*.parquet')
    member.chmod(0o600)
    member.chmod(0o400)
    parts.clear_source_validation_cache()
    with SourceObserver(database, rules, repository=tmp_path, reconcile=True) as changed:
        with frame(changed) as snapshot:
            assert snapshot.identity(manifest)[-1] != fingerprint[-1]
    assert calls == [member]


def frame(observer):
    observer.barrier()
    return SourceFrame(observer.database,epoch=observer.epoch)


def test_observer_collects_repeated_writes_once_at_the_consumer_barrier(tmp_path):
    path=tmp_path/'a.parquet';path.write_bytes(b'first')
    with SourceObserver(tmp_path/'events.sqlite3',[SourceRule('g',str(tmp_path/'*.parquet'),'pattern')]) as observer:
        with frame(observer) as first:before=first.head
        for i in range(40):
            path.write_bytes(str(i).encode())
            observer._drain(collect_only=True)
        assert observer.head['sequence']==before['sequence']
        assert observer.head['observed_at_ns']==before['observed_at_ns']
        assert str(path) in observer.pending_paths
        with frame(observer) as current:
            assert current.identity(path)==[path.stat().st_dev,path.stat().st_ino,path.stat().st_size,path.stat().st_mtime_ns,path.stat().st_ctime_ns]
            assert current.head['sequence']==before['sequence']+1
            assert current.delta(observer.epoch,before['sequence'])=={'g':{str(path)}}
        assert not observer.pending_paths
        assert not observer.owner_proof._cache and all(not p._cache for p in observer.owner_states.values())


def test_regular_source_below_a_directory_alias_needs_no_duplicate_file_dependency(tmp_path):
    external=tmp_path/'external';external.mkdir();path=external/'a.parquet';path.write_bytes(b'a')
    root=tmp_path/'input';root.symlink_to(external,target_is_directory=True)
    with SourceObserver(tmp_path/'events.sqlite3',[SourceRule('g',str(root/'*.parquet'),'pattern')]) as observer:
        with frame(observer) as first:sequence=first.head['sequence']
        assert observer.connection.execute('SELECT COUNT(*) FROM source_dependencies').fetchone()[0]==0
        path.write_bytes(b'changed')
        with frame(observer) as current:
            assert current.delta(observer.epoch,sequence)=={'g':{str(root/'a.parquet')}}


def test_a_new_source_mapping_is_quarantined_on_its_first_barrier(tmp_path):
    import mmap
    path=tmp_path/'new.parquet'
    with SourceObserver(tmp_path/'events.sqlite3',[SourceRule('g',str(tmp_path/'*.parquet'),'pattern')]) as observer:
        path.write_bytes(b'abc')
        with path.open('r+b') as stream,mmap.mmap(stream.fileno(),0) as mapped:
            mapped[0:1]=b'x'
            observer.barrier()
            with pytest.raises(SourceProofUnavailable):SourceFrame(observer.database,epoch=observer.epoch)


def test_add_replace_rename_delete_are_delta_work_and_exact_membership(tmp_path):
    root=tmp_path/'input';root.mkdir()
    for i in range(2000):(root/f'{i:05}_features.parquet').write_bytes(b'a')
    db=tmp_path/'index.sqlite3'
    with SourceObserver(db,[SourceRule('g',str(root/'*_features.parquet'),'flat')]) as observer:
        with frame(observer) as first:
            before=first.head;assert len(first.selected['g'])==2000
        new=root/'new_features.parquet';new.write_bytes(b'b')
        with frame(observer) as second:
            assert len(second.selected['g'])==2001
            assert second.delta(before['epoch'],before['sequence'])['g']=={str(new)}
            assert observer.metrics['identities_read']<=4
            cursor=second.head['sequence']
        moved=root/'renamed_features.parquet';new.rename(moved)
        replacement=root/'temporary';replacement.write_bytes(b'newer');replacement.replace(moved)
        with frame(observer) as third:
            assert third.delta(observer.epoch,cursor)['g']=={str(new),str(moved)}
            assert third.identity(moved)[2]==5
        moved.unlink()
        with frame(observer) as fourth:assert len(fourth.selected['g'])==2000


def test_new_nested_directory_and_move_out_are_reconciled_locally(tmp_path):
    root=tmp_path/'input';root.mkdir()
    rule=SourceRule('g',str(root/'**/archive.parquet'),'pattern')
    with SourceObserver(tmp_path/'index.sqlite3',[rule]) as observer:
        with frame(observer) as before:cursor=before.head['sequence']
        folder=root/'new'/'nested';folder.mkdir(parents=True)
        (folder/'archive.parquet').write_bytes(b'abc')
        with frame(observer) as current:
            assert current.selected['g']==[folder/'archive.parquet']
            assert current.delta(observer.epoch,cursor)['g']=={str(folder/'archive.parquet')}
        (root/'new').rename(tmp_path/'outside')
        with frame(observer) as current:assert current.selected['g']==[]


@pytest.mark.parametrize('selector',['**/archive.parquet','*/archive.parquet','**/alias/archive.parquet'])
def test_directory_symlinks_preserve_path_glob_selection_on_enrollment_and_events(tmp_path,selector):
    root=tmp_path/'input';root.mkdir()
    external=tmp_path/'external';external.mkdir()
    (external/'archive.parquet').write_bytes(b'first')
    link=root/'alias';link.symlink_to(external,target_is_directory=True)
    rule=SourceRule('g',str(root/selector),'pattern')
    oracle=lambda:sorted(root.glob(selector),key=lambda p:p.parts)
    with SourceObserver(tmp_path/'index.sqlite3',[rule]) as observer:
        with frame(observer) as current:assert current.selected['g']==oracle()
        link.unlink()
        with frame(observer) as current:assert current.selected['g']==oracle()
        nested=root/'nested';nested.mkdir()
        (nested/'alias').symlink_to(external,target_is_directory=True)
        with frame(observer) as current:assert current.selected['g']==oracle()
        (external/'archive.parquet').write_bytes(b'changed')
        with frame(observer) as current:
            assert current.selected['g']==oracle()
            for path in oracle():assert current.identity(path)[2]==7


def test_shared_watch_does_not_expand_other_owners_recursive_symlink_selection(tmp_path):
    root=tmp_path/'input';root.mkdir()
    external=tmp_path/'external';external.mkdir();(external/'archive.parquet').write_bytes(b'a')
    (root/'alias').symlink_to(external,target_is_directory=True)
    rules=[SourceRule('recursive',str(root/'**/archive.parquet'),'pattern'),
           SourceRule('explicit',str(root/'*/archive.parquet'),'pattern')]
    with SourceObserver(tmp_path/'index.sqlite3',rules) as observer:
        with frame(observer) as current:
            assert current.selected['recursive']==[]
            assert current.selected['explicit']==[root/'alias/archive.parquet']
        (external/'archive.parquet').write_bytes(b'updated')
        with frame(observer) as current:
            assert current.selected['recursive']==[]
            assert current.identity(root/'alias/archive.parquet')[2]==7


@pytest.mark.parametrize('initial',[False,True])
@pytest.mark.parametrize('selector,alias',[('**/archive.parquet','alias'),('*.parquet','alias.parquet')])
def test_unresolved_source_symlink_cannot_be_an_unchanged_proof(tmp_path,initial,selector,alias):
    root=tmp_path/'input';root.mkdir();link=root/alias
    if initial:link.symlink_to(tmp_path/'not-yet-present')
    database=tmp_path/'index.sqlite3';rule=SourceRule('g',str(root/selector),'pattern')
    if initial:
        with pytest.raises(SourceProofUnavailable,match='unresolved source symlink'):
            SourceObserver(database,[rule])
    else:
        with SourceObserver(database,[rule]) as observer:
            with frame(observer) as before:assert before.head['valid']
            link.symlink_to(tmp_path/'not-yet-present')
            with pytest.raises(SourceProofUnavailable,match='unresolved source symlink'):frame(observer)
            assert observer.head['valid'] is False


def test_manifest_alias_and_member_invalidation(tmp_path,monkeypatch):
    # The canonical identity resolver is injected here; real manifest footer /
    # schema / hash verification stays covered by the partition source tests.
    import stockagent.live.source_event_index as module
    root=tmp_path/'input';root.mkdir()
    plain=root/'a_features.parquet';plain.write_bytes(b'old')
    member=tmp_path/'parts'/'one.parquet';member.parent.mkdir();member.write_bytes(b'first')
    pointer=Path(str(plain)+'.manifest.json')
    def resolve(path):
        info=path.stat();identity=module.file_identity(info)
        return (identity+[str(member.stat().st_mtime_ns)],[str(member)]) if path==pointer else (identity,[])
    monkeypatch.setattr(module,'resolve_identity',resolve)
    with SourceObserver(tmp_path/'index.sqlite3',[SourceRule('g',str(root/'*_features.parquet'),'flat')]) as observer:
        with frame(observer) as before:assert before.selected['g']==[plain]
        pointer.write_text('{}')
        with frame(observer) as current:
            assert current.selected['g']==[pointer];cursor=current.head['sequence']
        member.write_bytes(b'changed')
        with frame(observer) as current:assert current.delta(observer.epoch,cursor)['g']=={str(pointer)}
        pointer.unlink()
        with frame(observer) as current:assert current.selected['g']==[plain]


def test_overflow_death_and_restart_never_claim_unchanged(tmp_path):
    root=tmp_path/'input';root.mkdir();rule=SourceRule('g',str(root/'*.parquet'),'pattern')
    db=tmp_path/'index.sqlite3'
    observer=SourceObserver(db,[rule])
    observer.invalidate('inotify queue overflow')
    with pytest.raises(SourceProofUnavailable):frame(observer)
    observer.close()
    with pytest.raises(SourceProofUnavailable):SourceObserver(db,[rule])
    with SourceObserver(db,[rule],reconcile=True) as recovered:
        with frame(recovered) as current:assert current.head['epoch']!=observer.epoch


def test_queue_loss_retains_last_committed_cursor_and_exact_cause(tmp_path,monkeypatch):
    import sqlite3
    import struct
    from stockagent import private_json
    from stockagent.live import source_event_index as events
    path=tmp_path/'a.parquet';path.write_bytes(b'old')
    database=tmp_path/'index.sqlite3';rules=[SourceRule('g',str(path),'exact')]
    with SourceObserver(database,rules) as observer:
        committed=observer.barrier();iter_events=iter([[],[struct.pack('iIII',-1,events._OVERFLOW,0,0)]])
        monkeypatch.setattr(observer.pump,'barrier',lambda:next(iter_events))
        observer._writable_sources=lambda: {str(path)}
        path.write_bytes(b'new')
        with pytest.raises(SourceProofUnavailable,match='queue overflow'):
            observer.barrier()
    with sqlite3.connect(database) as connection:
        raw,=connection.execute('SELECT body FROM source_head').fetchone()
        after=private_json.loads(raw)
        assert not after['valid'] and after['reason']=='source event queue overflow'
        assert after['sequence']==committed['sequence'] and after['owners']==committed['owners']
    with SourceObserver(database,rules,reconcile=True) as observer:
        with frame(observer) as recovered:
            assert recovered.identity(path)[2]==len(b'new')


def test_frame_is_coherent_and_cursor_gap_or_corruption_rejects(tmp_path):
    root=tmp_path/'input';root.mkdir();p=root/'a.parquet';p.write_bytes(b'a')
    db=tmp_path/'index.sqlite3'
    with SourceObserver(db,[SourceRule('g',str(root/'*.parquet'),'pattern')]) as observer:
        with frame(observer) as first:
            old=first.identity(p)
            p.write_bytes(b'abc');observer.barrier()
            assert first.identity(p)==old
        with frame(observer) as second:
            assert second.identity(p)[2]==3
            with pytest.raises(SourceProofUnavailable):second.delta('wrong-epoch',0)
        observer.connection.execute('DELETE FROM source_events');observer.connection.commit()
        with frame(observer) as second:
            with pytest.raises(SourceProofUnavailable):second.delta(observer.epoch,0)
        observer.connection.execute("UPDATE source_files SET body=?",(b'{}',));observer.connection.commit()
        with frame(observer) as second:
            with pytest.raises(SourceProofUnavailable):second.identity(p)


def test_hardlink_external_write_and_file_symlink_target_are_observed(tmp_path):
    root=tmp_path/'input';root.mkdir();target=tmp_path/'target';target.write_bytes(b'a')
    p=root/'a.parquet';p.symlink_to(target)
    hard=tmp_path/'hard';os.link(target,hard)
    with SourceObserver(tmp_path/'index.sqlite3',[SourceRule('g',str(root/'*.parquet'),'pattern')]) as observer:
        with frame(observer) as first:cursor=first.head['sequence']
        hard.write_bytes(b'longer')
        with frame(observer) as current:
            assert current.identity(p)[2]==6
            assert current.delta(observer.epoch,cursor)['g']=={str(p)}


def test_directory_symlink_rotation_and_new_prefix_are_detected(tmp_path):
    a=tmp_path/'a';b=tmp_path/'b';a.mkdir();b.mkdir()
    (a/'a.parquet').write_bytes(b'a');(b/'b.parquet').write_bytes(b'b')
    root=tmp_path/'root';root.symlink_to(a,target_is_directory=True)
    with SourceObserver(tmp_path/'index.sqlite3',[SourceRule('g',str(root/'*.parquet'),'pattern')]) as observer:
        with frame(observer) as first:assert first.selected['g']==[root/'a.parquet']
        root.unlink();root.symlink_to(b,target_is_directory=True)
        with frame(observer) as second:assert second.selected['g']==[root/'b.parquet']
    missing=tmp_path/'missing'/'nested'
    with SourceObserver(tmp_path/'other.sqlite3',[SourceRule('g',str(missing/'*.parquet'),'pattern')]) as observer:
        missing.mkdir(parents=True);(missing/'new.parquet').write_bytes(b'new')
        with frame(observer) as current:assert current.selected['g']==[missing/'new.parquet']


def test_mmap_stores_and_preexisting_writable_fd_have_fresh_identity(tmp_path):
    import mmap
    root=tmp_path/'input';root.mkdir();path=root/'a.parquet';path.write_bytes(b'abc')
    with path.open('r+b') as stream:
        with SourceObserver(tmp_path/'index.sqlite3',[SourceRule('g',str(root/'*.parquet'),'pattern')]) as observer:
            with frame(observer) as first:before=first.identity(path)
            with mmap.mmap(stream.fileno(),0) as mapped:
                mapped[0:1]=b'x';mapped.flush()
                with pytest.raises(SourceProofUnavailable):frame(observer)
            # A shared mapping can modify pages without another mtime change.
            # Closing it cannot authorize old cached footer/date values.
            with pytest.raises(SourceProofUnavailable):frame(observer)
            replacement=root/'new';replacement.write_bytes(b'xyz');replacement.replace(path)
            with frame(observer) as current:assert current.identity(path)!=before


def test_registry_addition_and_retirement_do_not_reenroll_other_owners(tmp_path):
    root=tmp_path/'input';root.mkdir()
    a=root/'a.parquet';b=root/'b.parquet';a.write_bytes(b'a');b.write_bytes(b'b')
    ra=SourceRule('a',str(a),'exact');rb=SourceRule('b',str(b),'exact')
    with SourceObserver(tmp_path/'index.sqlite3',[ra]) as observer:
        with frame(observer) as first:old=first.owner('a').root;cursor=first.head['sequence']
        observer.reconfigure([ra,rb])
        with frame(observer) as current:
            assert current.owner('a').root==old and list(current.selected)==['a','b']
            assert current.delta(observer.epoch,cursor)=={'b':{str(b)}}
        observer.reconfigure([rb])
        with frame(observer) as current:assert list(current.selected)==['b']
