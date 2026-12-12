from stockagent.live.source_event_index import SourceObserver, SourceRule


def test_plain_file_watch_membership_does_not_allocate_two_singleton_sets(tmp_path):
    path = tmp_path/'plain.parquet'
    path.write_bytes(b'one')
    rules = [SourceRule('plain', str(path), 'exact')]
    with SourceObserver(tmp_path/'source.sqlite3', rules) as observer:
        key = ('file', str(path))
        wd = observer.path_watches[key]
        assert isinstance(wd, int)
        assert observer.watches[wd] == key
        assert str(path) not in observer.path_dependencies
        path.write_bytes(b'two')
        assert observer.barrier()['valid']
        assert observer.metrics['identities_read'] >= 1


def test_hardlink_alias_watch_promotes_and_demotes_without_losing_events(tmp_path):
    import os
    first = tmp_path/'a_features.parquet'
    second = tmp_path/'b_features.parquet'
    first.write_bytes(b'one')
    os.link(first, second)
    rules = [SourceRule('plain', str(tmp_path/'*_features.parquet'), 'flat')]
    with SourceObserver(tmp_path/'source.sqlite3', rules) as observer:
        a = ('file', str(first)); b = ('file', str(second))
        wd = observer.path_watches[a]
        assert wd == observer.path_watches[b]
        assert observer.watches[wd] == {a, b}
        observer._unwatch(second, 'file')
        assert observer.watches[wd] == a
        first.write_bytes(b'changed')
        assert observer.barrier()['valid']
        observer._watch(second, 'file')
        assert observer.watches[wd] == {a, b}
        second.unlink()
        assert observer.barrier()['valid']
        assert a in observer._watch_keys(wd)


def test_pure_read_opens_do_not_expand_watch_aliases(tmp_path,monkeypatch):
    data=tmp_path/'data';data.mkdir();path=data/'one.parquet';path.write_bytes(b'one')
    with SourceObserver(tmp_path/'source.sqlite3',[SourceRule('one',str(path),'exact')]) as observer:
        observer.barrier()
        calls=[];original=observer._watch_keys
        def tracked(wd):calls.append(wd);return original(wd)
        monkeypatch.setattr(observer,'_watch_keys',tracked)
        assert path.read_bytes()==b'one'
        assert observer.barrier()['valid']
        assert not calls
        assert observer.metrics['identities_read']==0
