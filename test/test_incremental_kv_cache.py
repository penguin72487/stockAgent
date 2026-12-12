import json

import pytest

from stockagent.live.incremental_kv_cache import IncrementalCache,read_cache_snapshot,CacheProofUnavailable


NAMES=('sources','dates','date_chunks','date_groups','errors')


def test_legacy_import_then_one_key_update_without_complete_materialization(tmp_path):
    path=tmp_path/'bar_inventory_cache.json'
    initial={'version':1,'cycle':0,'sources':{str(i):{'value':i} for i in range(5000)},
             'dates':{},'date_chunks':{},'date_groups':{},'errors':{}}
    path.write_text(json.dumps(initial))
    with IncrementalCache(path,NAMES) as cache:
        previous=cache.read()
        cache.publish(previous)
    assert json.loads(read_cache_snapshot(path).body)==initial
    with IncrementalCache(path,NAMES) as cache:
        previous=cache.read();current={**previous,'sources':previous['sources'].fork()}
        current['sources']['2500']={'value':'changed'}
        cache.publish(current)
        assert cache.metrics['values_read']==1
        assert cache.metrics['values_written']==1
    expected={**initial,'sources':{**initial['sources'],'2500':{'value':'changed'}}}
    assert json.loads(read_cache_snapshot(path).body)==expected


def test_unchanged_objects_are_not_reencoded_and_previous_view_remains_stable(tmp_path):
    path=tmp_path/'cache.json'
    with IncrementalCache(path,NAMES) as cache:
        value=cache.read();value['dates']['p']={'bitmap':'old'};cache.publish(value)
    with IncrementalCache(path,NAMES) as cache:
        previous=cache.read();current=previous['dates'].fork()
        old=previous['dates']['p'];current['p']=old
        assert cache.metrics['values_written']==0
        current['p']={'bitmap':'new'}
        assert previous['dates']['p']==old
        value={**previous,'dates':current};cache.publish(value)
    assert json.loads(read_cache_snapshot(path).body)['dates']['p']=={'bitmap':'new'}


def test_interrupted_descriptor_activation_recovers_committed_cache(tmp_path,monkeypatch):
    path=tmp_path/'cache.json'
    with IncrementalCache(path,NAMES) as cache:
        value=cache.read();value['dates']['a']={'value':1};cache.publish(value)
    with pytest.raises(OSError):
        with IncrementalCache(path,NAMES) as cache:
            value=cache.read();value['dates']['a']={'value':2}
            monkeypatch.setattr(cache,'activate',lambda *a:(_ for _ in ()).throw(OSError('interrupted')))
            cache.publish(value)
    with pytest.raises(CacheProofUnavailable):read_cache_snapshot(path)
    with IncrementalCache(path,NAMES) as cache:
        value=cache.read();assert value['dates']['a']=={'value':2};cache.publish(value)
    assert json.loads(read_cache_snapshot(path).body)['dates']['a']=={'value':2}


def test_failed_build_rolls_back_and_corrupt_value_rejected(tmp_path):
    path=tmp_path/'cache.json'
    with IncrementalCache(path,NAMES) as cache:
        value=cache.read();value['dates']['a']={'known':None};cache.publish(value)
    with pytest.raises(ValueError):
        with IncrementalCache(path,NAMES) as cache:
            cache.read()['dates']['a']={'known':0}
            raise ValueError('aborted')
    with IncrementalCache(path,NAMES) as cache:
        assert cache.read()['dates']['a']=={'known':None}
        cache.connection.execute("UPDATE cache_values SET body=? WHERE namespace='dates'",(b'{}',))
        # Clear the read memo: a new consumer must reject changed bytes.
        with pytest.raises(CacheProofUnavailable):cache.read()['dates']['a']


def test_previous_membership_is_stable_during_staged_updates(tmp_path):
    path=tmp_path/'cache.json'
    with IncrementalCache(path,NAMES) as cache:
        value=cache.read();value['dates']['a']={'v':1};cache.publish(value)
    with IncrementalCache(path,NAMES) as cache:
        previous=cache.read();current=previous['dates'].fork()
        current['b']={'v':2};del current['a']
        assert list(previous['dates'])==['a']
        assert previous['dates']['a']=={'v':1} and len(previous['dates'])==1
        assert list(current)==['b'] and len(current)==1
        cache.publish({**previous,'dates':current})
