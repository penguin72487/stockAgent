"""Semantic and work-complexity tests for persistent authenticated maps."""
import hashlib
import random
import sqlite3

import pytest

from stockagent.live.incremental_proof_map import ProofMap, ProofError, install


def digest(value):
    return hashlib.sha256(str(value).encode()).hexdigest()


@pytest.fixture
def connection(tmp_path):
    c=sqlite3.connect(tmp_path/'proof.sqlite3')
    install(c)
    yield c
    c.close()


def test_empty_unicode_updates_and_namespace_isolation(connection):
    a=ProofMap(connection,'a')
    assert a.size==0 and a.get_many(['missing'])=={'missing':None}
    a.update({'收盤價':digest(1),'x\0y':digest(2),'':digest(3)})
    root,size=a.root,a.size
    assert size==3
    b=ProofMap(connection,'b');b.update({'收盤價':digest(4)})
    assert b.root!=root
    reopened=ProofMap(connection,'a',root=root,size=size)
    assert reopened.get_many(['收盤價','x\0y','','missing'])=={'收盤價':digest(1),'x\0y':digest(2),'':digest(3),'missing':None}
    reopened.update({'x\0y':None,'收盤價':digest(5)})
    assert reopened.size==2
    assert ProofMap(connection,'b',root=b.root,size=1).get_many(['收盤價'])=={'收盤價':digest(4)}


def test_random_updates_match_complete_reference_and_rollback(connection):
    rng=random.Random(491)
    expected={}
    proof=ProofMap(connection,'random')
    for cycle in range(15):
        changes={str(rng.randrange(1500)):(None if rng.randrange(4)==0 else digest(rng.randrange(100))) for _ in range(100)}
        for key,value in changes.items():
            if value is None:expected.pop(key,None)
            else:expected[key]=value
        with connection:
            proof.update(changes)
        assert proof.size==len(expected)
        proof=ProofMap(connection,'random',root=proof.root,size=proof.size)
        assert proof.get_many([str(i) for i in range(1500)])=={str(i):expected.get(str(i)) for i in range(1500)}
    root,size=proof.root,proof.size
    with pytest.raises(RuntimeError):
        with connection:
            proof.update({'rollback':digest(4)})
            raise RuntimeError('abort')
    proof=ProofMap(connection,'random',root=root,size=size)
    assert proof.get_many(['rollback'])=={'rollback':None}


def test_sparse_change_does_not_read_complete_map(connection):
    initial={f'field-{i:06}':digest(i) for i in range(20000)}
    proof=ProofMap(connection,'large')
    with connection:proof.update(initial)
    root,size=proof.root,proof.size
    proof=ProofMap(connection,'large',root=root,size=size)
    traces=[];connection.set_trace_callback(traces.append)
    assert proof.get_many(['field-001000'])=={'field-001000':digest(1000)}
    proof.update({'field-001000':digest('changed')})
    assert proof.metrics['leaf_entries_read']<200
    assert proof.metrics['nodes_read']<20
    assert proof.metrics['nodes_written']<20
    assert not any('SELECT' in q.upper() and 'WHERE' not in q.upper() for q in traces)
    connection.set_trace_callback(None)


def test_routing_collisions_are_exact_and_large_buckets_split(connection,monkeypatch):
    from stockagent.live import incremental_proof_map as module
    original=module.address
    monkeypatch.setattr(module,'address',lambda key:'aabb'+original(key)[4:])
    initial={str(i):digest(i) for i in range(1000)}
    proof=ProofMap(connection,'collisions')
    proof.update(initial)
    reopened=ProofMap(connection,'collisions',root=proof.root,size=proof.size)
    assert reopened.get_many(list(initial))==initial
    reopened.update({'10':None,'11':digest('new')})
    assert reopened.size==999 and reopened.get_many(['10','11'])=={'10':None,'11':digest('new')}


@pytest.mark.parametrize('damage',['body','digest','missing','size'])
def test_accessed_branch_damage_rejected(connection,damage):
    proof=ProofMap(connection,'damaged');proof.update({str(i):digest(i) for i in range(300)})
    root,size=proof.root,proof.size
    if damage=='missing':connection.execute("DELETE FROM incremental_proof_nodes WHERE namespace=? AND prefix=''",('damaged',))
    else:
        column,value={'body':('body',b'[]'),'digest':('digest','0'*64),'size':('size',-1)}[damage]
        connection.execute(f"UPDATE incremental_proof_nodes SET {column}=? WHERE namespace=? AND prefix=''",(value,'damaged'))
    with pytest.raises(ProofError):ProofMap(connection,'damaged',root=root,size=size).get_many(['1'])


def test_leaf_and_value_membership_are_bound_to_parent(connection):
    proof=ProofMap(connection,'leaves');proof.update({str(i):digest(i) for i in range(300)})
    root,size=proof.root,proof.size
    # Corruption in an unvisited branch is never consumed as another value.
    from stockagent.live.incremental_proof_map import address
    key='7';prefix=address(key)[:3]
    row=connection.execute('SELECT prefix FROM incremental_proof_nodes WHERE namespace=? AND prefix LIKE ? ORDER BY length(prefix) DESC LIMIT 1',('leaves',prefix+'%')).fetchone()
    connection.execute('UPDATE incremental_proof_nodes SET body=? WHERE namespace=? AND prefix=?',(b'{}','leaves',row[0]))
    reopened=ProofMap(connection,'leaves',root=root,size=size)
    with pytest.raises(ProofError):reopened.get_many([key])


def test_seed_and_retire_do_not_touch_other_namespaces(connection):
    a=ProofMap(connection,'a');a.update({'x':digest(1)})
    b=ProofMap(connection,'b');b.update({'x':digest(2)})
    before=connection.execute('SELECT * FROM incremental_proof_nodes WHERE namespace=?',('b',)).fetchall()
    ProofMap.retire(connection,'a')
    assert connection.execute('SELECT 1 FROM incremental_proof_nodes WHERE namespace=?',('a',)).fetchone() is None
    assert connection.execute('SELECT * FROM incremental_proof_nodes WHERE namespace=?',('b',)).fetchall()==before


def test_streaming_seed_matches_regular_root_without_retaining_entire_map(connection):
    from stockagent.live.incremental_proof_map import address
    values={str(i):digest(i) for i in range(20000)}
    a=ProofMap(connection,'same');a.update(values);root,size=a.root,a.size
    ProofMap.retire(connection,'same')
    b=ProofMap(connection,'same');b.seed_sorted(sorted(values.items(),key=lambda row:address(row[0])[:3]))
    assert (b.root,b.size)==(root,size)
    assert b.get_many(['1','2','missing'])=={'1':digest(1),'2':digest(2),'missing':None}


def test_digest_key_route_is_bound_to_the_root(connection):
    keys={digest(i):digest(i+1) for i in range(1000)}
    proof=ProofMap(connection,'digest-keys',route='digest_or_sha256')
    proof.seed_sorted(sorted(keys.items()))
    assert proof.get_many(list(keys))==keys
    with pytest.raises(ProofError):
        ProofMap(connection,'digest-keys',root=proof.root,size=proof.size).get_many([next(iter(keys))])
