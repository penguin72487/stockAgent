import random
import sqlite3

import pytest

from stockagent.live.incremental_ordered_counts import OrderedCounts, OrderedProofError, install


def test_ordered_counts_random_deltas_match_full_integer_and_bounds_oracle():
    c=sqlite3.connect(':memory:');install(c);rng=random.Random(27);expected={};root=None
    for step in range(180):
        tree=OrderedCounts(c,'dates',root=root)
        delta={}
        for _ in range(12):
            key=f'{rng.randrange(600):04d}'
            change=rng.randint(1,5) if key not in expected else rng.randint(-expected[key],5)
            if change:
                expected[key]=expected.get(key,0)+change
                if not expected[key]:del expected[key]
                delta[key]=delta.get(key,0)+change
        tree.add_many(delta);root=tree.root
        assert tree.size==len(expected) and tree.total==sum(expected.values())
        assert tree.minimum==(min(expected) if expected else None)
        assert tree.maximum==(max(expected) if expected else None)
        assert tree.get_many(list(expected))==expected
        other=OrderedCounts(c,'oracle')
        other.add_many(expected)
        # Namespace changes the digest, but the order-independent tree shape is
        # compared by rebuilding the same namespace in a separate database.
        d=sqlite3.connect(':memory:');install(d);oracle=OrderedCounts(d,'dates');oracle.add_many(expected)
        assert oracle.root==root


def test_sparse_ordered_update_does_not_read_the_whole_tree():
    c=sqlite3.connect(':memory:');install(c);tree=OrderedCounts(c,'bounds')
    tree.add_many({f'{i:06}':1 for i in range(10000)})
    tree=OrderedCounts(c,'bounds',root=tree.root);tree.add_many({'000000':-1,'009999':-1,'005000':2**90})
    assert tree.minimum=='000001' and tree.maximum=='009998'
    assert tree.get_many(['005000','missing'])=={'005000':2**90+1,'missing':0}
    assert tree.metrics['nodes_read']<150 and tree.metrics['nodes_written']<150


def test_ordered_corruption_namespace_and_transaction_rollback():
    c=sqlite3.connect(':memory:');install(c);tree=OrderedCounts(c,'g');tree.add_many({'a':2,'b':3,'c':4});c.commit();root=tree.root
    with pytest.raises(OrderedProofError):OrderedCounts(c,'other',root=root).get_many(['b'])
    c.execute("UPDATE incremental_ordered_nodes SET body=? WHERE namespace='g' AND key=?",(b'{}',root[0]))
    with pytest.raises(OrderedProofError):OrderedCounts(c,'g',root=root).add_many({'b':1})
    c.rollback()
    with pytest.raises(RuntimeError):
        with c:
            changed=OrderedCounts(c,'g',root=root);changed.add_many({'b':-3,'d':9});raise RuntimeError('interrupt')
    assert OrderedCounts(c,'g',root=root).get_many(['a','b','c','d'])==dict(a=2,b=3,c=4,d=0)


def test_invalid_negative_counts_reject_and_empty_tree_can_reenroll():
    c=sqlite3.connect(':memory:');install(c);tree=OrderedCounts(c,'g')
    with pytest.raises(OrderedProofError):tree.add_many({'a':-1})
    tree.add_many({'a':1});tree.add_many({'a':-1});assert tree.root is None and tree.total==0
    tree.add_many({'a':2});assert tree.get_many(['a'])=={'a':2}
