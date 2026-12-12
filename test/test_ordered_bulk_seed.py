import random
import sqlite3

import pytest

from stockagent.live.incremental_ordered_counts import OrderedCounts,OrderedProofError,install


def test_ordered_bulk_seed_matches_every_canonical_node_and_later_mutation():
    a=sqlite3.connect(':memory:');b=sqlite3.connect(':memory:');install(a);install(b)
    values={f'2026-11-15T00:{n//60:03}:{n%60:02}':n%7+1 for n in range(5000)}
    old=OrderedCounts(a,'times');old.add_many(values)
    new=OrderedCounts(b,'times');new.seed_sorted(sorted(values.items()))
    assert new.root==old.root
    assert list(a.execute('SELECT * FROM incremental_ordered_nodes ORDER BY key'))==list(b.execute('SELECT * FROM incremental_ordered_nodes ORDER BY key'))
    assert new.metrics['nodes_written']==len(values)
    for tree in (old,new):
        tree.add_many({min(values):-values[min(values)],'later':2**75})
    assert new.root==old.root and new.minimum==old.minimum and new.maximum==old.maximum
    assert new.total==old.total and new.get_many(['later','missing'])=={'later':2**75,'missing':0}


@pytest.mark.parametrize('rows',[[('b',1),('a',1)],[('a',1),('a',2)],[('a',0)],[('a',-1)]])
def test_ordered_bulk_rejects_bad_stream_and_rolls_back(rows):
    c=sqlite3.connect(':memory:');install(c);c.commit()
    with pytest.raises(OrderedProofError):
        with c:OrderedCounts(c,'bad').seed_sorted(rows)
    assert c.execute('SELECT COUNT(*) FROM incremental_ordered_nodes').fetchone()[0]==0
