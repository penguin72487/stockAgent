import hashlib
import random
import sqlite3

import pytest

from stockagent.live.incremental_proof_map import ProofMap,DeferredProofMap,install


def test_deferred_updates_keep_the_canonical_root_and_read_your_writes():
    c=sqlite3.connect(':memory:');other=sqlite3.connect(':memory:');install(c);install(other)
    ordinary=ProofMap(c,'files');deferred=DeferredProofMap(ProofMap(other,'files'))
    oracle={};rng=random.Random(46)
    for step in range(600):
        key=f'key-{rng.randrange(200)}';value=hashlib.sha256(str(step).encode()).hexdigest() if rng.randrange(4) else None
        ordinary.update({key:value});deferred.update({key:value});oracle[key]=value
        assert deferred.get_many([key])=={key:value}
        if step%81==0:
            deferred.flush()
            assert deferred.get_many(oracle)==ordinary.get_many(oracle)==oracle
    deferred.flush()
    assert deferred.root==ordinary.root
    assert c.execute('SELECT * FROM incremental_proof_nodes ORDER BY prefix').fetchall()==other.execute('SELECT * FROM incremental_proof_nodes ORDER BY prefix').fetchall()
    assert deferred.size==ordinary.size


def test_bulk_deferral_writes_each_affected_node_once_and_rollback_stays_atomic():
    c=sqlite3.connect(':memory:');install(c);p=ProofMap(c,'files');old=(p.root,p.size);c.commit()
    d=DeferredProofMap(p)
    with pytest.raises(RuntimeError,match='rollback'):
        with c:
            for n in range(10000):d.update({str(n):hashlib.sha256(str(n).encode()).hexdigest()})
            assert c.execute('SELECT COUNT(*) FROM incremental_proof_nodes').fetchone()[0]==0
            assert d.size==10000
            assert d.proof.metrics['nodes_written']<5000
            raise RuntimeError('rollback')
    assert ProofMap(c,'files',root=old[0],size=old[1]).get_many(['0'])=={'0':None}
    assert c.execute('SELECT COUNT(*) FROM incremental_proof_nodes').fetchone()[0]==0
