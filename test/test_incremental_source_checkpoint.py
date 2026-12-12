import sqlite3

import pytest

from stockagent.live.incremental_proof_map import ProofMap,ProofError,install
from stockagent.live.incremental_source_checkpoint import SourceCheckpoint


def test_source_mirror_diff_survives_pruning_and_copies_only_changed_branches():
    a=sqlite3.connect(':memory:');b=sqlite3.connect(':memory:');install(a);install(b)
    data={f'/file/{n}':'a'*64 for n in range(10000)}
    source=ProofMap(a,'source.files:owner',storage='zlib');source.update(data)
    old=[source.root,source.size]
    with b:
        initial=SourceCheckpoint(b,source.namespace);assert initial.update(source)==set(data)
    source.update({'/file/3':'b'*64,'/file/7':None,'/new':'c'*64})
    with b:
        delta=SourceCheckpoint(b,source.namespace);assert delta.update(source,old)=={'/file/3','/file/7','/new'}
    assert delta.metrics['nodes_copied']<40
    mirror=ProofMap(b,source.namespace,root=source.root,size=source.size)
    expected=dict(data);expected.update({'/file/3':'b'*64,'/new':'c'*64});del expected['/file/7']
    assert mirror.get_many(expected)==expected


def test_lost_checkpoint_node_never_becomes_an_unchanged_proof():
    a=sqlite3.connect(':memory:');b=sqlite3.connect(':memory:');install(a);install(b)
    source=ProofMap(a,'source.files:owner');source.update({'x':'a'*64});before=[source.root,source.size]
    SourceCheckpoint(b,source.namespace).update(source);b.commit()
    b.execute('DELETE FROM incremental_proof_nodes');b.commit()
    with pytest.raises(ProofError):
        with b:SourceCheckpoint(b,source.namespace).update(source,before)
