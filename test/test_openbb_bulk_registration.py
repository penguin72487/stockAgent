import hashlib
import sqlite3

from test_finmind_date_events import daemon
from test_openbb_segment_events import source
from scripts.openbb_l1_segment_events import SegmentEvents, _encode
from stockagent.live.incremental_proof_map import ProofMap, install
from stockagent.live.source_event_scopes import MEMBER


def test_initial_segment_paths_write_each_proof_tree_once(tmp_path, daemon, monkeypatch):
    root = tmp_path/'data_openBB'
    paths = root/'compact_l1'/'E'
    paths.mkdir(parents=True)
    rows = []
    expected_paths = {}
    for n in range(900):
        key = str(n)
        path = paths/(key+'.parquet')
        path.write_bytes(b'fixture')
        rows.append((key, 'E', str(path), 1, 2, 7, 2, 7, 's', '2026-01-01', 'success'))
        expected_paths[str(path)] = hashlib.sha256(_encode(key)).hexdigest()
    c = source(tmp_path/'manifest.sqlite3')
    c.executemany('INSERT INTO l1_compaction_segments VALUES(?,?,?,?,?,?,?,?,?,?,?)', rows)
    c.commit()
    calls = []
    original = ProofMap.update
    def tracked(proof, changes):
        if proof.namespace in ('openbb.segment.logicalpaths', 'source.declared:aux:openbb:l1:derivatives'):
            calls.append((proof.namespace, len(changes)))
        return original(proof, changes)
    monkeypatch.setattr(ProofMap, 'update', tracked)
    event = SegmentEvents(c, repository=tmp_path, output_dir=root, socket_path=daemon, contract='a'*64)
    try:
        assert len(event.candidates) == 900
        assert len(calls) <= 2, calls[:8]
        expected = sqlite3.connect(':memory:')
        install(expected)
        paths_proof = ProofMap(expected, 'openbb.segment.logicalpaths')
        paths_proof.update(expected_paths)
        declared = ProofMap(expected, 'source.declared:aux:openbb:l1:derivatives')
        declared.update(dict.fromkeys(expected_paths, MEMBER))
        assert (event.paths.root, event.paths.size) == (paths_proof.root, paths_proof.size)
        assert (event.declared.root, event.declared.size) == (declared.root, declared.size)
        assert set(event.paths.get_many(expected_paths).items()) == set(expected_paths.items())
    finally:
        event.close()
        c.close()
