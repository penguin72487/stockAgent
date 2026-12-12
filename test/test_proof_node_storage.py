import hashlib
import sqlite3

import pytest

from stockagent.live.incremental_proof_map import ProofMap, ProofError, install


def test_compact_nodes_preserve_canonical_roots_and_old_values():
    a = sqlite3.connect(':memory:'); b = sqlite3.connect(':memory:')
    install(a); install(b)
    plain = ProofMap(a, 'source.files:fixture')
    compact = ProofMap(b, 'source.files:fixture', storage='zlib')
    data = {f'/root/provider/long/common/partition/file-{n}.parquet': hashlib.sha256(str(n).encode()).hexdigest() for n in range(2400)}
    plain.update(data); compact.update(data)
    assert (plain.root, plain.size) == (compact.root, compact.size)
    raw_bytes = a.execute('SELECT SUM(length(body)) FROM incremental_proof_nodes').fetchone()[0]
    packed_bytes = b.execute('SELECT SUM(length(body)) FROM incremental_proof_nodes').fetchone()[0]
    assert packed_bytes < raw_bytes*.85
    # Default readers understand both physical encodings, without a new root.
    reader = ProofMap(b, 'source.files:fixture', root=plain.root, size=plain.size)
    assert reader.get_many(data) == data
    changes = {next(iter(data)): None, '/root/provider/new.parquet': 'a'*64}
    plain.update(changes); compact.update(changes)
    assert plain.root == compact.root


def test_legacy_node_repack_preserves_hashes_and_rejects_corruption():
    c = sqlite3.connect(':memory:'); install(c)
    values = {f'/path/common/file-{i}': 'a'*64 for i in range(800)}
    old = ProofMap(c, 'legacy'); old.update(values); c.commit()
    root = old.root
    new = ProofMap(c, 'legacy', root=root, size=800, storage='zlib')
    with c:
        result = new.repack_storage()
    assert result['rows_changed'] > 0
    assert new.root == root and new.get_many(values) == values
    assert new.repack_storage()['rows_changed'] == 0
    c.commit()
    row = c.execute('SELECT prefix,body FROM incremental_proof_nodes WHERE length(body)>32 ORDER BY prefix LIMIT 1').fetchone()
    body = bytearray(row[1]); body[-1] ^= 7
    c.execute('UPDATE incremental_proof_nodes SET body=? WHERE prefix=?', (bytes(body), row[0])); c.commit()
    damaged = ProofMap(c, 'legacy', root=root, size=800)
    with pytest.raises(ProofError):
        damaged.get_many(values)


def test_compressed_node_transaction_rollback_keeps_old_reader_valid():
    c = sqlite3.connect(':memory:'); install(c)
    old = ProofMap(c, 'rollback'); old.update({'x': 'a'*64}); c.commit()
    root = old.root
    with pytest.raises(RuntimeError):
        with c:
            changing = ProofMap(c, 'rollback', root=root, size=1, storage='zlib')
            changing.update({f'new-{n}': 'b'*64 for n in range(900)})
            raise RuntimeError('interrupted')
    assert ProofMap(c, 'rollback', root=root, size=1).get_many(['x', 'new-1']) == {'x': 'a'*64, 'new-1': None}
