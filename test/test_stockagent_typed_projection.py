"""Authority, reuse and fail-closed tests for authenticated column projection."""

import json

import pytest

from test_stockagent_cold_stream import data
from tools import stockagent_cold_history as cold
from tools import stockagent_cold_stream as stream
from tools import stockagent_typed_projection as projection


def prepared(monkeypatch):
    refs, pin, chunks, _ = data(monkeypatch)
    snap = refs.open_version(pin)
    expected = snap.table(columns=['value'])
    raw = projection.issue(snap)
    return refs, pin, chunks, snap, expected, raw


def proof(encoded):
    return projection.TypedProof(encoded, cold.digest(encoded))


def test_reuses_only_verified(monkeypatch):
    refs, pin, chunks, original, expected, raw = prepared(monkeypatch)
    attestation = proof(raw)
    monkeypatch.setattr(cold, 'typed', lambda *a: pytest.fail('unexpected repeated full verification'))
    snap = refs.open_version(pin, projection=attestation)
    assert snap.table(columns=['value']).equals(expected, check_metadata=True)
    assert snap.snapshot_record() == original.snapshot_record()
    assert snap.audit['proof_sha256'] == cold.digest(raw)
    assert snap.audit['reused_checks'] == 2
    assert snap.audit['reused_encoded_bytes'] == sum(map(len, chunks))
    with pytest.raises(ValueError):
        projection.issue(snap)


def test_subset_proof_does_not_cover_changed_tail(monkeypatch):
    refs, pin, chunks, original, expected, raw = prepared(monkeypatch)
    part = original._members[0]
    document = json.loads(raw)
    document['keys'] = [projection._key(part, original.schema)]
    original_typed = cold.typed
    checked = []

    def record(raw, member, schema):
        checked.append(member['sha256'])
        return original_typed(raw, member, schema)

    monkeypatch.setattr(cold, 'typed', record)
    snap = refs.open_version(pin, projection=proof(cold.canonical(document)))
    assert snap.table(columns=['value']).equals(expected)
    assert checked == [original._members[1]['sha256']] and snap.audit['reused_checks'] == 1


@pytest.mark.parametrize('reason', ['full', 'engine', 'schema', 'typed_sha', 'size', 'rows', 'raw_sha'])
def test_mismatch_never_reuses(monkeypatch, reason):
    refs, pin, chunks, original, expected, raw = prepared(monkeypatch)
    document = json.loads(raw)
    member = original._members[0].copy()
    columns, schema = ['value'], original.schema
    if reason == 'full':
        columns = schema.names
    if reason == 'engine':
        document['engine'] = 'e'*64
    if reason == 'schema':
        schema = schema.with_metadata({b'changed': b'yes'})
    if reason == 'typed_sha':
        member['values_sha256'] = 'd'*64
    if reason == 'size':
        member['bytes'] += 1
    if reason == 'rows':
        member['rows'] += 1
    if reason == 'raw_sha':
        member['sha256'] = 'f'*64

    def fallback(*args):
        raise LookupError('full check')

    monkeypatch.setattr(cold, 'typed', fallback)
    with pytest.raises(LookupError, match='full check'):
        proof(cold.canonical(document)).read(chunks[0], member, schema, columns, {})


@pytest.mark.parametrize('damage', ['truncate', 'same-length', 'wrong-digest', 'partial', 'fake-projection'])
def test_invalid_proofs(monkeypatch, damage):
    refs, pin, chunks, original, expected, raw = prepared(monkeypatch)
    with pytest.raises(ValueError):
        if damage == 'wrong-digest':
            projection.TypedProof(raw, 'a'*64)
        if damage == 'fake-projection':
            refs.open_version(pin, projection=object())
        if damage == 'partial':
            snap = refs.open_version(pin)
            tables = snap.iter_tables()
            next(tables)
            tables.close()
            projection.issue(snap)
        if damage in ('truncate', 'same-length'):
            corrupt = chunks[0][:-1] if damage == 'truncate' else chunks[0][::-1]
            monkeypatch.setattr(stream, '_sequential', lambda *args: (corrupt, 0.0))
            snap = refs.open_version(pin, projection=proof(raw))
            snap.table(columns=['value'])
    if damage in ('truncate', 'same-length'):
        with pytest.raises(ValueError):
            snap.snapshot_record()


def test_attested_binding(monkeypatch):
    refs, pin, _, snap, expected, raw = prepared(monkeypatch)
    encoded, receipt = projection.attest(snap)
    assert encoded == raw
    verified = projection.TypedProof.from_receipt(receipt, cold.digest(receipt), encoded)
    replay = refs.open_version(pin, projection=verified)
    assert replay.table(columns=['value']).equals(expected)
    assert replay.audit['reused_checks'] == 2
    with pytest.raises(AttributeError):
        verified.pin = '0'*64
    with pytest.raises(ValueError):
        projection.attest(replay)


@pytest.mark.parametrize('name', ['digest', 'receipt', 'proof', 'engine', 'snapshot'])
def test_wrong_receipt_never_authorizes(monkeypatch, name):
    refs, pin, _, snap, expected, raw = prepared(monkeypatch)
    encoded, receipt = projection.attest(snap)
    trusted = cold.digest(receipt)
    if name == 'digest':
        trusted = '0'*64
    if name == 'receipt':
        receipt = receipt[:-1]
    if name == 'proof':
        encoded = encoded[::-1]
    if name in ('engine', 'snapshot'):
        doc = json.loads(receipt)
        doc[name] = '0'*64 if name == 'engine' else {}
        receipt = cold.canonical(doc)
        trusted = cold.digest(receipt)
    with pytest.raises(ValueError):
        projection.TypedProof.from_receipt(receipt, trusted, encoded)


@pytest.mark.parametrize('component', ['reader', 'projection'])
def test_source_change_does_full_check(monkeypatch, component):
    refs, pin, _, snap, expected, raw = prepared(monkeypatch)
    evidence = proof(raw)
    target = stream if component == 'reader' else projection
    read = projection._source
    monkeypatch.setattr(projection, '_source', lambda module: 'f'*64 if module is target else read(module))
    assert projection.engine() is None
    with pytest.raises(ValueError):
        projection.issue(snap)
    replay = refs.open_version(pin, projection=evidence)
    assert replay.table(columns=['value']).equals(expected)
    assert not replay.audit.get('reused_checks') and replay.audit['typed_bytes'] == snap.audit['typed_bytes']


def test_prior_verifier_engine_runs_full_check(monkeypatch):
    refs, pin, _, snap, expected, raw = prepared(monkeypatch)
    old = json.loads(raw)
    old['engine'] = 'a'*64
    replay = refs.open_version(pin, projection=proof(cold.canonical(old)))
    assert replay.table(columns=['value']).equals(expected)
    assert replay.audit['typed_bytes'] == snap.audit['typed_bytes']
    assert not replay.audit.get('reused_checks')


def test_mid_read_engine_change_cannot_close(monkeypatch):
    refs, pin, _, snap, expected, raw = prepared(monkeypatch)
    replay = refs.open_version(pin, projection=proof(raw))
    blocks = replay.iter_tables(columns=['value'])
    next(blocks)
    monkeypatch.setattr(projection, 'engine', lambda: None)
    with pytest.raises(ValueError):
        list(blocks)
    with pytest.raises(ValueError):
        replay.verify()
