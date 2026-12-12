import json
import io
import sqlite3
from types import SimpleNamespace

import pytest

from stockagent.data_sync import benchmark_duplicates as duplicates
from stockagent.data_sync.desync_snapshots import SnapshotError


@pytest.mark.parametrize(('payload','exception'), [
    (b'', duplicates.NativeVerifierDisconnected), (b'{"state":"retired"}', SnapshotError),
    (b'[]\n',SnapshotError), (b'x'*8193, SnapshotError)])
def test_native_verifier_needs_a_complete_bounded_object(monkeypatch, payload, exception):
    monkeypatch.setattr(duplicates.select,'select',lambda inputs,*rest:(inputs,[],[]))
    with pytest.raises(exception) as caught:
        duplicates._response(SimpleNamespace(stdout=io.BytesIO(payload)))
    assert type(caught.value) is exception
    assert duplicates._response(SimpleNamespace(stdout=io.BytesIO(b'{"state":"ready"}\r\n'))) == {'state':'ready'}


def test_native_request_completes_short_pipe_writes():
    class Partial(io.BytesIO):
        def write(self,data):
            return super().write(data[:2])
    stream = Partial()
    duplicates._send(SimpleNamespace(stdin=stream), '核對')
    assert stream.getvalue()=='核對\n'.encode()


def test_coalesced_native_heartbeats_are_read_before_waiting_again(monkeypatch):
    ready = iter((True,))
    monkeypatch.setattr(duplicates.select,'select',lambda inputs,*rest:(inputs if next(ready) else [],[],[]))
    proc = SimpleNamespace(stdout=io.BytesIO(b'{"state":"hashing"}\n{"state":"verified"}\r\n'))
    assert duplicates._response(proc)=={'state':'hashing'}
    assert duplicates._response(proc)=={'state':'verified'}


def test_native_partial_frame_still_has_a_deadline(monkeypatch):
    ready = iter((True,False))
    monkeypatch.setattr(duplicates.select,'select',lambda inputs,*rest:(inputs if next(ready) else [],[],[]))
    proc = SimpleNamespace(stdout=io.BytesIO(b'{"state":'))
    with pytest.raises(duplicates.NativeVerifierTimeout):
        duplicates._response(proc)


def fixed_plan(**overrides):
    entry = {
        "target": "round169/trial_1/evidence/evidence.pack.zip",
        "keep": "round169/trial_0/evidence/evidence.pack.zip",
        "sha": "a" * 64,
        "file_id": "12345678:0000000000000001",
        "bytes": 19,
        "ticks": 7000000,
        "signature": [1, 42, 19, 3, 4, 0o100600, 1],
    }
    entry.update(overrides)
    body = {"contract": duplicates.CONTRACT, "targets": [entry]}
    return {**body, "identity_sha256": duplicates.identity(body)}


@pytest.mark.parametrize(
    "overrides",
    [
        {"target": "../stockagent-cold-primary/evidence.pack.zip"},
        {"target": "round169/inputs/reported_metrics.csv"},
        {"target": "round169/../other/reported_metrics.csv"},
        {"target": "round169/a/../a/speed_samples.jsonl"},
        {"target": "round169/a/active-ledger.db"},
        {"keep": "ROUND169/trial_1/evidence/evidence.pack.zip"},
        {"keep": "round169/TRIAL_1/evidence/evidence.pack.zip"},
        {"signature": [1, 42, 19, 3, 4, 0o100600, 2]},
    ],
)
def test_rejects_unsafe_sources_and_donor_cycles(overrides):
    with pytest.raises(SnapshotError):
        duplicates.validate_plan(fixed_plan(**overrides))


def test_same_size_is_insufficient_and_reappearance_is_protected(tmp_path):
    r = duplicates.validate_plan(fixed_plan())["targets"][0]
    db = sqlite3.connect(":memory:")
    db.execute(
        "CREATE TABLE receipts(target TEXT PRIMARY KEY, phase TEXT, allocated INTEGER, reason TEXT, observed REAL)"
    )
    with pytest.raises(SnapshotError, match="vanished before"):
        duplicates._check_absent(r, tmp_path, db)
    keep = tmp_path / r["keep"]
    keep.parent.mkdir(parents=True)
    keep.write_bytes(b"x" * 19)
    duplicates._record(db, r, "pending")
    with pytest.raises(SnapshotError, match="verified donor"):
        duplicates._check_absent(r, tmp_path, db)
    import hashlib

    r["sha"] = hashlib.sha256(keep.read_bytes()).hexdigest()
    assert duplicates._check_absent(r, tmp_path, db)
    assert db.execute("SELECT phase,allocated FROM receipts").fetchone() == (
        "absent_after_intent",
        None,
    )
    target = tmp_path / r["target"]
    target.parent.mkdir(parents=True)
    target.write_bytes(keep.read_bytes())
    with pytest.raises(SnapshotError, match="reappeared"):
        duplicates._check_absent(r, tmp_path, db)


def test_plan_digest_covers_retained_copy():
    plan = json.loads(json.dumps(fixed_plan()))
    plan["targets"][0]["keep"] = "round169/other/evidence/evidence.pack.zip"
    with pytest.raises(SnapshotError, match="invalid fixed"):
        duplicates.validate_plan(plan)
