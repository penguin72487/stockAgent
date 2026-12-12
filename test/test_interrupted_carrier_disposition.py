"""A selected failed transfer is no longer a source, never a completed return."""
import hashlib
import json

import pytest

from scripts import receive_vast_bulk_archives as receiver
from stockagent.data_sync import interrupted_carrier_placement as carrier, storage_progress
from stockagent.data_sync.desync_snapshots import SnapshotError


@pytest.fixture()
def fixed(tmp_path, monkeypatch):
    for attr, path in (("D", tmp_path / "d"), ("E", tmp_path / "markets.tar.zst.partial"),
                       ("STATE", tmp_path / "state.json"), ("E_VOLUME", tmp_path)):
        monkeypatch.setattr(carrier, attr, path)
    monkeypatch.setattr(carrier.local_migration_window, "restore_waiver", lambda: "fixed")
    # Exercise the same fail-closed shape on non-root CI too.
    def read_private(p):
        raw = p.read_bytes()
        return json.loads(raw), hashlib.sha256(raw).hexdigest()
    monkeypatch.setattr(carrier.local_migration_window, "_private_document", read_private)
    source = dict(state="on_E", sha256=carrier.SHA256, bytes=carrier.SIZE, contract=carrier.CONTRACT,
                  direction="to_e", destination_sha256_verified=True, target_signature=[1, carrier.SIZE, 100, 0, 1, 384])
    carrier.STATE.write_text(json.dumps(source))
    proof = dict(id="E04", verified=True, backup_created=False, files=[dict(
        path=r"E:\markets.tar.zst.partial", sha=carrier.SHA256, length=carrier.SIZE, ticks=621355968000000001)])
    return dict(previous_sha256=read_private(carrier.STATE)[1], retirement=proof)


def test_closed_carrier_cannot_restart_or_be_reported_returned(fixed, monkeypatch):
    before = carrier.STATE.read_bytes()
    assert carrier.pending_return() == 1
    carrier.record_permanent_disposition(**fixed)
    monkeypatch.setattr(carrier, "_migrate", lambda *a, **kw: pytest.fail("re-created a retired carrier"))
    assert carrier.pending_return() == 0
    assert not carrier.physical_return_due()
    assert carrier.status()["state"] == "discarded"
    assert carrier.reconcile(apply=True)["state"] == "discarded"
    assert not storage_progress.interrupted_carrier_tasks(now=1)
    assert carrier.STATE.read_bytes() == before
    carrier.E.write_bytes(b"unrelated new generation")
    assert carrier.pending_return() is None
    with pytest.raises(SnapshotError, match="reappeared"):
        carrier.reconcile(apply=True)
    assert carrier.E.read_bytes() == b"unrelated new generation"


@pytest.mark.parametrize("item", ["another_hash", "not_verified", "still_on_d", "pending_copy", "changed_clock"])
def test_discard_requires_old_journal_exact_unlink_and_both_names_absent(fixed, item):
    if item == "another_hash":
        fixed["previous_sha256"] = "0" * 64
    elif item == "not_verified":
        fixed["retirement"]["verified"] = False
    elif item == "still_on_d":
        carrier.D.touch()
    elif item == "pending_copy":
        carrier.E.with_name(carrier.E.name + ".copying").touch()
    else:
        fixed["retirement"]["files"][0]["ticks"] += 1
    with pytest.raises(SnapshotError):
        carrier.record_permanent_disposition(**fixed)
    assert carrier.pending_return() == 1


def test_legacy_batch_denied_before_transport_or_intent_mutation(tmp_path):
    old = tmp_path / carrier.BATCH
    old.mkdir()
    for scope in ("markets", "ablations"):
        with pytest.raises(SnapshotError, match="retired"):
            receiver.receive(None, scope, old)
        receiver._require_open_batch(tmp_path / "future-capture", [scope])
    assert not list(old.iterdir())
