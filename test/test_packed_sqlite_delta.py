import json
import hashlib
import io
import random
import zipfile
from contextlib import nullcontext

import pytest

from stockagent.data_sync import packed_snapshots as p, packed_sqlite_delta as d
from stockagent.data_sync.desync_snapshots import SnapshotError


def test_retained_base_uses_one_verified_sequential_input(tmp_path, monkeypatch):
    name = "snapshot.sqlite3"
    raw = b"a closed SQLite observation"
    archive = tmp_path / "base.zip"
    with zipfile.ZipFile(archive, "w") as output:
        output.writestr(name, raw)
    encoded = archive.read_bytes()
    sha = hashlib.sha256(encoded).hexdigest()
    obj = {"relpath": archive.name, "sha256": sha, "bytes": len(encoded)}
    base = {"member": name, "object_sha256": sha, "bytes": len(raw)}
    calls = []

    def native(path, size):
        calls.append((path, size))
        return nullcontext(io.BytesIO(encoded))

    monkeypatch.setattr(p, "_NATIVE_IMMUTABLE_ROOTS", {tmp_path})
    monkeypatch.setattr(p, "_read_object_path", lambda root, rel: root / rel)
    monkeypatch.setattr(p, "_immutable_pack_stream", native)
    monkeypatch.setattr(d, "tmpfs_stage", lambda _: tmp_path)
    with d._base_stream(tmp_path, {sha: obj}, base, sequential=True) as source:
        assert source.read() == raw
    assert calls == [(archive, len(encoded))]
    monkeypatch.setattr(p, "_immutable_pack_stream", lambda *_: nullcontext(io.BytesIO(encoded[::-1])))
    with pytest.raises(SnapshotError, match="encoded SHA"):
        with d._base_stream(tmp_path, {sha: obj}, base, sequential=True):
            pytest.fail("unverified bytes reached the decoder")


@pytest.fixture
def frozen(tmp_path):
    root = tmp_path / "d" / ".local-state/private-history"
    p.initialize_packed_layout(root, node_id="test")
    (root / "private-history.json").write_text(
        json.dumps(
            {"shared_export": False, "nas_export": False, "source_retirement": False}
        )
    )
    source = tmp_path / "source"
    source.mkdir()
    name = "finmind-free-state-c368b1aca9d7"
    meta = {
        "role": "private_consistent_sqlite_state",
        "source_relative": "request_traffic.sqlite3",
        "shared_export": "false",
        "nas_export": "false",
    }
    db = source / "snapshot.sqlite3"
    db.write_bytes(random.Random(149).randbytes(16 * d.BLOCK) + b"last")
    (source / "snapshot.json").write_text("fixed")
    (source / "backup-intent.json").write_text("shared")
    old = p.publish_packed_snapshot(
        root,
        name,
        source,
        node_id="test",
        pack_layout="source-dataset-v1",
        pack_target_bytes=0,
        loose_file_threshold_bytes=db.stat().st_size + 100,
        metadata=meta,
    )
    return root, name, source, old, meta


def test_sqlite_frames_restore_legacy_new_and_later_versions_without_an_intermediate_manifest(
    frozen, tmp_path
):
    root, name, source, old, meta = frozen
    db = source / "snapshot.sqlite3"
    original = p.sha256_file(db)
    with db.open("r+b") as f:
        f.seek(4 * d.BLOCK)
        f.write(random.Random(21).randbytes(d.BLOCK))
        f.seek(0, 2)
        f.write(b"changed tail")
    observed = db.read_bytes()
    cur = d.publish(root, name, source, node_id="test", metadata=meta)
    assert (
        cur.manifest["schema_version"] == 4
        and cur.manifest["archive"]["new_stored_bytes"] < 2 * d.BLOCK
    )
    assert cur.manifest["archive"]["frame_statistics"]["reused_blocks"] >= 15
    progress = []
    proof = p.verify_packed_snapshot(root, cur, reconstruct_all=True, progress=progress.append)
    assert proof["independently_reconstructed_files"] == 3
    reconstructed = [event for event in progress if event["stage"] == "reconstructing_sqlite_blocks"]
    assert reconstructed[0]["completed_bytes"] == 0
    assert reconstructed[-1]["completed_bytes"] == reconstructed[-1]["total_bytes"]
    assert all(event["acceptance"] is False for event in reconstructed)
    assert (
        p.fetch_packed_snapshot(root, tmp_path / "hot", cur) / db.name
    ).read_bytes() == observed
    assert p.read_packed_files(
        root,
        cur,
        names=["snapshot.json"],
        maximum_bytes=1000,
        maximum_object_bytes=3 * d.BLOCK,
    ) == {"snapshot.json": b"fixed"}
    from stockagent.data_sync.packed_batch_reader import read_packed_batches
    assert read_packed_batches(
        root, cur, names=["snapshot.json", db.name],
        maximum_bytes=32 * d.BLOCK, maximum_object_bytes=32 * d.BLOCK,
        batch_object_bytes=32 * d.BLOCK, single_scan=True,
    ) == {"snapshot.json": b"fixed", db.name: observed}
    assert (
        p.sha256_file(p.fetch_packed_snapshot(root, tmp_path / "hot", old) / db.name)
        == original
    )
    assert (
        d.publish(root, name, source, node_id="test", metadata=meta).manifest_sha256
        == cur.manifest_sha256
    )
    with db.open("r+b") as f:
        f.seek(8 * d.BLOCK)
        f.write(b"another change")
        f.truncate(16 * d.BLOCK + 1)
    newest = d.publish(root, name, source, node_id="test", metadata=meta)
    assert newest.manifest["archive"]["new_stored_bytes"] < 2 * d.BLOCK
    cur.manifest_path.unlink()  # A complete index must survive loss of the intermediate manifest.
    assert (
        p.fetch_packed_snapshot(root, tmp_path / "later", newest) / db.name
    ).read_bytes() == db.read_bytes()


@pytest.mark.parametrize(("request_sha","live_waiver","bound","decodes"), [
    ("a"*64,"a"*64,True,False), ("a"*64,"b"*64,True,True),
    ("a"*64,"a"*64,False,True), (None,"a"*64,True,True), ("a"*64,None,True,True),
])
def test_native_campaign_publication_checks_the_full_encoded_closure_and_honors_only_its_current_waiver(
        frozen, monkeypatch, request_sha, live_waiver, bound, decodes):
    from stockagent.data_sync import local_migration_window
    root, name, source, previous, meta = frozen
    db = source/'snapshot.sqlite3'
    with db.open('ab') as handle:
        handle.write(b'new fixed source observation')
    original = p.sha256_file(db)
    consistent = {'contract':'sqlite_backup_api_consistent_state_v1','destination_connections_closed':True,
        'source_relative':meta['source_relative'], 'snapshot_bytes':db.stat().st_size, 'snapshot_sha256':original}
    monkeypatch.setattr(local_migration_window,'restore_waiver',lambda:live_waiver)
    progress = []
    release = d.publish(root,name,source,node_id='test',metadata=meta,consistent_state=consistent if bound else None,
                        migration_restore_waiver=request_sha,progress=lambda *event: progress.append(event))
    assert release.manifest_sha256 != previous.manifest_sha256
    encoded = [row for row in progress if row[0]=='checking_sqlite_encoded_objects']
    assert encoded[0][1]==0 and encoded[-1][1]==encoded[-1][2]==sum(
        obj['bytes'] for obj in release.manifest['archive']['objects'])
    assert any(row[0]=='reconstructing_sqlite_blocks' for row in progress) is decodes
    # A future on-demand reader uses exactly the same version, for each publication mode.
    recovered = p.fetch_packed_snapshot(root,source.parent/'later-read',release)
    assert p.sha256_file(recovered/db.name)==original


def test_sqlite_frames_reject_low_savings_missing_intervals_and_corruption(
    frozen, tmp_path
):
    root, name, source, old, meta = frozen
    db = source / "snapshot.sqlite3"
    original = db.read_bytes()
    db.write_bytes(random.Random(22).randbytes(len(original)))
    assert d.publish(root, name, source, node_id="test", metadata=meta) is None
    assert p.resolve_latest_packed(root, name).manifest_sha256 == old.manifest_sha256
    db.write_bytes(original + b"append")
    new = d.publish(root, name, source, node_id="test", metadata=meta)
    rows = p._load_inventory(root, new.manifest)
    dbrow = next(r for r in rows if r["path"] == db.name)
    dbrow["storage"]["frames"].pop()
    with pytest.raises(SnapshotError, match="interval"):
        d.validate_inventory(new.manifest, rows)
    frame = next(o for o in new.manifest["archive"]["objects"] if o["kind"] == "blob")
    path = root / frame["relpath"]
    payload = path.read_bytes()
    path.write_bytes(bytes([payload[0] ^ 1]) + payload[1:])
    with pytest.raises(SnapshotError, match="SHA"):
        p.verify_packed_snapshot(root, new, reconstruct_all=True)
    assert (
        p.verify_packed_snapshot(root, old, reconstruct_all=True)[
            "independently_reconstructed_files"
        ]
        == 3
    )


@pytest.mark.parametrize("cause", ["ok", "cancel", "head", "source", "unchanged"])
def test_sqlite_delta_handoff_closes_before_publication(frozen, monkeypatch, cause):
    """Encoding can overlap unrelated custodians, head movement cannot."""
    from contextlib import contextmanager
    import fcntl

    root, name, source, old, meta = frozen
    db = source / "snapshot.sqlite3"
    with db.open("r+b") as stream:
        stream.seek(d.BLOCK)
        stream.write(b"fixed update")
    if cause == "unchanged":
        old = d.publish(root, name, source, node_id="test", metadata=meta)
    marks = []
    prior = old.head_path.read_bytes()
    real_encode = d._encode
    real_write = p.atomic_write_json

    def write(path, data, *args, **kw):
        if path == old.head_path:
            assert marks[-1] == "rejoined"
            marks.append("head")
        return real_write(path, data, *args, **kw)

    def encode(*args, **kwargs):
        assert marks == ["yielded"]
        marks.append("encoding")
        return real_encode(*args, **kwargs)

    @contextmanager
    def preparation(wait):
        marks.append("yielded")

        def resume():
            assert marks == ["yielded", "encoding"]
            marks.append("rejoined")
            if cause == "cancel":
                raise p.PackedPublicationBusy("maintenance during SQLite preparation")
            if cause == "head":
                monkeypatch.setattr(p, "resolve_latest_packed", lambda *a, **kw: type("Other", (), {"manifest_sha256": "b"*64})())
            if cause == "source":
                with db.open("ab") as stream:
                    stream.write(b"late")

        try:
            yield resume
        finally:
            for slot in ("retention-global", name):
                lock = root / ".local-state/locks" / ("publish-" + slot + ".lock")
                with lock.open("rb+") as fd:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            marks.append("owner")

    monkeypatch.setattr(d, "_encode", encode)
    monkeypatch.setattr(p, "atomic_write_json", write)

    def publish():
        return d.publish(root, name, source, node_id="test", metadata=meta, journal_preparation=preparation)

    if cause in ("ok", "unchanged"):
        new = publish()
        assert (new.manifest_sha256 == old.manifest_sha256) == (cause == "unchanged")
    else:
        with pytest.raises((SnapshotError, p.PackedPublicationBusy)):
            publish()
    assert marks == ["yielded", "encoding", "rejoined"] + (["head"] if cause == "ok" else []) + ["owner"]
    assert (old.head_path.read_bytes() != prior) == (cause == "ok")
