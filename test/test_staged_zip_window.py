"""Fixed donor read-through, including the original restoration publication boundary."""

from dataclasses import replace
import gzip
from hashlib import sha256
import io
import json
from pathlib import Path
import stat
import zipfile

import pytest

from scripts import restore_staged_original as restore
from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync import staged_zip_recipe as recipe
from stockagent.data_sync import staged_zip_window as windows
from stockagent.data_sync.desync_snapshots import SnapshotError


def _sha(data):
    return sha256(data).hexdigest()


def _make(root, *, blobs=False, inline=False):
    existing = root / "old.zip"
    framing = root / "recipe.gz"
    src = root / "donors"
    src.mkdir()
    files = {
        "z": b"a" * 256,
        "a": b"b" * 192,
        "田": b"c" * 253,
        "other": b"not selected",
    }
    catalog = {}
    payloads = {}
    for key, content in files.items():
        (src / key).write_bytes(content)
        catalog[_sha(content)] = {"member": key, "size": len(content)}
        payloads[_sha(content)] = recipe.Payload(content, content, zipfile.ZIP_STORED)
    rows = []
    with zipfile.ZipFile(existing, "w") as archive:
        for i, key in enumerate(["z", "z", "a", "田", None, "z"]):
            info = zipfile.ZipInfo(f"assets/{i}.dat")
            info.external_attr = (stat.S_IFREG | 0o640) << 16
            info.compress_type = zipfile.ZIP_DEFLATED if i % 2 else zipfile.ZIP_STORED
            data = files[key] if key is not None else b"retained-inline"
            archive.writestr(info, data, compresslevel=packed.DEFAULT_COMPRESSION_LEVEL)
            rows.append(
                (info.filename, len(data), _sha(data), 0o640, info.compress_type)
            )
    raw = existing.read_bytes()
    proof = recipe.build(
        existing,
        framing,
        rows,
        {} if inline else payloads,
        expected_sha=_sha(raw),
        expected_bytes=len(raw),
    )
    assert proof["inline_members"] == (6 if inline else 1)
    if not inline:
        assert proof["methods"][recipe.DEFLATED_REENCODE] >= 1
    cold = root / "cold"
    release = packed.publish_packed_snapshot(
        cold,
        "donor",
        src,
        node_id="fixture",
        pack_buckets=1,
        pack_layout="source-dataset-v1",
        loose_file_threshold_bytes=1 if blobs else 1024,
    )
    return cold, release, catalog, framing.read_bytes(), raw


@pytest.fixture
def fixture(tmp_path):
    return _make(tmp_path)


def _replay(data, **overrides):
    root, release, catalog, framing, raw = data
    args = dict(
        authority=root,
        release=release,
        witnesses=catalog,
        compressed=framing,
        approved_objects=frozenset(
            item["sha256"] for item in release.manifest["archive"]["objects"]
        ),
        window_bytes=256,
        expected_bytes=len(raw),
        sink=None,
    )
    with packed._try_publication_lock(
        root / ".local-state/locks/publish-retention-global.lock", shared=True
    ):
        return windows.replay_fixed_zip(**{**args, **overrides})


@pytest.mark.parametrize("blobs", [True, False])
@pytest.mark.parametrize("limit", [256, 448, 701, 256 << 20])
def test_exact_windows_with_aliases_inline_and_late_repeats(
    tmp_path, monkeypatch, blobs, limit
):
    data = _make(tmp_path, blobs=blobs)
    cold, release, catalog, framing, raw = data
    iterator = packed._iter_inventory
    visits = []

    def tracked(*args, **kwargs):
        visits.append(0)
        for row in iterator(*args, **kwargs):
            visits[-1] += 1
            yield row

    monkeypatch.setattr(packed, "_iter_inventory", tracked)
    sink = io.BytesIO()
    result = _replay(data, window_bytes=limit, sink=sink)
    assert sink.getvalue() == raw
    assert visits == [len(catalog)]
    stats = result.pop("window_stats")
    assert stats["references"] == 5 and stats["unique_files"] == 3
    assert stats["peak_window_bytes"] <= limit
    assert stats["windows"] == {256: 4, 448: 3, 701: 1, 256 << 20: 1}[limit]
    assert stats["loaded_files"] == (4 if limit < 701 else 3)
    selected = {k: catalog[k] for k in result["witnesses"]}
    payloads = recipe.collect_fixed_members(cold, release, selected)
    with gzip.GzipFile(fileobj=io.BytesIO(framing)) as stream:
        assert result == recipe.read_recipe(stream, payloads=payloads)
    assert result["sha256"] == _sha(raw)
    assert _replay(data, window_bytes=limit)["sha256"] == _sha(raw)


def test_only_inline_original(tmp_path):
    data = _make(tmp_path, inline=True)
    proof = _replay(data, window_bytes=1)
    assert proof["window_stats"]["loaded_files"] == 0
    assert proof["sha256"] == _sha(data[-1])


@pytest.mark.parametrize("limit", [True, False, 1.0, 0, -1, 255, (256 << 20) + 1])
def test_no_silent_window_growth(fixture, limit):
    with pytest.raises(SnapshotError):
        _replay(fixture, window_bytes=limit)


@pytest.mark.parametrize(
    "field,value",
    [
        ("size", True),
        ("size", 255),
        ("size", -1),
        ("size", 256.0),
        ("member", "../z"),
        ("member", "./z"),
        ("member", "a"),
        ("member", "notfound"),
        ("member", "other"),
        ("member", None),
    ],
)
def test_refuses_ambiguous_witnesses_before_output(fixture, field, value):
    sink = io.BytesIO()
    fixture[2][_sha(b"a" * 256)][field] = value
    with pytest.raises(SnapshotError):
        _replay(fixture, sink=sink)
    assert not sink.getvalue()


def test_limits_count_repeated_references(fixture, monkeypatch):
    with monkeypatch.context() as m:
        m.setattr(windows, "_MAX_LOGICAL", 701)
        with pytest.raises(SnapshotError, match="decoded request"):
            _replay(fixture)
    with monkeypatch.context() as m:
        m.setattr(windows, "_MAX_REFERENCES", 4)
        with pytest.raises(SnapshotError, match="too many"):
            _replay(fixture)
    monkeypatch.setattr(windows, "_MAX_WINDOW_MEMBERS", 1)
    assert _replay(fixture, window_bytes=2048)["window_stats"]["windows"] == 4


def test_no_valid_result_after_bad_lengths_or_short_writes(fixture):
    for difference in (-1, 1):
        with pytest.raises(SnapshotError):
            _replay(fixture, expected_bytes=len(fixture[-1]) + difference)

    class Short:
        def write(self, value):
            return len(value) - 1

    with pytest.raises(SnapshotError, match="short output"):
        _replay(fixture, sink=Short())
    with pytest.raises(SnapshotError):
        _replay(fixture, release=replace(fixture[1], manifest_sha256="1" * 64))
    with pytest.raises(SnapshotError):
        _replay(fixture, witnesses={})


@pytest.mark.parametrize(
    "what", ["manifest", "owner", "inventory", "already-read", "late", "damaged"]
)
def test_swaps_mid_replay_fail_entire_result(tmp_path, what):
    data = _make(tmp_path, blobs=True)
    cold, release, *_ = data
    archive = release.manifest["archive"]
    obj = {row["sha256"]: cold / row["relpath"] for row in archive["objects"]}
    path = {
        "owner": cold / ".local-state/locks/publish-retention-global.lock",
        "manifest": release.manifest_path,
        "inventory": cold / archive["inventory"]["relpath"],
        "already-read": obj[_sha(b"a" * 256)],
        "late": obj[_sha(b"c" * 253)],
        "damaged": obj[_sha(b"b" * 192)],
    }[what]
    if what == "damaged":
        new = tmp_path / "bad-input"
        new.write_bytes(b"x" * 192)
        new.replace(path)

    class Changed(io.BytesIO):
        def write(self, part):
            if self.tell() == 0 and what != "damaged":
                other = tmp_path / "changed"
                other.write_bytes(path.read_bytes())
                other.replace(path)
            return super().write(part)

    with pytest.raises(SnapshotError):
        _replay(data, sink=Changed())


def test_invalid_unselected_row_still_fails(fixture, monkeypatch):
    original = packed._iter_inventory

    def changed(*args, **kwargs):
        for row in original(*args, **kwargs):
            if row["path"] == "other":
                row = {**row, "mode": -1}
            yield row

    monkeypatch.setattr(packed, "_iter_inventory", changed)
    with pytest.raises(SnapshotError):
        _replay(fixture)


@pytest.mark.parametrize(
    "failure",
    [
        None,
        "late-fence",
        "hash",
        "layout",
        "occupied",
        "envelope",
        "owner-swap",
        "missing-owner",
        "unapproved",
    ],
)
def test_script_output_link_only_after_verified_result(
    fixture, tmp_path, monkeypatch, failure
):
    # Replace the production enrollment and mounting surface only. Both
    # publications, logical reads and final filesystem writes are native.
    authority, release, catalog, framing, raw = fixture
    donor = {
        "authority": str(authority),
        "dataset": "donor",
        "generations": {
            item["sha256"]: [] for item in release.manifest["archive"]["objects"]
        },
        "layout": recipe.FIXED_MEMBERS_LAYOUT,
        "snapshot_id": release.manifest["snapshot_id"],
        "manifest_sha256": release.manifest_sha256,
        "inventory_sha256": release.manifest["archive"]["inventory"]["sha256"],
    }
    owner = authority / ".local-state/locks/publish-retention-global.lock"
    if failure == "unapproved":
        donor["generations"] = {"0" * 64: []}
    if failure == "missing-owner":
        owner.rename(tmp_path / "held-owner")
    wrapper = tmp_path / "wrapper"
    wrapper.mkdir()
    (wrapper / "recipe.gz").write_bytes(framing)
    doc = {
        "D_release": donor,
        "contract": recipe.CONTRACT,
        "witnesses": catalog,
        "layout": "different" if failure == "layout" else recipe.FIXED_MEMBERS_LAYOUT,
    }
    (wrapper / "witnesses.json.gz").write_bytes(gzip.compress(json.dumps(doc).encode()))
    cold = tmp_path / "other"
    envelope = packed.publish_packed_snapshot(
        cold, "wrapper", wrapper, node_id="fixture"
    )
    key = "a" * 64 if failure == "hash" else _sha(raw)
    record = {
        "recipe": "recipe.gz",
        "recipe_sha256": _sha(framing) if failure != "envelope" else "1" * 64,
        "bytes": len(raw),
    }
    reviewed = {"kind": "zip_recipe", "donor": donor, "records": {key: record}}
    docs = {
        key + ".json": {"preservation_identity_sha256": "f" * 64},
        "plan.json": {
            "reviewed_content": reviewed,
            "objects": [{"sha256": key, "bytes": len(raw)}],
        },
        "archive.json": {
            "pin_path": str(tmp_path / "pin"),
            "dataset": "wrapper",
            "snapshot_id": envelope.manifest["snapshot_id"],
        },
        "readback.json": {"mocked": True},
    }
    checks = []

    def witness(fixed, proof, originals):
        assert (
            fixed == reviewed
            and proof["mocked"]
            and originals == docs["plan.json"]["objects"]
        )
        checks.append(True)
        if failure == "owner-swap" and len(checks) == 1:
            replacement = tmp_path / "owner-copy"
            replacement.write_bytes(owner.read_bytes())
            replacement.replace(owner)
        if failure == "late-fence" and len(checks) == 2:
            raise SnapshotError("changed after replay")
        return release

    monkeypatch.setattr(restore.lineage, "COLD", cold)
    monkeypatch.setattr(restore, "PRODUCTION", tmp_path)
    monkeypatch.setattr(restore, "_check_d_primary_mount", lambda *_: None)
    monkeypatch.setattr(restore.lineage, "validate_retired", lambda *a, **kw: True)
    monkeypatch.setattr(restore.lineage, "document", lambda path: docs[Path(path).name])
    monkeypatch.setattr(packed, "resolve_packed_pin", lambda *a, **kw: envelope)
    monkeypatch.setattr(recipe, "check_witnesses", witness)
    target = tmp_path / "restored.zip"
    if failure:
        if failure == "occupied":
            target.write_bytes(b"retained")
        with pytest.raises(FileExistsError if failure == "occupied" else SnapshotError):
            restore.restore(key, target, fixed_window_bytes=256)
        if failure == "occupied":
            assert target.read_bytes() == b"retained"
        else:
            assert not target.exists()
    else:
        proof = restore.restore(key, target, fixed_window_bytes=256)
        assert len(checks) == 2
        assert (
            proof
            == restore.restore(key)
            == restore.restore(key, fixed_window_bytes=256)
        )
        assert proof["sha256"] == key and target.read_bytes() == raw
    assert not list(tmp_path.glob(".restore-staged-original-*"))
    if failure == "missing-owner":
        assert not owner.exists() and not checks


@pytest.mark.parametrize(
    "scope", ["entire", "exact", "other-only", "late-drift", "wrong-pin"]
)
def test_real_fixed_pin_and_generation_coverage(tmp_path, monkeypatch, scope):
    # Redirect only the enrollment root. The standard pin checker, original
    # replay evidence, object generation checks and decoder all run natively.
    from stockagent.data_sync.stream_repack import _signature

    root, release, catalog, framing, raw = _make(tmp_path, blobs=True)
    pin = tmp_path / "fixed.json"
    packed.write_packed_pin(pin, release, exclusive=True)
    monkeypatch.setattr(
        recipe,
        "Path",
        lambda name: root if name == "/srv/stockagent-packed" else Path(name),
    )
    all_objects = {
        it["sha256"]: root / it["relpath"]
        for it in release.manifest["archive"]["objects"]
    }
    other = _sha(b"not selected")
    assert other in all_objects
    keys = set(all_objects)
    if scope == "exact":
        keys.remove(other)
    elif scope == "other-only":
        keys = {other}
    stamps = {k: _signature(all_objects[k]) for k in keys}
    donor = dict(
        authority=str(root),
        dataset="donor",
        layout=recipe.FIXED_MEMBERS_LAYOUT,
        pin_path=str(pin),
        generations=stamps,
        snapshot_id=release.manifest["snapshot_id"],
        manifest_sha256=release.manifest_sha256,
        inventory_sha256=release.manifest["archive"]["inventory"]["sha256"],
    )
    original = _sha(raw)
    rows = [dict(sha256=original, bytes=len(raw))]
    proof = _sha(b"approved")
    reviewed = dict(kind="zip_recipe", donor=donor, replay_manifest_sha256=proof)
    verification = dict(
        zip_original_replay=dict(
            contract=recipe.CONTRACT,
            outputs={original: len(raw)},
            replay_manifest_sha256=proof,
            D_generations=stamps,
        )
    )
    record = dict(recipe="recipe.gz", recipe_sha256=_sha(framing), bytes=len(raw))
    src = tmp_path / "envelope"
    src.mkdir()
    doc = dict(
        contract=recipe.CONTRACT,
        D_release=donor,
        layout=recipe.FIXED_MEMBERS_LAYOUT,
        witnesses=catalog,
    )
    (src / "recipe.gz").write_bytes(framing)
    (src / "witnesses.json.gz").write_bytes(gzip.compress(json.dumps(doc).encode()))
    wrapped = packed.publish_packed_snapshot(root, "wrapped", src, node_id="fixture")
    if scope == "wrong-pin":
        packed.write_packed_pin(pin, wrapped)

    class Write(io.BytesIO):
        def write(self, data):
            if self.tell() == 0 and scope == "late-drift":
                # This extra registered object is not selected by the recipe.
                path = all_objects[other]
                replacement = tmp_path / "other-copy"
                replacement.write_bytes(path.read_bytes())
                replacement.replace(path)
            return super().write(data)

    out = Write()

    def run():
        return restore._zip_replay(
            root,
            wrapped,
            record,
            reviewed,
            verification,
            rows,
            out,
            False,
            fixed_window_bytes=256,
        )

    if scope in ("entire", "exact"):
        checked = run()
        assert checked["sha256"] == original and out.getvalue() == raw
    else:
        with pytest.raises(SnapshotError):
            run()
        if scope != "late-drift":
            assert out.getvalue() == b""


def test_existing_lease_is_nonblocking_read_only(fixture):
    import fcntl

    owner = fixture[0] / ".local-state/locks/publish-retention-global.lock"
    owner.chmod(0o400)
    assert _replay(fixture)["sha256"] == _sha(fixture[-1])
    with owner.open("rb") as fd:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(packed.PackedPublicationBusy):
            with windows.fixed_zip_owner(fixture[0]):
                pytest.fail("must not borrow a contended owner")
    assert stat.S_IMODE(owner.stat().st_mode) == 0o400


def test_framing_and_inline_in_blocks_keep_original_bytes():
    part = b"large inline material" * 8192
    prefix = b"header" * 1024
    suffix = b"tail" * 350
    raw = recipe.MAGIC + recipe.FRAME.pack(
        recipe.INLINE, len(prefix), len(part), recipe.ZERO_SHA
    )
    data = (
        raw
        + prefix
        + part
        + recipe.FRAME.pack(recipe.END, len(suffix), 0, recipe.ZERO_SHA)
        + suffix
    )

    class Bounded(io.BytesIO):
        def read(self, size):
            assert 0 <= size <= 193
            return super().read(size)

    out = io.BytesIO()
    result = recipe.read_recipe(Bounded(data), payloads={}, sink=out, block_bytes=193)
    assert result == recipe.read_recipe(io.BytesIO(data), payloads={})
    assert out.getvalue() == prefix + part + suffix
    for bad in [True, 0, recipe.MAX_PART_BYTES + 1]:
        with pytest.raises(SnapshotError):
            recipe.read_recipe(io.BytesIO(data), payloads={}, block_bytes=bad)
    too_big = recipe.MAGIC + recipe.FRAME.pack(
        recipe.INLINE, 0, recipe.MAX_PART_BYTES + 1, recipe.ZERO_SHA
    )
    with pytest.raises(SnapshotError):
        recipe.read_recipe(Bounded(too_big), block_bytes=193)
