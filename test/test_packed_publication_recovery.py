"""Guarded v1/v2 observation from an owner's independently pinned intent."""

from dataclasses import replace
import hashlib
import json
import os
import stat

import pytest

from stockagent.data_sync import packed_metadata
from stockagent.data_sync import packed_publication_recovery as recovery
from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError, _canonical_json_bytes


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def bind(release):
    return release.manifest["snapshot_id"], release.manifest_sha256


def image(path):
    return {
        p.relative_to(path).as_posix(): (
            p.is_dir(),
            stat.S_IMODE(p.lstat().st_mode),
            None if p.is_dir() else p.read_bytes(),
        )
        for p in path.rglob("*")
    }


def create_trial(
    tmp_path, monkeypatch, schema=1, commit=True, *, readonly=False, limit=1
):
    cold = tmp_path / "cold"
    source = tmp_path / "source"
    monkeypatch.setattr(packed, "METADATA_MEMORY_ROWS", limit)
    monkeypatch.setattr(
        packed_metadata, "_metadata_scratch_location", lambda: (tmp_path, 0, False)
    )
    monkeypatch.setattr(packed, "_notify_packed_publication", lambda *a, **kw: None)
    opts = dict(node_id="owner", loose_file_threshold_bytes=10, pack_buckets=2)
    if schema == 2:
        opts["file_chunk_bytes"] = 7
    (source / "empty").mkdir(parents=True)
    (source / "empty").chmod(0o750)
    (source / "old").write_bytes(b"unchanged")
    (source / "old").chmod(0o644)
    (source / "other").write_bytes(b"initial")
    (source / "large").write_bytes(b"fixed-physical-file" * 4)
    old = packed.publish_packed_snapshot(cold, "demo", source, **opts)
    before = image(source)
    source.rename(tmp_path / "previous")
    source.mkdir()
    (source / "new").write_bytes(b"unchanged")
    (source / "new").chmod(0o600)
    (source / "child").mkdir()
    (source / "child" / "replace").write_bytes(b"current" * 14)
    (source / "other").write_bytes(b"edited")
    if readonly:
        child = source / "child"
        (child / "nested").mkdir()
        (child / "nested" / "data").write_bytes(b"packed")
        (child / "nested" / "empty").mkdir()
        (child / "nested" / "empty").chmod(0o555)
        (child / "nested").chmod(0o500)
        child.chmod(0o555)
        # This sibling sorts between "child" and "child/nested".
        (source / "child.more").mkdir()
        (source / "child.more").chmod(0o550)
    issued = []
    atomic = packed.atomic_write_json

    class Stop(RuntimeError):
        pass

    def journal(path, obj, **kw):
        if path == old.head_path:
            issued.append(recovery.Transition.prepare("operation", "attempt", old, obj))
            if not commit:
                raise Stop
        return atomic(path, obj, **kw)

    with monkeypatch.context() as guard:
        guard.setattr(packed, "atomic_write_json", journal)
        try:
            packed.publish_packed_snapshot(
                cold,
                "demo",
                source,
                **opts,
                expected_incremental_base=bind(old),
                merge_previous_missing_files=True,
                require_previous_files_present=True,
            )
            assert commit
        except Stop:
            assert not commit
    assert len(issued) == 1
    selected = packed.resolve_latest_packed(cold, "demo")
    scratch = tmp_path / "private"
    scratch.mkdir(mode=0o700)
    return (
        cold,
        old,
        selected,
        issued[0],
        before | image(source) if commit else before,
        scratch,
    )


def guard(cold):
    locks = cold / ".local-state/locks"
    return packed._source_publication_boundary(
        locks / "publish-retention-global.lock",
        locks / "publish-demo.lock",
        nonblocking=True,
    )


@pytest.mark.parametrize("schema", [1, 2])
@pytest.mark.parametrize("committed", [True, False])
def test_visible_owner_keeps_modes_and_pinned_outcome(
    tmp_path, monkeypatch, schema, committed
):
    cold, old, latest, event, expected, scratch = create_trial(
        tmp_path, monkeypatch, schema, committed
    )
    raw = event.encode()
    token = recovery.Transition.recover(
        raw,
        expected_sha256=sha(raw),
        operation="operation",
        attempt="attempt",
        base=bind(old),
        dataset="demo",
        node="owner",
    )
    assert token == event
    seen = []
    original = packed._iter_inventory

    def spy(*args, **kw):
        seen.append(1)
        yield from original(*args, **kw)

    monkeypatch.setattr(packed, "_iter_inventory", spy)
    with guard(cold):
        label = "candidate_visible" if committed else "base_visible"
        head = old.head_path.read_bytes()
        assert recovery.visible_state(cold, token) == label
        assert not seen
        proof = recovery.reconstruct_visible(cold, token, scratch)
        assert len(seen) == 1
        assert image(scratch) == expected and proof["modes"] == len(expected)
        assert proof["verified_visible_only"] and proof["scratch_created"]
        assert proof["files"] == sum(not value[0] for value in expected.values())
        assert proof["logical_bytes"] == sum(
            len(v[2]) for v in expected.values() if not v[0]
        )
        assert proof["head_sha256"] == sha(head) and proof["intent_sha256"] == sha(raw)
        assert (
            proof["state"] == label
            and proof["attempt"] == "attempt"
            and proof["operation"] == "operation"
        )
        assert proof["dataset"] == "demo" and proof["node"] == "owner"
        assert (
            proof["manifest_sha256"] == bind(latest)[1]
            and proof["snapshot_id"] == bind(latest)[0]
        )
        assert not any(
            proof[k]
            for k in ["transport_confirmed", "durability_confirmed", "retry_authorized"]
        )
        checked = recovery.verify_visible(cold, token, scratch)
        assert checked == dict(proof, scratch_created=False)
        assert len(seen) == 2 and old.head_path.read_bytes() == head
        assert not list(scratch.rglob("*.READY.json"))


@pytest.mark.parametrize(
    "bad",
    [
        "operation",
        "attempt",
        "node",
        "dataset",
        "base",
        "expected_sha256",
        "junk",
        "added",
        "duplicate",
        "unchanged",
    ],
)
def test_never_trusts_latest_or_orphan_as_intent(tmp_path, monkeypatch, bad):
    cold, old, latest, event, _, _ = create_trial(tmp_path, monkeypatch)
    kw = dict(
        operation="operation",
        attempt="attempt",
        dataset="demo",
        node="owner",
        base=bind(old),
    )
    raw = event.encode()
    if bad == "junk":
        raw += b" "
    if bad == "added":
        raw = _canonical_json_bytes(dict(json.loads(raw), other=1))
    if bad == "duplicate":
        raw = b'{"operation":"operation",' + raw[1:]
    if bad == "unchanged":
        raw = _canonical_json_bytes(dict(json.loads(raw), new_id=bind(old)[0]))
    kw.update(expected_sha256=sha(raw))
    if bad in kw:
        kw[bad] = bind(latest) if bad == "base" else "other"
    with pytest.raises(SnapshotError):
        recovery.Transition.recover(raw, **kw)


@pytest.mark.parametrize(
    "bad",
    [
        "another",
        "owner",
        "manifest",
        "missing",
        "inventory",
        "base",
        "id",
        "claim",
        "head_link",
        "manifest_link",
        "readonly",
        "used",
        "overlap",
        "redirect",
        "after",
        "late_node",
        "again",
        "above",
        "root_change",
    ],
)
def test_refuses_incompatible_generation_and_occupied_scratch(
    tmp_path, monkeypatch, bad
):
    cold, old, latest, event, _, scratch = create_trial(tmp_path, monkeypatch)
    path = latest.head_path
    manifest = latest.manifest_path
    inventory = cold / latest.manifest["archive"]["inventory"]["relpath"]
    incoming = path.read_bytes()
    if bad == "another":
        (path.parent / "peer.json").write_bytes(incoming)
    if bad == "owner":
        event = replace(event, new_head="1" * 64)
    if bad == "manifest":
        manifest.write_bytes(manifest.read_bytes() + b"\n")
    if bad == "missing":
        manifest.rename(tmp_path / "detached")
    if bad == "inventory":
        body = inventory.read_bytes()
        inventory.write_bytes(body[:-1] + bytes([body[-1] ^ 1]))
    if bad == "base":
        event = replace(event, old_manifest="2" * 64)
    if bad == "id":
        event = replace(event, old_id="wrong")
    if bad == "claim":
        doc = json.loads(manifest.read_bytes())
        doc["source"]["selection"]["incremental_base"]["manifest_sha256"] = "a" * 64
        blob = _canonical_json_bytes(doc)
        manifest.write_bytes(blob)
        record = _canonical_json_bytes(
            dict(json.loads(incoming), manifest_sha256=sha(blob))
        )
        path.write_bytes(record)
        event = replace(event, new_head=sha(record), new_manifest=sha(blob))
    if bad in ("head_link", "manifest_link", "redirect"):
        target = {"head_link": path, "manifest_link": manifest, "redirect": scratch}[
            bad
        ]
        moved = target.rename(tmp_path / "detached")
        target.symlink_to(moved)
    if bad == "readonly":
        scratch.chmod(0o755)
    if bad == "used":
        (scratch / "sentinel").write_bytes(b"not ours")
    if bad == "overlap":
        scratch = cold
    if bad == "above":
        scratch = tmp_path
    if bad in ("after", "late_node", "again", "root_change"):
        original = recovery._audit_tree

        def swap(*a):
            count = original(*a)
            if bad == "late_node":
                (path.parent / "peer.json").write_bytes(incoming)
            if bad == "again":
                other = path.with_suffix(".swap")
                other.write_bytes(incoming)
                os.replace(other, path)
            if bad == "after":
                path.write_bytes(incoming + b"\n")
            if bad == "root_change":
                scratch.rename(tmp_path / "separate")
                scratch.mkdir(mode=0o700)
            return count

        monkeypatch.setattr(recovery, "_audit_tree", swap)
    with guard(cold), pytest.raises((SnapshotError, OSError)):
        recovery.reconstruct_visible(cold, event, scratch)
    if bad == "used":
        assert (scratch / "sentinel").read_bytes() == b"not ours"
        assert len(list(scratch.iterdir())) == 1


@pytest.mark.parametrize(
    "what",
    ["file", "directory", "same_size", "spurious", "missing", "symlink", "denied"],
)
def test_private_tree_rejected_when_contents_or_mode_change(
    tmp_path, monkeypatch, what
):
    cold, old, latest, event, _, scratch = create_trial(tmp_path, monkeypatch)
    with guard(cold):
        if what == "denied":
            from stockagent.data_sync import cache_capacity

            def declined(*a, **kw):
                raise SnapshotError("no space")

            monkeypatch.setattr(cache_capacity, "reserve_cache_write", declined)
            with pytest.raises(SnapshotError, match="no space"):
                recovery.reconstruct_visible(cold, event, scratch)
            assert not any(scratch.iterdir())
            return
        recovery.reconstruct_visible(cold, event, scratch)
        if what == "file":
            (scratch / "old").chmod(0o600)
        if what == "directory":
            (scratch / "empty").chmod(0o700)
        if what == "same_size":
            (scratch / "new").write_bytes(b"altered!!")
        if what == "spurious":
            (scratch / "extra").touch()
        if what in ("missing", "symlink"):
            other = (scratch / "new").rename(tmp_path / "save")
            if what == "symlink":
                (scratch / "new").symlink_to(other)
        with pytest.raises((SnapshotError, OSError)):
            recovery.verify_visible(cold, event, scratch)


@pytest.mark.parametrize("schema", [1, 2])
@pytest.mark.parametrize("limit", [1, 1024])
def test_readonly_parents_finalized_after_contents(
    tmp_path, monkeypatch, schema, limit
):
    cold, _, current, event, expected, scratch = create_trial(
        tmp_path, monkeypatch, schema, readonly=True, limit=limit
    )
    head = current.head_path.read_bytes()
    original = packed._materialize_regular_files
    visits = []

    def observed(*args, **kwargs):
        if kwargs.get("consume_file") is None:
            visits.append(
                (
                    args[2].spilled,
                    {
                        p.relative_to(scratch).as_posix(): stat.S_IMODE(
                            p.lstat().st_mode
                        )
                        for p in scratch.rglob("*")
                        if p.is_dir()
                    },
                )
            )
        return original(*args, **kwargs)

    monkeypatch.setattr(packed, "_materialize_regular_files", observed)
    with guard(cold):
        proof = recovery.reconstruct_visible(cold, event, scratch)
        assert proof["scratch_created"] and proof["modes"] == len(expected)
        assert not proof["retry_authorized"] and not proof["durability_confirmed"]
        assert image(scratch) == expected
        assert visits == [
            (
                limit == 1,
                {k: 0o700 for k, (directory, _, _) in expected.items() if directory},
            )
        ]
        assert not recovery.verify_visible(cold, event, scratch)["scratch_created"]
        assert image(scratch) == expected
    assert current.head_path.read_bytes() == head
    assert not list(scratch.rglob("*.READY.json"))


@pytest.mark.parametrize("limit", [1, 1024])
def test_population_failure_keeps_staging_private(tmp_path, monkeypatch, limit):
    cold, _, current, event, _, scratch = create_trial(
        tmp_path, monkeypatch, readonly=True, limit=limit
    )
    head = current.head_path.read_bytes()
    original = packed._materialize_regular_files

    def interrupt(*args, **kwargs):
        if kwargs.get("consume_file") is not None:
            return original(*args, **kwargs)
        (scratch / "child" / "nested" / "partial").write_bytes(b"keep")
        raise OSError("materialization interrupted")

    monkeypatch.setattr(packed, "_materialize_regular_files", interrupt)
    with guard(cold), pytest.raises(OSError, match="materialization interrupted"):
        recovery.reconstruct_visible(cold, event, scratch)
    assert (scratch / "child" / "nested" / "partial").read_bytes() == b"keep"
    assert all(
        stat.S_IMODE(p.lstat().st_mode) == 0o700
        for p in scratch.rglob("*")
        if p.is_dir()
    )
    assert current.head_path.read_bytes() == head
    assert not list(scratch.rglob("*.READY.json"))


@pytest.mark.parametrize("victim", ["child", "child/nested"])
def test_directory_substitution_never_chmods_through_link(
    tmp_path, monkeypatch, victim
):
    cold, _, current, event, _, scratch = create_trial(
        tmp_path, monkeypatch, readonly=True
    )
    head = current.head_path.read_bytes()
    original = packed._materialize_regular_files
    outside = tmp_path / "outside"
    outside.mkdir(mode=0o700)
    (outside / "nested").mkdir(mode=0o700)
    (outside / "nested" / "empty").mkdir(mode=0o700)
    before = image(outside)

    def swap(*args, **kwargs):
        result = original(*args, **kwargs)
        if kwargs.get("consume_file") is None:
            target = scratch / victim
            target.rename(tmp_path / "saved")
            target.symlink_to(outside, target_is_directory=True)
        return result

    monkeypatch.setattr(packed, "_materialize_regular_files", swap)
    with guard(cold), pytest.raises((SnapshotError, OSError)):
        recovery.reconstruct_visible(cold, event, scratch)
    assert image(outside) == before and stat.S_IMODE(outside.stat().st_mode) == 0o700
    assert (tmp_path / "saved").is_dir()
    assert current.head_path.read_bytes() == head
