"""Synthetic-only parity, bounded lookup, and native publication retry tests."""
from contextlib import nullcontext
from hashlib import sha256
import json

import pytest

from stockagent.data_sync import dataset_migration, packed_metadata, packed_snapshots as packed
from stockagent.data_sync.packed_retry_runs import InvalidRun, RunBudgetExceeded, RunHints
from stockagent.data_sync.packing_checkpoint import SealedPackHints


RAM = 16 * 1024**2


def owner(tmp, kind=RunHints):
    for name in ("cold", "source"):
        (tmp / name).mkdir(exist_ok=True)
    return kind(tmp / "journal", tmp / "cold", tmp / "source", "finmind-free")


def admit(tmp, label, names, *, number=False, size=31):
    """Metadata-only: the placeholder file exercises the loader, never delivery."""
    raw = label.encode()
    digest = sha256(raw).hexdigest()
    rel = packed._object_relpath("packs", digest, ".zip")
    path = tmp / "cold" / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)
    rows = [
        {
            "path": name,
            "kind": "file",
            "mode": 0o7777,
            "size": size,
            "sha256": "2" * 64 if number else sha256((label + name).encode("utf8", "surrogatepass")).hexdigest(),
            "storage": {"kind": "pack", "member": name, "object_sha256": digest},
        }
        for name in sorted(names)
    ]
    obj = {
        "kind": "pack", "file_count": len(rows), "logical_bytes": size * len(rows),
        "relpath": rel.as_posix(), "sha256": digest, "bytes": len(raw), "bucket": 0,
    }
    writer = owner(tmp, SealedPackHints)
    if number or any("\udc80" in n for n in names):
        # Escaped POSIX bytes and numeric SHA fields are readable legacy input.
        # The normal UTF-8 writer cannot create all of these boundary values.
        if number:
            rows[0]["sha256"] = int("2" * 64)
        doc = {"binding": writer.binding, "object": obj, "files": rows}
        body = json.dumps(doc, sort_keys=True, ensure_ascii=True).encode("ascii")
        receipt = tmp / "journal" / (sha256(body).hexdigest() + ".json")
        with receipt.open("xb") as out:
            out.write(body)
        return receipt
    saved = writer.record_rows(obj, rows)
    assert saved is not None
    return tmp / "journal" / (saved + ".json")


def load(tmp, implementation, *, limit=2, ram=RAM):
    hints = owner(tmp, implementation)
    index = hints.member_index(ram)
    getattr(index, "ordinary", index)._limit = limit
    objects = {}
    hints.load_into(index, objects)
    return hints, index, objects


@pytest.mark.parametrize("limit", [1, 4, 32])
@pytest.mark.parametrize("sorted_calls", [False, True])
def test_original_admission_wins_by_receipt_order(tmp_path, limit, sorted_calls):
    owner(tmp_path)
    files = sorted(["a", "a/b", "b", 'br"own', "q/測試", "q/\udc80", "q/\U0001f3e6", "z"])
    admit(tmp_path, "outer", files[::2])
    admit(tmp_path, "inner", files[1:5])
    admit(tmp_path, "tail", files[-3:])
    admit(tmp_path, "duplicated", files[2:4])
    admit(tmp_path, "legacy", ["legacy"], number=True)
    (tmp_path / "journal" / ("9" * 64 + ".json")).write_bytes(b"{}")
    names = sorted(files + ["missing", "legacy", "zz"])
    snapshots = []
    for implementation in (SealedPackHints, RunHints):
        hints, index, objects = load(tmp_path, implementation, limit=limit)
        with index:
            assert len(index) == len(files) + 1
            assert index.spilled == (len(files) + 1 > limit)
            if sorted_calls and index.spilled:
                with index.ordered_file_hints() as get:
                    actual = {n: get(n) for n in names}
                    with pytest.raises(ValueError):
                        get(names[-1])
            else:
                actual = {n: index.take_file_hint(n) for n in reversed(names)}
            assert actual["legacy"]["sha256"] == "2" * 64
            assert actual["missing"] is None
            assert hints.statistics["rejected"] == 1
            snapshots.append((actual, objects, hints.statistics, hints.receipts))
    assert snapshots[0] == snapshots[1]


def test_interleaved_winners_across_pages_and_sparse_queries(tmp_path):
    owner(tmp_path)
    names = [f"series/{i:06}" for i in range(8311)]
    for i in range(5):
        admit(tmp_path, f"pack-{i}", names[i::5])
    admit(tmp_path, "overwrites", names[8189:8195])
    points = [names[i] for i in (8310, 1, 8191, 8192, 8193, 8190, 8191, 0)] + ["series/008191a"]
    direct = []
    ordered = []
    for impl in (SealedPackHints, RunHints):
        _, index, _ = load(tmp_path, impl)
        with index:
            assert len(index) == len(names)
            direct.append([index.take_file_hint(n) for n in points])
        _, index, _ = load(tmp_path, impl)
        with index, index.ordered_file_hints() as get:
            ordered.append([get(n) for n in names])
    assert direct[0] == direct[1]
    assert ordered[0] == ordered[1]


@pytest.mark.parametrize("field", ["table", "pool", "prefix", "tag", "order"])
def test_index_damage_aborts_without_returning_a_member(tmp_path, field):
    owner(tmp_path)
    admit(tmp_path, "left", ["a", "d", "e", "z"])
    admit(tmp_path, "right", ["b", "c", "e", "t"])
    _, index, _ = load(tmp_path, RunHints)
    with index:
        if field == "order":
            target = next(page for page in index.groups if page.direct is None)
            field = "positions"
        else:
            target = index.runs[-1]
        object.__setattr__(target, field, getattr(target, field) + b"!")
        with pytest.raises(InvalidRun):
            index.take_file_hint("a")


def test_no_ram_grant_keeps_stock_backend_and_capacity_exhaustion_is_terminal(tmp_path):
    hints = owner(tmp_path)
    for credit in (0, 1024, 1024**2 - 1):
        with hints.member_index(credit) as index:
            assert type(index) is packed_metadata.MetadataRows
    for n in range(4):
        names = [sha256(f"{n}-{i}".encode()).hexdigest() for i in range(2700)]
        admit(tmp_path, f"quota-{n}", names)
    with hints.member_index(1024**2) as index:
        index.ordinary._limit = 4
        with pytest.raises(RunBudgetExceeded):
            hints.load_into(index, {})
        assert index.state == "closed" and not index.runs
        with pytest.raises(InvalidRun):
            index.take_file_hint(names[0])
    assert len(list((tmp_path / "journal").glob("*.json"))) == 4


def test_no_rebind_no_replay_and_no_implicit_switch_of_lookup_mode(tmp_path):
    owner(tmp_path)
    admit(tmp_path, "block", ["a", "b", "c"])
    hints, index, _ = load(tmp_path, RunHints)
    with index:
        with pytest.raises(InvalidRun):
            hints.load_into(index, {})
        with index.ordered_file_hints() as get:
            assert get("a")
            with pytest.raises(InvalidRun):
                index.take_file_hint("b")
        with pytest.raises(InvalidRun):
            get("b")
    with pytest.raises(InvalidRun):
        index.take_file_hint("c")
    hints, index, _ = load(tmp_path, RunHints)
    with pytest.raises(InvalidRun):
        with index:
            hints.binding["dataset"] = "other"
            index.take_file_hint("c")


def test_spill_matches_signed_size_domain(tmp_path):
    owner(tmp_path)
    admit(tmp_path, "boundary", ["a", "b", "c"], size=2**63 - 1)
    _, index, _ = load(tmp_path, RunHints)
    with index:
        assert index.take_file_hint("c")["size"] == 2**63 - 1
    admit(tmp_path, "outside", ["x"], size=2**63)
    with pytest.raises(InvalidRun):
        load(tmp_path, RunHints)


@pytest.mark.parametrize("changed", [False, True])
def test_capacity_retry_and_full_reconstruction_never_trust_run_bytes(tmp_path, monkeypatch, changed):
    source, primary, journal = tmp_path / "data_finmind", tmp_path / "cold", tmp_path / "hints"
    source.mkdir()
    for i in range(11):
        (source / f"{i:02}-測試.csv").write_bytes(f"synthetic-{i:02}\n".encode())
    monkeypatch.setattr(packed, "default_node_id", lambda: "test")
    monkeypatch.setattr(packed, "MAX_PACK_MEMBERS", 4)
    monkeypatch.setattr(packed_metadata, "_metadata_scratch_location", lambda: (tmp_path, 0, False))
    packed.initialize_packed_layout(primary, node_id="test")
    cold = dataset_migration.private_history_root(
        primary, {"private_history": dict(
            enabled=True, relative_root=".local-state/private-history",
            shared_export=False, nas_export=False, source_retirement=False,
        )},
    )
    seen = []

    class Trial(RunHints):
        def member_index(self, volatile_index_bytes):
            # Artificial grant plus a short spill limit only in this synthetic fixture.
            result = super().member_index(RAM)
            result.ordinary._limit = 1
            return result

        def load_into(self, rows, objects, **opts):
            super().load_into(rows, objects, **opts)
            if getattr(rows, "runs", None):
                seen.append(len(rows))
                if damage:
                    object.__setattr__(rows.runs[0], "tag", b"")

    def publish():
        return packed.publish_packed_snapshot(
            cold, "finmind-free", source, node_id="test", pack_buckets=1,
            private_partitioned_heads=True, private_observation_cohort=True,
            private_atomic_json_controls=True, sealed_pack_hints=Trial(journal, cold, source, "finmind-free"),
            local_census_turn=lambda _: nullcontext(), write_admission=lambda size: nullcontext(size),
        )

    original = packed._write_pack
    calls = []

    def interrupt(*args, **kwargs):
        if calls:
            raise SystemExit("stop after first seal")
        calls.append(True)
        return original(*args, **kwargs)

    damage = False
    with monkeypatch.context() as patch:
        patch.setattr(packed, "_write_pack", interrupt)
        with pytest.raises(SystemExit, match="first seal"):
            publish()
    (receipt,) = journal.glob("*.json")
    before = receipt.read_bytes()
    originals = {r["path"] for r in json.loads(before)["files"]}
    assert len(originals) == 4
    if changed:
        target = source / min(originals)
        target.write_bytes(b"X" + target.read_bytes()[1:])
    damage = True
    with pytest.raises(InvalidRun):
        publish()
    assert receipt.read_bytes() == before
    assert not list((cold / "heads/finmind-free").glob("*.json"))
    damage = False
    result = publish()
    assert seen == [4, 4]
    assert result.manifest["archive"]["reused_files"] == 4 - changed
    verified = packed.verify_packed_snapshot(cold, result, reconstruct_all=True)
    assert verified["independently_reconstructed_files"] == 11
