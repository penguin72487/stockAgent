"""Opt-in disposable member lookups and recovery on synthetic sources only."""

from contextlib import nullcontext
from hashlib import sha256
import json
import sqlite3

import pytest

from stockagent.data_sync import (
    dataset_migration,
    packed_metadata,
    packed_snapshots as packed,
)
from stockagent.data_sync.packed_retry_index import (
    BinaryRetryIndex,
    BinarySealedPackHints,
    InvalidRetryIndex,
    RECORD_BYTES,
)
from stockagent.data_sync.packing_checkpoint import SealedPackHints

BUDGET = 1024**2


def row(name, digit="b", size=31):
    return dict(
        kind="file",
        path=name,
        mode=0o7777,
        size=size,
        sha256="a" * 64,
        storage=dict(kind="pack", member=name, object_sha256="c" * 63 + digit),
    )


@pytest.mark.parametrize("media", ["memory", "sqlite", "scratch"])
def test_member_index_is_opt_in_bounded_and_lossless(tmp_path, monkeypatch, media):
    monkeypatch.setattr(
        packed_metadata, "_metadata_scratch_location", lambda: (tmp_path, 0, False)
    )
    names = sorted(
        ["zero", "path/台積電", 'path/"quoted"', "path/\udc80", "path/\U0001f3e6"]
    )
    for cls in (SealedPackHints, BinarySealedPackHints):
        with cls.member_index(0 if media == "scratch" else BUDGET) as hints:
            if cls is BinarySealedPackHints:
                assert isinstance(hints, BinaryRetryIndex)
                assert not hasattr(hints, "resume_census_index")
                raw = hints._rows
            else:
                assert type(hints) is packed_metadata.MetadataRows
                raw = hints
            if media != "memory":
                raw._limit = 2
            for i, name in enumerate(names):
                hints.upsert(row(name, size=0 if i == 0 else i))
            hints.upsert(row(names[-1], "d", 2**63 - 1))
            assert len(hints) == len(names) and hints.spilled == (media != "memory")
            if hints.spilled:
                types = raw._db.execute(
                    "SELECT DISTINCT typeof(data) FROM entries"
                ).fetchall()
                assert types == [("text" if cls is SealedPackHints else "blob",)]
                assert (raw._scratch is None) == (media == "sqlite")
                with hints.ordered_file_hints() as read:
                    for i, name in enumerate(names[:-1]):
                        assert read(name) == row(name, size=i)
                    assert read(names[-1]) == row(names[-1], "d", 2**63 - 1)
                    with pytest.raises(ValueError, match="strictly increasing"):
                        read(names[-1])
            assert hints.take_file_hint(names[-1]) == row(names[-1], "d", 2**63 - 1)
            assert hints.take_file_hint("absent") is None
        assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("spill", [False, True])
def test_out_of_order_seals_cannot_silently_hide_memory_hints(spill):
    with BinaryRetryIndex(BUDGET) as hints:
        if spill:
            hints._rows._limit = 1
        hints.upsert(row("b"))
        hints.upsert(row("a"))
        assert hints.spilled is spill
        if spill:
            with hints.ordered_file_hints() as read:
                assert read("a") == row("a")
                assert read("b") == row("b")
        else:
            with pytest.raises(InvalidRetryIndex, match="require a spilled index"):
                with hints.ordered_file_hints():
                    pytest.fail(
                        "an unsorted memory index must not offer a merge cursor"
                    )
            assert not hints.spilled
            assert hints.take_file_hint("a") == row("a")
            assert hints.take_file_hint("b") == row("b")


def test_damage_key_substitution_and_unknown_layout_abort_the_index():
    with BinaryRetryIndex(BUDGET) as hints:
        raw = hints._rows
        raw._spill()
        hints.upsert(row("a"))
        hints.upsert(row("b"))
        key, data = raw._db.execute(
            "SELECT path,data FROM entries ORDER BY path LIMIT 1"
        ).fetchone()
        assert len(data) == RECORD_BYTES == 110
        for i in range(RECORD_BYTES):
            altered = data[:i] + bytes([data[i] ^ 1]) + data[i + 1 :]
            with pytest.raises(InvalidRetryIndex):
                raw._decode_record(key, altered)
        for bad in ("{}", None, data[:-1], data + b"!", bytearray(data)):
            with pytest.raises(InvalidRetryIndex):
                raw._decode_record(key, bad)
        body = b"SRH\x02" + data[4:-32]
        with pytest.raises(InvalidRetryIndex, match="layout"):
            raw._decode_record(key, body + sha256(body + key).digest())
        raw._db.execute("UPDATE entries SET data=? WHERE path=?", (data, b"b"))
        with pytest.raises(InvalidRetryIndex, match="checksum"):
            hints.take_file_hint("b")
        with hints.ordered_file_hints() as read:
            with pytest.raises(InvalidRetryIndex, match="checksum"):
                read("b")


@pytest.mark.parametrize("spill", [False, True])
def test_invalid_members_never_overwrite_valid_entries(spill):
    good = row("file")
    with BinaryRetryIndex(BUDGET) as hints:
        if spill:
            hints._rows._spill()
        hints.upsert(good)
        for bad in [
            None,
            {},
            row("a/../b"),
            row("/outside"),
            row("a//b"),
            row("a\x00"),
            dict(good, mode=True),
            dict(good, mode=0o10000),
            dict(good, size=-1),
            dict(good, size=2**63),
            dict(good, extra=None),
            dict(good, kind="blob"),
            dict(good, sha256="F" * 64),
            dict(good, sha256="1" * 63),
            dict(good, storage=dict(good["storage"], member="other")),
            dict(good, storage=dict(good["storage"], object_sha256="z" * 64)),
        ]:
            with pytest.raises(InvalidRetryIndex):
                hints.upsert(bad)
        assert len(hints) == 1 and hints.take_file_hint("file") == good


def test_volatile_limit_cannot_silently_fall_back_to_disk():
    with BinaryRetryIndex(8192) as hints:
        hints._rows._spill()
        with pytest.raises(sqlite3.OperationalError):
            for i in range(256):
                hints.upsert(row(sha256(str(i).encode()).hexdigest()))
        assert hints._rows._scratch is None


@pytest.mark.parametrize(
    ("failure", "restart"),
    [
        ("truncated_record", "binary"),
        ("truncated_record", "original"),
        ("extra_member_field", "original"),
    ],
)
@pytest.mark.parametrize("changed", [False, True])
def test_recovery_rechecks_source_and_does_not_publish_damaged_hints(
    tmp_path, monkeypatch, changed, failure, restart
):
    source, primary, journal = (
        tmp_path / "data_finmind",
        tmp_path / "cold",
        tmp_path / "hints",
    )
    source.mkdir()
    for n in range(11):
        (source / f"{n:02}-測試.csv").write_bytes(f"synthetic-{n:02}\n".encode())
    monkeypatch.setattr(packed, "default_node_id", lambda: "test")
    monkeypatch.setattr(packed, "MAX_PACK_MEMBERS", 4)
    monkeypatch.setattr(
        packed_metadata, "_metadata_scratch_location", lambda: (tmp_path, 0, False)
    )
    packed.initialize_packed_layout(primary, node_id="test")
    cold = dataset_migration.private_history_root(
        primary,
        {
            "private_history": dict(
                enabled=True,
                relative_root=".local-state/private-history",
                shared_export=False,
                nas_export=False,
                source_retirement=False,
            )
        },
    )
    damaged = False
    seen = []
    indexes = []
    attempts = []

    class Trial(BinarySealedPackHints):
        @staticmethod
        def member_index(volatile_index_bytes):
            hints = BinarySealedPackHints.member_index(volatile_index_bytes)
            indexes.append(hints)
            hints._rows._limit = 1
            decode = hints._rows._decode_record

            def observe(key, data):
                seen.append(key)
                return decode(key, data[:-1] if damaged else data)

            hints._rows._decode_record = observe
            return hints

    def publish(factory=Trial):
        owner = factory(journal, cold, source, "finmind-free")
        attempts.append(owner)
        return packed.publish_packed_snapshot(
            cold,
            "finmind-free",
            source,
            node_id="test",
            pack_buckets=1,
            private_partitioned_heads=True,
            private_observation_cohort=True,
            private_atomic_json_controls=True,
            sealed_pack_hints=owner,
            local_census_turn=lambda _: nullcontext(),
            write_admission=lambda size: nullcontext(size),
        )

    write = packed._write_pack
    calls = []

    def interrupted(*args, **kwargs):
        if calls:
            raise SystemExit("interrupted after first seal")
        calls.append(True)
        return write(*args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(packed, "_write_pack", interrupted)
        with pytest.raises(SystemExit, match="first seal"):
            publish()
    (original_receipt,) = journal.glob("*.json")
    original_bytes = original_receipt.read_bytes()
    saved = original_receipt
    if failure == "extra_member_field":
        # Use the original writer's own validation and sealing. Give both subsequent
        # attempts the same extended receipt, leaving the first journal untouched.
        document = json.loads(original_bytes)
        document["files"][-1]["extra"] = "synthetic"
        journal = tmp_path / "extended"
        writer = SealedPackHints(journal, cold, source, "finmind-free")
        key = writer.record_rows(document["object"], document["files"])
        assert key is not None
        saved = journal / f"{key}.json"
        assert json.loads(saved.read_bytes())["files"][-1]["extra"] == "synthetic"
    initial = saved.read_bytes()
    names = {r["path"] for r in json.loads(initial)["files"]}
    assert len(names) == 4
    if changed:
        target = source / min(names)
        target.write_bytes(b"X" + target.read_bytes()[1:])
    damaged = failure == "truncated_record"
    error = "invalid retry envelope" if damaged else "invalid retry member"
    with pytest.raises(InvalidRetryIndex, match=error):
        publish()
    assert len(attempts) == 2
    assert indexes[-1]._rows is None
    assert not list((cold / "heads/finmind-free").glob("*.json"))
    assert saved.read_bytes() == initial
    damaged = False
    seen.clear()
    indexes.clear()
    hashed = []
    original_hash = packed._hash_source_entry

    def count_hash(root, entry, **kwargs):
        hashed.append(entry.path)
        return original_hash(root, entry, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(packed, "_hash_source_entry", count_hash)
        # Explicitly start over. Never continue with the partially loaded index.
        factory = Trial if restart == "binary" else SealedPackHints
        selected = publish(factory)
    assert len(attempts) == 3
    assert type(attempts[-1]) is factory and attempts[-1] is not attempts[-2]
    assert attempts[-1].statistics["files_loaded"] == 4
    assert set(hashed) == names and len(hashed) == 4
    if restart == "binary":
        assert len(indexes) == 1 and len(seen) == 4
    else:
        assert not indexes and not seen
    assert original_receipt.read_bytes() == original_bytes
    assert saved.read_bytes() == initial and saved.stem == sha256(initial).hexdigest()
    assert selected.manifest["archive"]["reused_files"] == (3 if changed else 4)
    verified = packed.verify_packed_snapshot(cold, selected, reconstruct_all=True)
    assert verified["independently_reconstructed_files"] == 11
