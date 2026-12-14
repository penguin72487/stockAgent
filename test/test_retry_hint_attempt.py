"""Retry only after the original owner has issued a distinct fresh attempt."""

from contextlib import nullcontext
import json
from pathlib import Path
import sqlite3

import pytest
from test_dataset_migration import setup as migration_fixture  # noqa: F401

from stockagent.data_sync import (
    dataset_migration,
    packed_metadata,
    packed_snapshots as packed,
)
from stockagent.data_sync.packed_retry_ranges import (
    RangeHints,
    RetryDirectoryFull,
    RetryDirectoryInvalid,
    retry_hint_attempt,
)
from stockagent.data_sync.packed_retry_runs import InvalidRun, RunBudgetExceeded
from stockagent.data_sync.packing_checkpoint import SealedPackHints


def test_capacity_limit_restarts_only_with_a_fresh_owner(tmp_path, monkeypatch):
    source, primary, journal = (
        tmp_path / "data_finmind",
        tmp_path / "cold",
        tmp_path / "hints",
    )
    source.mkdir()
    for i in range(150):
        (source / f"{i:03}.csv").write_bytes(f"private-test-{i:03}\n".encode())
    monkeypatch.setattr(packed, "default_node_id", lambda: "test")
    monkeypatch.setattr(packed, "MAX_PACK_MEMBERS", 1)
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
    original, written = packed._write_pack, []

    def interrupt(*a, **kw):
        if len(written) == 147:
            raise OSError("stop before the final packs")
        written.append(True)
        return original(*a, **kw)

    def publish(hints):
        return packed.publish_packed_snapshot(
            cold,
            "finmind-free",
            source,
            node_id="test",
            pack_buckets=1,
            private_partitioned_heads=True,
            private_observation_cohort=True,
            private_atomic_json_controls=True,
            sealed_pack_hints=hints,
            local_census_turn=lambda _: nullcontext(),
            write_admission=lambda size: nullcontext(size),
        )

    scope = journal, cold, source, "finmind-free"
    with monkeypatch.context() as patch:
        patch.setattr(packed, "_write_pack", interrupt)
        with pytest.raises(OSError, match="final packs"):
            publish(SealedPackHints(*scope))
    before = {p: p.read_bytes() for p in journal.glob("*.json")}
    assert len(before) == 147
    admitted = RangeHints.member_index
    indexes = []

    def tiny_grant(self, credit):
        assert credit == 0
        indexes.append(admitted(self, 1 << 20))
        return indexes[-1]

    monkeypatch.setattr(RangeHints, "member_index", tiny_grant)
    with pytest.raises(RetryDirectoryFull) as raised:
        with retry_hint_attempt(*scope, attempt_id="1" * 32) as broken:
            publish(broken)
    assert type(raised.value.__cause__) is RunBudgetExceeded
    assert len(indexes) == 1 and indexes[0].state == "closed" and not indexes[0].spans
    assert not list((cold / "heads/finmind-free").glob("*.json"))
    assert {p: p.read_bytes() for p in journal.glob("*.json")} == before
    with pytest.raises(RetryDirectoryInvalid):
        with retry_hint_attempt(
            *scope, attempt_id="1" * 32, exhausted_attempt_id="1" * 32
        ):
            pytest.fail("reuse of failed attempt")
    changed = source / "000.csv"
    changed.write_bytes(b"X" + changed.read_bytes()[1:])
    with retry_hint_attempt(
        *scope, attempt_id="2" * 32, exhausted_attempt_id="1" * 32
    ) as fresh:
        assert type(fresh) is SealedPackHints
        assert fresh is not broken and not fresh.receipts and not fresh.landings
        saved = publish(fresh)
    assert saved.manifest["archive"]["reused_files"] == 146
    assert all(p.read_bytes() == raw for p, raw in before.items())
    proof = packed.verify_packed_snapshot(cold, saved, reconstruct_all=True)
    assert proof["independently_reconstructed_files"] == 150


@pytest.mark.parametrize(
    "failure,expected",
    [
        (RunBudgetExceeded, RetryDirectoryFull),
        (InvalidRun, RetryDirectoryInvalid),
        (sqlite3.OperationalError, sqlite3.OperationalError),
    ],
)
def test_real_owner_records_failed_attempt_and_resumes(
    migration_fixture, monkeypatch, failure, expected
):
    repo, cold, entries, args, _ = migration_fixture
    journal = args.migration_state
    progress = journal / "progress.json"
    private = entries[1]
    original = dataset_migration.publish_packed_snapshot
    calls = []

    def inject(root, dataset, source, **options):
        row = json.loads(progress.read_bytes())["datasets"][dataset]
        assert row["state"] == "processing"
        prior = row.get("last_failure", {})
        exhausted = (
            prior.get("attempt_id")
            if prior.get("error_type") == "RetryDirectoryFull"
            else None
        )
        with retry_hint_attempt(
            options["sealed_pack_hints"].root,
            root,
            source,
            dataset,
            attempt_id=row["attempt_id"],
            exhausted_attempt_id=exhausted,
        ) as hints:
            calls.append((row["attempt_id"], type(hints)))
            if len(calls) == 1:
                error = failure("injected while routing")
                if failure is sqlite3.OperationalError:
                    error.sqlite_errorcode = sqlite3.SQLITE_FULL
                raise error
            return original(
                root, dataset, source, **(options | {"sealed_pack_hints": hints})
            )

    monkeypatch.setattr(dataset_migration, "publish_packed_snapshot", inject)
    first = dataset_migration.migrate_catalog(repo, args, [private])
    row = first["datasets"]["private"]
    assert row["state"] == "waiting_retry" and row["attempts"] == 1, row.get(
        "error_type"
    )
    assert row["error_type"] == expected.__name__
    assert first["runtime_owner"]["active_dataset"] is None
    assert first["runtime_owner"]["active_attempt_id"] is None
    assert not {"snapshot_id", "E_capacity_wait", "capacity_wait"} & row.keys()
    if failure is sqlite3.OperationalError:
        assert row["sqlite_error_code"] == sqlite3.SQLITE_FULL
    failed = journal / "attempts/private" / (row["attempt_id"] + ".json")
    raw = failed.read_bytes()
    fact = json.loads(raw)
    assert fact["finished_at_utc"] and fact["state"] == "waiting_retry"
    assert (
        fact["attempt_id"] == row["attempt_id"]
        and fact["error_type"] == expected.__name__
    )
    # Only the synthetic retry clock is advanced. Reenter through the real owner.
    data = json.loads(progress.read_bytes())
    data["datasets"]["private"]["retry_at_unix"] = 0
    progress.write_text(json.dumps(data))
    second = dataset_migration.migrate_catalog(repo, args, [private])
    done = second["datasets"]["private"]
    assert second["state"] == done["state"] == "verified", done.get("error_type")
    assert done["attempt_id"] != row["attempt_id"] and done["attempts"] == 2
    assert failed.read_bytes() == raw
    assert calls == [
        (row["attempt_id"], RangeHints),
        (
            done["attempt_id"],
            SealedPackHints if failure is RunBudgetExceeded else RangeHints,
        ),
    ]
    assert Path(done["recovery_receipt"]).is_file()
