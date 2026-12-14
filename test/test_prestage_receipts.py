"""Standalone Linux receipt checks, with synthetic sources and no ingest owner."""

import json
from hashlib import sha256
import os
import stat

import pytest
from stockagent.data_sync.artifact_maintenance import automatic_dataset_name

from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.prestage_receipts import check_paths, receipt_session


def _receipt(tmp_path, *, relative="markets/demo/train", overrides=None, label=None):
    observation = {
        "files": 1,
        "logical_bytes": 3,
        "newest_mtime_ns": 99,
        "portable_fingerprint_sha256": "2" * 64,
    } | (overrides or {})
    generation = sha256(
        json.dumps(
            {
                "root": relative,
                "files": observation["files"],
                "bytes": observation["logical_bytes"],
                "portable": observation["portable_fingerprint_sha256"],
                "newest_mtime_ns": observation["newest_mtime_ns"],
            },
            sort_keys=True,
        ).encode()
    ).hexdigest()
    dataset = label or automatic_dataset_name(relative)
    path = (
        tmp_path
        / "state"
        / "ingress-prestage-receipts"
        / f"{dataset}-{generation}.json"
    )
    root = (
        tmp_path
        / "stage"
        / generation
        / "ingress-staging"
        / "vastai1T"
        / dataset
        / "artifacts"
    )
    expected = {
        "schema_version": 1,
        "contract": "completed_training_e_prestage_v1",
        "state": "staged_not_cold_published",
        "dataset": dataset,
        "source_generation": generation,
        "relative_root": relative,
        "staged_artifact_root": str(root),
        "staged_source": str(root / relative),
        "source_observation": observation,
        "cold_published": False,
        "source_retired": False,
        "simulation_promotion": False,
    }
    row = {
        **expected,
        "content_sha256_proof": {
            "sha256": "3" * 64,
            "files": observation["files"],
            "logical_bytes": observation["logical_bytes"],
        },
        "recorded_at": "2026-12-13T02:54:00.123456789Z",
    }
    return path, expected, row


@pytest.fixture
def receipt(tmp_path):
    return _receipt(tmp_path)


@pytest.mark.parametrize(
    "field,value",
    [
        ("files", True),
        ("files", 0),
        ("logical_bytes", False),
        ("logical_bytes", -1),
        ("newest_mtime_ns", True),
        ("newest_mtime_ns", 0),
        ("portable_fingerprint_sha256", "X" * 64),
        ("unexpected", 1),
    ],
)
def test_invalid_even_when_caller_regenerates_key(tmp_path, field, value):
    path, expected, row = _receipt(tmp_path, overrides={field: value})
    with (
        pytest.raises(SnapshotError, match="binding"),
        receipt_session(path, expected) as (_, seal),
    ):
        seal(row)
    assert not path.parent.exists()


@pytest.mark.parametrize(
    "relative",
    [
        "markets",
        "markets/../x",
        "/markets/root",
        "markets//demo",
        "ablations/.hidden",
        "foreign/run",
    ],
)
def test_invalid_relative_root_even_if_all_claims_match(tmp_path, relative):
    path, expected, row = _receipt(tmp_path, relative=relative)
    with (
        pytest.raises(SnapshotError, match="binding"),
        receipt_session(path, expected) as (_, seal),
    ):
        seal(row)
    assert not path.parent.exists()


@pytest.mark.parametrize(
    "case", ["generation", "dataset", "source", "stage", "extension"]
)
def test_unbound_expected_rejected_before_mkdir(tmp_path, case):
    path, expected, row = _receipt(
        tmp_path, label="other" if case == "dataset" else None
    )
    if case == "generation":
        expected["source_observation"]["newest_mtime_ns"] += 1
    elif case == "source":
        expected["staged_source"] += "/different"
    elif case == "stage":
        expected["staged_artifact_root"] = expected["staged_artifact_root"].replace(
            expected["source_generation"], "a" * 64
        )
        expected["staged_source"] = (
            expected["staged_artifact_root"] + "/" + expected["relative_root"]
        )
    elif case == "extension":
        expected["unexpected"] = False
    with (
        pytest.raises(SnapshotError, match="binding"),
        receipt_session(path, expected) as (_, seal),
    ):
        seal(row | expected)
    assert not path.parent.exists()


@pytest.mark.parametrize("retry", [False, True])
def test_post_seal_inode_swap_refused_without_extra_sync(receipt, monkeypatch, retry):
    path, expected, row = receipt
    calls = []
    sync = os.fsync

    def count(fd):
        calls.append(fd)
        sync(fd)

    monkeypatch.setattr(os, "fsync", count)
    if retry:
        with receipt_session(path, expected) as (_, seal):
            seal(row)
    with (
        pytest.raises(SnapshotError, match="identity"),
        receipt_session(path, expected) as (old, seal),
    ):
        assert (old is not None) == retry
        seal(row)
        at_seal = len(calls)
        fresh = path.with_name("other")
        fresh.write_bytes(path.read_bytes())
        fresh.chmod(0o644)
        inode = fresh.stat().st_ino
        os.replace(fresh, path)
    assert len(calls) == at_seal
    assert path.stat().st_ino == inode and json.loads(path.read_bytes()) == row
    with receipt_session(path, expected) as (prior, seal):
        assert prior == row
        seal(prior)
        after_retry = len(calls)
    assert len(calls) == after_retry > at_seal and path.stat().st_ino == inode


def test_zero_bytes_and_unicode_keep_native_json_contract(tmp_path):
    path, expected, row = _receipt(
        tmp_path, relative="ablations/測試/x", overrides={"logical_bytes": 0}
    )
    with receipt_session(path, expected) as (_, seal):
        seal(row)
    assert json.loads(path.read_bytes()) == row


def test_round_trip_is_single_use_and_preserves_prior_inode(receipt):
    path, expected, row = receipt
    with receipt_session(path, expected) as (prior, seal):
        assert prior is None
        seal(row)
        with pytest.raises(SnapshotError, match="inactive"):
            seal(row)
    before = path.stat()
    assert stat.S_IMODE(before.st_mode) == 0o644
    with receipt_session(path, expected) as (prior, seal):
        assert prior == row
        seal(prior)
    assert path.stat().st_ino == before.st_ino
    with pytest.raises(SnapshotError, match="inactive"):
        seal(row)


def test_exception_no_receipt_and_cannot_reuse_after_fd_closure(receipt):
    path, expected, row = receipt
    with pytest.raises(TimeoutError), receipt_session(path, expected) as (_, seal):
        raise TimeoutError("endpoint changed")
    with pytest.raises(SnapshotError, match="inactive"):
        seal(row)
    with (
        pytest.raises(SnapshotError, match="unsealed"),
        receipt_session(path, expected),
    ):
        pass
    assert not path.exists()


@pytest.mark.parametrize(
    "field,value",
    [
        ("schema_version", True),
        ("source_generation", "4" * 64),
        ("cold_published", True),
        ("source_retired", True),
        ("simulation_promotion", True),
    ],
)
def test_reject_unbound_or_promoted_before_mkdir(receipt, field, value):
    path, expected, _ = receipt
    with (
        pytest.raises(SnapshotError, match="binding"),
        receipt_session(path, expected | {field: value}),
    ):
        pytest.fail("invalid admission")
    assert not path.parent.exists()


def test_same_bytes_new_inode_rejected_on_reuse(receipt):
    path, expected, row = receipt
    path.parent.parent.mkdir(mode=0o700)
    path.parent.mkdir(mode=0o700)
    raw = json.dumps(row, indent=2).encode()
    path.write_bytes(raw)
    path.chmod(0o600)
    with (
        pytest.raises(SnapshotError, match="replaced during transfer"),
        receipt_session(path, expected) as (prior, seal),
    ):
        assert prior == row
        other = path.with_name("new")
        other.write_bytes(raw)
        other.chmod(0o600)
        os.replace(other, path)
        seal(prior)
    assert path.read_bytes() == raw


def test_no_clobber_and_cannot_mutate_returned_proof(receipt):
    path, expected, row = receipt
    raw = json.dumps(row, indent=2).encode()
    with pytest.raises(FileExistsError), receipt_session(path, expected) as (_, seal):
        path.write_bytes(raw)
        path.chmod(0o600)
        seal(row)
    with (
        pytest.raises(SnapshotError, match="reuse"),
        receipt_session(path, expected) as (prior, seal),
    ):
        prior["content_sha256_proof"]["sha256"] = "5" * 64
        seal(prior)
    assert path.read_bytes() == raw


def test_duplicate_json_key_and_bad_content_shape_refused(receipt):
    path, expected, row = receipt
    with pytest.raises(SnapshotError), receipt_session(path, expected) as (_, seal):
        seal(
            row
            | {"content_sha256_proof": row["content_sha256_proof"] | {"files": True}}
        )
    assert not path.exists()
    path.write_text('{"schema_version":1,' + json.dumps(row)[1:])
    path.chmod(0o600)
    with pytest.raises(SnapshotError), receipt_session(path, expected):
        pytest.fail("accepted duplicate field")


def test_status_must_be_separate_from_control_and_receipt_paths(receipt, tmp_path):
    path, _, _ = receipt
    args = dict(
        stage_root=tmp_path / "stage",
        state_root=tmp_path / "state",
        protected_inputs=(tmp_path / "policy", tmp_path / "identity"),
    )
    for output in (
        path,
        path.parent / "new.json",
        tmp_path / "stage" / "nested" / "progress",
        *args["protected_inputs"],
    ):
        with pytest.raises(SnapshotError, match="ambiguous"):
            check_paths(output=output, **args)
    assert not list(tmp_path.iterdir())
