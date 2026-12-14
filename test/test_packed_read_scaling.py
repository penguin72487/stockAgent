"""Small isolated end-to-end checks for the synthetic scaling CLI."""

import json

import pytest

from scripts import benchmark_packed_read_scaling as bench


def test_abba_checks_raw_outputs_and_counts_real_passes(tmp_path):
    report = bench.benchmark(
        tmp_path, files=13, batches=3, members_per_batch=2, payload_bytes=321
    )
    assert report["limits"]["maximum_bytes"] == 6 * 321
    assert [t["mode"] for t in report["trials"]] == list("ABBA")
    assert len({t["result_sha256"] for t in report["trials"]}) == 1
    for trial in report["trials"]:
        expected = 4 if trial["mode"] == "A" else 1
        assert trial["inventory_scans"] == expected
        assert trial["inventory_rows"] == 13 * expected
        assert trial["object_hashes"] == 3
        assert trial["object_hash_bytes"] == report["limits"]["maximum_object_bytes"]
        # Single-scan still acquires a fresh shared lease for every batch.
        assert trial["shared_count"] == 4
        assert (
            0 < trial["shared_max_ns"] <= trial["shared_total_ns"] <= trial["wall_ns"]
        )
    assert report["median_B_minus_A"]["inventory_rows"] == -39
    assert str(tmp_path) not in json.dumps(report)
    assert not list(tmp_path.iterdir())


def test_separate_publications_have_comparable_inputs(tmp_path):
    a, b = (bench.benchmark(tmp_path, order=m, files=8, batches=2) for m in "AB")
    for key in ("inventory_sha256", "objects_sha256", "limits"):
        assert a[key] == b[key]
    assert a["trials"][0]["result_sha256"] == b["trials"][0]["result_sha256"]


@pytest.mark.parametrize(
    "options",
    [
        {"files": 0},
        {"files": 131073, "batches": 32},
        {"batches": 257, "files": 2048},
        {"members_per_batch": 17},
        {"members_per_batch": True},
        {"payload_bytes": 0},
        {"files": 4100, "batches": 4, "members_per_batch": 1025},
        {"payload_bytes": 4 * 1024**2, "members_per_batch": 5},
        {"order": "AX"},
    ],
)
def test_fixture_limits_precede_publication(tmp_path, options):
    with pytest.raises(ValueError, match="fixture limits"):
        bench.benchmark(tmp_path, **options)
    assert not list(tmp_path.iterdir())


def test_same_length_corruption_rejected_and_cleaned_up(tmp_path, monkeypatch):
    original = bench.read_packed_batches

    def corrupt(*args, **kwargs):
        files = original(*args, **kwargs)
        name = next(iter(files))
        data = files[name]
        files[name] = bytes([data[0] ^ 1]) + data[1:]
        return files

    monkeypatch.setattr(bench, "_trial", bench._measure)
    monkeypatch.setattr(bench, "read_packed_batches", corrupt)
    with pytest.raises(ValueError, match="original bytes"):
        bench.benchmark(tmp_path, order="A", files=6, batches=2)
    assert not list(tmp_path.iterdir())
