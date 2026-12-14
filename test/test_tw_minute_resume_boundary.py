"""Synthetic v4 to v5 publication, prefix and concurrent replacement regressions."""

import pytest
import polars as pl
import test_tw_minute_developing_resume as f
from test_tw_minute_developing_resume import run_upgrade as run_upgrade


def observed(code):
    pytest.fail("observed:" + code)


def stopped(run, **kwargs):
    try:
        run("out", **kwargs)
    except (ValueError, RuntimeError, OSError):
        return True
    return False


def ready(out):
    m = f._read(out / "manifest.json")
    assert m["research_ready"] is True and m["status"] == "research_ready"
    return m


def test_control_identical_prefix(run_upgrade):
    out = run_upgrade("out", maximum=1)
    prefix = f._snapshot(f._partition(out, 0))
    run_upgrade("out", resume=True)
    ready(out)
    assert f._snapshot(f._partition(out, 0)) == prefix
    f._compare(out, run_upgrade("fresh"))


def test_control_damaged_prefix(run_upgrade):
    out = run_upgrade("out", maximum=1)
    (f._partition(out, 0) / "data.parquet").write_bytes(b"bad")
    before = f._snapshot(out)
    assert stopped(run_upgrade, resume=True) and f._snapshot(out) == before


@pytest.mark.parametrize("kind", ["unidentified", "foreign_v4", "suffix_after_prefix"])
def test_unknown_ownership(tmp_path, run_upgrade, kind):
    out = tmp_path / "out"
    i = 0
    if kind == "suffix_after_prefix":
        run_upgrade("out", maximum=1)
        i = 1
    dest = f._partition(out, i)
    dest.mkdir(parents=True)
    if kind == "foreign_v4":
        source = f._partition(tmp_path / "v4", i)
        for name in ("data.parquet", "summary.json"):
            (dest / name).write_bytes((source / name).read_bytes())
    else:
        (dest / "data.parquet").write_bytes(b"not-this-writer")
    before = f._snapshot(dest)
    stopped(run_upgrade, resume=True, maximum=i + 1)
    if f._snapshot(dest) != before:
        observed("overwrote_unowned_files")


@pytest.mark.parametrize(
    "field,value",
    [
        ("research_ready", "false"),
        ("status", "research_subset"),
        ("partition_status", "failed"),
    ],
)
def test_nonready_v4(tmp_path, run_upgrade, field, value):
    src = tmp_path / "v4"
    path = src / "manifest.json"
    m = f._read(path)
    if field == "partition_status":
        m["partitions"][0]["status"] = value
        f._save(src, m["partitions"])
    else:
        m[field] = value
        f._write(path, m)
    if stopped(run_upgrade):
        return
    out = tmp_path / "out"
    if f._read(out / "manifest.json")["research_ready"] is True:
        assert len(f.load_minute_dataset_index(out).partitions) == 4
        observed("source_inconsistent_but_reader_accepts")


def test_unusable_subset_status(tmp_path, run_upgrade):
    path = tmp_path / "v4" / "manifest.json"
    m = f._read(path)
    m.update(status="research_subset", research_ready=False)
    f._write(path, m)
    if stopped(run_upgrade):
        return
    m = f._read(tmp_path / "out" / "manifest.json")
    if m["status"] == "research_ready" and m["research_ready"] is False:
        observed("ready_status_but_flag_false")


def test_cross_day_stale_close(tmp_path, run_upgrade):
    root = tmp_path / "v4"
    payload = f._partition(root, 0) / "data.parquet"
    # Drop the closing minute for one symbol, keep source-computed exit flags.
    raw = pl.read_parquet(payload).filter(
        ~((pl.col("symbol") == "2330") & (pl.col("minutes_from_open") == 270))
    )
    symbol = raw.filter(pl.col("symbol") == "2330")
    assert symbol["minutes_from_open"].max() == 7 and symbol["session_exit_valid"].all()
    raw.write_parquet(payload)
    parts = f._read(root / "manifest.json")["partitions"]
    parts[0].update(rows=raw.height, output_sha256=f._sha(payload))
    f._save(root, parts)
    if stopped(run_upgrade):
        return
    out = tmp_path / "out"
    ready(out)
    assert len(f.load_minute_dataset_index(out).partitions) == 4
    parts[0] = f._source_day(root, 0, incomplete=True)
    f._save(root, parts)
    corrected = run_upgrade("reference")
    good = pl.read_parquet(f._partition(corrected, 1) / "data.parquet")
    bad = pl.read_parquet(f._partition(out, 1) / "data.parquet")
    assert good.filter(pl.col("symbol") == "0050").equals(
        bad.filter(pl.col("symbol") == "0050")
    )

    def features(df):
        return df.filter((pl.col("symbol") == "2330") & pl.col("feature_valid")).select(
            f.upgrade.MINUTE_DEVELOPING_CANDLE_FEATURE_COLUMNS
        )

    assert features(good).height == features(bad).height > 0
    if not features(good).equals(features(bad)):
        observed("dropped_close_changes_next_day_features")


def test_stale_summary_statistics(tmp_path, run_upgrade):
    root = f._interrupted(tmp_path, run_upgrade)
    root.rename(tmp_path / "out")
    path = f._partition(tmp_path / "out", 1) / "summary.json"
    row = f._read(path)
    row.pop("feature_sums")
    row.pop("partition_summary_sha256")
    row["partition_summary_sha256"] = f.upgrade._input_sha256(row)
    f._write(path, row)
    if stopped(run_upgrade, resume=True):
        return
    ready(tmp_path / "out")
    try:
        f.load_minute_dataset_index(tmp_path / "out")
    except RuntimeError as exc:
        assert "normalization statistics" in str(exc)
        observed("unreadable_rehashed_partition_declared_ready")


def test_v4_payload_with_rehashed_v5_receipt(tmp_path, run_upgrade):
    root = f._interrupted(tmp_path, run_upgrade)
    out = tmp_path / "out"
    root.rename(out)
    day = f._partition(out, 2)
    path = day / "summary.json"
    payload = day / "data.parquet"
    payload.write_bytes(
        (f._partition(tmp_path / "v4", 2) / "data.parquet").read_bytes()
    )
    row = f._read(path)
    row["output_sha256"] = f._sha(payload)
    row.pop("partition_summary_sha256")
    row["partition_summary_sha256"] = f.upgrade._input_sha256(row)
    f._write(path, row)
    if stopped(run_upgrade, resume=True):
        return
    ready(out)
    index = f.load_minute_dataset_index(out)
    normalizer = index.fit_normalizer([0, 1])
    try:
        index.load_day(2, normalizer=normalizer)
    except pl.exceptions.ColumnNotFoundError as exc:
        assert any(
            k in str(exc) for k in f.upgrade.MINUTE_DEVELOPING_CANDLE_FEATURE_COLUMNS
        )
        observed("v4_payload_passes_index_missing_v5_features")


@pytest.mark.parametrize("file", ["data.parquet", "summary.json"])
@pytest.mark.parametrize("published", [False, True], ids=["unpublished", "published"])
def test_replaced_after_reuse(tmp_path, run_upgrade, monkeypatch, file, published):
    out = tmp_path / "out"
    if published:
        run_upgrade("out")
    else:
        root = f._interrupted(tmp_path, run_upgrade)
        root.rename(out)
    target = f._partition(out, 0) / file
    old = f.upgrade._reusable_partition
    hit = []

    def swap(*args, **kwargs):
        result = old(*args, **kwargs)
        if result and not hit:
            other = out / "temporary.synthetic"
            other.write_bytes(b"changed_after_hashing")
            other.replace(target)
            hit.append(1)
        return result

    monkeypatch.setattr(f.upgrade, "_reusable_partition", swap)
    failed = stopped(run_upgrade, resume=True)
    assert hit
    if not failed:
        receipt = ready(out)["partitions"][0]
        if file == "data.parquet":
            assert receipt["output_sha256"] != f._sha(target)
        else:
            assert target.read_bytes() == b"changed_after_hashing"
        observed("new_generation_accepted_after_reuse")


def test_root_replaced_after_lock(tmp_path, run_upgrade, monkeypatch):
    out = tmp_path / "out"
    foreign = tmp_path / "foreign"
    target = f._partition(foreign, 0)
    target.mkdir(parents=True)
    (target / "data.parquet").write_bytes(b"unrelated")
    original = f._snapshot(target)
    old = f.upgrade._validated_bars
    hit = []

    def swap(*args, **kwargs):
        result = old(*args, **kwargs)
        if not hit:
            out.rename(tmp_path / "locked")
            foreign.rename(out)
            hit.append(1)
        return result

    monkeypatch.setattr(f.upgrade, "_validated_bars", swap)
    stopped(run_upgrade, maximum=1)
    assert hit and (tmp_path / "locked").exists()
    if f._snapshot(f._partition(out, 0)) != original:
        observed("foreign_root_modified_while_old_inode_locked")


def test_new_manifest_before_commit(tmp_path, run_upgrade, monkeypatch):
    out = tmp_path / "out"
    doc = out / "manifest.json"
    old = f.upgrade._advance_completed_symbol_sessions
    hit = []
    marker = b'{"different_writer":true}'

    def swap(*args, **kwargs):
        result = old(*args, **kwargs)
        assert not doc.exists()
        doc.write_bytes(marker)
        hit.append(1)
        return result

    monkeypatch.setattr(f.upgrade, "_advance_completed_symbol_sessions", swap)
    stopped(run_upgrade, maximum=1)
    assert hit
    if doc.read_bytes() != marker:
        observed("unobserved_manifest_replaced")
