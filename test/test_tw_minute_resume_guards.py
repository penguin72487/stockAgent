"""Extra safety cases for the minute upgrade, using the small builder fixture."""

from datetime import date
import errno

import polars as pl
import pytest

import test_tw_minute_developing_resume as case
from test_tw_minute_developing_resume import run_upgrade as run_upgrade


@pytest.mark.parametrize(
    "field", ["flag", "status", "partition", "stale_close", "subset"]
)
def test_source_state_and_per_symbol_close(tmp_path, run_upgrade, field):
    root = tmp_path / "v4"
    m = case._read(root / "manifest.json")
    if field == "stale_close":
        path = case._partition(root, 0) / "data.parquet"
        frame = pl.read_parquet(path).filter(
            ~((pl.col("symbol") == "2330") & (pl.col("minutes_from_open") == 270))
        )
        frame.write_parquet(path)
        m["partitions"][0].update(rows=frame.height, output_sha256=case._sha(path))
    elif field == "partition":
        m["partitions"][0]["status"] = "failed"
    elif field == "flag":
        m["research_ready"] = "false"
    else:
        m["status"] = "research_subset"
    if field == "subset":
        m["research_ready"] = False
    case._save(root, m["partitions"])
    case._write(root / "manifest.json", m)
    if field == "subset":
        out = run_upgrade("out")
        doc = case._read(out / "manifest.json")
        assert doc["status"] == "research_subset" and doc["research_ready"] is False
        run_upgrade("out", resume=True)
    else:
        with pytest.raises(RuntimeError):
            run_upgrade("out")
        assert not (tmp_path / "out" / "manifest.json").exists()


@pytest.mark.parametrize("kind", ["foreign", "stats", "schema", "linked"])
def test_preserve_untrusted_partition(tmp_path, run_upgrade, kind):
    out = case._interrupted(tmp_path, run_upgrade)
    day = case._partition(out, 0)
    summary = day / "summary.json"
    data = day / "data.parquet"
    row = case._read(summary)
    if kind == "foreign":
        summary.unlink()
    elif kind == "linked":
        (tmp_path / "alias").hardlink_to(data)
    else:
        if kind == "stats":
            row.pop("feature_sums")
        else:
            data.write_bytes(
                (case._partition(tmp_path / "v4", 0) / "data.parquet").read_bytes()
            )
            row["output_sha256"] = case._sha(data)
        row.pop("partition_summary_sha256")
        row["partition_summary_sha256"] = case.upgrade._input_sha256(row)
        case._write(summary, row)
    before = case._snapshot(out)
    with pytest.raises(RuntimeError):
        run_upgrade("working", resume=True)
    assert case._snapshot(out) == before


def test_seed_date_is_part_of_history_and_old_pair_survives(tmp_path, run_upgrade):
    out = case._interrupted(tmp_path, run_upgrade)
    original = case._partition(out, 0)
    before = case._snapshot(original)
    prior = case._read(original / "summary.json")
    for path in (tmp_path / "seed").glob("*.parquet"):
        pl.read_parquet(path).with_columns(
            pl.lit(date(2023, 1, 6)).alias("date")
        ).write_parquet(path)
    run_upgrade("working", resume=True)
    after = case._read(original / "summary.json")
    assert after["output_sha256"] == prior["output_sha256"]
    assert after["previous_sessions_sha256"] != prior["previous_sessions_sha256"]
    assert any(case._snapshot(p) == before for p in out.glob(".minute-v5-*"))
    case._compare(out, run_upgrade("fresh"))


def test_reuse_remembers_verified_inode(tmp_path, run_upgrade, monkeypatch):
    out = case._interrupted(tmp_path, run_upgrade)
    old = case.upgrade._reusable_partition

    def swap(*args, **kwargs):
        row = old(*args, **kwargs)
        path = case._partition(out, 0) / "data.parquet"
        replacement = tmp_path / "replacement"
        replacement.write_bytes(path.read_bytes())
        replacement.replace(path)
        return row

    monkeypatch.setattr(case.upgrade, "_reusable_partition", swap)
    with pytest.raises(RuntimeError):
        run_upgrade("working", resume=True)
    assert not (out / "manifest.json").exists()


@pytest.mark.parametrize("target", ["root", "manifest", "staged"])
def test_commit_does_not_replace_successor(tmp_path, run_upgrade, monkeypatch, target):
    out = tmp_path / "out"
    old = case.upgrade._publish

    def swap(stage, path, *args, **kwargs):
        if path.name == "manifest.json":
            if target == "root":
                out.rename(tmp_path / "old")
                out.mkdir()
            if target == "staged":
                stage.write_bytes(b"changed")
            else:
                (out / path.name).write_bytes(b"successor")
        return old(stage, path, *args, **kwargs)

    monkeypatch.setattr(case.upgrade, "_publish", swap)
    with pytest.raises((RuntimeError, OSError)):
        run_upgrade("out", maximum=1)
    if target == "staged":
        assert not (out / "manifest.json").exists()
    else:
        assert (out / "manifest.json").read_bytes() == b"successor"


def test_no_exchange_no_fallback(tmp_path, run_upgrade, monkeypatch):
    out = run_upgrade("out", maximum=1)
    old = (out / "manifest.json").read_bytes()
    first = case._snapshot(case._partition(out, 0))

    def unsupported(*args):
        raise OSError(errno.EOPNOTSUPP, "synthetic filesystem")

    with monkeypatch.context() as patch:
        patch.setattr(case.upgrade, "_exchange", unsupported)
        with pytest.raises(OSError) as error:
            run_upgrade("out", resume=True)
    assert error.value.errno == errno.EOPNOTSUPP
    assert (out / "manifest.json").read_bytes() == old
    assert case._snapshot(case._partition(out, 0)) == first
    run_upgrade("out", resume=True)
    case._compare(out, run_upgrade("fresh"))


def test_interrupted_staging_is_ignored_and_preserved(
    tmp_path, run_upgrade, monkeypatch
):
    out = tmp_path / "out"

    def interrupt(*args):
        raise InterruptedError("after staged parquet")

    with monkeypatch.context() as patch:
        patch.setattr(case.upgrade, "_stage_json", interrupt)
        with pytest.raises(InterruptedError):
            run_upgrade("out")
    (scratch,) = out.glob(".minute-v5-*")
    before = case._snapshot(scratch)
    assert before and not (out / "manifest.json").exists()
    run_upgrade("out", resume=True)
    assert case._snapshot(scratch) == before
    case._compare(out, run_upgrade("fresh"))
