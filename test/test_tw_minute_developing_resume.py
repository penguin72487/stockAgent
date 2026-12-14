"""Exercise the v4-to-v5 minute upgrade through its actual command-line entrypoint."""

from __future__ import annotations

import hashlib
import json
import shutil
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest

from scripts import build_shioaji_tw_minute_dataset as builder
from scripts import upgrade_tw_minute_developing_candles as upgrade
from stockagent.data.tw_minute import load_minute_dataset_index

DATES = ("2023-01-10", "2023-01-11", "2023-01-12", "2023-01-13")
SYMBOLS = ("0050", "2330")


def _read(path):
    return json.loads(path.read_bytes())


def _write(path, payload):
    path.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")


def _sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _partition(root, i):
    return root / f"trade_date={DATES[i]}"


def _seed(root, offset=0):
    root.mkdir(exist_ok=True)
    for j, symbol in enumerate(SYMBOLS):
        price = 100.0 + j * 20 + (offset if symbol == "2330" else 0)
        pl.DataFrame(
            {
                "date": [date(2023, 1, 9)],
                "open": [price],
                "max": [price + 1],
                "min": [price - 1],
                "close": [price + 0.5],
                "Trading_Volume": [40000.0],
            }
        ).write_parquet(root / f"{symbol}_features.parquet")


def _source_day(root, i, *, offset=0, incomplete=False):
    start = datetime.fromisoformat(DATES[i] + "T09:00")
    rows = []
    for j, symbol in enumerate(SYMBOLS):
        for bar in (1, 2, 3, 4, 5, 6, 7, 270):
            if incomplete and symbol == "2330" and bar == 270:
                continue
            price = (
                100.0
                + j * 20
                + i * 2
                + (bar % 3) * 0.5
                + (offset if symbol == "2330" else 0)
            )
            rows.append(
                dict(
                    symbol=symbol,
                    date=start.date(),
                    ts=start + timedelta(minutes=bar),
                    Open=price,
                    High=price + 1,
                    Low=price - 1,
                    Close=price + 0.5,
                    Volume=5000,
                    Amount=price * 5000,
                    market="TSE",
                    contract_unit=1000,
                )
            )
    frame = builder.build_research_frame(pl.DataFrame(rows).lazy()).collect()
    valid = frame.filter(pl.col("feature_valid"))
    assert valid.height > 0
    folder = _partition(root, i)
    folder.mkdir(exist_ok=True, parents=True)
    p = folder / "data.parquet"
    frame.write_parquet(p)
    cols = {key: valid[key].cast(pl.Float64) for key in builder.MODEL_FEATURE_COLUMNS}
    return dict(
        trade_date=DATES[i],
        schema_version=4,
        source="shioaji_kbars_1m",
        status="ok",
        rows=frame.height,
        symbols=2,
        bars=8,
        input_chunk_start=DATES[i],
        input_chunk_end=DATES[i],
        output=str(p.relative_to(root)),
        output_sha256=_sha(p),
        model_feature_columns=list(builder.MODEL_FEATURE_COLUMNS),
        feature_statistics_contract=builder.FEATURE_STATISTICS_CONTRACT,
        feature_valid_rows=valid.height,
        label_valid_rows=frame["label_valid_1m"].sum(),
        feature_counts={k: v.count() for k, v in cols.items()},
        feature_sums={k: v.sum() for k, v in cols.items()},
        feature_sum_squares={k: (v * v).sum() for k, v in cols.items()},
    )


def _save(root, partitions):
    for i, row in enumerate(partitions):
        _write(_partition(root, i) / "summary.json", row)
    _write(
        root / "manifest.json",
        dict(
            schema_version=4,
            source="shioaji_kbars_1m",
            status="research_ready",
            research_ready=True,
            dates=DATES,
            symbols=SYMBOLS,
            decision_clock="completed_right_labelled_1m_bar",
            execution_clock="next_1m_bar_open_proxy",
            model_feature_columns=builder.MODEL_FEATURE_COLUMNS,
            feature_statistics_contract=builder.FEATURE_STATISTICS_CONTRACT,
            partitions=partitions,
        ),
    )


@pytest.fixture
def run_upgrade(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    _seed(tmp_path / "seed")
    src = tmp_path / "v4"
    _save(src, [_source_day(src, i) for i in range(4)])

    def run(name, *, resume=False, maximum=None):
        out = tmp_path / name
        args = [
            "upgrade_tw_minute_developing_candles.py",
            "--source-root",
            str(src),
            "--output-root",
            str(out),
            "--daily-stock-root",
            str(tmp_path / "seed"),
            "--seed-workers",
            "1",
        ]
        if maximum is not None:
            args.extend(["--max-dates", str(maximum)])
        if resume:
            args.append("--resume")
        monkeypatch.setattr(sys, "argv", args)
        upgrade.main()
        return out

    return run


def _snapshot(root):
    return {
        p.relative_to(root): (p.stat().st_ino, p.stat().st_mtime_ns, _sha(p))
        for p in root.rglob("*")
        if p.is_file()
    }


def _interrupted(tmp_path, run_upgrade):
    completed = run_upgrade("completed")
    work = tmp_path / "working"
    for i in range(4):
        shutil.copytree(_partition(completed, i), _partition(work, i))
    assert not (work / "manifest.json").exists()
    return work


def _compare(actual, fresh):
    left, right = (_read(p / "manifest.json") for p in (actual, fresh))
    for doc in (left, right):
        doc.pop("written_at_utc", None)
    assert left == right
    for i, row in enumerate(left["partitions"]):
        a, b = (_partition(root, i) for root in (actual, fresh))
        assert row == _read(a / "summary.json") == _read(b / "summary.json")
        assert (
            row["output_sha256"] == _sha(a / "data.parquet") == _sha(b / "data.parquet")
        )
        assert pl.read_parquet(a / "data.parquet").equals(
            pl.read_parquet(b / "data.parquet")
        )


def test_fresh_upgrade_links_source_partitions(tmp_path, run_upgrade):
    out = run_upgrade("out")
    doc = _read(out / "manifest.json")
    assert doc["source_manifest_sha256"] == _sha(tmp_path / "v4" / "manifest.json")
    assert doc["schema_version"] == 5 and doc["research_ready"] is True
    assert [r["trade_date"] for r in doc["partitions"]] == list(DATES)
    for i, row in enumerate(doc["partitions"]):
        assert row["source_schema_version"] == 4
        assert row["source_output_sha256"] == _sha(
            _partition(tmp_path / "v4", i) / "data.parquet"
        )
        assert row["output_sha256"] == _sha(_partition(out, i) / "data.parquet")
        assert row["feature_valid_rows"] > 0


@pytest.mark.parametrize("interrupted", [True, False], ids=["unpublished", "complete"])
def test_identical_resume_does_not_rewrite(tmp_path, run_upgrade, interrupted):
    out = _interrupted(tmp_path, run_upgrade) if interrupted else run_upgrade("working")
    before = _snapshot(out)
    run_upgrade("working", resume=True)
    after = _snapshot(out)
    if interrupted:
        after.pop(Path("manifest.json"))
        _compare(out, tmp_path / "completed")
    assert before == after


def test_source_is_selected_under_input_root_not_working_directory(
    tmp_path, run_upgrade
):
    original = run_upgrade("clean")
    _source_day(tmp_path, 0, offset=2)
    _compare(run_upgrade("with-shadow"), original)


@pytest.mark.parametrize(
    "skip", [False, True], ids=["next-day", "one-symbol-missing-close"]
)
def test_changed_day_reaches_next_valid_session_only(tmp_path, run_upgrade, skip):
    src = tmp_path / "v4"
    parts = _read(src / "manifest.json")["partitions"]
    if skip:
        parts[1] = _source_day(src, 1, incomplete=True)
        _save(src, parts)
    work = _interrupted(tmp_path, run_upgrade)
    old = [_snapshot(_partition(work, i)) for i in range(4)]
    parts[0] = _source_day(src, 0, offset=2)
    _save(src, parts)
    run_upgrade("working", resume=True)
    last = 2 if skip else 1
    for i in range(4):
        folder = _partition(work, i)
        if i > last:
            assert _snapshot(folder) == old[i]
            continue
        assert _sha(folder / "data.parquet") != old[i][Path("data.parquet")][-1]
        before = pl.read_parquet(_partition(tmp_path / "completed", i) / "data.parquet")
        after = pl.read_parquet(folder / "data.parquet")
        assert before.filter(pl.col("symbol") == "0050").equals(
            after.filter(pl.col("symbol") == "0050")
        )
        assert not before.filter(pl.col("symbol") == "2330").equals(
            after.filter(pl.col("symbol") == "2330")
        )
    _compare(work, run_upgrade("fresh"))


def test_subset_extends_without_rewriting_existing_days(run_upgrade):
    out = run_upgrade("out", maximum=2)
    first = _read(out / "manifest.json")
    assert first["status"] == "research_subset" and first["research_ready"] is False
    assert first["dates"] == list(DATES[:2])
    prefix = [_snapshot(_partition(out, i)) for i in range(2)]
    run_upgrade("out", resume=True)
    assert prefix == [_snapshot(_partition(out, i)) for i in range(2)]
    _compare(out, run_upgrade("fresh"))


@pytest.mark.parametrize("damage", ["symbols", "seed-date", "summary", "truncated"])
def test_damaged_subset_is_preserved_before_extension(run_upgrade, damage):
    root = run_upgrade("out", maximum=2)
    manifest = root / "manifest.json"
    if damage == "symbols":
        doc = _read(manifest)
        doc["symbols"] = doc["symbols"][:1]
        _write(manifest, doc)
    elif damage == "seed-date":
        doc = _read(manifest)
        doc["developing_candle_seed_date"] = "2023-01-06"
        _write(manifest, doc)
    elif damage == "summary":
        path = _partition(root, 1) / "summary.json"
        row = _read(path)
        row["feature_valid_rows"] = 0
        _write(path, row)
    else:
        payload = _partition(root, 1) / "data.parquet"
        payload.write_bytes(payload.read_bytes()[:-16])
    before = _snapshot(root)
    with pytest.raises((RuntimeError, ValueError)):
        run_upgrade("out", resume=True)
    assert _snapshot(root) == before


@pytest.mark.parametrize(
    "defect", ["subminute", "outside-session", "duplicate", "wrong-offset"]
)
def test_reject_rehashed_minute_key_defects(tmp_path, run_upgrade, defect):
    src = tmp_path / "v4"
    payload = _partition(src, 0) / "data.parquet"
    frame = pl.read_parquet(payload)
    if defect == "subminute":
        changed = frame.with_columns(pl.col("ts") + pl.duration(seconds=1))
    elif defect == "outside-session":
        changed = frame.with_columns(
            pl.col("ts") - pl.duration(minutes=1), pl.col("minutes_from_open") - 1
        )
    elif defect == "duplicate":
        changed = frame.with_columns(
            pl.when((pl.col("symbol") == "2330") & (pl.col("minutes_from_open") == 2))
            .then(pl.lit("0050"))
            .otherwise(pl.col("symbol"))
            .alias("symbol")
        )
    else:
        changed = frame.with_columns(
            pl.when(pl.col("minutes_from_open") == 2)
            .then(12)
            .otherwise(pl.col("minutes_from_open"))
            .cast(pl.Int16)
            .alias("minutes_from_open")
        )
    changed.write_parquet(payload)
    rows = _read(src / "manifest.json")["partitions"]
    rows[0]["output_sha256"] = _sha(payload)
    _save(src, rows)
    with pytest.raises((RuntimeError, ValueError)):
        run_upgrade("out")
    assert not (tmp_path / "out" / "manifest.json").exists()


def test_same_date_changed_seed_rebuilds_first_day(tmp_path, run_upgrade):
    work = _interrupted(tmp_path, run_upgrade)
    old = [_snapshot(_partition(work, i)) for i in range(4)]
    _seed(tmp_path / "seed", 2)
    run_upgrade("working", resume=True)
    assert (
        _sha(_partition(work, 0) / "data.parquet") != old[0][Path("data.parquet")][-1]
    )
    for i in (1, 2, 3):
        assert _snapshot(_partition(work, i)) == old[i]
    _compare(work, run_upgrade("fresh"))


def test_same_payload_new_source_metadata(tmp_path, run_upgrade):
    src = tmp_path / "v4"
    work = _interrupted(tmp_path, run_upgrade)
    parts = _read(src / "manifest.json")["partitions"]
    parts[1].update(
        input_chunk_start=DATES[0],
        source_schema_version=3,
        source_output_sha256="a" * 64,
    )
    _save(src, parts)
    run_upgrade("working", resume=True)
    updated = _read(_partition(work, 1) / "summary.json")
    assert updated["input_chunk_start"] == DATES[0]
    assert updated["source_output_sha256"] == parts[1]["output_sha256"]
    assert updated["source_schema_version"] == 4
    _compare(work, run_upgrade("fresh"))


@pytest.mark.parametrize("resume", [False, True], ids=["fresh", "interrupted"])
def test_source_digest_must_match_payload(tmp_path, run_upgrade, resume):
    root = tmp_path / "working"
    if resume:
        _interrupted(tmp_path, run_upgrade)
    old = _snapshot(root)
    _source_day(tmp_path / "v4", 0, offset=2)
    with pytest.raises((RuntimeError, ValueError)):
        run_upgrade("working", resume=resume)
    assert _snapshot(root) == old


@pytest.mark.parametrize(
    "bad",
    [
        "reversed",
        "shuffled",
        "duplicate",
        "noncanonical",
        "wrong-date",
        "wrong-bar-day",
        "outside",
    ],
)
def test_reject_ambiguous_calendar_or_payload(tmp_path, run_upgrade, bad):
    src = tmp_path / "v4"
    manifest = src / "manifest.json"
    obj = _read(manifest)
    parts = obj["partitions"]
    if bad == "reversed":
        obj["dates"].reverse()
        parts.reverse()
    elif bad == "shuffled":
        parts[0], parts[1] = parts[1], parts[0]
    elif bad == "duplicate":
        obj["dates"][1] = DATES[0]
        parts[1] = parts[0]
    elif bad == "noncanonical":
        obj["dates"][0] = parts[0]["trade_date"] = DATES[0].replace("-", "")
    elif bad == "wrong-date":
        parts[0]["trade_date"] = DATES[1]
    elif bad == "wrong-bar-day":
        p = _partition(src, 0) / "data.parquet"
        table = pl.read_parquet(p).with_columns(pl.col("ts") + pl.duration(days=1))
        table.write_parquet(p)
        parts[0]["output_sha256"] = _sha(p)
    else:
        target = tmp_path / "foreign.parquet"
        (_partition(src, 0) / "data.parquet").rename(target)
        parts[0]["output"] = "../foreign.parquet"
    _write(manifest, obj)
    with pytest.raises((RuntimeError, ValueError, FileNotFoundError)):
        run_upgrade("out")
    assert not (tmp_path / "out" / "manifest.json").exists()


@pytest.mark.parametrize("change", ["input", "seed", "legacy"])
def test_completed_destination_is_preserved(tmp_path, run_upgrade, change):
    src = tmp_path / "v4"
    root = run_upgrade("out")
    if change == "input":
        parts = _read(src / "manifest.json")["partitions"]
        parts[0] = _source_day(src, 0, offset=2)
        _save(src, parts)
    elif change == "seed":
        _seed(tmp_path / "seed", 2)
    else:
        # Recreate the legacy published shape without naming any new lineage keys.
        source = _read(src / "manifest.json")
        doc = _read(root / "manifest.json")
        keys = set(source) | {
            "source_manifest_sha256",
            "source_schema_version",
            "written_at_utc",
            "developing_candle_seed_date",
            "developing_candle_contract",
            "minute_microstructure_feature_columns",
            "developing_candle_feature_columns",
        }
        doc = {k: v for k, v in doc.items() if k in keys}
        for i, row in enumerate(doc["partitions"]):
            legacy_keys = set(source["partitions"][i]) | {
                "source_schema_version",
                "source_output_sha256",
                "developing_candle_contract",
            }
            doc["partitions"][i] = {k: v for k, v in row.items() if k in legacy_keys}
            _write(_partition(root, i) / "summary.json", doc["partitions"][i])
        _write(root / "manifest.json", doc)
    before = _snapshot(root)
    with pytest.raises((RuntimeError, ValueError)):
        run_upgrade("out", resume=True)
    assert before == _snapshot(root)
    fresh = run_upgrade("fresh")
    assert _read(fresh / "manifest.json")["research_ready"] is True
    assert before == _snapshot(root)


def test_upgraded_bars_reach_the_minute_reader(run_upgrade):
    index = load_minute_dataset_index(run_upgrade("out"))
    assert tuple(index.partitions) == DATES
    assert index.symbols == SYMBOLS
    panel = index.load_day(2, normalizer=index.fit_normalizer([0, 1]))
    row = index.partitions[DATES[2]]
    assert str(panel.trade_date) == DATES[2]
    assert panel.feature_mask.sum() == row["feature_valid_rows"] > 0
    assert panel.execution_mask.sum() == row["label_valid_rows"] > 0
    # The 09:01 decisions map to 09:02 opens. No next bar follows 09:07.
    assert panel.execution_open[0].tolist() == [105.0, 125.0]
    assert not panel.execution_mask[6:].any()
    assert panel.session_exit_mask.all()
    assert panel.session_close.tolist() == [104.5, 124.5]


@pytest.mark.parametrize("redirect", ["root", "partition"])
def test_redirect_cannot_change_unrelated_files(tmp_path, run_upgrade, redirect):
    other = tmp_path / "other"
    day = _partition(other, 0)
    day.mkdir(parents=True)
    (day / "data.parquet").write_bytes(b"SYNTHETIC_ORIGINAL")
    out = tmp_path / "out"
    if redirect == "root":
        out.symlink_to(other, target_is_directory=True)
    else:
        out.mkdir()
        _partition(out, 0).symlink_to(day, target_is_directory=True)
    before = _snapshot(other)
    with pytest.raises((RuntimeError, ValueError)):
        run_upgrade("out", resume=True, maximum=1)
    assert before == _snapshot(other), "unrelated file changed"


@pytest.mark.parametrize("field", ["decision_clock", "execution_clock", "source"])
def test_reject_incompatible_source_or_clock(tmp_path, run_upgrade, field):
    path = tmp_path / "v4" / "manifest.json"
    doc = _read(path)
    doc[field] = "incompatible"
    _write(path, doc)
    with pytest.raises((RuntimeError, ValueError)):
        run_upgrade("out")
    assert not (tmp_path / "out" / "manifest.json").exists()


@pytest.mark.parametrize("case", ["tz-utc", "short", "undeclared-symbol", "nanosecond"])
def test_rehashed_inputs(tmp_path, run_upgrade, case):
    src = tmp_path / "v4"
    path = _partition(src, 0) / "data.parquet"
    df = pl.read_parquet(path)
    if case == "tz-utc":
        changed = df.with_columns(pl.col("ts").dt.replace_time_zone("UTC"))
    elif case == "short":
        changed = df.head(df.height - 1)
    elif case == "undeclared-symbol":
        changed = df.with_columns(pl.col("symbol").replace({"2330": "9999"}))
    else:
        changed = df.with_columns(pl.col("ts") + pl.duration(nanoseconds=1))
    changed.write_parquet(path)
    rows = _read(src / "manifest.json")["partitions"]
    rows[0]["output_sha256"] = _sha(path)
    _save(src, rows)
    with pytest.raises((RuntimeError, ValueError)):
        run_upgrade("out")
    assert not (tmp_path / "out" / "manifest.json").exists()
