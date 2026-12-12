from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path
import json
import sys

import polars as pl
import pytest

from downloader.materialize_ohlcv_daily import _daily_frame
from downloader.ohlcv_hot_tail import hot_tail_path


def _minute_frame(timestamps: list[datetime]) -> pl.DataFrame:
    size = len(timestamps)
    return pl.DataFrame(
        {
            "date": timestamps,
            "open": [float(index + 1) for index in range(size)],
            "max": [float(index + 2) for index in range(size)],
            "min": [float(index) for index in range(size)],
            "close": [float(index + 1.5) for index in range(size)],
            "Trading_Volume": [1.0] * size,
        }
    )


def test_daily_materializer_aggregates_utc_days_and_reports_partial_grid(
    tmp_path: Path,
) -> None:
    timestamps = pl.datetime_range(
        datetime(2026, 8, 13, tzinfo=timezone.utc),
        datetime(2026, 8, 14, 0, 1, tzinfo=timezone.utc),
        interval="1m",
        eager=True,
        time_zone="UTC",
    ).to_list()
    source = tmp_path / "BTC_USDT_features.parquet"
    _minute_frame(timestamps).write_parquet(source)

    result = _daily_frame(source)

    assert result["date"].to_list() == ["2026-08-13", "2026-08-14"]
    assert result["source_minute_rows"].to_list() == [1440, 2]
    assert result["minute_grid_complete"].to_list() == [True, False]
    assert result["Trading_Volume"].to_list() == [1440.0, 2.0]
    assert result["open"].to_list()[0] == 1.0
    assert result["close"].to_list()[0] == 1440.5

    tail = _daily_frame(source, start_day=date(2026, 8, 14))
    assert tail["date"].to_list() == ["2026-08-14"]
    assert tail["source_minute_rows"].to_list() == [2]


def test_daily_materializer_rejects_duplicate_minute_volume(tmp_path: Path) -> None:
    duplicate = datetime(2026, 8, 13, tzinfo=timezone.utc)
    source = tmp_path / "duplicate_features.parquet"
    _minute_frame([duplicate, duplicate]).write_parquet(source)

    with pytest.raises(ValueError, match="duplicate one-minute timestamps"):
        _daily_frame(source)


def test_daily_materializer_rejects_off_grid_timestamp(tmp_path: Path) -> None:
    source = tmp_path / "off_grid_features.parquet"
    _minute_frame(
        [datetime(2026, 8, 13, 0, 0, 1, tzinfo=timezone.utc)]
    ).write_parquet(source)

    with pytest.raises(ValueError, match="not aligned"):
        _daily_frame(source)


def test_daily_materializer_includes_deduplicated_hot_tail(tmp_path: Path) -> None:
    source = tmp_path / "BTC_USDT_features.parquet"
    base = _minute_frame(
        [
            datetime(2026, 8, 13, 0, 0, tzinfo=timezone.utc),
            datetime(2026, 8, 13, 0, 1, tzinfo=timezone.utc),
        ]
    )
    base.write_parquet(source)
    tail = hot_tail_path(source)
    tail.parent.mkdir(parents=True)
    _minute_frame(
        [
            datetime(2026, 8, 13, 0, 1, tzinfo=timezone.utc),
            datetime(2026, 8, 13, 0, 2, tzinfo=timezone.utc),
        ]
    ).with_columns(
        pl.Series("Trading_Volume", [2.0, 3.0])
    ).write_parquet(tail)

    result = _daily_frame(source)

    assert result["source_minute_rows"].item() == 3
    assert result["Trading_Volume"].item() == 6.0


def test_sealed_daily_projection_writes_the_logical_symbol(tmp_path, monkeypatch):
    from downloader import materialize_ohlcv_daily as daily
    from stockagent.data.working_parquet import read_frame, write_working_parquet

    minute_dir, daily_dir = tmp_path / "1m", tmp_path / "daily"
    source = minute_dir / "BTCUSDT_features.parquet"
    tail = hot_tail_path(source)
    first = datetime(2026, 8, 13, tzinfo=timezone.utc)
    last = datetime(2026, 8, 13, 0, 1, tzinfo=timezone.utc)
    write_working_parquet(source, _minute_frame([first]))
    write_working_parquet(tail, _minute_frame([last]))
    original = daily._daily_frame

    def verify_frozen_source(path, **kwargs):
        # Simulate the original producer advancing the hot tail after capture.
        write_working_parquet(tail, _minute_frame([last]).with_columns(pl.lit(20.0).alias("Trading_Volume")))
        assert kwargs["pinned_parts"]
        return original(path, **kwargs)

    monkeypatch.setattr(daily, "_daily_frame", verify_frozen_source)
    monkeypatch.setattr(sys, "argv", [
        "materialize_ohlcv_daily", "--input-dir", str(minute_dir), "--output-dir",
        str(daily_dir), "--provider", "test", "--immutable-source-snapshot",
    ])
    daily.main()
    assert read_frame(daily_dir / source.name)["Trading_Volume"].item() == 2.0
    receipt = json.loads((daily_dir / "download_summary.json").read_text())
    assert receipt["source_read_mode"] == "sealed_generations"
    assert receipt["last_data_date"] == "2026-08-13"
    assert not list(daily_dir.glob("generation_*.json.source.json"))
