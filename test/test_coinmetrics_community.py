from __future__ import annotations

from pathlib import Path
import os
import subprocess
import sys
from types import SimpleNamespace
import fcntl

from stockagent.data import polars_io as pl
import pytest

from downloader import download_coinmetrics_community as coinmetrics


def test_direct_cli_finds_handoff_guard_without_pythonpath(tmp_path):
    not_directory = tmp_path / 'not-a-directory'
    not_directory.write_text('sentinel')
    env = {key: value for key, value in os.environ.items() if key != 'PYTHONPATH'}
    result = subprocess.run([sys.executable, str(Path(coinmetrics.__file__).resolve()),
        '--output-dir', str(not_directory / 'source'), '--lock-timeout-seconds', '0'],
        cwd=tmp_path, env=env, text=True, capture_output=True, timeout=15)
    assert result.returncode != 0
    assert "No module named 'stockagent'" not in result.stderr
    assert 'NotADirectoryError' in result.stderr or 'FileExistsError' in result.stderr
    assert not_directory.read_text() == 'sentinel'


def test_collector_holds_the_original_dataset_lock_before_any_requests(tmp_path, monkeypatch):
    lock = tmp_path / '.download.lock'
    monkeypatch.setattr(coinmetrics, 'parse_args',
                        lambda: SimpleNamespace(output_dir=str(tmp_path), lock_timeout_seconds=0))
    entered = []

    def run(_args):
        with lock.open('r+b') as other:
            with pytest.raises(BlockingIOError):
                fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
        entered.append(True)

    monkeypatch.setattr(coinmetrics, '_run_locked_download', run)
    coinmetrics.main()
    assert entered == [True]
    with lock.open('r+b') as owner:
        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(TimeoutError):
            coinmetrics.main()
    assert entered == [True]  # Busy staging cannot initiate a provider call.


def test_metric_columns_are_stable_and_collision_checked() -> None:
    assert coinmetrics._metric_column("PriceUSD") == "coinmetrics_PriceUSD"
    assert coinmetrics._metric_column("foo/bar") == "coinmetrics_foo_bar"


def test_failed_asset_does_not_replace_successful_sibling_receipt(tmp_path, monkeypatch):
    day = "2026-08-15"
    assets = [coinmetrics.AssetSpec(asset, ("PriceUSD",), day, day, day)
              for asset in ("btc", "eth")]
    rows = [{"asset": spec.asset, "time": day, "PriceUSD": "10"} for spec in assets]
    client = SimpleNamespace(get_all=lambda *_: (rows, b"original provider bytes", 1))
    original = coinmetrics._process_asset

    def process(spec, asset_rows, output_dir, **options):
        assert [row["asset"] for row in asset_rows] == [spec.asset]
        if spec.asset == "eth":
            raise OSError("fixture storage failure")
        return original(spec, asset_rows, output_dir, **options)

    monkeypatch.setattr(coinmetrics, "_process_asset", process)
    btc, eth = coinmetrics._download_batch(client, assets, tmp_path, requested_end=day)
    assert (btc.status, eth.status) == ("updated", "failed")
    assert btc.raw_sha256 == eth.raw_sha256
    assert pl.read_parquet(btc.output_path)["coinmetrics_PriceUSD"].item() == 10


def test_incremental_query_reads_native_working_head_without_legacy_file(tmp_path):
    spec = coinmetrics.AssetSpec("btc", ("PriceUSD",), "2020-01-01", "2026-08-15", "2020-01-01")
    path = tmp_path / "btc_features.parquet"
    coinmetrics._atomic_parquet(path, pl.DataFrame({"date": ["2026-08-14"], "coinmetrics_PriceUSD": [10.0]}))

    assert not path.is_file()
    assert coinmetrics._query_start_for_asset(spec, path, refresh=False) == "2026-08-13"


@pytest.mark.parametrize("error", [
    coinmetrics.SourceWorkingCapacityDeferred({"state": "deferred"}),
    coinmetrics.WorkspaceMountProbeTimeout("findmnt", 15),
])
def test_local_deferral_preserves_partial_batch_and_leaves_other_assets_pending(tmp_path, monkeypatch, error):
    day = "2026-08-15"
    specs = [coinmetrics.AssetSpec(asset, ("PriceUSD",), day, day, day) for asset in ("btc", "eth", "ltc")]
    client = SimpleNamespace(get_all=lambda *_: ([], b"source bytes", 1))
    visited, partials = [], []

    def process(spec, *_args, **_kwargs):
        visited.append(spec.asset)
        if spec.asset == "eth":
            raise error
        return SimpleNamespace(asset=spec.asset, status="updated")

    monkeypatch.setattr(coinmetrics, "_process_asset", process)
    with pytest.raises(type(error)):
        coinmetrics._download_batch(client, specs, tmp_path, requested_end=day, on_partial=partials.append)
    assert visited == ["btc", "eth"]
    assert [[(r.asset, r.status) for r in batch] for batch in partials] == [[("btc", "updated")]]


def test_fresh_frame_keeps_metric_status_and_builds_vintage_rows() -> None:
    fresh, vintages = coinmetrics._fresh_frame_for_asset(
        "btc",
        ("PriceUSD", "SplyCur"),
        [
            {
                "asset": "btc",
                "time": "2026-08-15T00:00:00Z",
                "PriceUSD": "63000",
                "PriceUSD-status": "reviewed",
                "PriceUSD-status-time": "2026-08-16T01:00:00Z",
                "SplyCur": "20000000",
            }
        ],
    )

    assert fresh["coinmetrics_PriceUSD"].item() == 63000.0
    assert fresh["coinmetrics_PriceUSD_status"].item() == "reviewed"
    assert {row["metric"] for row in vintages} == {"PriceUSD", "SplyCur"}


def test_merge_wide_replaces_overlap_without_erasing_unreturned_metrics() -> None:
    existing = pl.DataFrame(
        {
            "date": ["2026-08-15"],
            "coinmetrics_PriceUSD": [62000.0],
            "coinmetrics_SplyCur": [20_000_000.0],
        }
    )
    fresh = pl.DataFrame(
        {
            "date": ["2026-08-15"],
            "coinmetrics_PriceUSD": [63000.0],
        }
    )

    merged = coinmetrics._merge_wide(existing, fresh)

    assert merged["coinmetrics_PriceUSD"].item() == 63000.0
    assert merged["coinmetrics_SplyCur"].item() == 20_000_000.0


def test_vintage_append_retains_revisions_and_is_idempotent(
    tmp_path: Path,
) -> None:
    path = tmp_path / "btc_vintages.parquet"
    rows = [
        {
            "asset": "btc",
            "date": "2026-08-15",
            "metric": "PriceUSD",
            "value": 63000.0,
            "status": "reviewed",
            "status_time_utc": "2026-08-16T01:00:00Z",
        }
    ]
    observed = "2026-08-16T05:00:00+00:00"

    first = coinmetrics._append_vintages(
        path, rows, observed_at=observed, raw_sha256="a" * 64
    )
    second = coinmetrics._append_vintages(
        path, rows, observed_at=observed, raw_sha256="a" * 64
    )
    third = coinmetrics._append_vintages(
        path,
        [{**rows[0], "value": 63100.0}],
        observed_at="2026-08-17T05:00:00+00:00",
        raw_sha256="b" * 64,
    )

    assert (first, second, third) == (1, 0, 1)
    stored = pl.read_parquet(path)
    assert stored.height == 2
    assert stored["available_at_utc"].to_list() == [
        observed,
        "2026-08-17T05:00:00+00:00",
    ]


def test_batching_groups_same_metric_signature_across_listing_dates(
    tmp_path: Path,
) -> None:
    specs = [
        coinmetrics.AssetSpec(
            asset=f"asset{index}",
            metrics=("PriceUSD",),
            catalog_start=f"202{index}-01-01",
            catalog_end="2026-08-16",
            query_start=f"202{index}-01-01",
        )
        for index in range(3)
    ]

    batches = coinmetrics._build_batches(
        specs,
        tmp_path,
        refresh=False,
        batch_assets=50,
    )

    assert len(batches) == 1
    assert {item.query_start for item in batches[0]} == {
        "2020-01-01",
        "2021-01-01",
        "2022-01-01",
    }
