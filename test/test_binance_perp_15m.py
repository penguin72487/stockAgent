from __future__ import annotations

from stockagent.data.working_parquet import path_exists

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

from stockagent.data import polars_io as pl
import pytest

from downloader import download_binance_perp_15m as binance
from downloader import binance_historical_features as features


def _raw_candle(open_time: int, *, close: str = "101") -> list[object]:
    return [
        open_time,
        "100",
        "102",
        "99",
        close,
        "12.5",
        open_time + binance.CANDLE_INTERVAL_MS - 1,
        "1262.5",
        42,
        "7.0",
        "707.0",
        "0",
    ]


def test_binance_kline_limit_uses_best_documented_rows_per_weight_tier() -> None:
    alternatives = {
        99: 1,
        499: 2,
        1000: 5,
        1500: 10,
    }
    efficiency = {limit: limit / weight for limit, weight in alternatives.items()}

    assert binance.KLINE_LIMIT == 499
    assert efficiency[binance.KLINE_LIMIT] == max(efficiency.values())
    assert binance.KLINE_REQUEST_WEIGHT == alternatives[binance.KLINE_LIMIT]


@pytest.mark.parametrize("remaining,expected", [(1, (1, 1.0)), (99, (99, 1.0)),
    (100, (100, 2.0)), (499, (499, 2.0)), (500, (499, 2.0)), (1000, (499, 2.0))])
def test_kline_page_uses_remaining_window_and_exact_weight_tier(remaining, expected):
    assert binance._kline_page_request(remaining) == expected


@pytest.mark.parametrize("remaining", [0, -1])
def test_kline_page_rejects_empty_window_without_request(remaining):
    with pytest.raises(ValueError):
        binance._kline_page_request(remaining)


@pytest.mark.parametrize("slots,sparse", [(1, False), (99, False), (100, False),
    (499, False), (500, False), (1000, False), (1000, True)])
def test_adaptive_kline_pages_match_fixed_bulk_oracle_without_more_calls(
    tmp_path, monkeypatch, slots, sparse,
):
    start = binance._date_to_ms("2026-01-01", end_of_day=False)
    interval = binance.CANDLE_INTERVAL_MS
    truth = [_raw_candle(start + n * interval) for n in range(slots)
             if not sparse or n not in {3, 7}]
    record = SimpleNamespace(code="BTCUSDT", binance_symbol="BTCUSDT",
                             market="binance_usdm_perp", onboard_time=None)
    adaptive = binance._kline_page_request
    frames, calls = {}, {}

    class Client:
        def __init__(self, variant):
            self.variant = variant
        def get(self, path, params, *, weight):
            calls[self.variant].append((int(params["limit"]), weight))
            return [row for row in truth if int(params["startTime"]) <= row[0] <= int(params["endTime"])][:int(params["limit"])]

    for variant in ("fixed", "adaptive"):
        calls[variant] = []
        monkeypatch.setattr(binance, "_kline_page_request", adaptive if variant == "adaptive"
                            else lambda _remaining: (binance.KLINE_LIMIT, binance.KLINE_REQUEST_WEIGHT))
        output = tmp_path / variant
        output.mkdir()
        result = binance._download_symbol(Client(variant), record, output,
            start_ms=start, end_ms=start+(slots-1)*interval, mode="full", refresh=True)
        assert result.status == "updated"
        frames[variant] = pl.read_parquet(output / "BTCUSDT_features.parquet")
    assert frames["fixed"].equals(frames["adaptive"])
    assert len(calls["adaptive"]) <= len(calls["fixed"])
    assert sum(weight for _, weight in calls["adaptive"]) <= sum(weight for _, weight in calls["fixed"])
    if slots < 100:
        assert calls["adaptive"] == [(slots, 1.0)]


def test_binance_statistics_pages_bound_end_time_and_keep_head():
    interval = features.STATISTICS_INTERVAL_MS
    observed: list[tuple[int, int]] = []

    class LatestRowsClient:
        def get(self, path, params, *, weight):
            start, end = int(params["startTime"]), int(params["endTime"])
            observed.append((start, end))
            # Emulate the API returning the newest rows of the requested
            # interval, including a sparse hole between its first and last.
            values = [0, interval, 2 * interval, 5 * interval]
            return [{"timestamp": ts} for ts in values if start <= ts <= end][
                -int(params["limit"]):
            ]

    rows = features._fetch_forward(
        LatestRowsClient(), features.TAKER_RATIO_ENDPOINT, {"symbol": "BTCUSDT"},
        start_ms=0, end_ms=5 * interval, limit=3,
        timestamp_field="timestamp", weight=1,
        page_span_ms=2 * interval,
    )
    assert [row["timestamp"] for row in rows] == [0, interval, 2 * interval, 5 * interval]
    assert observed == [(0, 2 * interval), (2 * interval + 1, 4 * interval + 1),
                        (4 * interval + 2, 5 * interval)]


def test_binance_statistics_reject_future_rows_instead_of_claiming_complete():
    class BadClient:
        def get(self, path, params, *, weight):
            return [{"timestamp": int(params["endTime"]) + 1}]

    with pytest.raises(RuntimeError, match="beyond requested window"):
        features._fetch_forward(
            BadClient(), features.TAKER_RATIO_ENDPOINT, {"symbol": "BTCUSDT"},
            start_ms=0, end_ms=3 * features.STATISTICS_INTERVAL_MS,
            limit=2, timestamp_field="timestamp", weight=1,
            page_span_ms=features.STATISTICS_INTERVAL_MS,
        )


def test_binance_period_start_api_end_bound_does_not_drop_first_or_last_bar():
    interval = features.STATISTICS_INTERVAL_MS
    requested: list[tuple[int, int]] = []

    class PeriodEndBoundClient:
        def get(self, path, params, *, weight):
            start, end = int(params["startTime"]), int(params["endTime"])
            requested.append((start, end))
            # Binance's taker route can include one preceding start-stamped
            # period; endTime excludes the period starting at endTime.
            return [{"timestamp": ts} for ts in range(-interval, 6 * interval, interval)
                    if start - interval <= ts < end][-int(params["limit"]):]

    rows = features._fetch_forward(
        PeriodEndBoundClient(), features.TAKER_RATIO_ENDPOINT,
        {"symbol": "BTCUSDT", "period": "5m"},
        start_ms=0, end_ms=5 * interval, limit=3,
        timestamp_field="timestamp", weight=1,
        page_span_ms=2 * interval,
        request_end_offset_ms=interval,
    )
    assert [row["timestamp"] for row in rows] == [0, interval, 2 * interval,
                                                   3 * interval, 4 * interval, 5 * interval]
    assert requested[0] == (0, 3 * interval)


def test_binance_symbols_preserve_unicode_but_reject_path_components() -> None:
    assert binance._safe_symbol("币安人生USDT") == "币安人生USDT"
    with pytest.raises(ValueError, match="unsafe Binance symbol"):
        binance._safe_symbol("../BTCUSDT")


def test_binance_runtime_exchange_limit_is_authoritative() -> None:
    payload = {
        "rateLimits": [
            {
                "rateLimitType": "REQUEST_WEIGHT",
                "interval": "MINUTE",
                "intervalNum": 1,
                "limit": 2400,
            }
        ]
    }
    faster = binance.BinanceClient(
        requested_weight_per_minute=9999,
        max_retries=0,
        retry_base=0.1,
    )
    faster.configure_exchange_limits(payload)
    slower = binance.BinanceClient(
        requested_weight_per_minute=1200,
        max_retries=0,
        retry_base=0.1,
    )
    slower.configure_exchange_limits(payload)

    assert faster.weight_per_minute == 2400
    assert faster.limiter.interval_seconds == pytest.approx(60 / 2400)
    assert slower.weight_per_minute == 1200
    assert slower.limiter.interval_seconds == pytest.approx(60 / 1200)
    endpoint_activity = faster.endpoint_limiter_activity()
    assert endpoint_activity["futures_data"]["grants_total"] == 0
    assert endpoint_activity["futures_data"]["sharing_scope"] == "per_ip_local_process"


def test_normalized_binance_candles_keep_trade_and_taker_fields() -> None:
    frame = binance._normalize_candles([_raw_candle(1_700_000_100_000)])

    assert frame.columns == binance.OUTPUT_COLUMNS
    assert frame["Trading_Volume"].item() == 12.5
    assert frame["binance_volume_quote"].item() == 1262.5
    assert frame["binance_trade_count"].item() == 42
    assert frame["binance_taker_buy_base_volume"].item() == 7.0


def test_binance_candle_validation_fails_closed_on_impossible_ohlc() -> None:
    row = _raw_candle(1_700_000_100_000)
    row[2] = "98"
    with pytest.raises(ValueError, match="invalid OHLCV"):
        binance._normalize_candles([row])


def test_binance_overlap_replaces_tail_and_preserves_prior_features() -> None:
    existing = binance._normalize_candles(
        [_raw_candle(1_700_000_100_000, close="101")]
    ).with_columns(pl.lit(0.001).alias("prior_funding_feature"))
    fresh = binance._normalize_candles([_raw_candle(1_700_000_100_000, close="101.5")])

    merged, changed = binance._merge_existing_with_fresh(
        existing,
        fresh,
        1_700_000_100_000,
    )

    assert changed
    assert merged["close"].item() == 101.5
    assert merged["prior_funding_feature"].item() == 0.001


def test_binance_existing_date_uses_valid_redundant_close_time() -> None:
    open_time = int(
        datetime(2026, 8, 24, 18, 25, tzinfo=timezone.utc).timestamp() * 1000
    )
    frame = binance._normalize_candles([_raw_candle(open_time)]).with_columns(
        pl.lit("2026-08-24 18:25:08").alias("date")
    )

    repaired = binance._normalize_date_frame(frame)

    assert repaired["date"].item() == binance._ms_to_date_string(open_time)


def test_binance_existing_date_does_not_trust_invalid_close_boundary() -> None:
    frame = pl.DataFrame(
        {
            "date": ["2026-08-24 18:25:08"],
            "binance_close_time_ms": [1_780_000_159_123],
        }
    )

    normalized = binance._normalize_date_frame(frame)

    assert normalized["date"].item() == "2026-08-24 18:25:08"


def test_binance_symbol_download_paginates_and_publishes_atomically(
    tmp_path: Path,
) -> None:
    start_ms = binance._date_to_ms("2026-01-01", end_of_day=False)

    class FakeClient:
        def get(self, path: str, params: dict[str, object], *, weight: float):
            assert path == binance.KLINE_ENDPOINT
            assert params["limit"] == "2"
            assert weight == 1.0
            return [
                _raw_candle(start_ms),
                _raw_candle(start_ms + binance.CANDLE_INTERVAL_MS),
            ]

    record = binance.SymbolRecord(
        code="BTCUSDT",
        name="BTCUSDT",
        market="binance_usdm_perp",
        binance_symbol="BTCUSDT",
        pair="BTCUSDT",
        base_asset="BTC",
        quote_asset="USDT",
        margin_asset="USDT",
        contract_type="PERPETUAL",
        status="TRADING",
        onboard_time=None,
    )
    result = binance._download_symbol(
        FakeClient(),
        record,
        tmp_path,
        start_ms=start_ms,
        end_ms=start_ms + binance.CANDLE_INTERVAL_MS,
        mode="incremental",
        refresh=False,
    )

    output = tmp_path / "BTCUSDT_features.parquet"
    assert result.status == "updated"
    assert result.rows == 2
    assert path_exists(output)
    assert not list(tmp_path.glob("*.tmp"))
    assert pl.read_parquet(output).height == 2


def test_binance_full_reconcile_probes_actual_head_before_repeating_history(
    tmp_path: Path,
) -> None:
    start_ms = binance._date_to_ms("2026-01-01", end_of_day=False)
    interval = binance.CANDLE_INTERVAL_MS
    output = tmp_path / "BTCUSDT_features.parquet"
    binance._normalize_candles(
        [_raw_candle(start_ms + offset * interval) for offset in range(5, 9)]
    ).write_parquet(output)
    calls: list[tuple[int, int]] = []

    class FakeClient:
        def get(self, path, params, *, weight):
            assert path == binance.KLINE_ENDPOINT
            cursor, limit = int(params["startTime"]), int(params["limit"])
            calls.append((cursor, limit))
            if limit == 1:
                assert weight == 1.0
                return [_raw_candle(start_ms + 5 * interval)]
            return [_raw_candle(start_ms + 8 * interval),
                    _raw_candle(start_ms + 9 * interval)]

    record = SimpleNamespace(
        code="BTCUSDT", binance_symbol="BTCUSDT",
        market="binance_usdm_perp", onboard_time=None,
    )
    result = binance._download_symbol(
        FakeClient(), record, tmp_path,
        start_ms=start_ms, end_ms=start_ms + 9 * interval,
        mode="incremental", refresh=False,
    )

    assert result.status == "updated"
    assert calls == [(start_ms, 1), (start_ms + 7 * interval, 3)]
    assert pl.read_parquet(output).height == 5


def test_binance_full_reconcile_repairs_proven_missing_head(tmp_path: Path) -> None:
    start_ms = binance._date_to_ms("2026-01-01", end_of_day=False)
    interval = binance.CANDLE_INTERVAL_MS
    output = tmp_path / "BTCUSDT_features.parquet"
    binance._normalize_candles(
        [_raw_candle(start_ms + offset * interval) for offset in range(5, 9)]
    ).write_parquet(output)
    calls: list[tuple[int, int]] = []

    class FakeClient:
        def get(self, path, params, *, weight):
            cursor, limit = int(params["startTime"]), int(params["limit"])
            calls.append((cursor, limit))
            rows = [_raw_candle(start_ms + offset * interval)
                    for offset in range(2, 10) if start_ms + offset * interval >= cursor]
            return rows[:limit]

    record = SimpleNamespace(
        code="BTCUSDT", binance_symbol="BTCUSDT",
        market="binance_usdm_perp", onboard_time=None,
    )
    result = binance._download_symbol(
        FakeClient(), record, tmp_path,
        start_ms=start_ms, end_ms=start_ms + 9 * interval,
        mode="incremental", refresh=False,
    )

    assert result.status == "updated"
    assert calls == [(start_ms, 1), (start_ms + 2 * interval, 8)]
    assert pl.read_parquet(output)["date"].to_list()[0] == binance._ms_to_date_string(
        start_ms + 2 * interval
    )


def test_binance_run_report_archive_survives_latest_report_replacement(
    tmp_path: Path,
) -> None:
    latest = tmp_path / "download_report.csv"
    latest.write_bytes(b"symbol,status\nBTCUSDT,failed\n")
    archive = tmp_path / "run-1"

    binance._archive_run_reports(archive, (latest,))
    latest.write_bytes(b"symbol,status\nBTCUSDT,updated\n")

    assert (archive / latest.name).read_bytes() == b"symbol,status\nBTCUSDT,failed\n"


def test_binance_main_archives_failure_before_raise_and_preserves_it_after_tail(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    output_dir = tmp_path / "candles"
    archive_dir = tmp_path / "backfill-run" / "binance_source"
    record = binance.SymbolRecord(
        code="BTCUSDT", name="BTCUSDT", market="binance_usdm_perp",
        binance_symbol="BTCUSDT", pair="BTCUSDT", base_asset="BTC",
        quote_asset="USDT", margin_asset="USDT", contract_type="PERPETUAL",
        status="TRADING", onboard_time=None,
    )
    mock_client = SimpleNamespace(
        weight_per_minute=2400,
        limiter=SimpleNamespace(grant_activity=lambda: {}),
        endpoint_limiter_activity=lambda: {},
    )
    monkeypatch.setattr(binance, "BinanceClient", lambda **kwargs: mock_client)
    monkeypatch.setattr(
        binance, "_fetch_symbols",
        lambda client, path, *, limit: ([record], {"serverTime": 0}),
    )
    observed_tail_modes: list[bool] = []

    def mock_download(client, symbol, path, *, tail_only, **kwargs):
        assert client is mock_client
        assert symbol is record
        assert path == output_dir
        observed_tail_modes.append(tail_only)
        if not tail_only:
            raise RuntimeError("synthetic candle failure")
        return binance.DownloadResult(
            "crypto_binance_usdm_perp", record.code, record.binance_symbol,
            record.market, "updated", 1,
            str(output_dir / "BTCUSDT_features.parquet"),
            first_date="2026-01-01 00:00:00", last_date="2026-01-01 00:00:00",
        )

    monkeypatch.setattr(binance, "_download_symbol", mock_download)
    common_argv = [
        "download_binance_perp_1m.py", "--output-dir", str(output_dir),
        "--start-date", "2026-01-01", "--end-date", "2026-01-01",
        "--workers", "1", "--skip-historical-features",
    ]
    monkeypatch.setattr(
        binance.sys, "argv",
        common_argv + ["--mode", "full", "--archive-report-dir", str(archive_dir)],
    )

    with pytest.raises(RuntimeError, match="^Binance download incomplete: 1 symbols failed$"):
        binance.main()

    archived_report = pl.read_csv(archive_dir / "download_report.csv")
    assert archived_report.height == 1
    assert archived_report.select("code", "binance_symbol", "status", "message").row(0) == (
        "BTCUSDT", "BTCUSDT", "failed", "RuntimeError: synthetic candle failure",
    )
    archived_receipt = json.loads((archive_dir / "download_receipt.json").read_text())
    archived_summary = json.loads((archive_dir / "download_summary.json").read_text())
    assert archived_receipt["status_counts"] == archived_summary["status_counts"] == {"failed": 1}
    assert archived_receipt["tail_only"] is archived_summary["tail_only"] is False
    assert archived_summary["lock_wait_seconds"] >= 0
    assert archived_summary["work_elapsed_seconds"] >= 0
    assert archived_summary["work_started_at_utc"] == archived_summary["started_at_utc"]
    assert set(archived_receipt["artifacts"]) == {
        "symbols.csv", "download_report.csv", "download_summary.json",
        "historical_feature_report.csv", "binance_historical_feature_catalog.json",
    }
    for name, proof in archived_receipt["artifacts"].items():
        payload = (archive_dir / name).read_bytes()
        assert len(payload) == proof["bytes"]
        assert hashlib.sha256(payload).hexdigest() == proof["sha256"]
    archived_bytes = {path.name: path.read_bytes() for path in archive_dir.iterdir()}

    monkeypatch.setattr(binance.sys, "argv", common_argv + ["--tail-only"])
    binance.main()

    assert observed_tail_modes == [False, True]
    assert pl.read_csv(output_dir / "download_report.csv")["status"].to_list() == ["updated"]
    latest_receipt = json.loads((output_dir / "download_receipt.json").read_text())
    assert latest_receipt["status_counts"] == {"updated": 1}
    assert latest_receipt["tail_only"] is True
    assert {path.name: path.read_bytes() for path in archive_dir.iterdir()} == archived_bytes


def test_binance_funding_asof_never_uses_a_future_settlement() -> None:
    start_ms = 1_700_000_100_000
    frame = pl.DataFrame(
        {
            "date": [
                features._ms_to_date_string(start_ms),
                features._ms_to_date_string(start_ms + features.CANDLE_INTERVAL_MS),
            ]
        }
    )
    events = [
        {
            "ts": start_ms + features.CANDLE_INTERVAL_MS,
            "binance_funding_rate": 0.001,
            "binance_funding_mark_price": 100.0,
            "binance_funding_interval_hours": 8.0,
        },
        {
            "ts": start_ms + 3 * features.CANDLE_INTERVAL_MS,
            "binance_funding_rate": 0.009,
            "binance_funding_mark_price": 999.0,
            "binance_funding_interval_hours": 8.0,
        },
    ]

    result = features._materialize_funding_asof(
        frame,
        events,
        start_ms=start_ms,
        end_ms=start_ms + features.CANDLE_INTERVAL_MS,
    )

    assert result["binance_funding_rate"].to_list() == [0.001, 0.001]
    assert result["binance_funding_age_hours"].to_list() == [0.0, pytest.approx(1 / 60)]


@pytest.mark.parametrize("features_enabled", [False, True])
def test_targeted_quality_run_preserves_global_catalog_progress_and_receipts(tmp_path, monkeypatch, features_enabled):
    output = tmp_path / 'candles'
    output.mkdir()
    global_names = ['symbols.csv', 'download_report.csv', 'download_summary.json',
                    'download_receipt.json', 'progress.json', 'historical_feature_report.csv',
                    'binance_historical_feature_catalog.json', 'historical_feature_summary.json']
    for name in global_names:
        (output / name).write_bytes(b'preserved existing global evidence')
    records = [binance.SymbolRecord(code=code, name=code, market='binance_usdm_perp',
        binance_symbol=code, pair=code, base_asset=code[:-4], quote_asset='USDT',
        margin_asset='USDT', contract_type='PERPETUAL', status='TRADING', onboard_time=None)
        for code in ('BTCUSDT', 'ETHUSDT')]
    client = SimpleNamespace(weight_per_minute=2400,
        limiter=SimpleNamespace(grant_activity=lambda: {}), endpoint_limiter_activity=lambda: {})
    monkeypatch.setattr(binance, 'BinanceClient', lambda **_: client)
    monkeypatch.setattr(binance, '_fetch_symbols', lambda *_a, **_k: (records, {}))
    seen = []
    def download(_client, record, path, **_kwargs):
        seen.append(record.code)
        return binance.DownloadResult('crypto_binance_usdm_perp', record.code,
            record.binance_symbol, record.market, 'skipped_up_to_date', 100, str(path / record.code))
    monkeypatch.setattr(binance, '_download_symbol', download)
    enriched = []
    if features_enabled:
        pl.DataFrame({"date": ["2019-09-08 00:00:00"]}).write_parquet(output / "BTCUSDT_features.parquet")
        def enrich(_client, selected, _output, **_kwargs):
            enriched.extend(row.code for row in selected)
            return [features.HistoricalFeatureResult("BTCUSDT", "BTCUSDT", "unchanged", 1,
                    str(output / "BTCUSDT_features.parquet"), False, "{}", "{}", "{}")]
        monkeypatch.setattr(binance, "run_historical_feature_downloads", enrich)
    monkeypatch.setattr(binance.sys, 'argv', ['collector', '--output-dir', str(output),
        '--symbols', 'BTCUSDT', '--start-date', '2019-09-08', '--end-date', '2019-09-08',
        '--workers', '1'] + ([] if features_enabled else ['--skip-historical-features']))
    binance.main()
    assert seen == ['BTCUSDT']
    assert all((output / name).read_bytes() == b'preserved existing global evidence' for name in global_names)
    reports = list((output / 'quality_repair_runs').glob('*/download_summary.json'))
    assert len(reports) == 1
    summary = json.loads(reports[0].read_text())
    assert summary['provider_scope_is_complete'] is False
    assert summary['requested_symbol_filter'] == ['BTCUSDT']
    assert enriched == (["BTCUSDT"] if features_enabled else [])


def test_binance_historical_features_join_every_public_family_causally(
    tmp_path: Path,
) -> None:
    start_ms = 1_780_000_000_000 - (1_780_000_000_000 % features.STATISTICS_INTERVAL_MS)
    raw_candles = [
        _raw_candle(start_ms + index * binance.CANDLE_INTERVAL_MS) for index in range(4)
    ]
    output = tmp_path / "BTCUSDT_features.parquet"
    binance._normalize_candles(raw_candles).write_parquet(output)
    request_starts: list[tuple[str, int]] = []

    class FakeClient:
        def get(self, path: str, params: dict[str, object], *, weight: float):
            request_starts.append((path, int(params["startTime"])))
            if path in {
                features.MARK_PRICE_KLINES_ENDPOINT,
                features.INDEX_PRICE_KLINES_ENDPOINT,
                features.PREMIUM_INDEX_KLINES_ENDPOINT,
            }:
                return [
                    [
                        start_ms + index * features.CANDLE_INTERVAL_MS,
                        "100",
                        "102",
                        "99",
                        str(101 + index),
                    ]
                    for index in range(4)
                ]
            if path == features.FUNDING_RATE_ENDPOINT:
                return [
                    {
                        "fundingTime": start_ms + features.CANDLE_INTERVAL_MS,
                        "fundingRate": "0.0001",
                        "markPrice": "101",
                    },
                    {
                        "fundingTime": start_ms + 3 * features.CANDLE_INTERVAL_MS,
                        "fundingRate": "0.0002",
                        "markPrice": "103",
                    },
                ]
            timestamp = start_ms + features.CANDLE_INTERVAL_MS
            if path == features.OPEN_INTEREST_ENDPOINT:
                return [
                    {
                        "timestamp": timestamp,
                        "sumOpenInterest": "10",
                        "sumOpenInterestValue": "1000",
                        "CMCCirculatingSupply": "20",
                    }
                ]
            if path in {
                features.GLOBAL_RATIO_ENDPOINT,
                features.TOP_ACCOUNT_RATIO_ENDPOINT,
                features.TOP_POSITION_RATIO_ENDPOINT,
            }:
                return [
                    {
                        "timestamp": timestamp,
                        "longAccount": "0.6",
                        "shortAccount": "0.4",
                        "longShortRatio": "1.5",
                    }
                ]
            if path == features.TAKER_RATIO_ENDPOINT:
                return [
                    {
                        "timestamp": timestamp,
                        "buyVol": "12",
                        "sellVol": "8",
                        "buySellRatio": "1.5",
                    }
                ]
            if path == features.BASIS_ENDPOINT:
                return [
                    {
                        "timestamp": timestamp,
                        "indexPrice": "100",
                        "futuresPrice": "101",
                        "basis": "1",
                        "basisRate": "0.01",
                        "annualizedBasisRate": "",
                    }
                ]
            raise AssertionError(path)

    record = SimpleNamespace(code="BTCUSDT", binance_symbol="BTCUSDT", pair="BTCUSDT")
    result = features.enrich_symbol_historical_features(
        FakeClient(),
        record,
        output,
        start_ms=start_ms,
        end_ms=start_ms + 3 * features.CANDLE_INTERVAL_MS,
        observed_at_ms=start_ms + 4 * features.CANDLE_INTERVAL_MS,
    )

    enriched = pl.read_parquet(output)
    assert result.status == "updated"
    assert not json.loads(result.errors_json)
    stage_elapsed = json.loads(result.stage_elapsed_seconds_json)
    assert set(features.FEATURE_STAGE_IDS) <= stage_elapsed.keys()
    assert {"read_existing", "derive", "compare", "write", "coverage"} <= stage_elapsed.keys()
    assert all(value >= 0 for value in stage_elapsed.values())
    assert result.total_elapsed_seconds >= 0
    assert features.stage_latency_summary([result])["mark_price"]["samples"] == 1
    assert enriched["binance_mark_close"].to_list() == [101.0, 102.0, 103.0, 104.0]
    assert enriched["binance_funding_rate"].to_list() == [
        0.0001,
        0.0001,
        0.0002,
        0.0002,
    ]
    assert enriched["binance_open_interest_value_usd"].to_list() == [
        1000.0,
        None,
        None,
        None,
    ]
    # A start-stamped 5m taker window cannot be used at its opening minute.
    assert enriched["binance_taker_imbalance"].null_count() == 4
    assert enriched["binance_basis_annualized_rate"].null_count() == 4
    rolling_floor = (
        start_ms + 4 * features.CANDLE_INTERVAL_MS - features.SHORT_HISTORY_RETENTION_MS
    )
    assert all(
        start >= rolling_floor
        for path, start in request_starts
        if path.startswith("/futures/data/")
    )


def test_binance_start_stamped_statistics_wait_until_period_close() -> None:
    start_ms = 1_780_000_000_000 - (1_780_000_000_000 % features.STATISTICS_INTERVAL_MS)
    rows = [{"timestamp": start_ms, "buyVol": "12"}]
    frame = features._normalize_object_rows(
        rows,
        timestamp_field="timestamp",
        field_map={"buyVol": "buy"},
        start_ms=start_ms,
        end_ms=start_ms + 4 * features.CANDLE_INTERVAL_MS,
        timestamp_semantics="period_start",
    )
    assert frame["date"].to_list() == [
        features._ms_to_date_string(start_ms + 4 * features.CANDLE_INTERVAL_MS)
    ]
    assert frame["buy"].to_list() == [12.0]


def test_verified_statistics_survive_retention_and_only_fetch_the_increment(tmp_path, monkeypatch):
    from stockagent.data import parquet_io as pq
    now = 1_790_000_100_000
    now -= now % features.STATISTICS_INTERVAL_MS
    old = now - 40 * 86400000
    latest = now - 10 * features.CANDLE_INTERVAL_MS
    path = tmp_path / "BTCUSDT_features.parquet"
    frame = binance._normalize_candles([_raw_candle(ts) for ts in (old, latest)])
    frame = frame.with_columns(
        pl.Series("binance_taker_buy_volume", [12.0, 13.0]),
        pl.Series("binance_basis_rate", [0.01, 0.02]),
        pl.Series("raw_signed_feature", [-2.0, None]),
    )
    features._write_parquet_atomic(frame, path)
    requests = []

    def empty_fetch(_client, endpoint, _params, **kwargs):
        requests.append((endpoint, kwargs))
        return []

    monkeypatch.setattr(features, "_fetch_forward", empty_fetch)
    record = SimpleNamespace(code="BTCUSDT", binance_symbol="BTCUSDT", pair="BTCUSDT")
    result = features.enrich_symbol_historical_features(
        None, record, path, start_ms=old, end_ms=latest, observed_at_ms=now,
    )
    assert result.status == "updated"
    saved = pl.read_parquet(path)
    assert saved["binance_taker_buy_volume"].to_list() == [12.0, 13.0]
    assert saved["binance_basis_rate"].to_list() == [0.01, 0.02]
    assert saved["raw_signed_feature"].to_list() == [-2.0, None]
    assert all(kwargs["start_ms"] >= latest - 6 * features.CANDLE_INTERVAL_MS
               for endpoint, kwargs in requests
               if endpoint in {features.BASIS_ENDPOINT, features.TAKER_RATIO_ENDPOINT})
    assert pq.read_schema(path).metadata[features.STATISTICS_CLOCK_KEY] == features.STATISTICS_CLOCK_CONTRACT
    # Candle-only refresh / base-tail compaction must keep the same proof.
    binance._write_parquet_atomic(saved, path)
    assert features.preserved_statistics_clock([path])
    repeated = features.enrich_symbol_historical_features(
        None, record, path, start_ms=old, end_ms=latest, observed_at_ms=now,
    )
    assert repeated.status == "unchanged" and repeated.changed is False


def test_mixed_legacy_statistics_invalidate_clock_proof(tmp_path):
    base, tail = tmp_path / "base.parquet", tmp_path / "tail.parquet"
    frame = pl.DataFrame({"binance_taker_buy_volume": [12.0]})
    features._write_parquet_atomic(frame, base)
    frame.write_parquet(tail)
    assert features.preserved_statistics_clock([base])
    assert features.preserved_statistics_clock([base, tail]) == {}
    # A fresh OHLC-only tail contributes no possibly misaligned statistics.
    pl.DataFrame({"close": [123.0]}).write_parquet(tail)
    assert features.preserved_statistics_clock([base, tail])


def test_rolling_retention_moves_with_stage_time_instead_of_batch_start(tmp_path, monkeypatch):
    now = 1_790_000_100_000
    now -= now % features.STATISTICS_INTERVAL_MS
    start = now - 40 * 86400000
    path = tmp_path / "BTCUSDT_features.parquet"
    binance._normalize_candles([_raw_candle(ts) for ts in (start, now)]).write_parquet(path)
    elapsed = [0.0]
    requests = []
    monkeypatch.setattr(features.time, "perf_counter", lambda: elapsed[0])

    def fetch(_client, endpoint, _params, **kwargs):
        requests.append((endpoint, kwargs["start_ms"], elapsed[0]))
        return []

    def completed(_stage, _status):
        elapsed[0] += 7200.0

    monkeypatch.setattr(features, "_fetch_forward", fetch)
    features.enrich_symbol_historical_features(
        None, SimpleNamespace(code="BTCUSDT", binance_symbol="BTCUSDT", pair="BTCUSDT"),
        path, start_ms=start, end_ms=now, observed_at_ms=now, stage_callback=completed,
    )
    for endpoint, requested_start, seconds in requests:
        if endpoint.startswith("/futures/data/"):
            assert requested_start >= now + seconds * 1000 - features.SHORT_HISTORY_RETENTION_MS


@pytest.mark.parametrize("last_minute,expected_calls", [(8, 0), (9, 6)])
def test_known_statistics_phase_skips_only_not_yet_closed_periods(
    tmp_path, monkeypatch, last_minute, expected_calls,
):
    start = 1_790_000_100_000
    start -= start % features.STATISTICS_INTERVAL_MS
    path = tmp_path / "BTCUSDT_features.parquet"
    frame = binance._normalize_candles([
        _raw_candle(start + minute * features.CANDLE_INTERVAL_MS)
        for minute in range(last_minute + 1)
    ])
    stages = features.FEATURE_STAGE_IDS[4:]
    assert len(stages) == 6
    frame = frame.with_columns([
        pl.Series(features.FAMILY_PRIMARY_COLUMN[stage], [
            1.0 if minute == 4 else None for minute in range(last_minute + 1)
        ], dtype=pl.Float64) for stage in stages
    ])
    features._write_parquet_atomic(frame, path)
    requests = []

    def fetch(_client, endpoint, _params, **_kwargs):
        if endpoint.startswith("/futures/data/"):
            requests.append(endpoint)
        return []

    monkeypatch.setattr(features, "_fetch_forward", fetch)
    result = features.enrich_symbol_historical_features(
        None, SimpleNamespace(code="BTCUSDT", binance_symbol="BTCUSDT", pair="BTCUSDT"),
        path, start_ms=start, end_ms=start + last_minute * features.CANDLE_INTERVAL_MS,
        observed_at_ms=start + (last_minute + 1) * features.CANDLE_INTERVAL_MS,
    )
    assert result.status != "partial"
    assert len(requests) == expected_calls
    saved = pl.read_parquet(path)
    for stage in stages:
        assert saved[features.FAMILY_PRIMARY_COLUMN[stage]][4] == 1.0


@pytest.mark.parametrize('underlying,current,unavailable', [
    ('PREMARKET', True, True), ('PREMARKET', False, False), ('COIN', True, False),
])
def test_only_current_premarket_contract_skips_unavailable_index_without_fabricating_values(
    tmp_path, monkeypatch, underlying, current, unavailable,
):
    start = 1_790_000_100_000
    start -= start % features.STATISTICS_INTERVAL_MS
    path = tmp_path / 'PREDICTUSDT_features.parquet'
    binance._normalize_candles([_raw_candle(start), _raw_candle(start + 600000)]).write_parquet(path)
    calls = []
    monkeypatch.setattr(features, '_fetch_forward',
                        lambda client, endpoint, params, **kw: calls.append(endpoint) or [])
    record = SimpleNamespace(code='PREDICTUSDT', binance_symbol='PREDICTUSDT', pair='PREDICTUSDT',
                             underlying_type=underlying, current_exchange_info=current)
    result = features.enrich_symbol_historical_features(None, record, path,
        start_ms=start, end_ms=start + 600000, observed_at_ms=start + 900000)
    statuses = json.loads(result.stage_status_json)
    assert (features.INDEX_PRICE_KLINES_ENDPOINT not in calls) is unavailable
    assert (features.BASIS_ENDPOINT not in calls) is unavailable
    assert features.MARK_PRICE_KLINES_ENDPOINT in calls
    assert (result.status == 'source_unavailable') is unavailable
    assert statuses['index_price'] == ('not_available_premarket' if unavailable else 'ok')
    assert not json.loads(result.errors_json)
    assert pl.read_parquet(path)['binance_index_close'].null_count() == 2


def test_binance_pipeline_progress_persists_measured_eta(tmp_path: Path) -> None:
    path = tmp_path / "progress.json"
    total_units = 2 * (1 + len(features.FEATURE_STAGE_IDS))
    tracker = binance._PipelineProgress(
        path,
        total_units=total_units,
        started_at=datetime.now(timezone.utc),
    )
    tracker.update("candles", "updated", item="BTCUSDT")
    payload = json.loads(path.read_text(encoding="utf-8"))

    assert payload["state"] == "running"
    assert payload["current"] == 1
    assert payload["total"] == total_units
    assert payload["unit"] == "symbol-or-feature-stage"
    assert payload["remaining_seconds"] is not None
    assert payload["recent_errors"] == []

    tracker.observe_request_page("candles")
    payload = json.loads(path.read_text(encoding="utf-8"))
    assert payload["current"] == 1
    assert payload["telemetry_counts"] == {"request_pages": 1}

    tracker.update(
        "candles",
        "failed",
        item="BROKENUSDT",
        message="HTTPError: 429",
    )
    payload = json.loads(path.read_text(encoding="utf-8"))
    assert payload["recent_errors"] == [
        {
            "phase": "candles",
            "item": "BROKENUSDT",
            "status": "failed",
            "message": "HTTPError: 429",
        }
    ]

    for _ in range(total_units - 2):
        tracker.update("feature", "updated", item="BTCUSDT")
    tracker.finish(failed=False)
    assert json.loads(path.read_text(encoding="utf-8"))["state"] == "complete"


def test_binance_pipeline_progress_preserves_previous_interruption(
    tmp_path: Path,
) -> None:
    path = tmp_path / "progress.json"
    first = binance._PipelineProgress(
        path,
        total_units=2,
        started_at=datetime.now(timezone.utc),
    )
    first.update("candles", "failed", item="BROKEN", message="fixture")

    binance._PipelineProgress(
        path,
        total_units=3,
        started_at=datetime.now(timezone.utc),
    )
    payload = json.loads(path.read_text(encoding="utf-8"))

    assert payload["current"] == 0
    assert payload["previous_run"]["current"] == 1
    assert payload["previous_run"]["recent_errors"][0]["item"] == "BROKEN"


def test_binance_pipeline_progress_does_not_fabricate_complete_ratio(
    tmp_path: Path,
) -> None:
    path = tmp_path / "progress.json"
    tracker = binance._PipelineProgress(
        path,
        total_units=2,
        started_at=datetime.now(timezone.utc),
    )
    tracker.update("candles", "updated", item="BTCUSDT")

    tracker.finish(failed=False)
    payload = json.loads(path.read_text(encoding="utf-8"))

    assert payload["state"] == "partial"
    assert payload["current"] == 1
    assert payload["ratio"] == 0.5
