from __future__ import annotations

from http.client import IncompleteRead
import json
import sys
from pathlib import Path

import pytest
import yaml

from downloader import download_bybit_perp_daily as bybit
from downloader import download_okx_perp_daily as okx
from downloader import download_yahoo_ohlcv as yahoo
from stockagent.config import load_config
from stockagent.live.market_config import load_market_config


def test_crypto_market_config_is_1m() -> None:
    config = load_config("configs/markets/crypto.yaml")

    assert config.trading.frequency == "1m"
    assert config.data.parquet_root == "data_okx/1m"


def test_discord_crypto_market_uses_1m_incremental_updater() -> None:
    cfg = load_market_config("services/discord_bot/markets/crypto.yaml")

    assert cfg.pre_signal_command[0] == "{python}"
    assert cfg.schedule_interval_minutes == 1
    assert cfg.history_frequency == "bar"
    assert "downloader/download_okx_perp_1m.py" in cfg.pre_signal_command
    assert "data_okx/1m" in cfg.pre_signal_command
    assert "incremental" in cfg.pre_signal_command


def test_discord_tw_market_uses_canonical_official_data_layer() -> None:
    cfg = load_market_config("services/discord_bot/markets/tw.yaml")
    assert cfg.pre_signal_command == (
        "scripts/run_data_cache.sh",
        "use",
        "tw-public",
        "--link",
        "data_tw_public",
    )


def test_discord_tw_day_trade_100m_uses_its_point_in_time_data_contract() -> None:
    cfg = load_market_config("services/discord_bot/markets/tw_day_trade_100m.yaml")
    assert cfg.pre_signal_command == (
        "scripts/activate_tw_public_opening_data.py",
        "--link",
        "data_tw_public",
    )
    assert cfg.completed_session_command == (
        "scripts/finalize_tw_public_completed_session.py",
    )


def test_discord_tw_day_trade_multi_basis_uses_its_point_in_time_data_contract() -> None:
    cfg = load_market_config("services/discord_bot/markets/tw_day_trade_multi_basis.yaml")
    assert cfg.pre_signal_command == load_market_config(
        "services/discord_bot/markets/tw_day_trade_100m.yaml"
    ).pre_signal_command


def test_enabled_day_trade_modes_follow_their_deployed_opening_data_contract() -> None:
    from stockagent.live.market_config import load_market_configs

    configs = load_market_configs("services/discord_bot/markets")
    active = [cfg for cfg in configs.values()
              if cfg.enabled and cfg.day_trade_simulation_enabled]
    assert len(active) >= 3
    for cfg in active:
        # Resolve base_config too. Feature materialization is selected by the
        # deployed data contract, independently of both command strings.
        if load_config(cfg.config_path).data.factorized_feature_manifest:
            updater = "scripts/update_tw_day_trade_factorized_live.py"
            assert cfg.pre_signal_command == (updater, "--phase", "preopen")
            assert cfg.completed_session_command == (updater, "--phase", "completed")
            continue
        assert cfg.pre_signal_command == (
            "scripts/activate_tw_public_opening_data.py", "--link", "data_tw_public",
        )
        assert cfg.completed_session_command == (
            "scripts/finalize_tw_public_completed_session.py",
        )


def test_daily_downloader_keeps_tw_out_of_legacy_yahoo_tree() -> None:
    script = Path("downloader/run_daily_all_markets.sh").read_text(encoding="utf-8")

    assert 'TW_PUBLIC_OUTPUT_DIR="${TW_PUBLIC_OUTPUT_DIR:-data_tw_public}"' in script
    assert 'TW_PUBLIC_STOCKS_ROOT="${TW_PUBLIC_STOCKS_ROOT:-data_tw_public/stocks}"' in script
    assert 'if [[ " $YAHOO_ASSETS " == *" tw_stocks "* ]]; then' in script
    assert "--no-include-tw-delisted" in script


def test_discord_daily_markets_use_canonical_downloaders_without_audit() -> None:
    expected_downloaders = {
        "us": "downloader/download_alpaca_us_ohlcv.py",
        "forex": "downloader/download_forex_frankfurter.py",
    }
    for market, downloader in expected_downloaders.items():
        cfg = load_market_config(f"services/discord_bot/markets/{market}.yaml")
        assert cfg.pre_signal_command[0] == "{python}"
        command = " ".join(cfg.pre_signal_command)
        assert downloader in command
        assert "--mode daily-update" in command
        assert "audit_ohlcv_data.py" not in command


def test_live_market_config_rejects_unknown_typo_key(tmp_path: Path) -> None:
    path = tmp_path / "tw.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "market": "tw",
                "config_path": "configs/markets/tw.yaml",
                "freshness_max_lag_day": 3,
            }
        ),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match=r"Unknown market config key.*freshness_max_lag_day"):
        load_market_config(path)


def test_live_market_config_rejects_unsupported_nested_keys(tmp_path: Path) -> None:
    path = tmp_path / "tw.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "market": "tw",
                "config_path": "configs/markets/tw.yaml",
                "pre_signal_command": {"command": ["{python}", "downloader/example.py"]},
            }
        ),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match=r"Nested market config key.*pre_signal_command.command"):
        load_market_config(path)


def test_crypto_downloaders_accept_incremental_1m_mode(monkeypatch) -> None:
    monkeypatch.setattr(sys, "argv", ["download_yahoo_ohlcv.py", "--asset", "crypto", "--mode", "incremental"])
    yahoo_args = yahoo.parse_args()
    assert yahoo_args.asset == "crypto"
    assert yahoo_args.mode == "incremental"
    assert yahoo._is_incremental_mode(yahoo_args)

    monkeypatch.setattr(
        sys,
        "argv",
        ["download_okx_perp_daily.py", "--mode", "incremental", "--tail-only"],
    )
    okx_args = okx.parse_args()
    assert okx_args.mode == "incremental"
    assert okx_args.tail_only is True

    monkeypatch.setattr(
        sys,
        "argv",
        ["download_bybit_perp_daily.py", "--mode", "incremental", "--tail-only"],
    )
    bybit_args = bybit.parse_args()
    assert bybit_args.mode == "incremental"
    assert bybit_args.tail_only is True

    monkeypatch.setattr(
        sys,
        "argv",
        [
            "download_bybit_perp_daily.py",
            "--categories",
            "linear",
            "--symbols",
            "BTCUSDT",
            "ETHUSDT",
        ],
    )
    bybit_symbol_args = bybit.parse_args()
    assert bybit_symbol_args.symbols == ["BTCUSDT", "ETHUSDT"]


@pytest.mark.parametrize("module", [okx, bybit])
def test_crypto_existing_info_uses_parquet_footer_without_date_scan(
    tmp_path: Path, monkeypatch, module
) -> None:
    path = tmp_path / "BTCUSDT_features.parquet"
    module.pl.DataFrame(
        {
            "date": [
                "2026-08-20 00:00:00",
                "2026-08-20 00:01:00",
                "2026-08-20 00:02:00",
            ],
            "close": [1.0, 2.0, 3.0],
        }
    ).write_parquet(path, statistics=True)
    monkeypatch.setattr(
        module,
        "_read_date_column",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("footer fast path should avoid reading the date column")
        ),
    )

    info = module._load_existing_candle_info(path)

    assert info.rows == 3
    assert info.interval_ok is True
    assert info.earliest_ms is not None
    assert info.latest_ms == info.earliest_ms + 2 * 60_000


def test_bybit_inventory_retains_delisted_files_without_hiding_rows(
    tmp_path: Path,
) -> None:
    for code, rows in (("CURRENTUSDT", 2), ("DELISTEDUSDT", 3)):
        bybit._write_parquet(
            bybit.pl.DataFrame(
                {"date": [f"2026-08-16 00:{i:02d}:00" for i in range(rows)]}
            ),
            tmp_path / f"{code}_features.parquet",
        )

    inventory = bybit._stored_parquet_inventory(
        tmp_path,
        current_codes={"CURRENTUSDT"},
    )

    assert inventory == {
        "stored_symbol_count": 2,
        "stored_row_count": 5,
        "retained_historical_symbol_count": 1,
        "retained_historical_row_count": 3,
        "retained_historical_symbols": ["DELISTEDUSDT"],
    }


def test_bybit_inventory_reuses_only_unique_current_writer_results(tmp_path, monkeypatch):
    actual_rows = {'CURRENT': 2, 'FAILED': 3, 'DELISTED': 4, 'DUPLICATE': 5, 'UNSEEN': 6}
    for code, rows in actual_rows.items():
        bybit._write_parquet(
            bybit.pl.DataFrame({'date': [f'2026-08-16 00:{i:02d}:00' for i in range(rows)]}),
            tmp_path / f'{code}_features.parquet',
        )
    current_codes = {'CURRENT', 'FAILED', 'DUPLICATE', 'UNSEEN', 'REMOVED'}
    expected = bybit._stored_parquet_inventory(tmp_path, current_codes=current_codes)
    reads = []
    loader = bybit._load_logical_existing_candle_info

    def load(path, **kwargs):
        reads.append(bybit.source_name(path).removesuffix('_features.parquet'))
        return loader(path, **kwargs)

    def result(code, status, rows):
        return bybit.DownloadResult(
            'crypto_bybit_perp', code, code, 'linear', status, rows,
            str(tmp_path / f'{code}_features.parquet'),
        )

    monkeypatch.setattr(bybit, '_load_logical_existing_candle_info', load)
    updated = bybit._stored_parquet_inventory(
        tmp_path, current_codes=current_codes,
        locked_results=[result('CURRENT', 'updated', 2), result('FAILED', 'failed', 0),
                        result('DUPLICATE', 'updated', 100),
                        result('DUPLICATE', 'skipped_up_to_date', 101),
                        result('REMOVED', 'skipped_up_to_date', 400)],
    )
    assert updated == expected
    assert sorted(reads) == ['DELISTED', 'DUPLICATE', 'FAILED', 'UNSEEN']


@pytest.mark.parametrize("base_overlap", [True, False])
def test_bybit_hot_tail_gap_requires_exact_base_coverage(tmp_path, base_overlap):
    from downloader.ohlcv_hot_tail import hot_tail_path

    base = tmp_path / "TEST_features.parquet"
    tail = hot_tail_path(base)
    tail.parent.mkdir()
    dates = [f"2024-01-01 00:{minute:02d}:00" for minute in range(5)]
    bybit.pl.DataFrame({"date": dates[:3] if base_overlap else [dates[0], dates[2]]}).write_parquet(base)
    bybit.pl.DataFrame({"date": [dates[0], *dates[2:]]}).write_parquet(tail)

    result = bybit._load_logical_existing_candle_info(base, require_contiguous=False)
    assert result.interval_ok is base_overlap
    assert result.rows == (5 if base_overlap else 4)


def test_bybit_retries_truncated_http_body(monkeypatch) -> None:
    class Response:
        headers: dict[str, str] = {}

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def read(self, *_args) -> bytes:
            return json.dumps({"retCode": 0, "result": {"list": []}}).encode()

    outcomes = [IncompleteRead(b"partial", 10), Response()]
    monkeypatch.setattr(
        bybit,
        "urlopen",
        lambda *_args, **_kwargs: (
            (_ for _ in ()).throw(outcomes.pop(0))
            if isinstance(outcomes[0], BaseException)
            else outcomes.pop(0)
        ),
    )
    client = bybit.BybitClient(None, max_retries=2, retry_base=0.1)
    monkeypatch.setattr(client.limiter, "wait", lambda: None)
    monkeypatch.setattr(client, "_defer_retry", lambda *_args, **_kwargs: None)

    payload = client.get("/fixture", {})

    assert payload["retCode"] == 0


def test_crypto_downloader_overlap_replaces_existing_tail() -> None:
    existing = okx.pl.DataFrame(
        {
            "date": ["2026-06-22 00:00:00", "2026-06-22 00:01:00"],
            "open": [100.0, 110.0],
            "max": [101.0, 111.0],
            "min": [99.0, 109.0],
            "close": [100.5, 110.5],
            "adjclose": [100.5, 110.5],
            "Trading_Volume": [10.0, 1.0],
        }
    )
    fresh = okx.pl.DataFrame(
        {
            "date": ["2026-06-22 00:00:00", "2026-06-22 00:01:00"],
            "open": [100.0, 110.0],
            "max": [102.0, 112.0],
            "min": [98.0, 108.0],
            "close": [101.0, 111.0],
            "adjclose": [101.0, 111.0],
            "Trading_Volume": [12.0, 20.0],
        }
    )
    effective_start_ms = okx._date_to_ms("2026-06-22", end_of_day=False)

    merged, changed = okx._merge_existing_with_fresh(existing, fresh, effective_start_ms)

    assert changed
    assert merged.height == 2
    assert merged.filter(okx.pl.col("date") == "2026-06-22 00:01:00").select("Trading_Volume").item() == 20.0


def test_crypto_downloader_overlap_preserves_historical_feature_columns() -> None:
    existing = okx.pl.DataFrame(
        {
            "date": ["2026-06-22 00:00:00", "2026-06-22 00:01:00"],
            "open": [100.0, 110.0],
            "max": [101.0, 111.0],
            "min": [99.0, 109.0],
            "close": [100.5, 110.5],
            "adjclose": [100.5, 110.5],
            "Trading_Volume": [10.0, 1.0],
            "okx_open_interest_usd": [1000.0, 1100.0],
        }
    )
    fresh = existing.select(
        [
            "date",
            "open",
            "max",
            "min",
            "close",
            "adjclose",
            "Trading_Volume",
        ]
    ).with_columns(okx.pl.lit(20.0).alias("Trading_Volume"))

    merged, changed = okx._merge_existing_with_fresh(
        existing,
        fresh,
        okx._date_to_ms("2026-06-22", end_of_day=False),
    )

    assert changed
    assert merged["okx_open_interest_usd"].to_list() == [1000.0, 1100.0]
    assert merged["Trading_Volume"].to_list() == [20.0, 20.0]
