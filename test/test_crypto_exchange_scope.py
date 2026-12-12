from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from downloader.artifact_io import sha256_file
from scripts import build_bybit_venue_daily_features as venue_builder
from scripts.build_bybit_venue_daily_features import build
from stockagent.config import load_config
from stockagent.data.crypto_exchange_scope import validate_crypto_exchange_scope
from stockagent.data.polars_io import read_parquet
from stockagent.data.working_parquet import migrate_existing_tables, source_is_file, write_working_parquet


@pytest.mark.parametrize('kind', ['repaired', 'midnight'])
def test_registered_bybit_view_resolves_service_cache_only_after_alias_match(tmp_path, monkeypatch, kind):
    from stockagent.data import crypto_exchange_scope as scope

    (tmp_path / 'artifacts').mkdir()
    service_cache = tmp_path / 'service_data/cache'
    service_cache.mkdir(parents=True)
    (tmp_path / 'artifacts/cache').symlink_to(service_cache, target_is_directory=True)
    relative = scope.BYBIT_REPAIR_VIEW if kind == 'repaired' else scope.BYBIT_MIDNIGHT_VIEW
    resolved_view = (tmp_path / relative).resolve()
    calls = []
    monkeypatch.setattr(scope, 'validate_bybit_repair_view' if kind == 'repaired' else 'validate_bybit_midnight_view',
                        lambda path, *, venue_root: calls.append((path, venue_root)))
    data = {'crypto_exchange_scope': 'bybit', 'parquet_root': relative,
            'use_external_features': False, 'use_tw_public_features': False,
            'use_tw_public_rules': False, 'feature_include': ['close_logret_1d'],
            'feature_availability_indicators': []}
    validate_crypto_exchange_scope(data, repo_root=tmp_path, check_schema=True)
    assert calls == [(resolved_view, (tmp_path / 'data_bybit').resolve())]
    data['parquet_root'] = str(resolved_view)
    with pytest.raises(ValueError, match='parquet_root'):
        validate_crypto_exchange_scope(data, repo_root=tmp_path)


@pytest.mark.parametrize("name,venue", [
    ("bybit_perpetual_daily_0005_historical_pit_v1.yaml", "bybit"),
    (
        "bybit_perpetual_daily_0005_historical_public_pit_"
        "learned_cash_trajectory_v4.yaml",
        "bybit",
    ),
    ("okx_1m_venue_only_v1.yaml", "okx"),
    ("binance_1m_venue_only_v1.yaml", "binance"),
])
def test_single_venue_configs_are_scoped(name: str, venue: str) -> None:
    root = Path(__file__).resolve().parents[1]
    config = load_config(root / "configs/markets" / name)
    assert config.data.crypto_exchange_scope == venue
    validate_crypto_exchange_scope(config.data, repo_root=root)


@pytest.mark.parametrize("name", [
    "bybit_perpetual_daily_0005_historical_pit_v1.yaml",
    "bybit_perpetual_daily_0005_historical_public_pit_learned_cash_trajectory_v4.yaml",
])
def test_retained_external_feature_contract_matches_scoped_config(name: str) -> None:
    root = Path(__file__).resolve().parents[1]
    config = load_config(root / "configs/markets" / name)
    source = root / config.data.external_feature_path
    receipt = source.with_name(f"{source.stem}_summary.json")
    if not source_is_file(source) and not receipt.exists():
        pytest.skip("integration requires the retained Bybit feature table and source receipt")
    validate_crypto_exchange_scope(config.data, repo_root=root, check_schema=True)


def test_scope_rejects_cross_venue_path_and_feature(tmp_path: Path) -> None:
    source = tmp_path / "data_okx/1m"
    source.mkdir(parents=True)
    data = {
        "crypto_exchange_scope": "okx", "parquet_root": str(source),
        "use_external_features": False, "external_feature_path": "",
        "use_tw_public_features": False, "use_tw_public_rules": False,
        "feature_include": ["close_logret_1d", "crypto_binance_funding_rate"],
        "feature_availability_indicators": [],
    }
    with pytest.raises(ValueError, match="out-of-scope"):
        validate_crypto_exchange_scope(data, repo_root=tmp_path)
    data["feature_include"] = ["*"]
    with pytest.raises(ValueError, match="out-of-scope"):
        validate_crypto_exchange_scope(data, repo_root=tmp_path)
    data["feature_include"] = ["close_logret_1d"]
    data["parquet_root"] = str(tmp_path / "data_binance/1m")
    with pytest.raises(ValueError, match="parquet_root"):
        validate_crypto_exchange_scope(data, repo_root=tmp_path)


def test_historical_public_scope_rejects_prospective_snapshot_families(
    tmp_path: Path,
) -> None:
    source = tmp_path / "data_bybit/perpetual_daily"
    source.mkdir(parents=True)
    data = {
        "crypto_exchange_scope": "bybit",
        "crypto_information_scope": "historical_public_pit",
        "parquet_root": str(source),
        "use_external_features": False,
        "external_feature_path": "",
        "use_tw_public_features": False,
        "use_tw_public_rules": False,
        "feature_include": [
            "close_logret_1d",
            "crypto_public_coingecko_market_cap_log1p",
        ],
        "feature_availability_indicators": [],
    }
    with pytest.raises(ValueError, match="out-of-scope"):
        validate_crypto_exchange_scope(data, repo_root=tmp_path)


def test_scope_rejects_hidden_foreign_external_schema(tmp_path: Path) -> None:
    source = tmp_path / "data_bybit/perpetual_daily"
    source.mkdir(parents=True)
    external = tmp_path / "data_bybit/public_features/bybit_venue_daily.parquet"
    external.parent.mkdir(parents=True)
    pl.DataFrame({
        "date": ["2024-01-01"], "symbol": ["BTCUSDT"],
        "crypto_bybit_funding": [0.01], "crypto_okx_hidden": [0.02],
    }).write_parquet(external)
    data = {
        "crypto_exchange_scope": "bybit", "parquet_root": str(source),
        "use_external_features": True, "external_feature_path": str(external),
        "use_tw_public_features": False, "use_tw_public_rules": False,
        "feature_include": ["close_logret_1d", "crypto_bybit_funding"],
        "feature_availability_indicators": ["crypto_bybit_funding"],
    }
    with pytest.raises(ValueError, match="out-of-scope columns"):
        validate_crypto_exchange_scope(data, repo_root=tmp_path, check_schema=True)


def test_scope_preserves_receipt_for_verified_legacy_migration_only(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "stockagent.data_sync.cache_capacity.acquisition_dispatch_status",
        lambda *args, **kwargs: {"state": "admitted"},
    )
    external = tmp_path / "data_bybit/public_features/bybit_venue_daily.parquet"
    external.parent.mkdir(parents=True)
    frame = pl.DataFrame({"date": ["2024-01-01"], "symbol": ["BTCUSDT"], "crypto_bybit_funding": [0.01]})
    frame.write_parquet(external)
    external.with_name(f"{external.stem}_summary.json").write_text(json.dumps({
        "output_sha256": sha256_file(external), "output_rows": 1,
        "output_columns": frame.columns, "exchange_scope": "bybit",
    }))
    data = {
        "crypto_exchange_scope": "bybit", "parquet_root": "data_bybit/perpetual_daily",
        "use_external_features": True, "external_feature_path": str(external),
        "feature_include": ["crypto_bybit_funding"], "feature_availability_indicators": ["crypto_bybit_funding"],
    }

    migration = migrate_existing_tables([external], source_identity={"provider": "bybit", "contract": "local_working_migration_v1"})

    assert len(migration["migrated"]) == 1
    validate_crypto_exchange_scope(data, repo_root=tmp_path, check_schema=True)
    write_working_parquet(external, frame.with_columns(pl.lit(0.02).alias("crypto_bybit_funding")))
    with pytest.raises(ValueError, match="external feature bytes do not match venue receipt"):
        validate_crypto_exchange_scope(data, repo_root=tmp_path, check_schema=True)


def test_bybit_venue_builder_outputs_only_own_funding(tmp_path: Path) -> None:
    daily = tmp_path / "data_bybit/perpetual_daily"
    daily.mkdir(parents=True)
    (daily / "materialize_summary.json").write_text(
        json.dumps({"contract_version": 6, "failed_symbols": []}), encoding="utf-8"
    )
    pl.DataFrame({
        "date": ["2024-01-01"],
        "funding_rate_sum_previous_session": [0.001],
        "funding_cashflow_coefficient_previous_session": [0.001],
        "funding_last_rate_previous_session": [0.001],
        "funding_age_hours_at_decision": [2.0],
        "funding_event_count_previous_session": [3],
        "crypto_okx_hidden": [10.0],
    }).write_parquet(daily / "BTCUSDT_features.parquet")
    output = tmp_path / "data_bybit/public_features/bybit_venue_daily.parquet"
    result = build(daily, output)
    assert result["exchange_scope"] == "bybit"
    assert result["output_rows"] == 1
    assert result["elapsed_seconds_before_summary"] >= 0
    assert result["stage_seconds"]["source_load"] >= 0
    assert result["started_at_utc"] <= result["ended_at_utc"]
    assert set(read_parquet(output).columns) == {
        "date", "symbol", "crypto_bybit_funding_rate_sum_1d",
        "crypto_bybit_funding_realized_annualized",
        "crypto_bybit_funding_cashflow_coefficient_1d",
        "crypto_bybit_funding_last_rate", "crypto_bybit_funding_age_hours",
        "crypto_bybit_funding_event_count_1d", "crypto_bybit_funding_available",
    }
    validate_crypto_exchange_scope(
        load_config(Path(__file__).resolve().parents[1] / "configs/markets/bybit_perpetual_daily_0005_historical_pit_v1.yaml").data,
        repo_root=tmp_path, check_schema=True,
    )


def test_bybit_venue_quality_failure_preserves_prior_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    daily = tmp_path / "perpetual_daily"
    daily.mkdir()
    (daily / "materialize_summary.json").write_text(
        json.dumps({"contract_version": 6, "failed_symbols": []}), encoding="utf-8"
    )
    pl.DataFrame({
        "date": ["2024-01-01"],
        "funding_rate_sum_previous_session": [0.001],
        "funding_cashflow_coefficient_previous_session": [0.001],
        "funding_last_rate_previous_session": [0.001],
        "funding_age_hours_at_decision": [2.0],
        "funding_event_count_previous_session": [3],
    }).write_parquet(daily / "BTCUSDT_features.parquet")
    output = tmp_path / "bybit_venue_daily.parquet"
    output.write_bytes(b"prior canonical output")

    def fail_quality(_frame: pl.DataFrame) -> pl.DataFrame:
        raise RuntimeError("quality calculation failed")

    monkeypatch.setattr(venue_builder, "_feature_quality_rows", fail_quality)
    with pytest.raises(RuntimeError, match="quality calculation failed"):
        build(daily, output)
    assert output.read_bytes() == b"prior canonical output"
