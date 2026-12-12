from datetime import date

import polars as pl
import pytest

from scripts.build_tw_day_trade_historical_price_limits import (
    _official_sessions,
    _corporate_references,
    _tpex_next_limits,
    build_explicit_tpex_gap_rows,
    build_snapshot,
    preserve_mis_limits_and_add_official_gaps,
)
from stockagent.data.working_parquet import store_table


def test_tpex_next_limits_use_selected_working_generation(tmp_path):
    source = tmp_path / "data_tw_public" / "tpex_daily.parquet"
    source.parent.mkdir()
    legacy = pl.DataFrame({
        "date": [date(2026, 11, 12)], "代號": ["2719"],
        "次日參考價": ["16.0"], "次日漲停價": ["17.6"],
        "次日跌停價": ["14.4"], "_url": ["https://example.test/old"],
    })
    legacy.write_parquet(source)
    current = pl.DataFrame({
        "date": [date(2026, 11, 13)], "代號": ["2719"],
        "次日參考價": ["17.5"], "次日漲停價": ["19.3"],
        "次日跌停價": ["15.8"], "_url": ["https://example.test/current"],
    })
    store_table(source, current.to_arrow(), source_identity={"provider": "test"}, partition_rows=1)

    assert _official_sessions((source,)) == [date(2026, 11, 13)]
    assert _tpex_next_limits(source, date(2026, 11, 13)) == {
        "2719": {
            "reference_price": 17.5, "upper_limit_price": 19.3,
            "lower_limit_price": 15.8, "source_url": "https://example.test/current",
        },
    }


def test_corporate_reference_uses_selected_working_generation(tmp_path):
    source = tmp_path / "data_tw_public" / "corporate.parquet"
    source.parent.mkdir()
    legacy = pl.DataFrame({
        "date": [date(2026, 11, 12)], "symbol": ["2330"],
        "market": ["twse"], "reference_price": [900.0],
        "source_url": ["https://example.test/old"],
    })
    legacy.write_parquet(source)
    current = legacy.with_columns(
        pl.lit(date(2026, 11, 16)).alias("date"),
        pl.lit(910.0).alias("reference_price"),
    )
    store_table(source, current.to_arrow(), source_identity={"provider": "test"}, partition_rows=1)

    assert _corporate_references(source) == {
        (date(2026, 11, 16), "2330"): current.row(0, named=True),
    }


def test_explicit_tpex_limits_do_not_require_optional_reference(monkeypatch, tmp_path):
    from scripts import build_tw_day_trade_historical_price_limits as limits

    monkeypatch.setattr(limits, "_official_aggregate_daily_rows", lambda _a, _b, day: (
        {"2719": {"_official_source": "tpex_daily_ohlcv", "open": 17.5}}
        if day == date(2026, 11, 16) else {}
    ))
    monkeypatch.setattr(limits, "_tpex_next_limits", lambda _path, _day: {
        "2719": {"reference_price": None, "upper_limit_price": 19.3,
                 "lower_limit_price": 15.8, "source_url": "https://example.test/current"},
    })

    frame, proof = build_snapshot(
        trading_date=date(2026, 11, 16), previous_session=date(2026, 11, 13),
        twse_path=tmp_path / "twse.parquet", tpex_path=tmp_path / "tpex.parquet",
        corporate={},
    )
    assert proof["omitted_symbols"] == []
    assert frame.select("reference_price", "upper_limit_price", "lower_limit_price").row(0) == (
        None, 19.3, 15.8,
    )


def test_mis_bounds_survive_formula_disagreement_and_only_gaps_are_added():
    baseline = pl.DataFrame({
        "trading_date": ["2026-11-16"], "symbol": ["00631L"],
        "reference_price": [31.92], "upper_limit_price": [38.3],
        "lower_limit_price": [25.54], "prepared_at": ["09:00"],
        "source": ["twse_tpex:mis_static_limits"],
    })
    reconstructed = pl.DataFrame({
        "trading_date": ["2026-11-16", "2026-11-16"],
        "symbol": ["00631L", "2719"], "reference_price": [31.92, None],
        "upper_limit_price": [35.1, 19.3], "lower_limit_price": [28.75, 15.8],
        "prepared_at": ["15:00", "15:00"],
        "source": ["twse:prior_official_close_plus_dated_limit_rule",
                   "tpex:prior_session_explicit_next_day_limits"],
    })

    combined, proof = preserve_mis_limits_and_add_official_gaps(
        baseline, reconstructed, date(2026, 11, 16),
    )
    assert combined.select("symbol", "upper_limit_price", "lower_limit_price").to_dicts() == [
        {"symbol": "00631L", "upper_limit_price": 38.3, "lower_limit_price": 25.54},
        {"symbol": "2719", "upper_limit_price": 19.3, "lower_limit_price": 15.8},
    ]
    assert proof == {"mis_rows_preserved": 1, "official_gap_rows_added": 1,
                     "mis_only_rows_preserved": 0,
                     "overlapping_formula_disagreements_preserved_as_mis": 1}


def test_explicit_tpex_scope_does_not_invent_etf_bounds_or_use_missing_data(monkeypatch, tmp_path):
    from scripts import build_tw_day_trade_historical_price_limits as limits

    day, previous = date(2026, 11, 18), date(2026, 11, 17)
    monkeypatch.setattr(limits, "_official_aggregate_daily_rows", lambda *_: {
        symbol: {"_official_source": "tpex_daily_ohlcv"} for symbol in ("00758B", "5523", "1234")
    })
    monkeypatch.setattr(limits, "_tpex_next_limits", lambda _path, date_arg: {
        "00758B": {"reference_price": None, "upper_limit_price": 9999.95,
                   "lower_limit_price": 0.01, "source_url": f"https://example.test/{date_arg}"},
        "5523": {"reference_price": None, "upper_limit_price": 33.20,
                 "lower_limit_price": 27.20, "source_url": f"https://example.test/{date_arg}"},
    })
    kw = {"trading_date": day, "previous_session": previous, "twse_path": tmp_path / "twse.parquet",
          "tpex_path": tmp_path / "tpex.parquet", "corporate": {(day, "00758B"): {"reference_price": 50.18}}}
    table, proof = build_explicit_tpex_gap_rows(symbols={"00758B", "5523"}, **kw)

    assert table.select("symbol", "reference_price", "upper_limit_price", "lower_limit_price").rows() == [
        ("00758B", 50.18, None, None), ("5523", None, 33.20, 27.20)
    ]
    assert proof["official_no_finite_limits"] == ["00758B"]
    with pytest.raises(RuntimeError, match="not established"):
        build_explicit_tpex_gap_rows(symbols={"1234"}, **kw)
