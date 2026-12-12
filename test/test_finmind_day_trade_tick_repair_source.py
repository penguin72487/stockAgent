from __future__ import annotations

from datetime import date
import json

import polars as pl
import pytest

from scripts.prepare_finmind_tw_day_trade_tick_repair_source import (
    _tick_minutes, _verify_tick_full_day_shares,
)
from scripts import prepare_finmind_tw_day_trade_tick_repair_source as tick_source
from scripts import repair_tw_day_trade_flat_opening as repair


def _ticks():
    return pl.DataFrame([
        {"date": "2026-11-17", "Time": "09:00:05.000000", "stock_id": "7547",
         "deal_price": 64.1, "volume": 2},
        {"date": "2026-11-17", "Time": "09:00:05.000000", "stock_id": "7547",
         "deal_price": 64.0, "volume": 3},
        {"date": "2026-11-17", "Time": "09:02:10.000000", "stock_id": "7547",
         "deal_price": 63.9, "volume": 1},
        {"date": "2026-11-17", "Time": "13:30:00.000000", "stock_id": "7547",
         "deal_price": 53.0, "volume": 4},
    ])


def test_tick_fallback_preserves_source_order_sparse_minutes_and_auction():
    bars = _tick_minutes(_ticks(), day="2026-11-17", symbols={"7547"})
    assert bars["minute"].to_list() == ["09:00:00", "09:02:00", "13:30:00"]
    first = bars.row(0, named=True)
    assert (first["open"], first["high"], first["low"], first["close"], first["volume"]) == (
        64.1, 64.1, 64.0, 64.0, 5.0)
    assert bars.row(2, named=True)["close"] == 53.0


def test_tick_fallback_excludes_separate_afterhours_matching():
    rows = _ticks().to_dicts()
    rows.append({"date": "2026-11-17", "Time": "14:30:00.000000",
                 "stock_id": "7547", "deal_price": 52.5, "volume": 9})
    bars = _tick_minutes(pl.DataFrame(rows), day="2026-11-17", symbols={"7547"})
    assert bars["minute"].to_list() == ["09:00:00", "09:02:00", "13:30:00"]
    assert bars["volume"].sum() == 10
    exact = _verify_tick_full_day_shares(pl.DataFrame(rows), symbols={"7547"},
        official={"7547": {"venue": "tpex", "volume_shares": 10000}})
    assert exact["equal_symbols"] == ["7547"]
    assert exact["same_scope_completeness_claim"] is False
    assert exact["tpex_afterhours_excluded_from_daily_comparison"] == [
        {"symbol": "7547", "shares": 9000.0}]
    broader = _verify_tick_full_day_shares(pl.DataFrame(rows), symbols={"7547"},
        official={"7547": {"venue": "tpex", "volume_shares": 10041}})
    assert broader["below_venue_daily_symbols"] == [{
        "symbol": "7547", "tick_shares": 10000.0,
        "official_venue_daily_shares": 10041.0, "difference_shares": 41.0}]
    twse = _verify_tick_full_day_shares(pl.DataFrame(rows), symbols={"7547"},
        official={"7547": {"venue": "twse", "volume_shares": 19000}})
    assert twse["equal_symbols"] == ["7547"]
    assert twse["tpex_afterhours_excluded_from_daily_comparison"] == []
    with pytest.raises(ValueError, match="exceeds official venue daily shares"):
        _verify_tick_full_day_shares(pl.DataFrame(rows), symbols={"7547"},
            official={"7547": {"venue": "tpex", "volume_shares": 9000}})


def test_tpex_7777_and_6925_afterhours_are_not_regular_daily_volume():
    ticks = pl.DataFrame([
        {"stock_id": "7777", "Time": "09:01:00.000000", "volume": 720},
        {"stock_id": "7777", "Time": "13:30:00.000000", "volume": 30},
        {"stock_id": "7777", "Time": "14:30:00.000000", "volume": 1},
        {"stock_id": "6925", "Time": "09:01:00.000000", "volume": 3824},
        {"stock_id": "6925", "Time": "13:30:00.000000", "volume": 12},
        {"stock_id": "6925", "Time": "14:30:00.000000", "volume": 2},
    ])
    proof = _verify_tick_full_day_shares(ticks, symbols={"7777", "6925"},
        official={"7777": {"venue": "tpex", "volume_shares": 750000},
                  "6925": {"venue": "tpex", "volume_shares": 3836000}})
    assert proof["equal_symbols"] == ["6925", "7777"]
    assert proof["tpex_afterhours_excluded_from_daily_comparison"] == [
        {"symbol": "6925", "shares": 2000.0},
        {"symbol": "7777", "shares": 1000.0}]


@pytest.mark.parametrize("defect", ["missing_symbol", "bad_price", "bad_volume", "auction_gap"])
def test_tick_fallback_rejects_missing_or_unmatched_source(defect):
    data = _ticks()
    if defect == "missing_symbol":
        symbols = {"7547", "7584"}
    else:
        symbols = {"7547"}
        rows = data.to_dicts()
        if defect == "bad_price":
            rows[0]["deal_price"] = 0.0
        elif defect == "bad_volume":
            rows[0]["volume"] = -1
        else:
            rows[0]["Time"] = "13:27:05.000000"
        data = pl.DataFrame(rows)
    with pytest.raises(ValueError):
        _tick_minutes(data, day="2026-11-17", symbols=symbols)


def test_repair_pins_exact_verified_tick_projection(tmp_path, monkeypatch):
    marker = tmp_path / tick_source.MANIFEST
    marker.write_text(json.dumps({"contract": tick_source.CONTRACT}))
    output = tmp_path / "data.parquet"
    output.write_bytes(b"projected")
    native = tmp_path / "native.parquet"
    native.write_bytes(b"native")
    proof = {"contract": tick_source.CONTRACT, "session_date": "2026-11-17",
        "summary": {"tick_fallback_symbols": ["7547"]},
        "output": {"path": str(output), "sha256": repair._sha256(output)},
        "source_pins": [{"path": str(native), "sha256": repair._sha256(native)}]}
    monkeypatch.setattr(tick_source, "verify", lambda _root: proof)
    sources, pins = repair._verified_finmind_replay_sources([str(tmp_path)], date(2026, 11, 17))
    assert sources[0]["contract"] == tick_source.CONTRACT
    assert {item["path"] for item in pins} == {str(marker), str(output), str(native)}
    repair._assert_source_pins(pins)
    native.write_bytes(b"mutated")
    with pytest.raises(RuntimeError, match="repair source changed"):
        repair._assert_source_pins(pins)
