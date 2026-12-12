from __future__ import annotations

from datetime import datetime
import json
import os
from pathlib import Path
from types import SimpleNamespace
import weakref

import numpy as np
import polars as pl
import pytest
from stockagent.live import signal_engine

from stockagent.backtest.simulator import HoldingsRecord, holding_record_abs_sort_key
from stockagent.config import DataConfig, TrainingConfig
from stockagent.data.panel import PanelData
from stockagent.live.market_config import LiveMarketConfig
from stockagent.live.portfolio_state import build_rebalance_rows, classify_rebalance_action, estimate_drifted_weights
from stockagent.live.quote_provider import PriceSnapshot
from stockagent.live.report_formatter import INVESTMENT_WARNING, format_signal_message
from stockagent.live.signal_engine import (
    LIVE_SIGNAL_WEIGHTS_NAME,
    _build_decision_rows,
    _daily_bar_timestamp,
    _daily_price_timestamp,
    _day_trade_same_session_quote_observed_mask,
    _day_trade_live_model_window,
    _date_string,
    _decision_weights_timestamp,
    _live_weights_has_date,
    _load_previous_weights,
    _live_panel_cache_key,
    _live_panel_load_workers,
    _opening_price_receipt_timing,
    _previous_usable_panel_date,
    _price_snapshot,
    _require_supported_live_execution,
    _resolve_usable_panel_index,
    _top_position_rows_from_weights,
    _weights_history_has_date,
    write_live_weights_history,
)
from stockagent.live.portfolio_history import load_portfolio_history
from stockagent.live.stock_history import load_stock_history
import stockagent.live.signal_engine as signal_engine


@pytest.fixture(autouse=True)
def _isolate_opening_quote_receipts(monkeypatch, tmp_path):
    monkeypatch.setenv("STOCKAGENT_TW_OPENING_SNAPSHOT_ROOT", str(tmp_path / "opening_receipts"))


@pytest.mark.parametrize("prefetch_age,own_work", [(0., .004), (.3, .004), (2., .021)])
def test_post_quote_prepare_clock_separates_local_work_without_hiding_quote_age(prefetch_age, own_work):
    result = signal_engine._post_quote_prepare_timing(quote_finished=10.,
        local_input_started=10. + prefetch_age, inference_started=10. + prefetch_age + own_work)
    assert result["pre_inference_prepare_ms"] == pytest.approx((prefetch_age + own_work) * 1000)
    assert result["quote_age_before_local_prepare_ms"] == pytest.approx(prefetch_age * 1000)
    assert result["post_quote_local_prepare_ms"] == pytest.approx(own_work * 1000)
    assert result["pre_inference_prepare_ms"] == pytest.approx(
        result["quote_age_before_local_prepare_ms"] + result["post_quote_local_prepare_ms"])
    assert result["prepare_clock_contract"] == "quote_age_split_local_input_work_v1"


def test_first_completed_source_observations_do_not_evict_other_prepared_modes(monkeypatch, tmp_path):
    monkeypatch.setattr(signal_engine, "_LIVE_COMPLETED_SOURCE_IDENTITIES", {})
    retained_panel = object()
    monkeypatch.setattr(signal_engine, "_LIVE_PANEL_CACHE", {"source-bound-panel": retained_panel})
    epoch = signal_engine.live_panel_cache_epoch()
    clears = []
    monkeypatch.setattr(signal_engine, "clear_live_panel_memory_cache", lambda: clears.append(True))
    for index in range(6):
        path = tmp_path / f"mode-{index}.yaml"
        assert signal_engine._observe_completed_panel_identity(path, f"source-{index}") is False
        assert signal_engine._observe_completed_panel_identity(path, f"source-{index}") is False
    assert clears == []
    assert signal_engine._LIVE_PANEL_CACHE["source-bound-panel"] is retained_panel
    assert signal_engine.live_panel_cache_epoch() == epoch


def test_changed_completed_source_retains_global_invalidation_and_epoch_fence(monkeypatch, tmp_path):
    monkeypatch.setattr(signal_engine, "_LIVE_COMPLETED_SOURCE_IDENTITIES", {})
    path = tmp_path / "mode.yaml"
    signal_engine.clear_live_panel_memory_cache()
    try:
        epoch = signal_engine.live_panel_cache_epoch()
        assert signal_engine._observe_completed_panel_identity(path, "original") is False
        assert signal_engine.live_panel_cache_epoch() == epoch
        signal_engine._LIVE_PANEL_CACHE["old-panel"] = object()
        assert signal_engine._observe_completed_panel_identity(path, "corrected") is True
        assert signal_engine.live_panel_cache_epoch() == epoch + 1
        assert signal_engine._LIVE_PANEL_CACHE == {}
        assert signal_engine._observe_completed_panel_identity(path, "corrected") is False
        assert signal_engine.live_panel_cache_epoch() == epoch + 1
        assert signal_engine._observe_completed_panel_identity(path, "original") is True
        assert signal_engine.live_panel_cache_epoch() == epoch + 2
    finally:
        signal_engine.clear_live_panel_memory_cache()


def test_live_panel_workers_are_bounded_by_host_capacity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("STOCKAGENT_LIVE_PANEL_LOAD_WORKERS", raising=False)
    monkeypatch.setattr(signal_engine.os, "cpu_count", lambda: 16)

    assert _live_panel_load_workers(112) == 8
    assert _live_panel_load_workers(6) == 6
    assert _live_panel_load_workers(1) == 1
    assert _live_panel_load_workers(0) == 0


def test_idle_live_cuda_cache_release_is_noop_when_no_models(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cleared: list[bool] = []
    monkeypatch.setattr(signal_engine, "_LIVE_MODEL_CACHE", {})
    monkeypatch.setattr(signal_engine, "_LIVE_CUDA_CACHE_RELEASE_PENDING", False)
    monkeypatch.setattr(signal_engine, "_live_inference_cpu_cache_retained", lambda: False)
    monkeypatch.setattr(
        signal_engine,
        "clear_live_inference_memory_cache",
        lambda: cleared.append(True),
    )
    assert signal_engine.release_idle_live_cuda_cache() is False
    assert cleared == []


def test_idle_live_cuda_cache_release_returns_allocator_memory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    models = {"model": object()}
    events: list[str] = []
    monkeypatch.setattr(signal_engine, "_LIVE_MODEL_CACHE", models)
    monkeypatch.setattr(signal_engine, "_LIVE_CUDA_CACHE_RELEASE_PENDING", False)

    def clear() -> None:
        models.clear()
        events.append("clear")

    monkeypatch.setattr(signal_engine, "clear_live_inference_memory_cache", clear)
    monkeypatch.setattr(signal_engine.torch.cuda, "is_initialized", lambda: True)
    monkeypatch.setattr(signal_engine.torch.cuda, "synchronize", lambda: events.append("synchronize"))
    monkeypatch.setattr(signal_engine.torch._C, "_cuda_clearCublasWorkspaces",
                        lambda: events.append("clear_blas_workspaces"))
    monkeypatch.setattr(
        signal_engine.torch.cuda,
        "empty_cache",
        lambda: events.append("empty_cache"),
    )
    monkeypatch.setattr(signal_engine.torch.accelerator, "empty_host_cache",
                        lambda: events.append("empty_host_cache"))
    assert signal_engine.release_idle_live_cuda_cache() is True
    assert events == ["clear", "synchronize", "clear_blas_workspaces", "empty_cache", "empty_host_cache"]


def test_live_panel_worker_override_is_a_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("STOCKAGENT_LIVE_PANEL_LOAD_WORKERS", "4")
    monkeypatch.setattr(signal_engine.os, "cpu_count", lambda: 16)

    assert _live_panel_load_workers(112) == 4
    assert _live_panel_load_workers(2) == 2


def test_live_tail_cache_version_only_changes_for_open_gap_consumers(tmp_path):
    cfg = SimpleNamespace(data=SimpleNamespace(parquet_root=tmp_path))
    key = signal_engine._live_panel_disk_backend_key
    standard = key(cfg, live_tail_rows=48, panel_kwargs={"feature_include": ["close_raw"]})
    gap = key(cfg, live_tail_rows=48, panel_kwargs={
        "feature_include": ["close_raw", "next_session_open_gap_logret"]})
    excluded = key(cfg, live_tail_rows=48, panel_kwargs={
        "feature_include": ["close_raw", "next_session_open_gap_logret"],
        "feature_exclude": ["next_session_open_gap_logret"]})
    assert standard.startswith("live-tail-v1:")
    assert gap.startswith("live-tail-v2-aligned-gap:")
    assert excluded.startswith("live-tail-v1:")


def test_realtime_daily_decision_uses_quote_time_for_weights_history() -> None:
    assert _decision_weights_timestamp(
        panel_data_date="2026-07-16",
        resolved_asof="2026-07-17 11:05:24",
        uses_realtime_daily_prices=True,
    ) == "2026-07-17 11:05:24"
    assert _decision_weights_timestamp(
        panel_data_date="2026-07-16",
        resolved_asof="2026-07-17 11:05:24",
        uses_realtime_daily_prices=False,
    ) == "2026-07-16"


def test_day_trade_live_window_uses_current_open_without_incomplete_daily_bar() -> None:
    panel = PanelData(
        dates=np.array(["2026-07-16", "2026-07-17"], dtype="datetime64[D]"),
        symbols=["2330", "HALT"],
        feature_names=["base", "next_session_open_gap_logret"],
        features=np.zeros((2, 2, 2), dtype=np.float32),
        returns_1d=np.zeros((2, 2), dtype=np.float32),
        tradable_mask=np.ones((2, 2), dtype=bool),
        alive_mask=np.ones((2, 2), dtype=bool),
        benchmark_returns=np.zeros((2,), dtype=np.float32),
        close_prices=np.array([[90.0, 40.0], [100.0, 50.0]], dtype=np.float32),
    )
    snapshot = PriceSnapshot(
        prices=np.array([105.0, 50.0]),
        source="twse_tpex:mis",
        timestamp="2026-07-21T04:10:43+00:00",
        available_count=2,
        open_prices=np.array([102.0, np.nan]),
    )

    window, cutoff, decision_time, live_session, observed_open = _day_trade_live_model_window(
        panel,
        panel_idx=1,
        lookback=2,
        price_snapshot=snapshot,
        resolved_asof="2026-07-21 12:10:46",
        source_timezone="Asia/Taipei",
    )

    assert cutoff == "2026-07-17"
    assert decision_time == "2026-07-21 12:10:43"
    assert live_session
    assert observed_open.tolist() == [True, False]
    assert np.isclose(window[-1, 0, 1], np.log(102.0 / 100.0))
    assert window[-1, 1, 1] == 0.0
    assert np.array_equal(window[:, :, 0], panel.features[:, :, 0])


def test_live_open_gap_uses_exact_cached_training_price_precision_without_mutating_quote() -> None:
    from stockagent.data.panel import _append_day_trade_open_gap_feature

    closes = np.array([[35.4, 25.6, 56.3], [38.9, 27.8, 59.1]], dtype=np.float32)
    opens = np.array([[32.45, 23.35, 55.5], [38.9, 27.8, 59.1]], dtype=np.float32)
    common = dict(symbols=["6103", "6226", "6547"], feature_names=["base"],
                  returns_1d=np.zeros((2, 3), dtype=np.float32),
                  tradable_mask=np.ones((2, 3), dtype=bool),
                  alive_mask=np.ones((2, 3), dtype=bool),
                  benchmark_returns=np.zeros(2, dtype=np.float32),
                  close_prices=closes, open_prices=opens)
    historical = PanelData(dates=np.array(["2026-08-25", "2026-08-26"], dtype="datetime64[D]"),
                           features=np.zeros((2, 3, 1), dtype=np.float32), **common)
    _append_day_trade_open_gap_feature(historical)
    live = PanelData(dates=historical.dates[:1], symbols=common["symbols"],
                     feature_names=historical.feature_names,
                     features=historical.features[:1].copy(),
                     returns_1d=historical.returns_1d[:1],
                     tradable_mask=historical.tradable_mask[:1],
                     alive_mask=historical.alive_mask[:1],
                     benchmark_returns=historical.benchmark_returns[:1],
                     close_prices=historical.close_prices[:1])
    raw_opens = np.array([38.9, 27.8, 59.1], dtype=np.float64)
    snapshot = PriceSnapshot(prices=raw_opens.copy(), open_prices=raw_opens.copy(),
                             source="twse_tpex:mis", timestamp="2026-08-26T09:00:00+08:00")
    window, _, _, live_session, observed = _day_trade_live_model_window(
        live, panel_idx=0, lookback=1, price_snapshot=snapshot,
        resolved_asof="2026-08-26 09:00:00", source_timezone="Asia/Taipei")
    assert live_session and observed.tolist() == [True, True, True]
    np.testing.assert_array_equal(window[-1, :, 1].view(np.uint32),
                                  historical.features[0, :, 1].view(np.uint32))
    np.testing.assert_array_equal(snapshot.open_prices, raw_opens)
    assert snapshot.open_prices.dtype == np.float64


def test_day_trade_live_window_can_use_only_fresh_latest_quote_rows() -> None:
    panel = PanelData(
        dates=np.array(["2026-07-16", "2026-07-17"], dtype="datetime64[D]"),
        symbols=["2330", "MISS"],
        feature_names=["base", "next_session_open_gap_logret"],
        features=np.zeros((2, 2, 2), dtype=np.float32),
        returns_1d=np.zeros((2, 2), dtype=np.float32),
        tradable_mask=np.ones((2, 2), dtype=bool),
        alive_mask=np.ones((2, 2), dtype=bool),
        benchmark_returns=np.zeros((2,), dtype=np.float32),
        close_prices=np.array([[90.0, 40.0], [100.0, 50.0]], dtype=np.float32),
    )
    snapshot = PriceSnapshot(
        # MISS deliberately contains the panel fallback and must not enter the
        # latest-quote model observation because available_mask is false.
        prices=np.array([105.0, 50.0]),
        source="twse_tpex:mis",
        timestamp="2026-07-21T04:10:43+00:00",
        available_count=1,
        available_mask=np.array([True, False]),
        open_prices=np.array([102.0, 49.0]),
        timestamps_ms=np.array(
            [
                int(
                    datetime.fromisoformat("2026-07-21T12:10:43+08:00").timestamp()
                    * 1000
                ),
                0,
            ],
            dtype=np.int64,
        ),
    )

    window, _cutoff, _decision, live_session, observed = (
        _day_trade_live_model_window(
            panel,
            panel_idx=1,
            lookback=2,
            price_snapshot=snapshot,
            resolved_asof="2026-07-21 12:10:46",
            source_timezone="Asia/Taipei",
            model_observation="latest_quote",
        )
    )

    assert live_session
    assert observed.tolist() == [True, False]
    assert np.isclose(window[-1, 0, 1], np.log(105.0 / 100.0))
    assert window[-1, 1, 1] == 0.0


def test_confirmed_no_first_print_uses_previous_close_only_for_model_not_open_or_fill():
    stamp = int(datetime.fromisoformat("2026-10-16T09:00:00.100+08:00").timestamp() * 1000)
    panel = PanelData(
        dates=np.array(["2026-10-15"], dtype="datetime64[D]"),
        symbols=["OPEN", "NO_PRINT", "UNKNOWN"],
        feature_names=["base", "next_session_open_gap_logret"],
        features=np.zeros((1, 3, 2), dtype=np.float32),
        returns_1d=np.zeros((1, 3), dtype=np.float32),
        tradable_mask=np.ones((1, 3), dtype=bool), alive_mask=np.ones((1, 3), dtype=bool),
        benchmark_returns=np.zeros(1, dtype=np.float32),
        close_prices=np.array([[100., 50., 80.]], dtype=np.float32))
    snapshot = PriceSnapshot(prices=np.array([102., 50., 80.]),
        source="opening:shared_opening_snapshot", timestamp="2026-10-16T09:00:00.100+08:00",
        open_prices=np.array([101., np.nan, np.nan]), available_mask=np.array([True, True, False]),
        timestamps_ms=np.full(3, stamp), exchange_timestamps_ms=np.array([stamp, stamp, 0]),
        no_open_print_timestamps_ms=np.array([0, stamp, 0]))
    window, _, _, live, observed = _day_trade_live_model_window(panel, panel_idx=0, lookback=1,
        price_snapshot=snapshot, resolved_asof="2026-10-16 09:00:00", source_timezone="Asia/Taipei")
    assert live and observed.tolist() == [True, False, False]
    assert window[-1, 1, 1] == np.log(50. / 50.) == 0.
    assert window[-1, 0, 1] == pytest.approx(np.log(101. / 100.))
    assert np.isnan(snapshot.open_prices[1:]).all()
    proof = signal_engine.tw_session_no_open_print_mask(snapshot, session_date="2026-10-16")
    assert proof.tolist() == [False, True, False]
    args = dict(live_session=True, active=3, opens=1, responses=2, no_prints=int(proof.sum()),
                model_observation="session_open")
    signal_engine._require_day_trade_opening_coverage(required=2, **args)
    with pytest.raises(signal_engine.TWOpeningInputCoveragePending):
        signal_engine._require_day_trade_opening_coverage(required=3, **args)
    # A subsequent genuine first print replaces the provisional zero gap on
    # the next inference; the stale absence marker cannot override an open.
    snapshot.open_prices[1] = 52.
    next_window, _, _, _, next_observed = _day_trade_live_model_window(panel,
        panel_idx=0, lookback=1, price_snapshot=snapshot,
        resolved_asof="2026-10-16 09:00:00", source_timezone="Asia/Taipei")
    assert next_observed.tolist() == [True, True, False]
    assert next_window[-1, 1, 1] == pytest.approx(np.log(52. / 50.))
    assert not signal_engine.tw_session_no_open_print_mask(snapshot, session_date="2026-10-16")[1]


def _provisional_reference_fixture():
    panel = PanelData(
        dates=np.array(["2026-10-14", "2026-10-15"], dtype="datetime64[D]"),
        symbols=["OPEN", "NO_PRINT", "UNKNOWN", "NO_HISTORY"],
        feature_names=["base", "next_session_open_gap_logret"],
        features=np.zeros((2, 4, 2), dtype=np.float32),
        returns_1d=np.zeros((2, 4), dtype=np.float32),
        tradable_mask=np.ones((2, 4), dtype=bool), alive_mask=np.ones((2, 4), dtype=bool),
        benchmark_returns=np.zeros(2, dtype=np.float32),
        close_prices=np.array([[100., 50., 80., 90.], [100., 50., 81., 91.]], dtype=np.float32),
        daily_volumes=np.array([[100., 100., 100., 0.], [100., 100., 0., 0.]], dtype=np.float32))
    stamp = int(datetime.fromisoformat("2026-10-16T09:00:00.100+08:00").timestamp() * 1000)
    snapshot = PriceSnapshot(prices=np.array([102., 50., 81., 91.]),
        source="opening:shared_opening_snapshot", timestamp="2026-10-16T09:00:00.100+08:00",
        open_prices=np.array([101., np.nan, np.nan, np.nan]),
        available_mask=np.array([True, True, False, False]),
        timestamps_ms=np.array([stamp, stamp, 0, 0]), exchange_timestamps_ms=np.array([stamp, stamp, 0, 0]),
        no_open_print_timestamps_ms=np.array([0, stamp, 0, 0]))
    return panel, snapshot


def test_provisional_unknown_reference_is_not_no_first_or_executable_price():
    panel, snapshot = _provisional_reference_fixture()
    original_open, original_available = snapshot.open_prices.copy(), snapshot.available_mask.copy()
    strict, *_ = _day_trade_live_model_window(panel, panel_idx=1, lookback=2,
        price_snapshot=snapshot, resolved_asof="2026-10-16 09:00:01", source_timezone="Asia/Taipei")
    window, cutoff, decision, live, observed = _day_trade_live_model_window(panel, panel_idx=1, lookback=2,
        price_snapshot=snapshot, resolved_asof="2026-10-16 09:00:01", source_timezone="Asia/Taipei",
        opening_reference_policy=signal_engine.OPENING_PROVISIONAL_REFERENCE_POLICY)
    assert live and cutoff == "2026-10-15" and decision == "2026-10-16 09:00:01"
    assert strict[-1, 2, 1] == 0.
    assert window[-1, 2, 1] == pytest.approx(np.log(80. / 81.))
    assert window[-1, 3, 1] == 0.  # Adjusted, zero-volume prices cannot prove a trade.
    assert observed.tolist() == [True, False, False, False]
    proof = signal_engine.tw_session_no_open_print_mask(snapshot, session_date="2026-10-16")
    carried = signal_engine._provisional_opening_reference_mask(
        policy=signal_engine.OPENING_PROVISIONAL_REFERENCE_POLICY,
        last_trades=signal_engine._last_completed_trade_reference(panel, 1)[0],
        observed_open=observed, no_print_proof=proof)
    assert carried.tolist() == [False, False, True, False]
    assert proof.tolist() == [False, True, False, False]
    np.testing.assert_equal(snapshot.open_prices, original_open)
    np.testing.assert_equal(snapshot.available_mask, original_available)
    assert snapshot.timestamp == "2026-10-16T09:00:00.100+08:00"
    args = dict(live_session=True, active=4, opens=1, responses=2, no_prints=1,
        provisional_references=1, model_observation="session_open",
        reference_policy=signal_engine.OPENING_PROVISIONAL_REFERENCE_POLICY)
    signal_engine._require_day_trade_opening_coverage(required=3, **args)
    with pytest.raises(signal_engine.TWOpeningInputCoveragePending):
        signal_engine._require_day_trade_opening_coverage(required=4, **args)
    with pytest.raises(ValueError, match="explicit model-only"):
        signal_engine._require_day_trade_opening_coverage(required=3,
            **dict(args, reference_policy=signal_engine.OPENING_OBSERVED_REFERENCE_POLICY))


@pytest.mark.parametrize("decision", ["2026-10-15 09:00:01", "2026-10-16 08:59:59"])
def test_provisional_policy_does_not_advance_the_decision_clock(decision):
    panel, snapshot = _provisional_reference_fixture()
    with pytest.raises(ValueError, match="at or after 09:00"):
        _day_trade_live_model_window(panel, panel_idx=1, lookback=2, price_snapshot=snapshot,
            resolved_asof=decision, source_timezone="Asia/Taipei",
            opening_reference_policy=signal_engine.OPENING_PROVISIONAL_REFERENCE_POLICY)


def test_provisional_policy_rejects_latest_quote_or_unknown_policy():
    for policy, observation in [(signal_engine.OPENING_PROVISIONAL_REFERENCE_POLICY, "latest_quote"),
                                ("unversioned_fallback", "session_open")]:
        with pytest.raises(ValueError):
            signal_engine._opening_reference_policy(policy, observation=observation)
    with pytest.raises(ValueError, match="unsupported opening reference policy"):
        _price_snapshot(source="panel", symbols=["2330"], fallback_prices=np.array([100.]),
            parquet_root="unused", prices_csv=None, yahoo_chunk_size=80,
            opening_model_reference_policy="unversioned_fallback")


def test_market_config_loads_and_fingerprints_only_named_reference_policies(tmp_path):
    from stockagent.live.market_config import load_market_config
    path = tmp_path / "test.yaml"
    path.write_text("market: test\nlabel: test\nconfig_path: unused.yaml\n")
    assert load_market_config(path).day_trade_opening_reference_policy == signal_engine.OPENING_OBSERVED_REFERENCE_POLICY
    path.write_text("market: test\nday_trade_opening_reference_policy: known_prior_trade_provisional_v1\n")
    cfg = load_market_config(path)
    assert cfg.signal_kwargs()["day_trade_opening_reference_policy"] == signal_engine.OPENING_PROVISIONAL_REFERENCE_POLICY
    latest = cfg.signal_kwargs(day_trade_model_observation="latest_quote")
    assert latest["day_trade_opening_reference_policy"] == signal_engine.OPENING_OBSERVED_REFERENCE_POLICY
    path.write_text("market: test\nday_trade_opening_reference_policy: typo\n")
    with pytest.raises(ValueError, match="Unsupported day_trade_opening_reference_policy"):
        load_market_config(path)


def test_provisional_fresh_price_is_observed_but_gap_is_neutral_without_previous_close():
    panel, snapshot = _provisional_reference_fixture()
    panel.close_prices[-1, 0] = np.nan
    window, _, _, live, observed = _day_trade_live_model_window(panel, panel_idx=1,
        lookback=2, price_snapshot=snapshot, resolved_asof="2026-10-16 09:00:01",
        source_timezone="Asia/Taipei", opening_reference_policy=signal_engine.OPENING_PROVISIONAL_REFERENCE_POLICY)
    assert live and observed[0]
    # Training's gap feature needs the immediately preceding panel close;
    # an older trade can be a price reference, not that denominator.
    assert window[-1, 0, 1] == 0.0


@pytest.mark.parametrize("invalid_source", ["previous_session", "trial", "unavailable", "unclocked_broker"])
def test_provisional_decision_clock_cannot_promote_an_invalid_open(invalid_source):
    panel, snapshot = _provisional_reference_fixture()
    if invalid_source == "previous_session":
        snapshot.exchange_timestamps_ms[0] -= 86_400_000
    elif invalid_source == "trial":
        snapshot.simtrade_flags = np.array([1, 0, 0, 0])
    elif invalid_source == "unavailable":
        snapshot.available_mask[0] = False
    else:
        snapshot.source = "shioaji:stock_snapshot"
        snapshot.exchange_timestamps_ms = None
    window, _, _, live, observed = _day_trade_live_model_window(panel, panel_idx=1,
        lookback=2, price_snapshot=snapshot, resolved_asof="2026-10-16 09:00:01",
        source_timezone="Asia/Taipei", opening_reference_policy=signal_engine.OPENING_PROVISIONAL_REFERENCE_POLICY)
    assert live and not observed[0]
    assert window[-1, 0, 1] == 0.  # Known real close, not yesterday's carried Snapshot.open.


def test_provisional_transport_reads_shared_facts_without_network_or_broker_login(monkeypatch, tmp_path):
    panel, snapshot = _provisional_reference_fixture()
    calls = []

    def cached(symbols, fallback, **kwargs):
        calls.append(kwargs)
        assert symbols == panel.symbols and kwargs["allow_network"] is False
        return snapshot

    def forbidden(*args, **kwargs):
        raise AssertionError("provisional signal transport must never fetch or log in")

    monkeypatch.setattr(signal_engine, "fetch_tw_mis_opening_snapshot", cached)
    monkeypatch.setattr(signal_engine, "_fetch_tw_opening_source", forbidden)
    monkeypatch.setattr(signal_engine, "fetch_shared_day_trade_stock_snapshots", forbidden)
    monkeypatch.setattr(signal_engine, "fetch_shioaji_stock_snapshots", forbidden)
    result = _price_snapshot(source="tw", symbols=panel.symbols,
        fallback_prices=panel.close_prices[-1], parquet_root=tmp_path,
        prices_csv=None, yahoo_chunk_size=80, require_official_tw_session_open=True,
        opening_model_reference_policy=signal_engine.OPENING_PROVISIONAL_REFERENCE_POLICY)
    assert len(calls) == 1 and result.available_count == snapshot.available_count
    assert result.transport_timing["model_transport_policy"] == "canonical_received_facts_only_no_network_v1"
    np.testing.assert_equal(result.open_prices, [101., np.nan, np.nan, np.nan])


def test_historical_opening_panel_slices_before_factorized_coverage_gate(monkeypatch):
    from contextlib import nullcontext
    from types import SimpleNamespace

    panel = PanelData(
        dates=np.array(["2026-10-15", "2026-10-16", "2026-10-19"], dtype="datetime64[D]"),
        symbols=["2330"], feature_names=["base"],
        features=np.array([[[1.]], [[2.]], [[3.]]], dtype=np.float32),
        returns_1d=np.zeros((3, 1), dtype=np.float32),
        tradable_mask=np.ones((3, 1), dtype=bool), alive_mask=np.ones((3, 1), dtype=bool),
        benchmark_returns=np.zeros(3, dtype=np.float32),
        close_prices=np.array([[100.], [101.], [102.]], dtype=np.float32))
    config = SimpleNamespace(data=SimpleNamespace(parquet_root="unused", factorized_feature_manifest="manifest"))
    monkeypatch.setattr(signal_engine, "require_live_feature_source", lambda *_: None)
    monkeypatch.setattr(signal_engine, "live_tw_public_source_read_guard", lambda *_, **kw: nullcontext())
    monkeypatch.setattr(signal_engine, "_build_panel_from_stable_source", lambda *a, **kw: (panel, True, "disk"))
    seen = []

    def attach(value, *_, panel_end_date=None):
        from stockagent.data.panel import slice_panel_end
        if panel_end_date is not None:
            value = slice_panel_end(value, panel_end_date)
        days = [str(day) for day in value.dates]
        if "2026-10-19" in days:
            raise ValueError("projection unavailable for the unneeded later session")
        seen.extend(days)
        return value

    monkeypatch.setattr(signal_engine, "_cached_factorized_live_panel", attach)
    result, hit, tier = signal_engine._build_panel(config, live_tail=True, panel_end_date="2026-10-16")
    assert seen == ["2026-10-15", "2026-10-16"] and result.features[-1, 0, 0] == 2.
    assert hit and tier == "disk"
    assert len(panel.dates) == 3  # The shared base/cache remains unchanged.
    with pytest.raises(ValueError, match="unneeded later session"):
        signal_engine._build_panel(config, live_tail=True)


def test_bounded_factorized_attachment_reuses_owner_and_rechecks_members(monkeypatch, tmp_path):
    from collections import OrderedDict
    from stockagent.data import factorized_panel

    panel = PanelData(
        dates=np.array(["2026-10-15", "2026-10-16", "2026-10-19"], dtype="datetime64[D]"),
        symbols=["2330"], feature_names=["base"],
        features=np.arange(3, dtype=np.float32).reshape(3, 1, 1),
        returns_1d=np.zeros((3, 1), dtype=np.float32),
        tradable_mask=np.ones((3, 1), dtype=bool), alive_mask=np.ones((3, 1), dtype=bool),
        benchmark_returns=np.zeros(3, dtype=np.float32),
        close_prices=np.full((3, 1), 100., dtype=np.float32))
    manifest = tmp_path / "manifest.json"
    manifest.write_text("valid")
    config = SimpleNamespace(data=SimpleNamespace(
        factorized_feature_manifest=str(manifest), factorized_host_cache_bytes=4096))
    monkeypatch.setattr(signal_engine, "_LIVE_FACTORIZED_PANEL_CACHE", OrderedDict())
    monkeypatch.setattr(signal_engine, "_factorized_member_signatures", lambda p: (p.read_text(),))
    calls = []

    def attach(value, *_a, **_kw):
        calls.append(tuple(value.dates))
        if manifest.read_text() != "valid":
            raise ValueError("member identity mismatch")
        if str(value.dates[-1]) > "2026-10-16":
            raise ValueError("projection unavailable")
        return value

    monkeypatch.setattr(factorized_panel, "attach_factorized_live_features", attach)
    first = signal_engine._cached_factorized_live_panel(panel, config, panel_end_date="2026-10-16")
    second = signal_engine._cached_factorized_live_panel(panel, config, panel_end_date="2026-10-16")
    assert first is second and len(calls) == 1
    older = signal_engine._cached_factorized_live_panel(panel, config, panel_end_date="2026-10-15")
    assert len(older.dates) == 1 and len(calls) == 2
    with pytest.raises(ValueError, match="projection unavailable"):
        signal_engine._cached_factorized_live_panel(panel, config)
    manifest.write_text("corrupt")
    with pytest.raises(ValueError, match="member identity mismatch"):
        signal_engine._cached_factorized_live_panel(panel, config, panel_end_date="2026-10-16")
    assert len(panel.dates) == 3


def test_factorized_member_scan_matches_full_resolve_and_rechecks_changes(tmp_path):
    from stockagent.data.factorized_panel import factorized_member_proofs

    data = tmp_path / "data"
    data.mkdir()
    first, second = data / "first", data / "second"
    first.write_bytes(b"abc")
    second.write_bytes(b"def")
    (tmp_path / "parent").symlink_to(data, target_is_directory=True)
    (tmp_path / "alias").symlink_to(first)
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"common": {"path": "parent/first"}, "blocks": [
        {"path": "data/second"}, {"path": "alias"}, {"path": "data/../data/first"}]}))

    def oracle():
        paths = [manifest, *[manifest.parent / p["path"]
                            for p in factorized_member_proofs(json.loads(manifest.read_text()))]]
        return tuple((str(p.resolve()), s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns)
                     for p in paths for s in [p.stat()])

    before = signal_engine._factorized_member_signatures(manifest)
    assert before == oracle() and len(before) == 5
    # In-place, same-size corruption must invalidate an existing attachment.
    first.write_bytes(b"xyz")
    after = signal_engine._factorized_member_signatures(manifest)
    assert after == oracle() and after != before
    # A final-component symlink retarget must not reuse a cached target.
    (tmp_path / "alias").unlink()
    (tmp_path / "alias").symlink_to(second)
    assert signal_engine._factorized_member_signatures(manifest) == oracle()
    assert signal_engine._factorized_member_signatures(manifest) != after


@pytest.mark.parametrize("dangling_symlink", [False, True])
def test_factorized_member_scan_rejects_missing_members(tmp_path, dangling_symlink):
    member = tmp_path / "missing"
    if dangling_symlink:
        member.symlink_to(tmp_path / "absent_target")
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"common": {"path": member.name}, "blocks": []}))
    with pytest.raises(FileNotFoundError):
        signal_engine._factorized_member_signatures(manifest)


def test_factorized_member_scan_fences_parent_retarget_during_scan(monkeypatch, tmp_path):
    first, second = tmp_path / "first", tmp_path / "second"
    first.mkdir()
    second.mkdir()
    for parent in (first, second):
        (parent / "member").write_bytes(b"same bytes different generation")
    link = tmp_path / "current"
    link.symlink_to(first, target_is_directory=True)
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"common": {"path": "current/member"}, "blocks": []}))
    original = os.lstat

    def retarget(path, *args, **kwargs):
        result = original(path, *args, **kwargs)
        if os.fspath(path) == str(first / "member"):
            link.unlink()
            link.symlink_to(second, target_is_directory=True)
        return result

    with monkeypatch.context() as scope:
        scope.setattr(signal_engine.os, "lstat", retarget)
        with pytest.raises(RuntimeError, match="parent changed"):
            signal_engine._factorized_member_signatures(manifest)
    assert signal_engine._factorized_member_signatures(manifest)[1][0] == str(second / "member")


def test_day_trade_quote_coverage_does_not_require_every_symbol_to_trade() -> None:
    snapshot = PriceSnapshot(
        prices=np.array([101.0, 50.5]),
        source="twse_tpex:mis+shared_opening_snapshot",
        available_count=2,
        available_mask=np.array([True, True]),
        open_prices=np.array([100.0, np.nan]),
    )

    observed = _day_trade_same_session_quote_observed_mask(
        snapshot,
        np.array([True, False]),
    )

    assert observed.tolist() == [True, True]


def test_normalized_window_cache_rejects_reused_identity_from_other_schema() -> None:
    panel = PanelData(
        dates=np.array(["2026-07-16", "2026-07-17"], dtype="datetime64[D]"),
        symbols=["2330"],
        feature_names=["base", "next_session_open_gap_logret"],
        features=np.ones((2, 1, 2), dtype=np.float32),
        returns_1d=np.zeros((2, 1), dtype=np.float32),
        tradable_mask=np.ones((2, 1), dtype=bool),
        alive_mask=np.ones((2, 1), dtype=bool),
        benchmark_returns=np.zeros((2,), dtype=np.float32),
        close_prices=np.ones((2, 1), dtype=np.float32),
    )
    foreign_features = np.zeros((2, 1, 1), dtype=np.float32)
    key = f"{id(panel.features)}:1:2"
    with signal_engine._LIVE_MODEL_INPUT_CACHE_LOCK:
        signal_engine._LIVE_MODEL_INPUT_CACHE.clear()
        signal_engine._LIVE_MODEL_INPUT_CACHE[key] = (
            weakref.ref(foreign_features),
            foreign_features,
        )

    value = signal_engine._cached_normalized_model_window(
        panel,
        panel_idx=1,
        lookback=2,
    )

    assert value.shape == (2, 1, 2)
    np.testing.assert_array_equal(value, panel.features)
    signal_engine.clear_live_panel_memory_cache()


def test_factorized_rolling_window_preserves_bits_and_bounds_cache(monkeypatch):
    class Features:
        _stockagent_factorized_features = True
        def __init__(self):
            self.values = np.arange(16, dtype=np.float32).reshape(4, 2, 2)
            self.values[1, 0] = [np.nan, -0.0]
            self.values[3, 1] = [np.inf, -np.inf]
            self.reads = []
        def __getitem__(self, key):
            self.reads.append(key)
            return self.values[key].copy()
    features = Features()
    panel = SimpleNamespace(features=features, num_symbols=2, feature_names=["a", "b"])
    monkeypatch.setattr(signal_engine, "_LIVE_MODEL_INPUT_CACHE_MAX_BYTES", 64)
    signal_engine.clear_live_panel_memory_cache()
    try:
        before = signal_engine._cached_normalized_model_window(panel, panel_idx=2, lookback=3)
        preserved = before.copy()
        after = signal_engine._cached_normalized_model_window(panel, panel_idx=3, lookback=3)
        expected = np.nan_to_num(features.values[1:4], nan=0.0, posinf=0.0, neginf=0.0)
        np.testing.assert_array_equal(after.view(np.uint32), expected.view(np.uint32))
        np.testing.assert_array_equal(before.view(np.uint32), preserved.view(np.uint32))
        assert features.reads == [slice(0, 3), 3]
        assert sum(v[1].nbytes for v in signal_engine._LIVE_MODEL_INPUT_CACHE.values()) <= 64
    finally:
        signal_engine.clear_live_panel_memory_cache()


@pytest.mark.parametrize("source_view", [False, True])
def test_factorized_cold_window_sanitizes_bounded_private_chunks(monkeypatch, source_view):
    class Features:
        _stockagent_factorized_features = True
        def __init__(self):
            self.values = np.arange(2 * 1024 * 1024 + 10, dtype=np.float32).reshape(2, 1, -1)
            self.values.reshape(-1)[:4] = [np.nan, np.inf, -np.inf, -0.0]
        def __getitem__(self, key):
            return self.values[key] if source_view else self.values[key].copy()
    features = Features()
    original = features.values.copy()
    expected = np.nan_to_num(original, nan=0.0, posinf=0.0, neginf=0.0)
    panel = SimpleNamespace(features=features, num_symbols=1,
                            feature_names=["feature"] * features.values.shape[-1])
    sanitize = np.nan_to_num
    calls = []
    def bounded(value, **kwargs):
        calls.append((value.size, kwargs.get("copy")))
        return sanitize(value, **kwargs)
    monkeypatch.setattr(signal_engine.np, "nan_to_num", bounded)
    signal_engine.clear_live_panel_memory_cache()
    try:
        actual = signal_engine._cached_normalized_model_window(panel, panel_idx=1, lookback=2)
        np.testing.assert_array_equal(actual.view(np.uint32), expected.view(np.uint32))
        np.testing.assert_array_equal(features.values.view(np.uint32), original.view(np.uint32))
        assert not np.shares_memory(actual, features.values)
        assert calls and all(size <= 1024 * 1024 and copy is False for size, copy in calls)
        assert signal_engine._cached_normalized_model_window(panel, panel_idx=1, lookback=2) is actual
    finally:
        signal_engine.clear_live_panel_memory_cache()


def test_normalized_window_preserves_values_and_private_live_copy() -> None:
    original = np.arange(24, dtype=np.float32).reshape(2, 3, 4)
    # Advanced feature indexing reproduces checkpoint-alignment strides.
    features = original[:, :, [3, 1]]
    features[0, 0, 0] = np.nan
    features[1, 1, 0] = np.inf
    assert not features.flags.c_contiguous
    before = features.copy()
    panel = PanelData(
        dates=np.array(["2026-07-16", "2026-07-17"], dtype="datetime64[D]"),
        symbols=["2330", "0050", "1101"],
        feature_names=["base", "next_session_open_gap_logret"],
        features=features,
        returns_1d=np.zeros((2, 3), dtype=np.float32),
        tradable_mask=np.ones((2, 3), dtype=bool),
        alive_mask=np.ones((2, 3), dtype=bool),
        benchmark_returns=np.zeros((2,), dtype=np.float32),
        close_prices=np.full((2, 3), 100.0, dtype=np.float32),
    )
    try:
        expected = np.nan_to_num(features, nan=0.0, posinf=0.0, neginf=0.0).astype(np.float32, copy=False)
        cached = signal_engine._cached_normalized_model_window(panel, panel_idx=1, lookback=2)
        np.testing.assert_array_equal(cached, expected)
        assert not np.shares_memory(cached, features)
        assert signal_engine._cached_normalized_model_window(panel, panel_idx=1, lookback=2) is cached
        window, *_ = _day_trade_live_model_window(
            panel, panel_idx=1, lookback=2,
            price_snapshot=PriceSnapshot(prices=np.full(3, 110.0), open_prices=np.full(3, 110.0), source="fixture"),
            resolved_asof="2026-07-20 09:00:01", source_timezone="Asia/Taipei", base_model_window=cached,
        )
        assert window.flags.c_contiguous
        assert not np.shares_memory(window, cached)
        np.testing.assert_array_equal(cached, expected)
        np.testing.assert_array_equal(features, before)
    finally:
        signal_engine.clear_live_panel_memory_cache()
def test_dense_opening_overlay_materializes_without_mutating_history() -> None:
    import torch

    base = np.arange(24, dtype=np.float32).reshape(2, 3, 4)
    base.flags.writeable = False
    before = base.tobytes()
    gap = np.array([-0.0, 0.125, -0.25], dtype=np.float32)
    overlay = signal_engine.DenseOpeningWindow(base, 2, gap)
    expected = base.copy()
    expected[-1, :, 2] = gap
    assert overlay.last_row().tobytes() == expected[-1].tobytes()
    assert not np.shares_memory(overlay.last_row(), base)
    actual = signal_engine._live_input_tensor(overlay, runtime_device=torch.device("cpu"),
        config=SimpleNamespace(), non_blocking=False)
    assert actual.numpy().tobytes() == expected[None].tobytes()
    actual.zero_()
    assert base.tobytes() == before
    assert overlay.transport_stats["cpu_full_window_copy"] is True
    assert not overlay.transport_stats["base_cache_used"]


def test_dense_device_input_invalidation_retains_idle_allocator_release_obligation(monkeypatch):
    monkeypatch.setattr(signal_engine, "_LIVE_DENSE_DEVICE_CACHE", {"retained": object()})
    monkeypatch.setattr(signal_engine, "_LIVE_CUDA_CACHE_RELEASE_PENDING", False)
    assert signal_engine._live_inference_cpu_cache_retained()
    signal_engine.clear_live_panel_memory_cache()
    assert not signal_engine._LIVE_DENSE_DEVICE_CACHE
    assert signal_engine._LIVE_CUDA_CACHE_RELEASE_PENDING


def test_dense_preparation_is_only_for_an_authorized_private_progressive_warmup():
    from dataclasses import replace
    from stockagent.live.market_config import SIGNAL_UPDATE_ONCE, SIGNAL_UPDATE_PROGRESSIVE

    cfg = LiveMarketConfig(market="fixture", label="fixture", config_path="fixture.yaml",
        day_trade_simulation_enabled=True, day_trade_signal_update_policy=SIGNAL_UPDATE_PROGRESSIVE)
    warm = cfg.signal_kwargs(price_source="panel", write=False)
    assert warm["day_trade_signal_update_policy"] == SIGNAL_UPDATE_ONCE
    assert warm["_prepare_progressive_opening_input"] is True
    assert "_prepare_progressive_opening_input" not in cfg.signal_kwargs(price_source="tw_mis")
    assert "_prepare_progressive_opening_input" not in cfg.signal_kwargs(price_source="panel", write=True)
    assert "_prepare_progressive_opening_input" not in cfg.signal_kwargs(
        price_source="panel", write=False, day_trade_model_observation="latest_quote")
    assert "_prepare_progressive_opening_input" not in replace(cfg,
        day_trade_signal_update_policy=SIGNAL_UPDATE_ONCE).signal_kwargs(price_source="panel", write=False)


def test_once_only_transport_does_not_allocate_a_progressive_device_cache(monkeypatch):
    import torch
    base = np.ones((2, 3, 4), dtype=np.float32)
    base.flags.writeable = False
    monkeypatch.setattr(signal_engine, "_live_dense_base", lambda *_: pytest.fail("unused cache allocation"))
    output = signal_engine._live_input_tensor(base, runtime_device=torch.device("cpu"),
        config=SimpleNamespace(), non_blocking=False, retain_base=False)
    assert output.numpy().tobytes() == base[None].tobytes()
    output.zero_()
    assert base.sum() == 24


@pytest.mark.skipif(not signal_engine.torch.cuda.is_available(), reason="requires real CUDA transport")
def test_dense_opening_cuda_overlay_reuses_only_owned_base_and_preserves_bits(monkeypatch):
    import torch

    signal_engine.clear_live_panel_memory_cache()
    features = np.arange(24, dtype=np.float32).reshape(2, 3, 4)
    features[0, 0, 0] = -0.0
    panel = SimpleNamespace(features=features, num_symbols=3, feature_names=list("abcd"))
    config = SimpleNamespace(training=SimpleNamespace(vram_safety_margin_gb=0.5))
    device = torch.device("cuda", torch.cuda.current_device())
    try:
        base = signal_engine._cached_normalized_model_window(panel, panel_idx=1, lookback=2)
        first_gap = np.array([-0.0, 0.125, -0.25], dtype=np.float32)
        first = signal_engine.DenseOpeningWindow(base, 2, first_gap)
        with torch.inference_mode():
            first_x = signal_engine._live_input_tensor(first, runtime_device=device,
                config=config, non_blocking=False)
            assert first_x.cpu().numpy().tobytes() == first.materialize()[None].tobytes()
            assert first.transport_stats["base_cache_used"]
            second = signal_engine.DenseOpeningWindow(base, 2, -first_gap)
            with torch.cuda.stream(torch.cuda.Stream(device=device)):
                second_x = signal_engine._live_input_tensor(second, runtime_device=device,
                    config=config, non_blocking=False)
            torch.cuda.synchronize(device)
            assert second.transport_stats["base_cache_hit"]
            assert second.transport_stats["host_to_device_bytes"] == first_gap.nbytes
            assert second_x.cpu().numpy().tobytes() == second.materialize()[None].tobytes()
            assert first_x.cpu().numpy().tobytes() == first.materialize()[None].tobytes()
            # The model can mutate its private input, never the cached base.
            second_x.zero_()
            third = signal_engine._live_input_tensor(second, runtime_device=device,
                config=config, non_blocking=False)
            assert third.cpu().numpy().tobytes() == second.materialize()[None].tobytes()
        signal_engine.clear_live_panel_memory_cache()
        assert signal_engine._live_dense_base(base, device, config) == (None, False)
        base = signal_engine._cached_normalized_model_window(panel, panel_idx=1, lookback=2)
        monkeypatch.setattr(torch.cuda, "mem_get_info", lambda _device: (0, 1))
        monkeypatch.setattr(torch.cuda, "memory_stats", lambda _device: {})
        assert signal_engine._live_dense_base(base, device, config) == (None, False)
        assert not signal_engine._LIVE_DENSE_DEVICE_CACHE
    finally:
        signal_engine.clear_live_panel_memory_cache()


def test_dense_allocator_admission_only_uses_whole_inactive_native_blocks(monkeypatch):
    cuda = signal_engine.torch.cuda
    facts = {"reserved_bytes.all.current": 1500, "active_bytes.all.current": 400,
             "allocated_bytes.all.current": 300, "inactive_split_bytes.all.current": 100}
    monkeypatch.setattr(cuda, "get_allocator_backend", lambda: "native")
    monkeypatch.setattr(cuda, "memory_stats", lambda device: facts)
    admit = signal_engine._dense_base_allocator_headroom
    assert admit("cuda", free=10, required=1000) == (True, 1000)
    assert admit("cuda", free=10, required=1100) == (False, 1000)
    facts.pop("active_bytes.all.current")
    assert admit("cuda", free=10, required=1000) == (False, 0)
    monkeypatch.setattr(cuda, "get_allocator_backend", lambda: "cudaMallocAsync")
    assert admit("cuda", free=10, required=1000) == (False, 0)


def test_cuda_forward_trace_reports_only_completed_markers():
    class Marker:
        def __init__(self, stamp, ready=True):
            self.stamp, self.ready = stamp, ready

        def query(self):
            return self.ready

        def elapsed_time(self, other):
            assert other.ready
            return other.stamp - self.stamp

    result = signal_engine._observe_cuda_forward([
        (Marker(0), Marker(10), Marker(13), 1, 2, 3),
        (Marker(0), Marker(10), Marker(13, False), 1, 2, 3)])
    assert result["calls"][0]["input_stream_ms"] == 10
    assert result["calls"][0]["forward_stream_ms"] == 3
    assert "forward_stream_ms" not in result["calls"][1]


def test_live_panel_cache_identity_ignores_worker_count(tmp_path) -> None:
    config = type(
        "ConfigStub",
        (),
        {"data": type("DataStub", (), {"parquet_root": str(tmp_path)})()},
    )()
    first = _live_panel_cache_key(
        config,
        live_tail_rows=48,
        panel_kwargs={"feature_include": ["base"], "panel_load_workers": 14},
    )
    second = _live_panel_cache_key(
        config,
        live_tail_rows=48,
        panel_kwargs={"feature_include": ["base"], "panel_load_workers": 112},
    )
    different_start = _live_panel_cache_key(
        config,
        live_tail_rows=48,
        panel_kwargs={
            "feature_include": ["base"],
            "panel_load_workers": 112,
            "panel_start_date": "2026-01-01",
        },
    )

    assert first == second
    assert first == different_start


def test_live_tail_panel_disk_cache_survives_process_memory_clear(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source_root = tmp_path / "source"
    source_root.mkdir()
    (source_root / "2330_features.parquet").write_bytes(b"source-v1")
    disk_root = tmp_path / "runtime-cache"
    monkeypatch.setenv("STOCKAGENT_LIVE_PANEL_CACHE_ROOT", str(disk_root))
    monkeypatch.setenv("STOCKAGENT_LIVE_PANEL_DISK_CACHE", "1")
    data = DataConfig(
        parquet_root=str(source_root),
        benchmark_name="universe_average_return",
        usd_only_trading_pairs=False,
        tradable_mode="tradable",
        trading_volume_policy="auto",
        security_filter="none",
        panel_backend="auto",
        panel_load_workers=112,
        feature_include=["base"],
        feature_exclude=[],
        feature_zero_fill=[],
        feature_shift_next_session=[],
        panel_start_date="2026-09-02",
        live_tail_panel_rows=48,
        use_external_features=False,
        use_tw_public_features=False,
        use_tw_public_rules=False,
        external_feature_path="",
        external_market_symbol="__MARKET__",
        tw_public_feature_path="",
        tw_public_market_symbol="__MARKET__",
    )
    config = SimpleNamespace(
        data=data,
        training=TrainingConfig(non_blocking_transfer=False, lookback=2, strict_no_fallback=True),
    )
    panel = PanelData(
        dates=np.array(["2026-09-01", "2026-09-02"], dtype="datetime64[D]"),
        symbols=["2330"],
        feature_names=["base"],
        features=np.ones((2, 1, 1), dtype=np.float32),
        returns_1d=np.zeros((2, 1), dtype=np.float32),
        tradable_mask=np.ones((2, 1), dtype=bool),
        alive_mask=np.ones((2, 1), dtype=bool),
        benchmark_returns=np.zeros((2,), dtype=np.float32),
        close_prices=np.ones((2, 1), dtype=np.float32),
    )
    builds: list[int] = []

    def fake_build(*args, **kwargs):
        del args
        builds.append(int(kwargs["panel_load_workers"]))
        return panel

    monkeypatch.setattr(signal_engine, "build_tail_panel", fake_build)
    monkeypatch.setattr(signal_engine.os, "cpu_count", lambda: 16)
    signal_engine.clear_live_panel_memory_cache()

    cold_observation, hot_observation, disk_observation = {}, {}, {}
    first, first_hit, first_tier = signal_engine._build_panel(
        config,
        live_tail=True,
        cache_observation=cold_observation,
    )
    signal_engine._build_panel(config, live_tail=True, cache_observation=hot_observation)
    assert hot_observation["base_cache_key"] == cold_observation["base_cache_key"]
    assert cold_observation["resident_before"] is False and cold_observation["resident_after"] is True
    assert hot_observation["resident_before"] is True and hot_observation["base_cache_hit"] is True
    signal_engine.clear_live_panel_memory_cache()
    second, second_hit, second_tier = signal_engine._build_panel(
        config,
        live_tail=True,
        cache_observation=disk_observation,
    )
    assert disk_observation["base_cache_key"] == cold_observation["base_cache_key"]
    assert disk_observation["panel_cache_epoch"] > cold_observation["panel_cache_epoch"]
    assert disk_observation["base_cache_tier"] == "disk" and disk_observation["resident_before"] is False

    assert first.num_dates == 1
    assert str(first.dates[0]) == "2026-09-02"
    assert not first_hit
    assert first_tier == "rebuilt"
    assert second_hit
    assert second_tier == "disk"
    assert second.num_dates == 1
    np.testing.assert_array_equal(second.features, panel.features[-1:])
    assert builds == [8]

    meta_path = disk_root / "panel_cache_v2" / "meta.json"
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    (disk_root / "panel_cache_v2" / meta["arrays"]["features"]["file"]).unlink()
    signal_engine.clear_live_panel_memory_cache()

    repaired, repaired_hit, repaired_tier = signal_engine._build_panel(
        config,
        live_tail=True,
    )

    assert not repaired_hit
    assert repaired_tier == "rebuilt"
    assert repaired.num_dates == 1
    assert builds == [8, 8]
    signal_engine.clear_live_panel_memory_cache()


def test_day_trade_live_window_rejects_foreign_feature_schema() -> None:
    panel = PanelData(
        dates=np.array(["2026-07-16", "2026-07-17"], dtype="datetime64[D]"),
        symbols=["2330"],
        feature_names=["base", "next_session_open_gap_logret"],
        features=np.zeros((2, 1, 2), dtype=np.float32),
        returns_1d=np.zeros((2, 1), dtype=np.float32),
        tradable_mask=np.ones((2, 1), dtype=bool),
        alive_mask=np.ones((2, 1), dtype=bool),
        benchmark_returns=np.zeros((2,), dtype=np.float32),
        close_prices=np.ones((2, 1), dtype=np.float32),
    )

    with pytest.raises(ValueError, match="model input contract mismatch"):
        _day_trade_live_model_window(
            panel,
            panel_idx=1,
            lookback=2,
            price_snapshot=PriceSnapshot(
                prices=np.array([1.0]),
                source="twse_tpex:mis",
                timestamp="2026-07-21T01:00:01+00:00",
                available_count=1,
                open_prices=np.array([1.0]),
            ),
            resolved_asof="2026-07-21 09:00:01",
            source_timezone="Asia/Taipei",
            base_model_window=np.zeros((2, 1, 1), dtype=np.float32),
        )


def test_top_positions_hide_weights_below_one_basis_point() -> None:
    rows = [
        {
            "symbol": "VISIBLE",
            "target_weight": 0.0001,
            "score": -0.2,
            "raw_score": 1.25,
        },
        {"symbol": "TINY", "target_weight": -0.000099},
        {"symbol": "CHANGED", "target_weight": 0.0, "delta_weight": -0.0002},
        {"symbol": "ZERO", "target_weight": 0.0},
    ]

    result = _top_position_rows_from_weights(rows, top_n=10)

    assert [row["symbol"] for row in result] == ["VISIBLE", "CHANGED"]
    assert result[0]["score"] == -0.2
    assert result[0]["raw_score"] == 1.25
    assert _top_position_rows_from_weights(rows, top_n=0) == []


def test_signal_message_hides_weights_below_one_basis_point() -> None:
    summary = {
        "asof_date": "2026-07-17",
        "panel_date": "2026-07-16",
        "top_positions": [
            {
                "symbol": "VISIBLE",
                "weight": 0.0001,
                "current_price": 10.0,
                "score": -0.2,
                "raw_score": 1.25,
            },
            {"symbol": "TINY", "weight": 0.000099, "current_price": 20.0},
            {
                "symbol": "CHANGED",
                "weight": 0.0,
                "delta_weight": 0.0002,
                "current_price": 30.0,
            },
        ],
    }

    message = format_signal_message(summary, max_rows=10)

    assert "VISIBLE" in message
    assert "weight=0.01%" in message
    assert "TINY" not in message
    assert "CHANGED" in message


def test_live_signal_execution_modes_resolve_without_naive_fallback() -> None:
    assert _require_supported_live_execution("naive") == "naive"
    assert _require_supported_live_execution("tw_cash") == "tw_cash"
    assert _require_supported_live_execution("tw_day_trade") == "tw_day_trade"


def test_live_signal_execution_preview_is_not_presented_as_executed_holdings() -> None:
    summary = {
        "market_label": "台股・當沖",
        "asof_date": "2026-07-21 10:00:00",
        "panel_date": "2026-07-20 13:30:00",
        "execution_mode": "tw_day_trade",
        "execution_preview_only": True,
        "turnover": 0.5,
        "target_risk": {"gross": 0.5, "long_gross": 0.3, "short_gross": 0.2},
        "top_positions": [{"symbol": "2330", "weight": 0.3, "current_price": 1000.0}],
        "rebalance": [
            {
                "symbol": "2330",
                "action": "BUY",
                "delta_weight": 0.3,
                "current_weight": 0.0,
                "target_weight": 0.3,
                "current_price": 1000.0,
            }
        ],
    }

    message = format_signal_message(summary, max_rows=10)

    assert "output=model_target_preview" in message
    assert "模型目標配置 Top" not in message
    assert "模型進場方向 Top" not in message
    assert "目標持倉 Top" not in message
    assert "上個交易日到現在" not in message


def test_live_signal_day_trade_uses_compact_driver_template() -> None:
    summary = {
        "market_label": "台股・Multi-Basis 當沖（初始 1,000 萬）",
        "market": "tw_day_trade_multi_basis",
        "asof_date": "2026-08-11 16:40:37",
        "panel_date": "2026-08-11 13:30:00",
        # Day-trade market IDs are target previews even when an older artifact
        # did not persist the execution-mode convenience fields.
        "execution_preview_only": False,
        "turnover": 0.2131,
        "target_risk": {
            "gross": 0.2131,
            "long_gross": 0.0506,
            "short_gross": 0.1626,
            "top_abs_weight": 0.0646,
            "hhi": 0.226,
        },
        "top_positions": [{"symbol": "TOP_REPEAT", "weight": 0.0646, "current_price": 10.0}],
        "rebalance": [{"symbol": "REBALANCE_REPEAT", "delta_weight": 0.0646}],
        "model_explanation": {
            "confidence_proxy_score_std": 0.037,
            "top_score_drivers": [
                {"symbol": f"S{index}", "raw_score": -index / 10}
                for index in range(1, 7)
            ],
            "top_feature_drivers": [
                {"feature": f"feature_{index}", "weighted_abs_value": float(index)}
                for index in range(1, 7)
            ],
        },
    }

    message = format_signal_message(summary, max_rows=10)

    assert "output=model_target_preview" in message
    assert "模型摘要" not in message
    assert "confidence_proxy" not in message
    assert "TOP_REPEAT" not in message
    assert "REBALANCE_REPEAT" not in message
    assert "  S1: raw_score=-0.100" in message
    assert "  S5: raw_score=-0.500" in message
    assert "S6" not in message
    assert "  feature_1: value=1.000" in message
    assert "  feature_5: value=5.000" in message
    assert "feature_6" not in message
    assert INVESTMENT_WARNING in message


def test_live_signal_execution_preview_displays_missing_constraint_notice() -> None:
    summary = {
        "market_label": "台股・當沖",
        "asof_date": "2026-07-21 10:00:00",
        "panel_date": "2026-07-20 13:30:00",
        "execution_mode": "tw_day_trade",
        "execution_preview_only": True,
        "execution_constraints_complete": False,
        "execution_constraints_notice": "缺少該交易日的官方現股當沖資格快照。",
        "turnover": 0.0,
        "target_risk": {"gross": 0.0},
        "top_positions": [],
        "rebalance": [],
    }

    message = format_signal_message(summary)

    assert "缺少該交易日的官方現股當沖資格快照" in message


def test_estimate_drifted_weights_marks_signed_portfolio_to_market() -> None:
    previous = np.array([0.5, -0.25, 0.0], dtype=np.float64)
    base = np.array([100.0, 50.0, 10.0], dtype=np.float64)
    current = np.array([110.0, 40.0, 10.0], dtype=np.float64)

    result = estimate_drifted_weights(previous, base, current)

    # Long leg gains 5%, short leg gains another 5%, total NAV +10%.
    assert np.isclose(result.simple_return, 0.10)
    assert np.isclose(result.nav_ratio, 1.10)
    assert np.allclose(result.weights[:2], [0.5, -0.1818181818])


def test_build_rebalance_rows_sorts_by_absolute_delta() -> None:
    rows = build_rebalance_rows(
        ["A", "B", "C"],
        np.array([0.1, 0.0, -0.2]),
        np.array([0.2, -0.3, -0.1]),
        np.array([10.0, 20.0, 30.0]),
        np.array([10.0, 10.0, 30.0]),
        symbol_names={"B": "Bravo"},
        min_abs_delta=0.05,
    )

    assert [row["symbol"] for row in rows] == ["B", "A", "C"]
    assert rows[0]["name"] == "Bravo"
    assert rows[0]["delta_weight"] == -0.3
    assert rows[0]["trade_price"] == 20.0
    assert rows[0]["price_return"] == 1.0


def test_rebalance_rows_preserve_missing_price_and_signed_return_semantics() -> None:
    rows = build_rebalance_rows(
        ["long", "short", "cash", "missing", "invalid", "inf"],
        np.array([0.1, -0.2, 0.0, 0.3, -0.1, 0.4]),
        np.array([0.2, 0.0, 0.0, 0.3, -0.1, 0.4]),
        np.array([110.0, 80.0, 12.0, np.nan, 10.0, np.inf]),
        np.array([100.0, 100.0, 10.0, 5.0, 0.0, 7.0]),
        symbol_names={"short": "Short"},
    )
    by_symbol = {row["symbol"]: row for row in rows}
    assert by_symbol["short"]["name"] == "Short"
    assert by_symbol["short"]["action"] == "EXIT"
    assert np.isclose(by_symbol["long"]["price_return"], 0.1)
    assert np.isclose(by_symbol["long"]["portfolio_contribution"], 0.01)
    assert np.isclose(by_symbol["short"]["price_return"], -0.2)
    assert np.isclose(by_symbol["short"]["stock_return"], 0.2)
    assert np.isclose(by_symbol["short"]["portfolio_contribution"], 0.04)
    assert by_symbol["cash"]["action"] == "HOLD"
    assert by_symbol["cash"]["stock_return"] == 0.0
    for symbol in ("missing", "invalid", "inf"):
        assert np.isnan(by_symbol[symbol]["price_return"])
        assert np.isnan(by_symbol[symbol]["stock_return"])
        assert np.isnan(by_symbol[symbol]["portfolio_contribution"])
    assert np.isnan(by_symbol["missing"]["current_price"])
    assert np.isnan(by_symbol["inf"]["current_price"])


def test_holdings_record_sort_key_uses_absolute_holding_ratio() -> None:
    rows = [
        HoldingsRecord("2026-01-02", "LONG", 1, 10.0, 10.0, 0.20, False),
        HoldingsRecord("2026-01-02", "SHORT", -1, 10.0, -10.0, -0.40, False),
        HoldingsRecord("2026-01-02", "CASH", 0, 1.0, 30.0, 0.30, True),
    ]

    rows.sort(key=holding_record_abs_sort_key)

    assert [row.symbol for row in rows] == ["SHORT", "CASH", "LONG"]


def test_classify_rebalance_action_handles_hold_reduce_exit_and_direction() -> None:
    assert classify_rebalance_action(0.1, 0.1000000001) == "HOLD"
    assert classify_rebalance_action(0.1, 0.0) == "EXIT"
    assert classify_rebalance_action(0.2, 0.1) == "REDUCE"
    assert classify_rebalance_action(0.0, 0.1) == "BUY"
    assert classify_rebalance_action(0.0, -0.1) == "SELL"


def test_scalar_action_classification_matches_numpy_oracle_at_all_boundaries():
    values = [-float("inf"), -1e308, -1., -1e-6, -1e-9, -0.,
              0., 1e-9, 1e-6, 1., 1e308, float("inf"), float("nan")]

    def oracle(current, target, delta, position_eps, delta_eps):
        current, target = float(current), float(target)
        delta = float(target - current if delta is None else delta)
        if abs(delta) <= float(delta_eps):
            return "HOLD"
        if abs(target) <= float(position_eps) and abs(current) > float(position_eps):
            return "EXIT"
        if abs(target) < abs(current) and np.sign(target) == np.sign(current):
            return "REDUCE"
        return "BUY" if delta > 0. else "SELL"

    for current in values:
        for target in values:
            for delta in (None, -0., -1., 1., float("nan")):
                for position_eps, delta_eps in ((1e-6, 1e-9), (0., 0.), (-1., -1.)):
                    assert classify_rebalance_action(current, target, delta_weight=delta,
                        position_eps=position_eps, delta_eps=delta_eps) == oracle(
                            current, target, delta, position_eps, delta_eps)


@pytest.mark.parametrize("value", [None, -0., 0., 1e-308, -1e308,
    float("inf"), float("nan"), True, "甲|乙\n丙", "0.125", np.float64(-0.), np.int64(2)])
def test_markdown_float_fast_path_preserves_original_bytes(value):
    for pct in (False, True):
        for digits in (0, 4, 6):
            number = signal_engine._finite_float_or_none(value)
            expected = ("" if value is None else str(value)) if number is None else (
                f"{number * 100:.{digits}f}%" if pct else f"{number:.{digits}f}")
            expected = expected.replace("|", "\\|").replace("\n", " ")
            assert signal_engine._fmt_md_value(value, pct=pct, digits=digits) == expected


def test_build_decision_rows_records_scores_constraints_and_reasons() -> None:
    rows = _build_decision_rows(
        symbols=["A", "B", "C"],
        symbol_names={"B": "Bravo"},
        asof_date="2026-06-19",
        panel_date="2026-06-18",
        model_weights=np.array([0.2, -0.3, 0.0]),
        current_weights=np.array([0.1, 0.0, -0.1]),
        target_weights=np.array([0.2, -0.3, 0.0]),
        scores=np.array([0.5, -1.2, 0.0]),
        raw_scores=np.array([0.8, -2.4, 0.1]),
        current_prices=np.array([10.0, 20.0, 30.0]),
        base_prices=np.array([10.0, 10.0, 30.0]),
        price_returns=np.array([0.0, 1.0, 0.0]),
        tradable_mask=np.array([True, True, False]),
        can_buy_mask=np.array([True, True, False]),
        can_sell_mask=np.array([True, True, False]),
        aux=None,
    )

    assert [row["symbol"] for row in rows] == ["B", "A", "C"]
    assert rows[0]["name"] == "Bravo"
    assert rows[0]["action"] == "SELL"
    assert rows[0]["abs_score_rank"] == 1
    assert rows[0]["abs_raw_score_rank"] == 1
    assert rows[0]["score"] == -1.2
    assert rows[0]["raw_score"] == -2.4
    assert rows[0]["trade_price"] == 20.0
    assert "negative_score" in rows[0]["decision_reason"]
    assert rows[-1]["constraint"] == "not_tradable"


@pytest.mark.parametrize("dtype", (np.float32, np.float64, np.int64))
def test_nullable_column_matches_scalar_serialization_without_mutating_input(dtype):
    values = np.array([0, -0., 1, -3, 1e6], dtype=dtype)
    if dtype != np.int64:
        values = np.concatenate((values, np.array([np.nan, np.inf, -np.inf], dtype=dtype)))
    before = values.tobytes()
    expected = [signal_engine._finite_float_or_none(value) for value in values]
    actual = signal_engine._finite_float_column(values)
    assert actual == expected
    assert json.dumps(actual, allow_nan=False) == json.dumps(expected, allow_nan=False)
    assert values.tobytes() == before
    assert signal_engine._finite_float_column(np.array([], dtype=dtype)) == []
    with pytest.raises(ValueError, match="one symbol axis"):
        signal_engine._finite_float_column(values.reshape(1, -1))


def test_position_return_projection_preserves_original_scalar_semantics():
    import struct

    weights = [float("nan"), float("inf"), -float("inf"), -0.0, 0.0,
               -1e-13, 1e-13, -1e-12, 1e-12, -1.0, 1.0, 1e308]
    prices = signal_engine._finite_float_column(np.array(
        [float("nan"), float("inf"), -float("inf"), -0.0, 0.0, -0.25, 0.25, 1e308]
    ))

    def bits(value):
        return None if value is None else struct.pack(">d", value)

    for weight in weights:
        for price in prices:
            old = (signal_engine._position_stock_return(weight, price),
                   signal_engine._position_portfolio_contribution(weight, price))
            new = signal_engine._position_returns_for_finite_price(weight, price)
            assert tuple(map(bits, new)) == tuple(map(bits, old))


@pytest.mark.parametrize("has_score", (False, True))
@pytest.mark.parametrize("has_raw_score", (False, True))
def test_decision_row_reuse_is_same_inference_exact_output(has_score, has_raw_score, monkeypatch):
    args = dict(symbols=["A", "B", "C", "D"], symbol_names={"A": "甲"},
        asof_date="2026-10-22", panel_date="2026-10-21",
        model_weights=np.array([.1, -.2, 0, .7], dtype=np.float32),
        current_weights=np.array([-.0, .1, -.7, .2], dtype=np.float32),
        target_weights=np.array([.1, -.2, 0, .2], dtype=np.float32),
        current_prices=np.array([-0., 12.25, np.nan, np.inf]),
        base_prices=np.array([5., np.nan, -0., 3.]),
        price_returns=np.array([-.0, .01, np.inf, np.nan]),
        scores=np.array([.1, np.nan, -.2, 0.]) if has_score else None,
        raw_scores=np.array([np.inf, -.2, .5, -0.]) if has_raw_score else None,
        tradable_mask=np.array([True, True, False, True]),
        can_buy_mask=np.array([True, False, False, True]),
        can_sell_mask=np.array([True, True, False, False]), aux=None)
    expected = _build_decision_rows(**args)
    # The production weights row has the identical per-inference values. It is
    # NOT a cross-request cache and cannot provide another session's prices.
    metadata = {row["symbol"]: dict(row) for row in expected}
    def duplicate_classification(*_args, **_kwargs):
        pytest.fail("same-inference action must not be classified a second time")
    monkeypatch.setattr(signal_engine, "classify_rebalance_action", duplicate_classification)
    actual = _build_decision_rows(**args, weight_rows_by_symbol=metadata)
    assert json.dumps(actual, ensure_ascii=False, allow_nan=False) == json.dumps(expected, ensure_ascii=False, allow_nan=False)
    del metadata["B"]
    with pytest.raises(KeyError):
        _build_decision_rows(**args, weight_rows_by_symbol=metadata)


def test_daily_bar_timestamp_uses_market_close_time_for_midnight_dates() -> None:
    assert _daily_bar_timestamp("2026-06-23", "13:30") == "2026-06-23 13:30:00"
    assert _daily_bar_timestamp("2026-06-23 00:00:00", "13:30") == "2026-06-23 13:30:00"
    assert _daily_bar_timestamp("2026-06-23 10:15:00", "13:30") == "2026-06-23 10:15:00"


def test_daily_price_timestamp_clamps_realtime_after_close_to_market_close() -> None:
    snapshot = PriceSnapshot(
        prices=np.array([1.0]),
        source="twse_tpex:mis",
        timestamp="2026-07-09T06:30:00+00:00",
        available_count=1,
    )
    assert (
        _daily_price_timestamp(
            price_snapshot=snapshot,
            resolved_asof="2026-07-09 14:35:21",
            panel_display_date="2026-07-08 13:30:00",
            daily_bar_time="13:30",
            source_timezone="Asia/Taipei",
            intraday_frequency=False,
        )
        == "2026-07-09 13:30:00"
    )


def test_opening_price_receipt_timing_separates_source_arrival_from_compute() -> None:
    gate = datetime.fromisoformat("2026-09-09T09:00:00+08:00")
    gate_ms = int(gate.timestamp() * 1000)
    snapshot = PriceSnapshot(
        prices=np.array([10.0, 20.0, 30.0]),
        source="shioaji:fixture",
        available_count=3,
        requested_count=3,
        timestamps_ms=np.array(
            [gate_ms + 100, gate_ms + 350, gate_ms + 900],
            dtype=np.int64,
        ),
    )

    timing = _opening_price_receipt_timing(
        price_snapshot=snapshot,
        observed_mask=np.array([True, True, True]),
        required_count=2,
        session_date="2026-09-09",
        display_timezone="Asia/Taipei",
        quote_requested_at="2026-09-09T09:00:00.050000+08:00",
        quote_received_at="2026-09-09T09:00:01.000000+08:00",
        signal_ready_at="2026-09-09T09:00:01.300000+08:00",
    )

    assert timing["quality"] == "observed"
    assert timing["first_receipt_from_open_ms"] == pytest.approx(100.0)
    assert timing["coverage_receipt_from_open_ms"] == pytest.approx(350.0)
    assert timing["last_receipt_from_open_ms"] == pytest.approx(900.0)
    assert timing["quote_request_to_coverage_ms"] == pytest.approx(300.0)
    assert timing["coverage_to_quote_response_ms"] == pytest.approx(650.0)
    assert timing["coverage_to_signal_ready_ms"] == pytest.approx(950.0)


def test_reused_opening_snapshot_does_not_report_negative_transport_latency() -> None:
    gate = datetime.fromisoformat("2026-09-09T09:00:00+08:00")
    snapshot = PriceSnapshot(
        prices=np.array([10.0]),
        source="shioaji:shared_opening_snapshot",
        available_count=1,
        requested_count=1,
        timestamps_ms=np.array([int(gate.timestamp() * 1000) + 100], dtype=np.int64),
    )

    timing = _opening_price_receipt_timing(
        price_snapshot=snapshot,
        observed_mask=np.array([True]),
        required_count=1,
        session_date="2026-09-09",
        display_timezone="Asia/Taipei",
        quote_requested_at="2026-09-09T09:00:01+08:00",
        quote_received_at="2026-09-09T09:00:01.100000+08:00",
        signal_ready_at="2026-09-09T09:00:01.200000+08:00",
    )

    assert timing["quality"] == "observed_reused_snapshot"
    assert timing["quote_request_to_coverage_ms"] is None
    assert timing["coverage_to_quote_response_ms"] is None
    assert timing["coverage_to_signal_ready_ms"] == pytest.approx(1100.0)


def test_opening_input_receipt_clock_includes_proven_no_print_without_making_a_price() -> None:
    gate = datetime.fromisoformat("2026-10-14T09:00:00+08:00")
    stamps = np.array([int(gate.timestamp() * 1000) + n for n in (100, 350, 0)])
    snapshot = PriceSnapshot(prices=np.array([10.0, np.nan, np.nan]),
        open_prices=np.array([10.0, np.nan, np.nan]), source="opening:shared_opening_snapshot",
        available_mask=np.array([True, True, False]), timestamps_ms=stamps,
        exchange_timestamps_ms=stamps, no_open_print_timestamps_ms=np.array([0, stamps[1], 0]))
    original = snapshot.open_prices.copy()
    timing = _opening_price_receipt_timing(
        price_snapshot=snapshot, observed_mask=np.array([True, False, False]),
        no_print_mask=np.ones(3, dtype=bool), required_count=2, session_date="2026-10-14",
        display_timezone="Asia/Taipei", quote_requested_at="2026-10-14T09:00:00.050+08:00",
        quote_received_at="2026-10-14T09:00:01+08:00", signal_ready_at="2026-10-14T09:00:01.300+08:00",
    )
    assert timing["quality"] == "observed"
    assert timing["observed_count"] == 1 and timing["observed_no_print_count"] == 1
    assert timing["resolved_input_count"] == timing["timestamped_count"] == 2
    assert timing["coverage_receipt_from_open_ms"] == 350
    assert timing["coverage_to_signal_ready_ms"] == 950
    np.testing.assert_array_equal(snapshot.open_prices, original)


@pytest.mark.parametrize("absence_at", ["2026-10-13T09:00:00+08:00", "2026-10-14T08:59:59+08:00", None])
def test_unproved_stale_or_premarket_absence_does_not_fill_receipt_coverage(absence_at) -> None:
    gate = datetime.fromisoformat("2026-10-14T09:00:00+08:00")
    stamp = int(gate.timestamp() * 1000) + 100
    absence = int(datetime.fromisoformat(absence_at).timestamp() * 1000) if absence_at else 0
    snapshot = PriceSnapshot(prices=np.array([10.0, np.nan]), open_prices=np.array([10.0, np.nan]),
        source="opening:shared_opening_snapshot", available_mask=np.ones(2, dtype=bool),
        timestamps_ms=np.array([stamp, stamp]), exchange_timestamps_ms=np.array([stamp, stamp]),
        no_open_print_timestamps_ms=np.array([0, absence]))
    timing = _opening_price_receipt_timing(
        price_snapshot=snapshot, observed_mask=np.array([True, False]), no_print_mask=np.ones(2, dtype=bool),
        required_count=2, session_date="2026-10-14", display_timezone="Asia/Taipei",
        quote_requested_at="2026-10-14T09:00:00+08:00", quote_received_at="2026-10-14T09:00:01+08:00",
        signal_ready_at="2026-10-14T09:00:01.300+08:00",
    )
    assert timing["quality"] == "insufficient_timestamped_coverage"
    assert timing["resolved_input_count"] == 1
    assert timing["coverage_receipt_from_open_ms"] is None


@pytest.mark.parametrize("offset,received,ready", [
    (-1, "09:00:01", "09:00:02"), (2000, "09:00:01", "09:00:02"),
    (500, "09:00:01", "09:00:00.999"),
])
def test_invalid_receipt_clock_does_not_report_negative_or_future_latency(offset, received, ready) -> None:
    gate = datetime.fromisoformat("2026-10-14T09:00:00+08:00")
    snapshot = PriceSnapshot(prices=np.array([10.0]), source="fixture",
        timestamps_ms=np.array([int(gate.timestamp() * 1000) + offset]))
    timing = _opening_price_receipt_timing(
        price_snapshot=snapshot, observed_mask=np.array([True]), required_count=1,
        session_date="2026-10-14", display_timezone="Asia/Taipei",
        quote_requested_at="2026-10-14T09:00:00+08:00", quote_received_at=f"2026-10-14T{received}+08:00",
        signal_ready_at=f"2026-10-14T{ready}+08:00",
    )
    assert timing["quality"] == "invalid_receipt_clock_order"
    assert timing["coverage_receipt_from_open_ms"] is None


@pytest.mark.parametrize("timestamps", [np.array(["bad-clock"]), np.array([np.iinfo(np.int64).max])])
def test_corrupt_telemetry_timestamp_is_unavailable_not_a_signal_failure(timestamps) -> None:
    snapshot = PriceSnapshot(prices=np.array([10.0]), source="fixture", timestamps_ms=timestamps)
    timing = _opening_price_receipt_timing(
        price_snapshot=snapshot, observed_mask=np.array([True]), required_count=1,
        session_date="2026-10-14", display_timezone="Asia/Taipei",
        quote_requested_at="2026-10-14T09:00:00+08:00", quote_received_at="2026-10-14T09:00:01+08:00",
        signal_ready_at="2026-10-14T09:00:02+08:00",
    )
    assert timing["quality"] == "invalid_receipt_timestamps"
    assert timing["coverage_receipt_from_open_ms"] is None

def test_period_title_ends_at_price_timestamp_when_live_quote_falls_back() -> None:
    message = format_signal_message(
        {
            "market": "tw",
            "market_label": "台股",
            "asof_date": "2026-07-21 13:16:28",
            "panel_date": "2026-07-20 13:30:00",
            "price_source": "panel_close:fallback_tw_mis_unavailable",
            "price_timestamp": "2026-07-20 13:30:00",
            "previous_period_label": "上個交易日到現在",
            "previous_weights_date": "2026-07-17 13:30:00",
            "target_risk": {},
        }
    )

    assert "`2026-07-17 13:30:00`..`2026-07-20 13:30:00`" in message
    assert "`2026-07-17 13:30:00`..`2026-07-21 13:16:28`" not in message


def test_tw_quote_with_zero_coverage_falls_back_without_claiming_realtime(monkeypatch) -> None:
    fallback = np.array([10.0, 20.0])
    # This test's premise is that ALL quote sources lack coverage. Do not let
    # a previous test's Shioaji cache (or a real account in the environment)
    # silently supply rows when only the MIS source was stubbed out.
    monkeypatch.setattr(signal_engine, "fetch_shioaji_stock_snapshots", lambda *a, **k: PriceSnapshot(
        prices=fallback.copy(), source="shioaji:fixture_unavailable", available_count=0))
    monkeypatch.setattr(
        "stockagent.live.signal_engine.fetch_tw_mis_last_prices",
        lambda *args, **kwargs: PriceSnapshot(
            prices=fallback.copy(),
            source="twse_tpex:mis",
            timestamp=None,
            available_count=0,
        ),
    )

    snapshot = _price_snapshot(
        source="tw",
        symbols=["2330", "2317"],
        fallback_prices=fallback,
        parquet_root="unused",
        prices_csv=None,
        yahoo_chunk_size=80,
    )

    assert snapshot.source == "panel_close:fallback_tw_mis_unavailable"
    assert snapshot.available_count == 0
    assert snapshot.timestamp is None
    np.testing.assert_array_equal(snapshot.prices, fallback)


def test_day_trade_shioaji_snapshot_queries_only_active_universe(monkeypatch) -> None:
    requested: list[str] = []

    def fake_snapshot(symbols, fallback_prices, *, cache_ttl_seconds):
        del cache_ttl_seconds
        requested.extend(symbols)
        size = len(symbols)
        return PriceSnapshot(
            prices=np.asarray(fallback_prices, dtype=np.float64) + 1.0,
            source="shioaji:fixture",
            timestamp="2026-08-17T09:00:00+08:00",
            available_count=size,
            requested_count=size,
            available_mask=np.ones((size,), dtype=bool),
            open_prices=np.asarray(fallback_prices, dtype=np.float64),
            bid_prices=np.asarray(fallback_prices, dtype=np.float64) - 0.1,
            ask_prices=np.asarray(fallback_prices, dtype=np.float64) + 0.1,
            timestamps_ms=np.arange(1, size + 1, dtype=np.int64),
        )

    monkeypatch.setattr(
        "stockagent.live.signal_engine.fetch_shioaji_stock_snapshots",
        fake_snapshot,
    )
    fallback = np.array([10.0, 20.0, 30.0])
    snapshot = _price_snapshot(
        source="shioaji",
        symbols=["A", "B", "C"],
        fallback_prices=fallback,
        parquet_root="unused",
        prices_csv=None,
        yahoo_chunk_size=80,
        request_mask=np.array([True, False, True]),
    )

    assert requested == ["A", "C"]
    assert snapshot.requested_count == 2
    assert snapshot.available_count == 2
    np.testing.assert_array_equal(snapshot.available_mask, [True, False, True])
    np.testing.assert_allclose(snapshot.prices, [11.0, 20.0, 31.0])
    assert np.isnan(snapshot.open_prices[1])


def test_day_trade_shared_mis_snapshot_queries_only_active_universe(
    monkeypatch,
    opening_clock,
) -> None:
    requested: list[str] = []

    def fake_snapshot(symbols, fallback_prices, **kwargs):
        del kwargs
        requested.extend(symbols)
        size = len(symbols)
        values = np.asarray(fallback_prices, dtype=np.float64) + 1.0
        return PriceSnapshot(
            prices=values,
            source="twse_tpex:mis+shared_opening_snapshot",
            timestamp="2026-08-17T01:00:01+00:00",
            available_count=size,
            requested_count=size,
            available_mask=np.ones((size,), dtype=bool),
            open_prices=values.copy(),
            timestamps_ms=np.full(size, int(opening_clock.timestamp() * 1000), dtype=np.int64),
        )

    monkeypatch.setattr(
        "stockagent.live.signal_engine.fetch_tw_mis_opening_snapshot",
        fake_snapshot,
    )
    fallback = np.array([10.0, 20.0, 30.0])
    snapshot = _price_snapshot(
        source="tw",
        symbols=["A", "B", "C"],
        fallback_prices=fallback,
        parquet_root="unused",
        prices_csv=None,
        yahoo_chunk_size=80,
        request_mask=np.array([True, False, True]),
        require_official_tw_session_open=True,
    )

    assert requested == ["A", "C"]
    assert snapshot.requested_count == 2
    assert snapshot.available_count == 2
    np.testing.assert_array_equal(snapshot.available_mask, [True, False, True])
    np.testing.assert_allclose(snapshot.prices, [11.0, 20.0, 31.0])
    assert np.isnan(snapshot.open_prices[1])


def test_day_trade_latest_mis_snapshot_queries_only_active_universe(
    monkeypatch,
) -> None:
    requested: list[str] = []

    def fake_snapshot(symbols, fallback_prices, **kwargs):
        del kwargs
        requested.extend(symbols)
        size = len(symbols)
        values = np.asarray(fallback_prices, dtype=np.float64) + 1.0
        return PriceSnapshot(
            prices=values,
            source="twse_tpex:mis",
            timestamp="2026-08-17T01:15:01+00:00",
            available_count=size,
            requested_count=size,
            available_mask=np.ones((size,), dtype=bool),
            open_prices=values - 0.5,
            timestamps_ms=np.arange(1, size + 1, dtype=np.int64),
        )

    monkeypatch.setattr(
        "stockagent.live.signal_engine.fetch_tw_mis_last_prices",
        fake_snapshot,
    )
    snapshot = _price_snapshot(
        source="tw",
        symbols=["A", "B", "C"],
        fallback_prices=np.array([10.0, 20.0, 30.0]),
        parquet_root="unused",
        prices_csv=None,
        yahoo_chunk_size=80,
        request_mask=np.array([True, False, True]),
        require_official_tw_session_open=False,
    )

    assert requested == ["A", "C"]
    assert snapshot.requested_count == 2
    np.testing.assert_array_equal(snapshot.available_mask, [True, False, True])
    np.testing.assert_allclose(snapshot.prices, [11.0, 20.0, 31.0])


def test_day_trade_latest_quote_reuses_shared_engine_before_direct_login(
    monkeypatch,
) -> None:
    fallback = np.array([100.0, 200.0])
    now_ms = int(datetime.now().timestamp() * 1000)
    monkeypatch.setattr(
        "stockagent.live.signal_engine.fetch_tw_mis_last_prices",
        lambda symbols, fallback_prices, **kwargs: PriceSnapshot(
            prices=np.asarray(fallback_prices, dtype=np.float64),
            source="twse_tpex:mis",
            available_count=0,
            requested_count=len(symbols),
            available_mask=np.zeros((len(symbols),), dtype=bool),
            timestamps_ms=np.zeros((len(symbols),), dtype=np.int64),
        ),
    )
    shared_requests: list[list[str]] = []

    def shared(symbols, fallback_prices, **kwargs):
        assert kwargs.get("purpose") == "latest_quote"
        shared_requests.append(list(symbols))
        size = len(symbols)
        return PriceSnapshot(
            prices=np.asarray(fallback_prices, dtype=np.float64) + 1.0,
            source="shioaji:fixture+shared_day_trade_engine",
            timestamp=datetime.now().isoformat(),
            available_count=size,
            requested_count=size,
            available_mask=np.ones((size,), dtype=bool),
            timestamps_ms=np.full((size,), now_ms, dtype=np.int64),
        )

    monkeypatch.setattr(
        "stockagent.live.signal_engine.fetch_shared_day_trade_stock_snapshots",
        shared,
    )
    monkeypatch.setattr(
        "stockagent.live.signal_engine.fetch_shioaji_stock_snapshots",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            AssertionError("shared engine covered the universe; no direct login")
        ),
    )

    snapshot = _price_snapshot(
        source="tw",
        symbols=["2330", "2317"],
        fallback_prices=fallback,
        parquet_root="unused",
        prices_csv=None,
        yahoo_chunk_size=80,
        request_mask=np.array([True, True]),
        force_fresh=True,
    )

    assert shared_requests == [["2330", "2317"]]
    assert snapshot.available_count == 2
    assert snapshot.source.startswith("shioaji:")
    assert "+shared_day_trade_engine" in snapshot.source
    np.testing.assert_allclose(snapshot.prices, [101.0, 201.0])


def test_postclose_latest_quote_reuses_one_session_snapshot_across_models(
    monkeypatch,
) -> None:
    fallback = np.array([100.0, 200.0])
    calls: list[dict] = []

    def shared_session(symbols, fallback_prices, **kwargs):
        calls.append(dict(kwargs))
        return PriceSnapshot(
            prices=np.asarray(fallback_prices, dtype=np.float64) + 1.0,
            source="twse_tpex:mis+shared_session_quote_snapshot+cache_hit",
            timestamp=datetime.now().isoformat(),
            available_count=len(symbols),
            requested_count=len(symbols),
            available_mask=np.ones((len(symbols),), dtype=bool),
            timestamps_ms=np.full(
                (len(symbols),),
                int(datetime.now().timestamp() * 1000),
                dtype=np.int64,
            ),
        )

    monkeypatch.setattr(
        "stockagent.live.signal_engine.fetch_tw_mis_session_snapshot",
        shared_session,
    )
    monkeypatch.setattr(
        "stockagent.live.signal_engine.fetch_tw_mis_last_prices",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            AssertionError("postclose models must use the shared session cache")
        ),
    )

    snapshot = _price_snapshot(
        source="tw",
        symbols=["2330", "2317"],
        fallback_prices=fallback,
        parquet_root="unused",
        prices_csv=None,
        yahoo_chunk_size=80,
        request_mask=np.array([True, True]),
        force_fresh=True,
        tw_latest_quote_cache_seconds=120.0,
        tw_latest_quote_force_refresh=True,
    )

    assert len(calls) == 1
    assert calls[0]["cache_ttl_seconds"] == 120.0
    assert calls[0]["force_refresh"] is True
    assert calls[0]["max_parallel_requests"] == 16
    assert calls[0]["allow_network"] is True
    assert "shared_session_quote_snapshot" in snapshot.source


@pytest.fixture
def opening_source_owner(monkeypatch, tmp_path):
    from zoneinfo import ZoneInfo
    from stockagent.live import opening_price_acquisition as acquisition, quote_provider as quotes
    monkeypatch.setenv("STOCKAGENT_TW_OPENING_SNAPSHOT_ROOT", str(tmp_path / "receipts"))
    monkeypatch.setattr(quotes, "_TW_MIS_OPENING_CACHE_KEY", None)
    monkeypatch.setattr(quotes, "_TW_MIS_OPENING_CACHE", {})
    monkeypatch.setattr(quotes, "_TW_MIS_OPENING_REQUESTED", set())
    monkeypatch.setattr(quotes, "_TW_MIS_OPENING_DIRTY", False)
    monkeypatch.setattr(acquisition, "optional_opening_providers", lambda: {})
    fixed = datetime.now(ZoneInfo("Asia/Taipei")).replace(hour=9, minute=0, second=0, microsecond=0)

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return fixed.astimezone(tz or ZoneInfo("Asia/Taipei"))

    monkeypatch.setattr(acquisition, "datetime", Clock)
    monkeypatch.setattr(quotes, "datetime", Clock)
    owner = acquisition.OpeningPriceFanIn()
    monkeypatch.setattr(acquisition, "OPENING_FAN_IN", owner)
    yield owner
    owner.close()


def test_day_trade_opening_races_shared_shioaji_and_mis_without_new_login(
    monkeypatch, tmp_path, opening_source_owner,
) -> None:
    from zoneinfo import ZoneInfo
    from stockagent.live import quote_provider as quotes
    requests = {"shared": [], "mis": []}
    now_ms = int(quotes.datetime.now(ZoneInfo("Asia/Taipei")).timestamp() * 1000)

    def shared(symbols, fallback, **kwargs):
        assert kwargs["purpose"] == "opening_signal"
        assert kwargs["timeout_seconds"] == 4
        requests["shared"].append(symbols)
        return PriceSnapshot(
            prices=fallback + 1, source="shioaji:fixture", open_prices=fallback + .5,
            available_mask=np.ones(len(symbols), dtype=bool), available_count=len(symbols),
            timestamps_ms=np.full(len(symbols), now_ms), exchange_timestamps_ms=np.full(len(symbols), now_ms),
        )

    def mis(symbols, fallback, **kwargs):
        requests["mis"].append(symbols)
        return PriceSnapshot(prices=fallback, source="twse_tpex:mis", available_mask=np.zeros(len(symbols), dtype=bool))

    monkeypatch.setattr("stockagent.live.signal_engine.fetch_shared_day_trade_stock_snapshots", shared)
    monkeypatch.setattr(quotes, "fetch_tw_mis_last_prices", mis)
    result = _price_snapshot(source="tw", symbols=["A", "B"], fallback_prices=np.array([100., 200.]), parquet_root=tmp_path, prices_csv=None, yahoo_chunk_size=80, require_official_tw_session_open=True)
    assert opening_source_owner.wait_idle()
    assert requests == {"shared": [["A", "B"]], "mis": [["A", "B"]]}
    assert result.available_count == 2
    np.testing.assert_allclose(result.open_prices, [100.5, 200.5])
    assert "shioaji" in result.source
    assert quotes._TW_MIS_OPENING_CACHE["A"][1]["open_source"] == "shioaji:fixture"


def test_day_trade_opening_merges_actual_partial_provider_rows(
    monkeypatch, tmp_path, opening_source_owner,
) -> None:
    from zoneinfo import ZoneInfo
    from stockagent.live import quote_provider as quotes
    calls = {"shared": [], "mis": []}
    now_ms = int(quotes.datetime.now(ZoneInfo("Asia/Taipei")).timestamp() * 1000)

    def shared(symbols, fallback, **kwargs):
        calls["shared"].append(symbols)
        return PriceSnapshot(prices=fallback, source="shioaji:partial", available_count=1, available_mask=np.array([True, False]), open_prices=np.array([100.5, np.nan]), timestamps_ms=np.array([now_ms, 0]), exchange_timestamps_ms=np.array([now_ms, 0]))

    def mis(symbols, fallback, **kwargs):
        calls["mis"].append(symbols)
        return PriceSnapshot(prices=fallback, source="twse_tpex:mis", available_count=1, available_mask=np.array([False, True]), open_prices=np.array([np.nan, 200.5]), timestamps_ms=np.array([0, now_ms]), exchange_timestamps_ms=np.array([0, now_ms]))

    monkeypatch.setattr("stockagent.live.signal_engine.fetch_shared_day_trade_stock_snapshots", shared)
    monkeypatch.setattr(quotes, "fetch_tw_mis_last_prices", mis)
    result = _price_snapshot(source="tw", symbols=["A", "B"], fallback_prices=np.array([100., 200.]), parquet_root=tmp_path, prices_csv=None, yahoo_chunk_size=80, require_official_tw_session_open=True)
    assert calls == {"shared": [["A", "B"]], "mis": [["A", "B"]]}
    assert result.available_count == 2
    np.testing.assert_allclose(result.open_prices, [100.5, 200.5])
    assert quotes._TW_MIS_OPENING_CACHE["A"][1]["open_source"] == "shioaji:partial"
    assert quotes._TW_MIS_OPENING_CACHE["B"][1]["open_source"] == "twse_tpex:mis"


def test_day_trade_shioaji_does_not_block_on_duplicate_mis_when_open_is_proven(
    monkeypatch,
) -> None:
    fallback = np.array([10.0, 20.0, 30.0])
    now_ms = int(
        np.datetime64(
            __import__("datetime")
            .datetime.now(__import__("zoneinfo").ZoneInfo("Asia/Taipei"))
            .replace(tzinfo=None),
            "ms",
        ).astype(np.int64)
    )

    monkeypatch.setattr(
        "stockagent.live.signal_engine.fetch_shioaji_stock_snapshots",
        lambda symbols, fallback_prices, *, cache_ttl_seconds: PriceSnapshot(
            prices=np.asarray(fallback_prices, dtype=np.float64) + 1.0,
            source="shioaji:fixture",
            timestamp="2026-08-21T09:00:01+08:00",
            available_count=len(symbols),
            requested_count=len(symbols),
            available_mask=np.ones((len(symbols),), dtype=bool),
            open_prices=np.array([999.0, 888.0]),
            exchange_timestamps_ms=np.array([now_ms, now_ms]),
        ),
    )
    def unexpected_mis(*args, **kwargs):
        raise AssertionError("proven Shioaji open must bypass duplicate MIS I/O")

    monkeypatch.setattr(
        "stockagent.live.signal_engine.fetch_tw_mis_last_prices",
        unexpected_mis,
    )

    snapshot = _price_snapshot(
        source="shioaji",
        symbols=["A", "B", "C"],
        fallback_prices=fallback,
        parquet_root="unused",
        prices_csv=None,
        yahoo_chunk_size=80,
        request_mask=np.array([True, False, True]),
        require_official_tw_session_open=True,
    )

    assert snapshot.source.endswith("+shioaji_session_open+active_universe_subset")
    np.testing.assert_allclose(snapshot.open_prices[[0, 2]], [999.0, 888.0])
    assert np.isnan(snapshot.open_prices[1])


def test_day_trade_shioaji_keeps_same_session_open_when_mis_is_unavailable(
    monkeypatch,
) -> None:
    fallback = np.array([10.0, 20.0, 30.0])
    now_ms = int(
        np.datetime64(
            __import__("datetime")
            .datetime.now(__import__("zoneinfo").ZoneInfo("Asia/Taipei"))
            .replace(tzinfo=None),
            "ms",
        ).astype(np.int64)
    )

    monkeypatch.setattr(
        "stockagent.live.signal_engine.fetch_shioaji_stock_snapshots",
        lambda symbols, fallback_prices, *, cache_ttl_seconds: PriceSnapshot(
            prices=np.asarray(fallback_prices, dtype=np.float64) + 1.0,
            source="shioaji:fixture",
            available_count=len(symbols),
            requested_count=len(symbols),
            available_mask=np.ones((len(symbols),), dtype=bool),
            open_prices=np.array([10.5, 30.5]),
            exchange_timestamps_ms=np.array([now_ms, now_ms]),
        ),
    )
    monkeypatch.setattr(
        "stockagent.live.signal_engine.fetch_tw_mis_last_prices",
        lambda symbols, fallback_prices, **kwargs: PriceSnapshot(
            prices=np.asarray(fallback_prices, dtype=np.float64),
            source="twse_tpex:mis",
            available_count=0,
            open_prices=np.full((len(symbols),), np.nan),
            timestamps_ms=np.zeros((len(symbols),), dtype=np.int64),
        ),
    )

    snapshot = _price_snapshot(
        source="shioaji",
        symbols=["A", "B", "C"],
        fallback_prices=fallback,
        parquet_root="unused",
        prices_csv=None,
        yahoo_chunk_size=80,
        request_mask=np.array([True, False, True]),
        require_official_tw_session_open=True,
    )

    assert "+shioaji_session_open" in snapshot.source
    assert "official_mis_session_open" not in snapshot.source
    np.testing.assert_allclose(snapshot.open_prices[[0, 2]], [10.5, 30.5])
    assert np.isnan(snapshot.open_prices[1])


def test_day_trade_partial_shioaji_open_uses_mis_for_only_missing_symbols(
    monkeypatch,
) -> None:
    from datetime import datetime
    from zoneinfo import ZoneInfo

    fallback = np.array([10.0, 20.0])
    shioaji_now_ms = int(
        np.datetime64(
            datetime.now(ZoneInfo("Asia/Taipei")).replace(tzinfo=None), "ms"
        ).astype(np.int64)
    )
    mis_now_ms = int(datetime.now(ZoneInfo("Asia/Taipei")).timestamp() * 1000)
    mis_requests: list[list[str]] = []

    monkeypatch.setattr(
        "stockagent.live.signal_engine.fetch_shioaji_stock_snapshots",
        lambda symbols, fallback_prices, *, cache_ttl_seconds: PriceSnapshot(
            prices=np.asarray(fallback_prices, dtype=np.float64),
            source="shioaji:fixture",
            available_count=1,
            requested_count=2,
            available_mask=np.array([True, False]),
            open_prices=np.array([10.5, np.nan]),
            exchange_timestamps_ms=np.array([shioaji_now_ms, 0]),
        ),
    )

    def fake_mis(symbols, fallback_prices, **kwargs):
        del kwargs
        mis_requests.append(list(symbols))
        return PriceSnapshot(
            prices=np.asarray(fallback_prices, dtype=np.float64),
            source="twse_tpex:mis",
            available_count=1,
            requested_count=1,
            open_prices=np.array([20.5]),
            timestamps_ms=np.array([mis_now_ms]),
        )

    monkeypatch.setattr(
        "stockagent.live.signal_engine.fetch_tw_mis_last_prices", fake_mis
    )

    snapshot = _price_snapshot(
        source="shioaji",
        symbols=["A", "B"],
        fallback_prices=fallback,
        parquet_root="unused",
        prices_csv=None,
        yahoo_chunk_size=80,
        require_official_tw_session_open=True,
    )

    assert mis_requests == [["B"]]
    np.testing.assert_allclose(snapshot.open_prices, [10.5, 20.5])
    assert "+shioaji_session_open" in snapshot.source
    assert "+official_mis_session_open" in snapshot.source


def test_day_trade_shioaji_rejects_prior_session_mis_open(monkeypatch) -> None:
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo

    prior_ms = int(
        (datetime.now(ZoneInfo("Asia/Taipei")) - timedelta(days=1)).timestamp()
        * 1000
    )
    monkeypatch.setattr(
        "stockagent.live.signal_engine.fetch_shioaji_stock_snapshots",
        lambda symbols, fallback_prices, *, cache_ttl_seconds: PriceSnapshot(
            prices=np.asarray(fallback_prices, dtype=np.float64),
            source="shioaji:fixture",
            available_count=1,
            requested_count=1,
            available_mask=np.ones((1,), dtype=bool),
            open_prices=np.array([999.0]),
        ),
    )
    monkeypatch.setattr(
        "stockagent.live.signal_engine.fetch_tw_mis_last_prices",
        lambda symbols, fallback_prices, **kwargs: PriceSnapshot(
            prices=np.asarray(fallback_prices, dtype=np.float64),
            source="twse_tpex:mis",
            available_count=1,
            open_prices=np.array([10.5]),
            timestamps_ms=np.array([prior_ms]),
        ),
    )

    snapshot = _price_snapshot(
        source="shioaji",
        symbols=["A"],
        fallback_prices=np.array([10.0]),
        parquet_root="unused",
        prices_csv=None,
        yahoo_chunk_size=80,
        require_official_tw_session_open=True,
    )

    assert np.isnan(snapshot.open_prices[0])


def test_live_market_config_passes_close_time_as_daily_bar_time() -> None:
    cfg = LiveMarketConfig(
        market="tw",
        label="台股",
        config_path="configs/markets/tw.yaml",
        close_time="13:30",
    )

    assert cfg.signal_kwargs()["daily_bar_time"] == "13:30"


def test_resolve_usable_panel_index_skips_latest_empty_tradable_row() -> None:
    panel = type(
        "PanelStub",
        (),
        {
            "num_dates": 4,
            "dates": np.array(
                [
                    np.datetime64("2026-06-20"),
                    np.datetime64("2026-06-21"),
                    np.datetime64("2026-06-22"),
                    np.datetime64("2026-06-23"),
                ]
            ),
            "tradable_mask": np.array(
                [
                    [True, False],
                    [False, True],
                    [True, True],
                    [False, False],
                ],
                dtype=bool,
            ),
        },
    )()

    idx, notice = _resolve_usable_panel_index(panel, "latest", lookback=2)

    assert idx == 2
    assert notice is not None
    assert "沒有可交易標的" in notice
    assert "2026-06-23" in notice
    assert "2026-06-22" in notice
    assert _previous_usable_panel_date(panel, 3, lookback=2) == "2026-06-22"


def test_live_signal_dates_preserve_intraday_time_and_live_weights_take_precedence(tmp_path) -> None:
    assert _date_string(np.datetime64("2026-06-22T00:15:00")) == "2026-06-22 00:15:00"
    assert _date_string(np.datetime64("2026-06-22")) == "2026-06-22"

    fold_dir = tmp_path / "fold_06"
    fold_dir.mkdir()
    pl.DataFrame({"date": ["2026-06-19"], "AAA": [0.90]}).write_parquet(fold_dir / "daily_weights.parquet")

    first_summary = {"asof_date": "2026-06-22 00:00:00"}
    first_rows = [{"symbol": "AAA", "target_weight": 0.10}]
    path = write_live_weights_history(fold_dir, first_summary, first_rows)
    second_summary = {"asof_date": "2026-06-22 00:15:00"}
    second_rows = [{"symbol": "AAA", "target_weight": 0.20}]
    write_live_weights_history(fold_dir, second_summary, second_rows)

    weights, date_text, weights_path = _load_previous_weights(
        ["AAA"],
        output_dir=tmp_path,
        fold_id=6,
        weights_path=None,
        asof_date="2026-06-22 00:10:00",
    )
    assert weights_path == path
    assert date_text == "2026-06-22 00:00:00"
    assert np.isclose(weights[0], 0.10)

    weights, date_text, weights_path = _load_previous_weights(
        ["AAA"],
        output_dir=tmp_path,
        fold_id=6,
        weights_path=None,
        asof_date="2026-06-22 00:20:00",
    )
    assert weights_path == path
    assert date_text == "2026-06-22 00:15:00"
    assert np.isclose(weights[0], 0.20)


def test_daily_previous_weights_use_previous_live_trading_day_not_same_day_signal(tmp_path) -> None:
    fold_dir = tmp_path / "fold_25"
    fold_dir.mkdir()
    pl.DataFrame(
        {
            "date": ["2026-06-19", "2026-06-22"],
            "AAA": [0.15, 0.40],
        }
    ).write_parquet(fold_dir / "daily_weights.parquet")
    write_live_weights_history(
        fold_dir,
        {"asof_date": "2026-06-22"},
        [{"symbol": "AAA", "target_weight": 0.90}],
    )
    write_live_weights_history(
        fold_dir,
        {"asof_date": "2026-06-23"},
        [{"symbol": "AAA", "target_weight": 0.70}],
    )

    weights, date_text, weights_path = _load_previous_weights(
        ["AAA"],
        output_dir=tmp_path,
        fold_id=25,
        weights_path=None,
        asof_date="2026-06-23",
        prefer_live_weights=True,
        strictly_before_asof=True,
    )

    assert weights_path == str(fold_dir / LIVE_SIGNAL_WEIGHTS_NAME)
    assert date_text == "2026-06-22"
    assert np.isclose(weights[0], 0.90)


def test_previous_signal_backfill_stops_at_checkpoint_daily_weights(tmp_path) -> None:
    fold_dir = tmp_path / "fold_20"
    fold_dir.mkdir()
    pl.DataFrame(
        {"date": ["2026-07-08"], "AAA": [0.25]}
    ).write_parquet(fold_dir / "daily_weights.parquet")

    assert _weights_history_has_date(fold_dir, "2026-07-08") is True
    assert _weights_history_has_date(fold_dir, "2026-07-09") is False


def test_daily_realtime_previous_weights_can_use_panel_date_signal(tmp_path) -> None:
    fold_dir = tmp_path / "fold_25"
    fold_dir.mkdir()
    pl.DataFrame(
        {
            "date": ["2026-07-07", "2026-07-08"],
            "AAA": [0.15, 0.40],
        }
    ).write_parquet(fold_dir / "daily_weights.parquet")
    write_live_weights_history(
        fold_dir,
        {"weights_date": "2026-07-08"},
        [{"symbol": "AAA", "target_weight": 0.90}],
    )

    weights, date_text, weights_path = _load_previous_weights(
        ["AAA"],
        output_dir=tmp_path,
        fold_id=25,
        weights_path=None,
        asof_date="2026-07-08",
        prefer_live_weights=True,
        strictly_before_asof=False,
    )

    assert weights_path == str(fold_dir / LIVE_SIGNAL_WEIGHTS_NAME)
    assert date_text == "2026-07-08"
    assert np.isclose(weights[0], 0.90)


def test_previous_weights_fall_back_to_daily_when_live_has_no_prior_row(tmp_path) -> None:
    fold_dir = tmp_path / "fold_25"
    fold_dir.mkdir()
    pl.DataFrame(
        {
            "date": ["2026-06-19", "2026-06-22"],
            "AAA": [0.15, 0.40],
        }
    ).write_parquet(fold_dir / "daily_weights.parquet")
    write_live_weights_history(
        fold_dir,
        {"asof_date": "2026-06-23"},
        [{"symbol": "AAA", "target_weight": 0.70}],
    )

    weights, date_text, weights_path = _load_previous_weights(
        ["AAA"],
        output_dir=tmp_path,
        fold_id=25,
        weights_path=None,
        asof_date="2026-06-23",
        prefer_live_weights=True,
        strictly_before_asof=True,
    )

    assert weights_path == str(fold_dir / "daily_weights.parquet")
    assert date_text == "2026-06-22"
    assert np.isclose(weights[0], 0.40)


def test_previous_weights_choose_latest_prior_date_before_live_preference(tmp_path) -> None:
    fold_dir = tmp_path / "fold_25"
    fold_dir.mkdir()
    pl.DataFrame(
        {
            "date": ["2026-06-25", "2026-07-02"],
            "AAA": [0.15, 0.40],
        }
    ).write_parquet(fold_dir / "daily_weights.parquet")
    write_live_weights_history(
        fold_dir,
        {"asof_date": "2026-06-25"},
        [{"symbol": "AAA", "target_weight": 0.90}],
    )

    weights, date_text, weights_path = _load_previous_weights(
        ["AAA"],
        output_dir=tmp_path,
        fold_id=25,
        weights_path=None,
        asof_date="2026-07-03",
        prefer_live_weights=True,
        strictly_before_asof=True,
    )

    assert weights_path == str(fold_dir / "daily_weights.parquet")
    assert date_text == "2026-07-02"
    assert np.isclose(weights[0], 0.40)


def test_explicit_daily_weights_still_allows_newer_live_history(tmp_path) -> None:
    fold_dir = tmp_path / "fold_20"
    fold_dir.mkdir()
    daily_path = fold_dir / "daily_weights.parquet"
    pl.DataFrame(
        {"date": ["2026-07-08"], "AAA": [0.25]}
    ).write_parquet(daily_path)
    write_live_weights_history(
        fold_dir,
        {"weights_date": "2026-07-14"},
        [{"symbol": "AAA", "target_weight": 0.75}],
    )

    weights, date_text, selected_path = _load_previous_weights(
        ["AAA"],
        output_dir=tmp_path,
        fold_id=20,
        weights_path=daily_path,
        asof_date="2026-07-15",
        prefer_live_weights=True,
        strictly_before_asof=True,
    )

    assert selected_path == str(fold_dir / LIVE_SIGNAL_WEIGHTS_NAME)
    assert date_text == "2026-07-14"
    assert np.isclose(weights[0], 0.75)


def test_live_weights_has_date_matches_exact_daily_signal_date(tmp_path) -> None:
    fold_dir = tmp_path / "fold_25"
    fold_dir.mkdir()
    write_live_weights_history(
        fold_dir,
        {"weights_date": "2026-07-02"},
        [{"symbol": "AAA", "target_weight": 0.40}],
    )

    assert _live_weights_has_date(fold_dir, "2026-07-02")
    assert not _live_weights_has_date(fold_dir, "2026-07-03")


def test_live_weights_history_uses_panel_date_not_generation_time(tmp_path) -> None:
    fold_dir = tmp_path / "fold_25"
    fold_dir.mkdir()

    path = write_live_weights_history(
        fold_dir,
        {"asof_date": "2026-06-23 11:34:56", "weights_date": "2026-06-23 00:00:00"},
        [{"symbol": "AAA", "target_weight": 0.10}],
    )

    frame = pl.read_parquet(path)
    assert frame["date"].to_list() == ["2026-06-23 00:00:00"]
    assert np.isclose(frame["AAA"].to_list()[0], 0.10)


def test_load_stock_history_combines_model_integer_and_holding_tables(tmp_path) -> None:
    fold_dir = tmp_path / "fold_25"
    fold_dir.mkdir()
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-05", "2026-01-06"],
            "AAA": [0.10, 0.15, -0.20],
        }
    ).write_parquet(fold_dir / "daily_weights.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-05", "2026-01-06"],
            "AAA": [0.00, 0.12, -0.18],
        }
    ).write_parquet(fold_dir / "integer_share_daily_weights.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-05", "2026-01-06"],
            "symbol": ["AAA", "AAA"],
            "shares": [10, -5],
            "price": [20.0, 22.0],
            "market_value": [200.0, -110.0],
            "holding_ratio": [0.12, -0.18],
            "is_cash": [False, False],
        }
    ).write_parquet(fold_dir / "holdings.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-05", "2026-01-06"],
            "portfolio_return": np.log1p([0.01, -0.02, 0.03]).tolist(),
            "benchmark_return": np.log1p([0.00, 0.01, -0.01]).tolist(),
            "turnover": [0.1, 0.2, 0.3],
        }
    ).write_parquet(fold_dir / "integer_share_daily_portfolio_returns.parquet")

    result = load_stock_history(fold_dir, "aaa", limit=2, symbol_names={"AAA": "Alpha"})

    assert result.symbol == "AAA"
    assert result.name == "Alpha"
    assert [row["date"] for row in result.rows] == ["2026-01-06", "2026-01-05"]
    assert [row["action"] for row in result.rows] == ["FLIP_TO_SHORT", "OPEN_LONG"]
    assert result.rows[0]["shares"] == -5
    assert np.isclose(result.rows[0]["price_return"], 0.10)
    assert np.isclose(result.rows[0]["model_weight_delta"], -0.35)
    assert np.isclose(result.rows[1]["holding_ratio"], 0.12)


def test_load_stock_history_prefers_live_signal_weights_over_fold_daily_weights(tmp_path) -> None:
    fold_dir = tmp_path / "fold_25"
    fold_dir.mkdir()
    pl.DataFrame(
        {
            "date": ["2026-06-25", "2026-06-30"],
            "AAA": [0.10, 0.20],
        }
    ).write_parquet(fold_dir / "daily_weights.parquet")
    write_live_weights_history(
        fold_dir,
        {"weights_date": "2026-06-30 00:00:00"},
        [{"symbol": "AAA", "target_weight": 0.50}],
    )
    write_live_weights_history(
        fold_dir,
        {"weights_date": "2026-07-01 00:00:00"},
        [{"symbol": "AAA", "target_weight": -0.25}],
    )

    result = load_stock_history(fold_dir, "AAA", limit=0, changes_only=False)

    assert [row["date"] for row in result.rows[:3]] == ["2026-07-01", "2026-06-30", "2026-06-25"]
    assert np.isclose(result.rows[0]["model_weight"], -0.25)
    assert np.isclose(result.rows[0]["holding_ratio"], -0.25)
    assert result.rows[0]["position_source"] == "signal_target"
    assert np.isclose(result.rows[1]["model_weight"], 0.50)
    assert np.isclose(result.rows[1]["holding_ratio"], 0.50)
    assert np.isclose(result.rows[1]["model_weight_delta"], 0.40)
    assert any(path.name == LIVE_SIGNAL_WEIGHTS_NAME for path in result.source_paths)


def test_load_stock_history_live_target_does_not_fake_position_exit(tmp_path) -> None:
    fold_dir = tmp_path / "fold_25"
    fold_dir.mkdir()
    pl.DataFrame({"date": ["2026-07-22"], "AAA": [-0.20]}).write_parquet(
        fold_dir / "daily_weights.parquet"
    )
    pl.DataFrame({"date": ["2026-07-22"], "AAA": [-0.18]}).write_parquet(
        fold_dir / "integer_share_daily_weights.parquet"
    )
    pl.DataFrame(
        {
            "date": ["2026-07-22"],
            "symbol": ["AAA"],
            "shares": [-5],
            "price": [20.0],
            "market_value": [-100.0],
            "holding_ratio": [-0.18],
            "is_cash": [False],
        }
    ).write_parquet(fold_dir / "holdings.parquet")
    write_live_weights_history(
        fold_dir,
        {"weights_date": "2026-07-23 00:00:00"},
        [{"symbol": "AAA", "target_weight": -0.25}],
    )

    result = load_stock_history(
        fold_dir,
        "AAA",
        limit=1,
        changes_only=False,
    )

    row = result.rows[0]
    assert row["date"] == "2026-07-23"
    assert row["position_source"] == "signal_target"
    assert row["prev_shares"] == -5
    assert row["shares"] == -5
    assert row["share_delta"] == 0
    assert row["action"] == "ADJUST_WEIGHT"
    assert np.isclose(row["prev_holding_ratio"], -0.18)
    assert np.isclose(row["holding_ratio"], -0.25)
    assert row["market_value"] is None


def test_load_stock_history_uses_price_root_and_previous_position_for_exit_short(tmp_path) -> None:
    fold_dir = tmp_path / "fold_25"
    price_root = tmp_path / "prices"
    fold_dir.mkdir()
    price_root.mkdir()
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-05"],
            "AAA": [-0.50, 0.00],
        }
    ).write_parquet(fold_dir / "daily_weights.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-05"],
            "AAA": [-0.50, 0.00],
        }
    ).write_parquet(fold_dir / "integer_share_daily_weights.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02"],
            "symbol": ["AAA"],
            "shares": [-5],
            "price": [100.0],
            "market_value": [-500.0],
            "holding_ratio": [-0.50],
            "is_cash": [False],
        }
    ).write_parquet(fold_dir / "holdings.parquet")
    pl.DataFrame({"date": ["2026-01-02", "2026-01-05"], "close": [100.0, 90.0]}).write_parquet(
        price_root / "AAA_features.parquet"
    )

    result = load_stock_history(fold_dir, "AAA", limit=0, changes_only=True, price_root=price_root)

    row = result.rows[0]
    assert row["action"] == "EXIT_SHORT"
    assert row["shares"] == 0
    assert row["prev_shares"] == -5
    assert np.isclose(row["price"], 90.0)
    assert np.isclose(row["prev_price"], 100.0)
    assert np.isclose(row["price_return"], -0.10)
    assert np.isclose(row["stock_return"], 0.10)
    assert np.isclose(row["portfolio_contribution"], 0.05)


def test_day_trade_stock_history_uses_same_session_open_to_close(tmp_path) -> None:
    fold_dir = tmp_path / "fold_11"
    price_root = tmp_path / "prices"
    fold_dir.mkdir()
    price_root.mkdir()
    pl.DataFrame({"date": ["2026-01-02", "2026-01-05"], "AAA": [-0.50, -0.30]}).write_parquet(
        fold_dir / "daily_weights.parquet"
    )
    pl.DataFrame({"date": ["2026-01-02", "2026-01-05"], "AAA": [-0.50, -0.30]}).write_parquet(
        fold_dir / "integer_share_daily_weights.parquet"
    )
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-02", "2026-01-05", "2026-01-05"],
            "symbol": ["CASH", "AAA", "CASH", "AAA"],
            "shares": [1500, -5, 1300, -3],
            # The holdings snapshot price is deliberately different.  Daily
            # day-trade history must use the official session open instead.
            "price": [1.0, 95.0, 1.0, 96.0],
            "market_value": [1500.0, -500.0, 1300.0, -300.0],
            "holding_ratio": [1.5, -0.5, 1.3, -0.3],
            "is_cash": [True, False, True, False],
        }
    ).write_parquet(fold_dir / "holdings.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-05"],
            "portfolio_return": np.log1p([0.05, -0.03]).tolist(),
            "benchmark_return": np.log1p([0.01, 0.02]).tolist(),
            "turnover": [1.0, 0.6],
        }
    ).write_parquet(fold_dir / "integer_share_daily_portfolio_returns.parquet")
    pl.DataFrame(
        {"date": ["2026-01-02", "2026-01-05"], "open": [100.0, 100.0], "close": [90.0, 110.0]}
    ).write_parquet(price_root / "AAA_features.parquet")

    result = load_stock_history(
        fold_dir,
        "AAA",
        limit=0,
        changes_only=False,
        price_root=price_root,
        execution_mode="tw_day_trade",
    )

    latest, first = result.rows
    assert latest["action"] == "OPEN_SHORT"
    assert latest["prev_shares"] == 0
    assert latest["share_delta"] == -3
    assert np.isclose(latest["entry_price"], 100.0)
    assert np.isclose(latest["exit_price"], 110.0)
    assert np.isclose(latest["price_return"], 0.10)
    assert np.isclose(latest["stock_return"], -0.10)
    assert np.isclose(latest["portfolio_contribution"], -0.03)
    assert first["action"] == "OPEN_SHORT"
    assert first["prev_shares"] == 0
    assert first["share_delta"] == -5
    assert np.isclose(first["price"], 100.0)
    assert np.isclose(first["entry_price"], 100.0)
    assert np.isclose(first["exit_price"], 90.0)
    assert np.isclose(first["price_return"], -0.10)
    assert np.isclose(first["stock_return"], 0.10)
    assert np.isclose(first["portfolio_contribution"], 0.05)


def test_load_stock_history_collapses_intraday_snapshots_to_daily(tmp_path) -> None:
    fold_dir = tmp_path / "fold_06"
    fold_dir.mkdir()
    pl.DataFrame(
        {
            "date": ["2026-01-02 00:00:00", "2026-01-02 00:15:00", "2026-01-05 00:00:00"],
            "AAA": [0.10, 0.20, 0.30],
        }
    ).write_parquet(fold_dir / "daily_weights.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02 00:00:00", "2026-01-02 00:15:00", "2026-01-05 00:00:00"],
            "AAA": [0.08, 0.18, 0.28],
        }
    ).write_parquet(fold_dir / "integer_share_daily_weights.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-02", "2026-01-05"],
            "symbol": ["AAA", "AAA", "AAA"],
            "shares": [10, 20, 30],
            "price": [10.0, 11.0, 12.0],
            "market_value": [100.0, 220.0, 360.0],
            "holding_ratio": [0.08, 0.18, 0.28],
            "is_cash": [False, False, False],
        }
    ).write_parquet(fold_dir / "holdings.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02 00:00:00", "2026-01-02 00:15:00", "2026-01-05 00:00:00"],
            "portfolio_return": np.log1p([0.01, 0.02, 0.03]).tolist(),
            "benchmark_return": np.log1p([0.00, 0.01, -0.01]).tolist(),
            "turnover": [0.10, 0.20, 0.30],
        }
    ).write_parquet(fold_dir / "integer_share_daily_portfolio_returns.parquet")

    result = load_stock_history(fold_dir, "AAA", limit=0, changes_only=False)

    assert [row["date"] for row in result.rows] == ["2026-01-05", "2026-01-02"]
    assert np.isclose(result.rows[1]["model_weight"], 0.20)
    assert np.isclose(result.rows[1]["actual_weight"], 0.18)
    assert result.rows[1]["shares"] == 20
    assert np.isclose(result.rows[1]["market_value"], 220.0)
    assert np.isclose(result.rows[1]["portfolio_return"], 1.01 * 1.02 - 1.0)
    assert np.isclose(result.rows[1]["turnover"], 0.30)
    assert result.rows[0]["prev_shares"] == 20
    assert result.rows[0]["share_delta"] == 10


def test_load_stock_history_can_preserve_intraday_bar_rows(tmp_path) -> None:
    fold_dir = tmp_path / "fold_06"
    fold_dir.mkdir()
    pl.DataFrame(
        {
            "date": ["2026-01-02 00:00:00", "2026-01-02 00:15:00", "2026-01-05 00:00:00"],
            "AAA": [0.10, 0.20, 0.30],
        }
    ).write_parquet(fold_dir / "daily_weights.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02 00:00:00", "2026-01-02 00:15:00", "2026-01-05 00:00:00"],
            "AAA": [0.08, 0.18, 0.28],
        }
    ).write_parquet(fold_dir / "integer_share_daily_weights.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-02", "2026-01-05"],
            "symbol": ["AAA", "AAA", "AAA"],
            "shares": [10, 20, 30],
            "price": [10.0, 11.0, 12.0],
            "market_value": [100.0, 220.0, 360.0],
            "holding_ratio": [0.08, 0.18, 0.28],
            "is_cash": [False, False, False],
        }
    ).write_parquet(fold_dir / "holdings.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02 00:00:00", "2026-01-02 00:15:00", "2026-01-05 00:00:00"],
            "portfolio_return": np.log1p([0.01, 0.02, 0.03]).tolist(),
            "benchmark_return": np.log1p([0.00, 0.01, -0.01]).tolist(),
            "turnover": [0.10, 0.20, 0.30],
        }
    ).write_parquet(fold_dir / "integer_share_daily_portfolio_returns.parquet")

    result = load_stock_history(fold_dir, "AAA", limit=0, changes_only=False, frequency="bar")

    assert [row["date"] for row in result.rows] == [
        "2026-01-05 00:00:00",
        "2026-01-02 00:15:00",
        "2026-01-02 00:00:00",
    ]
    assert np.isclose(result.rows[1]["portfolio_return"], 0.02)
    assert np.isclose(result.rows[1]["turnover"], 0.20)
    assert result.rows[1]["shares"] == 20
    assert np.isclose(result.rows[1]["market_value"], 220.0)
    assert result.rows[1]["prev_shares"] == 10


def test_load_portfolio_history_summarizes_pnl_and_holding_changes(tmp_path) -> None:
    fold_dir = tmp_path / "fold_25"
    fold_dir.mkdir()
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-02", "2026-01-05", "2026-01-05", "2026-01-06"],
            "symbol": ["CASH", "AAA", "CASH", "AAA", "CASH"],
            "shares": [900, 10, 800, 20, 1000],
            "price": [1.0, 10.0, 1.0, 10.0, 1.0],
            "market_value": [900.0, 100.0, 800.0, 200.0, 1000.0],
            "holding_ratio": [0.9, 0.1, 0.8, 0.2, 1.0],
            "is_cash": [True, False, True, False, True],
        }
    ).write_parquet(fold_dir / "holdings.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-05", "2026-01-06"],
            "portfolio_return": np.log1p([0.01, 0.05, -0.02]).tolist(),
            "benchmark_return": np.log1p([0.00, 0.02, 0.01]).tolist(),
            "turnover": [0.10, 0.20, 0.30],
        }
    ).write_parquet(fold_dir / "integer_share_daily_portfolio_returns.parquet")

    result = load_portfolio_history(fold_dir, days=2, top_changes=2, symbol_names={"AAA": "Alpha"})

    assert result.start_date == "2026-01-05"
    assert result.end_date == "2026-01-06"
    assert np.isclose(result.period_return, 1.05 * 0.98 - 1.0)
    assert np.isclose(result.profit_value, 30.0)
    assert [row["date"] for row in result.rows] == ["2026-01-06", "2026-01-05"]
    assert result.rows[0]["changes"][0]["action"] == "EXIT_LONG"
    assert result.rows[1]["changes"][0]["action"] == "ADD_LONG"
    assert result.rows[1]["changes"][0]["name"] == "Alpha"


def test_load_portfolio_history_skips_change_price_reads_when_top_changes_zero(monkeypatch, tmp_path) -> None:
    fold_dir = tmp_path / "fold_25"
    price_root = tmp_path / "prices"
    fold_dir.mkdir()
    price_root.mkdir()
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-02", "2026-01-05", "2026-01-05"],
            "symbol": ["CASH", "AAA", "CASH", "AAA"],
            "shares": [900, 10, 800, 20],
            "price": [1.0, None, 1.0, None],
            "market_value": [900.0, 100.0, 800.0, 200.0],
            "holding_ratio": [0.9, 0.1, 0.8, 0.2],
            "is_cash": [True, False, True, False],
        }
    ).write_parquet(fold_dir / "holdings.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-05"],
            "portfolio_return": np.log1p([0.01, 0.05]).tolist(),
            "benchmark_return": np.log1p([0.00, 0.02]).tolist(),
            "turnover": [0.10, 0.20],
        }
    ).write_parquet(fold_dir / "integer_share_daily_portfolio_returns.parquet")

    def fail_price_read(*args, **kwargs):
        raise AssertionError("price history should not be read when top_changes=0")

    monkeypatch.setattr("stockagent.live.portfolio_history._read_price_history_map", fail_price_read)

    result = load_portfolio_history(fold_dir, days=2, top_changes=0, price_root=price_root)

    assert np.isclose(result.period_return, 1.01 * 1.05 - 1.0)
    assert [row["changes"] for row in result.rows] == [[], []]
    assert [row["change_count"] for row in result.rows] == [0, 0]


def test_day_trade_portfolio_history_reads_prices_only_for_visible_changes(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    fold_dir = tmp_path / "fold_11"
    price_root = tmp_path / "prices"
    fold_dir.mkdir()
    price_root.mkdir()
    symbols = [f"S{index:02d}" for index in range(10)]
    pl.DataFrame(
        {
            "date": ["2026-01-05", *(["2026-01-05"] * len(symbols))],
            "symbol": ["CASH", *symbols],
            "shares": [1000, *range(1, len(symbols) + 1)],
            "price": [1.0, *([10.0] * len(symbols))],
            "market_value": [1000.0, *[float(index) for index in range(1, 11)]],
            "holding_ratio": [1.0, *[index / 100.0 for index in range(1, 11)]],
            "is_cash": [True, *([False] * len(symbols))],
        }
    ).write_parquet(fold_dir / "holdings.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-05"],
            "portfolio_return": np.log1p([0.01]).tolist(),
            "benchmark_return": np.log1p([0.0]).tolist(),
            "turnover": [0.1],
        }
    ).write_parquet(
        fold_dir / "integer_share_daily_portfolio_returns.parquet"
    )
    price_reads: list[str] = []

    def fake_price_read(price_root, symbol, *, frequency, price_columns):
        del price_root, frequency
        assert price_columns == ("open", "close")
        price_reads.append(str(symbol))
        return {
            "open": {"2026-01-05": 10.0},
            "close": {"2026-01-05": 11.0},
        }, tmp_path / f"{symbol}.parquet"

    monkeypatch.setattr(
        "stockagent.live.portfolio_history._read_price_history_maps",
        fake_price_read,
    )

    result = load_portfolio_history(
        fold_dir,
        days=1,
        top_changes=2,
        price_root=price_root,
        execution_mode="tw_day_trade",
    )

    assert [row["symbol"] for row in result.rows[0]["changes"]] == ["S09", "S08"]
    assert set(price_reads) == {"S09", "S08"}


def test_load_portfolio_history_uses_price_root_and_previous_position_for_exit_short(tmp_path) -> None:
    fold_dir = tmp_path / "fold_25"
    price_root = tmp_path / "prices"
    fold_dir.mkdir()
    price_root.mkdir()
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-02", "2026-01-05"],
            "symbol": ["CASH", "AAA", "CASH"],
            "shares": [1500, -5, 1000],
            "price": [1.0, 100.0, 1.0],
            "market_value": [1500.0, -500.0, 1000.0],
            "holding_ratio": [1.5, -0.5, 1.0],
            "is_cash": [True, False, True],
        }
    ).write_parquet(fold_dir / "holdings.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-05"],
            "portfolio_return": np.log1p([0.00, 0.05]).tolist(),
            "benchmark_return": np.log1p([0.00, 0.00]).tolist(),
            "turnover": [0.0, 0.5],
        }
    ).write_parquet(fold_dir / "integer_share_daily_portfolio_returns.parquet")
    pl.DataFrame({"date": ["2026-01-02", "2026-01-05"], "close": [100.0, 90.0]}).write_parquet(
        price_root / "AAA_features.parquet"
    )

    result = load_portfolio_history(fold_dir, days=1, top_changes=2, price_root=price_root)

    row = result.rows[0]["changes"][0]
    assert row["action"] == "EXIT_SHORT"
    assert row["shares"] == 0
    assert row["prev_shares"] == -5
    assert np.isclose(row["price"], 90.0)
    assert np.isclose(row["prev_price"], 100.0)
    assert np.isclose(row["price_return"], -0.10)
    assert np.isclose(row["stock_return"], 0.10)
    assert np.isclose(row["portfolio_contribution"], 0.05)


def test_day_trade_portfolio_history_changes_use_open_snapshot_and_close_pnl(tmp_path) -> None:
    fold_dir = tmp_path / "fold_11"
    price_root = tmp_path / "prices"
    fold_dir.mkdir()
    price_root.mkdir()
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-02", "2026-01-05", "2026-01-05"],
            "symbol": ["CASH", "AAA", "CASH", "AAA"],
            "shares": [900, 10, 800, 20],
            # History must not mistake this stored snapshot for the official
            # opening execution price supplied by the daily price source.
            "price": [1.0, 9.5, 1.0, 9.6],
            "market_value": [900.0, 100.0, 800.0, 200.0],
            "holding_ratio": [0.9, 0.1, 0.8, 0.2],
            "is_cash": [True, False, True, False],
        }
    ).write_parquet(fold_dir / "holdings.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-05"],
            "portfolio_return": np.log1p([0.01, 0.02]).tolist(),
            "benchmark_return": np.log1p([0.0, 0.0]).tolist(),
            "turnover": [0.2, 0.4],
        }
    ).write_parquet(fold_dir / "integer_share_daily_portfolio_returns.parquet")
    pl.DataFrame(
        {"date": ["2026-01-02", "2026-01-05"], "open": [10.0, 10.0], "close": [11.0, 9.0]}
    ).write_parquet(price_root / "AAA_features.parquet")

    result = load_portfolio_history(
        fold_dir,
        days=1,
        top_changes=2,
        price_root=price_root,
        execution_mode="tw_day_trade",
    )

    row = result.rows[0]["changes"][0]
    assert result.execution_mode == "tw_day_trade"
    assert row["action"] == "OPEN_LONG"
    assert row["prev_shares"] == 0
    assert row["share_delta"] == 20
    assert np.isclose(row["prev_holding_ratio"], 0.0)
    assert np.isclose(row["holding_ratio_delta"], 0.2)
    assert np.isclose(row["price"], 10.0)
    assert np.isclose(row["entry_price"], 10.0)
    assert np.isclose(row["exit_price"], 9.0)
    assert np.isclose(row["price_return"], -0.10)
    assert np.isclose(row["stock_return"], -0.10)
    assert np.isclose(row["portfolio_contribution"], -0.02)
    assert result.rows[0]["position_source"] == "executed_history"
    assert result.rows[0]["source"] == "integer_share_backtest"
    assert result.rows[0]["price_contract"] == "session_open_to_close"
    assert result.rows[0]["intraday_price_included"] is False
    assert row["entry_price_source"] == "official_ohlc_open"
    assert row["exit_price_source"] == "official_ohlc_close"
    assert row["price_contract"] == "session_open_to_close"
    assert row["intraday_price_included"] is False


def test_day_trade_portfolio_history_rejects_non_open_holding_records(tmp_path) -> None:
    fold_dir = tmp_path / "fold_11"
    fold_dir.mkdir()
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-02"],
            "symbol": ["CASH", "AAA"],
            "shares": [900, 10],
            "price": [1.0, 10.0],
            "market_value": [900.0, 100.0],
            "holding_ratio": [0.9, 0.1],
            "is_cash": [True, False],
            "record_type": ["cash", "intraday_snapshot"],
        }
    ).write_parquet(fold_dir / "holdings.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02"],
            "portfolio_return": np.log1p([0.01]).tolist(),
            "benchmark_return": np.log1p([0.0]).tolist(),
            "turnover": [0.2],
        }
    ).write_parquet(fold_dir / "integer_share_daily_portfolio_returns.parquet")

    with pytest.raises(ValueError, match="non-opening day-trade holding records"):
        load_portfolio_history(
            fold_dir,
            days=0,
            top_changes=0,
            execution_mode="tw_day_trade",
        )


def test_day_trade_portfolio_history_records_open_nav_and_same_session_pnl(tmp_path) -> None:
    fold_dir = tmp_path / "fold_11"
    fold_dir.mkdir()
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-02", "2026-01-05"],
            "symbol": ["CASH", "AAA", "CASH"],
            "shares": [900, 10, 1000],
            "price": [1.0, 10.0, 1.0],
            "market_value": [900.0, 100.0, 1000.0],
            "holding_ratio": [0.9, 0.1, 1.0],
            "is_cash": [True, False, True],
        }
    ).write_parquet(fold_dir / "holdings.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-05"],
            "portfolio_return": np.log1p([0.10, -0.05]).tolist(),
            "benchmark_return": np.log1p([0.0, 0.0]).tolist(),
            "turnover": [0.2, 0.0],
        }
    ).write_parquet(fold_dir / "integer_share_daily_portfolio_returns.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-05"],
            "settled_cash": [1050.0, 945.0],
            "payables_total": [0.0, 0.0],
            "receivables_total": [50.0, 0.0],
            "commission_rebate_current_receivable": [0.0, 5.0],
            "commission_rebate_due_receivable": [0.0, 0.0],
        }
    ).write_parquet(fold_dir / "integer_share_settlement_audit.parquet")
    np.savez(
        fold_dir / "test_integer_share_backtest.npz",
        dates=np.array(["2026-01-02", "2026-01-05"], dtype="datetime64[D]"),
        requested_weights_history=np.array([[0.5, -0.5], [0.25, -0.75]], dtype=np.float64),
    )

    result = load_portfolio_history(
        fold_dir,
        days=2,
        top_changes=1,
        execution_mode="tw_day_trade",
    )

    latest, first = result.rows
    assert np.isclose(first["open_nav"], 1000.0)
    assert np.isclose(first["nav"], 1000.0)
    assert np.isclose(first["close_nav"], 1100.0)
    assert np.isclose(first["ledger_close_nav"], 1100.0)
    assert np.isclose(first["profit_value"], 100.0)
    assert np.isclose(first["requested_gross_ratio"], 1.0)
    assert first["requested_position_count"] == 2
    assert np.isclose(first["execution_fill_ratio"], 0.1)
    assert np.isclose(latest["open_nav"], 1000.0)
    assert np.isclose(latest["nav"], 1000.0)
    assert np.isclose(latest["close_nav"], 950.0)
    assert np.isclose(latest["ledger_close_nav"], 950.0)
    assert np.isclose(latest["profit_value"], -50.0)
    assert np.isclose(latest["requested_gross_ratio"], 1.0)
    assert np.isclose(latest["execution_fill_ratio"], 0.0)
    assert latest["changes"] == []
    assert np.isclose(result.profit_value, 50.0)


def test_load_portfolio_history_scales_values_from_current_capital(tmp_path) -> None:
    fold_dir = tmp_path / "fold_25"
    fold_dir.mkdir()
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-02", "2026-01-05", "2026-01-05"],
            "symbol": ["CASH", "AAA", "CASH", "AAA"],
            "shares": [900, 10, 800, 20],
            "price": [1.0, 10.0, 1.0, 10.0],
            "market_value": [900.0, 100.0, 800.0, 200.0],
            "holding_ratio": [0.9, 0.1, 0.8, 0.2],
            "is_cash": [True, False, True, False],
        }
    ).write_parquet(fold_dir / "holdings.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-05"],
            "portfolio_return": np.log1p([0.01, 0.05]).tolist(),
            "benchmark_return": np.log1p([0.00, 0.02]).tolist(),
            "turnover": [0.10, 0.20],
        }
    ).write_parquet(fold_dir / "integer_share_daily_portfolio_returns.parquet")

    result = load_portfolio_history(fold_dir, days=1, top_changes=1, current_capital=2000.0)

    assert result.capital.mode == "current_capital"
    assert np.isclose(result.capital.scale, 2.0)
    assert np.isclose(result.rows[0]["nav"], 2000.0)
    assert np.isclose(result.rows[0]["profit_value"], 100.0)
    assert np.isclose(result.rows[0]["changes"][0]["market_value"], 400.0)
    assert np.isclose(result.rows[0]["changes"][0]["market_value_delta"], 200.0)


def test_load_portfolio_history_collapses_intraday_snapshots_to_daily(tmp_path) -> None:
    fold_dir = tmp_path / "fold_06"
    fold_dir.mkdir()
    pl.DataFrame(
        {
            "date": ["2026-01-02", "2026-01-02", "2026-01-02", "2026-01-02", "2026-01-05", "2026-01-05"],
            "symbol": ["CASH", "AAA", "CASH", "AAA", "CASH", "AAA"],
            "shares": [900, 10, 800, 20, 700, 30],
            "price": [1.0, 10.0, 1.0, 11.0, 1.0, 12.0],
            "market_value": [900.0, 100.0, 800.0, 220.0, 700.0, 360.0],
            "holding_ratio": [0.90, 0.10, 0.80, 0.22, 0.70, 0.36],
            "is_cash": [True, False, True, False, True, False],
        }
    ).write_parquet(fold_dir / "holdings.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02 00:00:00", "2026-01-02 00:15:00", "2026-01-05 00:00:00"],
            "portfolio_return": np.log1p([0.01, 0.02, 0.03]).tolist(),
            "benchmark_return": np.log1p([0.00, 0.01, -0.01]).tolist(),
            "turnover": [0.10, 0.20, 0.30],
        }
    ).write_parquet(fold_dir / "integer_share_daily_portfolio_returns.parquet")

    result = load_portfolio_history(fold_dir, days=2, top_changes=2, symbol_names={"AAA": "Alpha"})

    assert result.days == 2
    assert result.start_date == "2026-01-02"
    assert result.end_date == "2026-01-05"
    assert [row["date"] for row in result.rows] == ["2026-01-05", "2026-01-02"]
    assert np.isclose(result.period_return, (1.01 * 1.02) * 1.03 - 1.0)
    assert np.isclose(result.rows[1]["portfolio_return"], 1.01 * 1.02 - 1.0)
    assert np.isclose(result.rows[1]["turnover"], 0.30)
    assert np.isclose(result.rows[1]["nav"], 1020.0)
    assert np.isclose(result.rows[1]["gross_exposure"], 220.0)
    assert result.rows[1]["position_count"] == 1
    assert result.rows[1]["changes"][0]["action"] == "OPEN_LONG"
    assert np.isclose(result.rows[1]["changes"][0]["holding_ratio"], 0.22)
    assert result.rows[0]["changes"][0]["action"] == "ADD_LONG"
    assert np.isclose(result.rows[0]["changes"][0]["price_return"], 12.0 / 11.0 - 1.0)
    assert np.isclose(result.rows[0]["changes"][0]["market_value_delta"], 140.0)


def test_load_portfolio_history_can_preserve_intraday_bar_rows(tmp_path) -> None:
    fold_dir = tmp_path / "fold_06"
    fold_dir.mkdir()
    pl.DataFrame(
        {
            "date": [
                "2026-01-02",
                "2026-01-02",
                "2026-01-02",
                "2026-01-02",
                "2026-01-05",
                "2026-01-05",
            ],
            "symbol": ["CASH", "AAA", "CASH", "AAA", "CASH", "AAA"],
            "shares": [900, 10, 800, 20, 700, 30],
            "price": [1.0, 10.0, 1.0, 11.0, 1.0, 12.0],
            "market_value": [900.0, 100.0, 800.0, 220.0, 700.0, 360.0],
            "holding_ratio": [0.90, 0.10, 0.80, 0.22, 0.70, 0.36],
            "is_cash": [True, False, True, False, True, False],
        }
    ).write_parquet(fold_dir / "holdings.parquet")
    pl.DataFrame(
        {
            "date": ["2026-01-02 00:00:00", "2026-01-02 00:15:00", "2026-01-05 00:00:00"],
            "portfolio_return": np.log1p([0.01, 0.02, 0.03]).tolist(),
            "benchmark_return": np.log1p([0.00, 0.01, -0.01]).tolist(),
            "turnover": [0.10, 0.20, 0.30],
        }
    ).write_parquet(fold_dir / "integer_share_daily_portfolio_returns.parquet")

    result = load_portfolio_history(fold_dir, days=3, top_changes=2, frequency="bar")

    assert result.frequency == "bar"
    assert result.days == 3
    assert result.start_date == "2026-01-02 00:00:00"
    assert result.end_date == "2026-01-05 00:00:00"
    assert [row["date"] for row in result.rows] == [
        "2026-01-05 00:00:00",
        "2026-01-02 00:15:00",
        "2026-01-02 00:00:00",
    ]
    assert np.isclose(result.period_return, 1.01 * 1.02 * 1.03 - 1.0)
    assert np.isclose(result.rows[1]["portfolio_return"], 0.02)
    assert np.isclose(result.rows[1]["turnover"], 0.20)
    assert np.isclose(result.rows[1]["nav"], 1020.0)
    assert np.isclose(result.rows[1]["profit_value"], 20.0)
    assert result.rows[1]["changes"][0]["action"] == "ADD_LONG"
    assert np.isclose(result.rows[1]["changes"][0]["market_value_delta"], 120.0)


def test_format_signal_message_stays_discord_sized() -> None:
    summary = {
        "asof_date": "2026-06-19",
        "panel_date": "2026-06-18",
        "fold_id": 25,
        "price_source": "panel_close",
        "portfolio_simple_return": 0.0123,
        "benchmark_simple_return": -0.004,
        "turnover": 0.52,
        "estimated_trade_cost": 0.001,
        "market_notice": "今天沒有開盤，使用最後可用資料 `2026-06-19` 產生訊號。",
        "decision_explanation_path": "artifacts/live_signals/tw/2026-06-19/signal/decision_explanations.parquet",
        "top_positions": [
            {"symbol": f"S{i:02d}", "name": f"Name{i:02d}", "weight": 0.2 - i * 0.01, "current_price": 1000.0 + i}
            for i in range(10)
        ],
        "rebalance": [
            {
                "symbol": f"S{i:02d}",
                "name": f"Name{i:02d}",
                "delta_weight": 0.05 - i * 0.001,
                "trade_price": 1000.0 + i,
                "current_weight": 0.15,
                "target_weight": 0.2,
            }
            for i in range(10)
        ],
    }

    message = format_signal_message(summary, max_rows=10)
    debug_message = format_signal_message(summary, max_rows=10, debug=True)

    assert "stockAgent live signal" in message
    assert "S00" in message
    assert "Name00" in message
    assert "10. `S09` Name09" in message
    assert "px=1000.00" in message
    assert "今天沒有開盤" in message
    assert "explain:" not in message
    assert "fold=" not in message
    assert "checkpoint=" not in message
    assert "explain:" in debug_message
    assert "`fold=25`" in debug_message
    assert INVESTMENT_WARNING in message
    assert len(message) < 1900


def test_format_signal_message_shows_period_and_recent_baseline_pnl() -> None:
    summary = {
        "asof_date": "2026-06-22 00:15:00",
        "panel_date": "2026-06-22 00:15:00",
        "price_source": "yahoo:1d/1m",
        "price_timestamp": "2026-06-22T05:15:00+00:00",
        "display_timezone": "Asia/Taipei",
        "previous_weights_date": "2026-06-22 00:00:00",
        "portfolio_simple_return": 0.01,
        "benchmark_simple_return": 0.002,
        "display_capital": 100_000.0,
        "portfolio_pnl_value": 1_000.0,
        "benchmark_pnl_value": 200.0,
        "excess_pnl_value": 800.0,
        "recent_performance": {
            "window_days": 32,
            "window_label": "過去32天",
            "strategy_return": 0.08,
            "benchmark_return": 0.03,
            "excess_return": 0.05,
            "strategy_pnl_value": 8_000.0,
            "benchmark_pnl_value": 3_000.0,
            "excess_pnl_value": 5_000.0,
            "sharpe": 1.234,
            "sortino": 1.567,
            "max_drawdown": -0.0456,
            "calmar": 2.345,
            "risk_observations": 32,
            "risk_annualization_periods": 252,
        },
    }

    message = format_signal_message(summary, max_rows=0)

    assert "上個訊號到現在" in message
    assert "`price=yahoo:1d/1m`" in message
    assert "`price_time=2026-06-22 13:15:00`" in message
    assert "`portfolio=+1.00%`" in message
    assert "`baseline=+0.20%`" in message
    assert "`excess=+0.80%`" in message
    assert "`capital=100,000`" in message
    assert "`pnl=+1,000`" in message
    assert "過去32天" in message
    assert "`strategy=+8.00%`" in message
    assert "`baseline=+3.00%`" in message
    assert "`excess_pnl=+5,000`" in message
    assert "`Sharpe=1.23`" in message
    assert "`Sortino=1.57`" in message
    assert "`MDD=-4.56%`" in message
    assert "`Calmar=2.35`" in message
    assert "`risk_basis=net_daily/ann252`" in message
    assert "`n=32`" in message


def test_format_signal_message_shows_day_trade_feature_cutoff() -> None:
    summary = {
        "market_label": "台股・當沖",
        "asof_date": "2026-07-21 12:10:46",
        "panel_date": "2026-07-21 12:10:43",
        "feature_cutoff_date": "2026-07-17 13:30:00",
        "price_source": "twse_tpex:mis",
        "price_timestamp": "2026-07-21T04:10:43+00:00",
        "data_timezone": "Asia/Taipei",
        "display_timezone": "Asia/Taipei",
        "execution_mode": "tw_day_trade",
        "execution_preview_only": True,
    }

    message = format_signal_message(summary, max_rows=0)

    assert "`panel=2026-07-21 12:10:43`" in message
    assert "`price_time=2026-07-21 12:10:43`" in message
    assert "`features_through=2026-07-17 13:30:00`" in message


def test_format_signal_message_uses_daily_previous_period_label() -> None:
    summary = {
        "asof_date": "2026-06-22",
        "panel_date": "2026-06-22",
        "previous_weights_date": "2026-06-19",
        "previous_period_label": "上個交易日到現在",
        "portfolio_simple_return": 0.01,
        "benchmark_simple_return": 0.002,
    }

    message = format_signal_message(summary, max_rows=0)

    assert "上個交易日到現在" in message
    assert "`2026-06-19`..`2026-06-22`" in message


def test_json_publication_preserves_values_and_syncs_before_pointer(tmp_path, monkeypatch):
    events = []
    replace = os.replace
    monkeypatch.setattr(signal_engine.os, "fsync", lambda fd: events.append("sync"))

    def publish(source, target):
        events.append("replace")
        replace(source, target)

    monkeypatch.setattr(signal_engine.os, "replace", publish)
    payload = {"name": "台股", "rows": [{"value": 0.12345678901234567,
                "shares": 1234000, "missing": None}], "ok": False}
    path = tmp_path / "signal.json"
    signal_engine._atomic_write_json(path, payload)
    assert json.loads(path.read_text()) == payload
    assert events[:2] == ["sync", "replace"]
    if hasattr(os, "O_DIRECTORY"):
        assert events == ["sync", "replace", "sync"]
    assert list(tmp_path.glob("*.tmp")) == []


def test_failed_json_publication_keeps_previous_artifact_and_removes_owned_temp(tmp_path, monkeypatch):
    path = tmp_path / "signal.json"
    path.write_text('{"old":true}')
    monkeypatch.setattr(signal_engine.os, "fsync", lambda _: (_ for _ in ()).throw(OSError("disk sync failed")))
    with pytest.raises(OSError, match="disk sync failed"):
        signal_engine._atomic_write_json(path, {"new": True})
    assert json.loads(path.read_text()) == {"old": True}
    assert list(tmp_path.glob("*.tmp")) == []


def test_compact_execution_json_remains_strict_about_nan(tmp_path):
    path = tmp_path / "execution.json"
    with pytest.raises(ValueError):
        signal_engine._atomic_write_compact_json(path, {"price": float("nan")})
    assert not path.exists()


def test_format_signal_message_displays_crypto_times_in_taipei_timezone() -> None:
    summary = {
        "market_label": "加密貨幣",
        "asof_date": "2026-06-22 03:45:00",
        "panel_date": "2026-06-22 03:45:00",
        "previous_weights_date": "2026-06-22 03:30:00",
        "data_timezone": "UTC",
        "display_timezone": "Asia/Taipei",
        "display_timezone_label": "UTC+8 台北",
        "portfolio_simple_return": 0.01,
        "benchmark_simple_return": 0.002,
    }

    message = format_signal_message(summary, max_rows=0)

    assert "`2026-06-22 11:45:00`  `tz=UTC+8 台北`" in message
    assert "`panel=2026-06-22 11:45:00`" in message
    assert "`2026-06-22 11:30:00`..`2026-06-22 11:45:00`" in message
