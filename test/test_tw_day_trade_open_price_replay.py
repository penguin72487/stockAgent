from __future__ import annotations

from datetime import date, datetime, time, timedelta
import hashlib
import json
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from scripts import rebuild_tw_day_trade_open_price_replay as replay
from scripts import rebuild_tw_day_trade_benchmark_history as benchmark_replay
from scripts import backfill_tw_day_trade_open_signals as signal_backfill
from scripts import run_tw_day_trade_simulation as live_runner
from stockagent.data.working_parquet import store_table
from stockagent.live.tw_day_trade_simulation import (
    ENTRY_FILL_POLICY_0901_MINUTE_VWAP,
    ENTRY_FILL_POLICY_CAUSAL_BOOK,
    ENTRY_FILL_POLICY_CAUSAL_BOOK_ELSE_OPEN_TICK,
    ENTRY_FILL_POLICY_OFFICIAL_OPEN_AT_0901,
)


TAIPEI = ZoneInfo("Asia/Taipei")


def test_official_open_reader_uses_selected_working_generation(tmp_path):
    twse = tmp_path / "twse_daily_ohlcv.parquet"
    tpex = tmp_path / "tpex_daily_ohlcv.parquet"
    old = pl.DataFrame({
        "date": [date(2026, 11, 13)], "證券代號": ["2330"],
        "開盤價": ["100"], "最高價": ["101"], "最低價": ["99"],
        "收盤價": ["100"], "成交股數": ["1000"],
    })
    old.write_parquet(twse)
    pl.DataFrame({
        "date": [date(2026, 11, 13)], "代號": ["1815"],
        "開盤": ["50"], "最高": ["51"], "最低": ["49"],
        "收盤": ["50"], "成交股數": ["1000"],
    }).write_parquet(tpex)
    current = pl.concat([old, old.with_columns(
        pl.lit(date(2026, 11, 16)).alias("date"),
        pl.lit("105").alias("開盤價"),
    )])
    store_table(twse, current.to_arrow(), source_identity={"provider": "test"},
                partition_rows=1)

    rows = replay._official_aggregate_daily_rows(twse, tpex, date(2026, 11, 16))
    assert rows["2330"]["open"] == 105.0
    assert rows["2330"]["_official_source"] == "twse_daily_ohlcv"
    assert pl.read_parquet(twse).height == 1  # retained legacy bytes are not current


def test_retained_0901_books_preserve_volume_and_price_provenance(tmp_path):
    trading_date = date(2026, 10, 28)
    source_row = {
        "symbol": "2330", "execution_price_0901": 100.0,
        "execution_price_0901_method": "minute_close",
        "observed_volume_unit_0901": "shares",
        "observed_volume_known_0901": True,
        "tick_volume_units_0901": 1000.0,
    }
    proof = replay._persist_historical_entry_books(
        state_dir=tmp_path, trading_date=trading_date, books={"2330": source_row}
    )
    restored, receipt = replay._load_retained_historical_entry_books(
        historical_book_root=tmp_path / "replay_entry_books", trading_date=trading_date
    )
    assert receipt["source_sha256"] == proof["sha256"]
    for key, value in source_row.items():
        assert restored["2330"][key] == value


@pytest.mark.parametrize("verified_open", [True, False])
def test_local_open_read_benchmark_requires_exact_source_parity(
    tmp_path: Path, verified_open: bool,
) -> None:
    root = tmp_path / "minute"
    partition = root / "trade_date=2026-08-13/data.parquet"
    partition.parent.mkdir(parents=True)
    pl.DataFrame({
        "symbol": ["2330", "2330"],
        "ts": [datetime(2026, 8, 13, 9, 1), datetime(2026, 8, 13, 9, 2)],
        "Open": [100.0 if verified_open else None, 101.0],
        "Low": [99.0, 100.0], "High": [102.0, 103.0], "Close": [101.0, 102.0],
        "volume_shares": [1_000.0, 1_000.0], "Amount": [100_500.0, 101_500.0],
    }).write_parquet(partition)
    output = tmp_path / "measurement.json"
    command = [sys.executable, str(Path(replay.__file__).with_name("benchmark_tw_day_trade_0901_open_read.py")),
               "--trading-date", "2026-08-13", "--symbols-from", str(partition),
               "--minute-data-root", str(root), "--output", str(output)]
    result = subprocess.run(command, capture_output=True, text=True, timeout=45)
    if not verified_open:
        assert result.returncode != 0
        assert "refusing a speed claim" in result.stderr
        assert not output.exists()
        return
    assert result.returncode == 0, result.stderr
    receipt = json.loads(output.read_bytes())
    assert receipt["status"] == "verified"
    assert receipt["exact_price_and_symbol_parity"] is True
    assert receipt["additional_provider_requests"] == 0
    assert receipt["ledger_modified"] is False
    assert 0 < receipt["pools"]["polars_observed_threads"] <= receipt["pools"]["effective_threads"]
    assert receipt["pools"]["arrow_observed_threads"] > 0
    assert receipt["implementation_sha256"]["scripts/benchmark_tw_day_trade_0901_open_read.py"]
    assert [row["variant"] for row in receipt["samples"]] == [
        "full_day", "first_minute", "first_minute", "full_day"]
    before = output.read_bytes()
    assert subprocess.run(command, capture_output=True, timeout=45).returncode != 0
    assert output.read_bytes() == before


def test_replay_parser_accepts_isolated_market_filter() -> None:
    args = replay.build_parser().parse_args(
        [
            "--state-dir", "artifacts/candidates/new_strategy/state",
            "--start-date", "2026-09-24",
            "--end-date", "2026-09-24",
            "--only-market", "tw_day_trade_v8_annual_log_cash",
            "--single-market-signal-dir", "artifacts/candidates/new_strategy/signals",
            "--include-disabled",
        ]
    )
    assert args.only_market == ["tw_day_trade_v8_annual_log_cash"]
    assert args.single_market_signal_dir == Path("artifacts/candidates/new_strategy/signals")
    assert args.include_disabled is True


def test_benchmark_history_timestamp_only_rebuild_is_a_noop(tmp_path: Path) -> None:
    destination = tmp_path / "benchmark_history.json"
    original = {
        "schema_version": 1,
        "created_at": "2026-09-12T13:30:00+08:00",
        "marks": [{"benchmark_id": "benchmark_0050", "last_mark_price": 61.2}],
    }
    assert benchmark_replay._write_json_if_semantically_changed(
        destination,
        original,
        compact=True,
    ) is True
    before = destination.stat()
    before_bytes = destination.read_bytes()

    rebuilt = {**original, "created_at": "2026-09-13T13:30:00+08:00"}
    assert benchmark_replay._write_json_if_semantically_changed(
        destination,
        rebuilt,
        compact=True,
    ) is False

    assert destination.read_bytes() == before_bytes
    assert destination.stat().st_mtime_ns == before.st_mtime_ns


def test_benchmark_history_ignores_unrelated_live_state_hash_only(tmp_path: Path) -> None:
    destination = tmp_path / "benchmark_history.json"
    original = {
        "created_at": "first",
        "provenance": {"state_sha256": "old-state", "stock_files": {"0050": "source"}},
        "marks": [{"last_mark_price": 61.2}],
    }
    assert benchmark_replay._write_json_if_semantically_changed(destination, original)
    before = destination.read_bytes()
    unchanged = {
        **original,
        "created_at": "second",
        "provenance": {**original["provenance"], "state_sha256": "new-state"},
    }
    assert not benchmark_replay._write_json_if_semantically_changed(destination, unchanged)
    assert destination.read_bytes() == before
    changed_input = {
        **unchanged,
        "provenance": {**unchanged["provenance"], "stock_files": {"0050": "new-source"}},
    }
    assert benchmark_replay._write_json_if_semantically_changed(destination, changed_input)


def test_benchmark_history_real_change_is_published(tmp_path: Path) -> None:
    destination = tmp_path / "benchmark_history.json"
    first = {"created_at": "first", "marks": [{"last_mark_price": 61.2}]}
    second = {"created_at": "second", "marks": [{"last_mark_price": 61.3}]}
    assert benchmark_replay._write_json_if_semantically_changed(destination, first)
    assert benchmark_replay._write_json_if_semantically_changed(destination, second)
    assert json.loads(destination.read_text(encoding="utf-8")) == second


def test_replay_checks_receipt_backed_repair_kbars_before_bulk_minute_data() -> None:
    roots = replay.DEFAULT_MINUTE_DATA_ROOTS

    assert roots[0] == Path(
        "artifacts/data_repair/tw_day_trade_minute_curve/maintenance/current/fetched_kbars"
    )
    assert roots[1] == Path(
        "artifacts/data_repair/tw_day_trade_minute_curve/kbars"
    )
    assert roots.index(Path("data_tw_minute/shioaji_1m")) > 1


def test_known_delisting_forces_zero_only_from_causal_official_notice(
    tmp_path: Path,
) -> None:
    source = tmp_path / "tw_delisting_short_sale_announcements.parquet"
    pl.DataFrame(
        {
            "announcement_date": ["2026-03-30", "2026-05-08", "2026-03-30"],
            "symbols": ["00883B", "00999B", "00777B"],
            "delisting_date": ["2026-05-07", "2026-05-07", "2026-05-07"],
            "delisting_cancelled": [False, False, True],
            "technical_share_replacement": [False, False, False],
            "emerging_to_listed_transition": [False, False, False],
            "short_cover_deadline": ["2026-04-22", None, None],
            "market": ["tpex", "tpex", "tpex"],
            "document_number": ["official-1", "late", "cancelled"],
            "source_url": ["https://example.test/1", None, None],
        }
    ).write_parquet(source)
    action_dir = tmp_path / "execution_actions"
    action_dir.mkdir()
    pl.DataFrame(
        {
            "date": [date(2026, 5, 7)],
            "symbol": ["7584"],
            "market": ["tpex"],
            "announcement_date": [date(2026, 5, 5)],
            "handling": ["avoid"],
            "handling_reason": ["stock_or_subscription_action"],
            "mops_source_url": ["https://example.test/action"],
            "source_url": [None],
        }
    ).write_parquet(action_dir / "tw_corporate_action_entitlements.parquet")
    sessions = {date(2026, 5, 5), date(2026, 5, 6), date(2026, 5, 7)}

    lifecycle, provenance = replay._known_delisting_last_session_liquidations(
        tmp_path,
        official_sessions=sessions,
    )
    assert set(lifecycle[date(2026, 5, 6)]) == {"00883B", "7584"}
    assert set(lifecycle[date(2026, 5, 5)]) == {"7584"}
    assert lifecycle[date(2026, 5, 5)]["7584"]["source_kind"] == (
        "official_noncash_corporate_action"
    )
    assert provenance["avoided_noncash_entitlements"] == 1
    assert provenance["sha256"]

    rows, applied = replay._apply_lifecycle_zero_targets(
        [{"symbol": "00883B", "target_weight": 0.2},
         {"symbol": "2330", "target_weight": -0.1}],
        lifecycle[date(2026, 5, 6)],
    )
    assert rows[0]["target_weight"] == 0.0
    assert rows[1]["target_weight"] == -0.1
    assert applied[0]["model_target_weight"] == 0.2
    assert applied[0]["announcement_date"] == "2026-03-30"


def _complete_0901_query_receipt(*, resolved: int, requested: int) -> dict:
    return {
        "requested_symbols": requested,
        "queried_symbols": requested,
        "resolved_symbols": resolved,
        "source_empty_symbols": requested - resolved,
        "contract_missing_symbols": 0,
        "unqueried_symbols": 0,
        "error_counts": {},
        "stopped_for_traffic": False,
    }


def test_live_missed_opening_retries_source_empty_during_settle_window(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[list[str]] = []

    def fake_fetch(
        symbols,
        *,
        trading_date,
        max_traffic_fraction,
        progress_callback=None,
    ):
        calls.append(list(symbols))
        resolved_symbol = symbols[0]
        return (
            {
                resolved_symbol: {
                    "execution_price_0901": 100.0,
                    "source": "fixture_0901_vwap",
                }
            },
            _complete_0901_query_receipt(resolved=1, requested=len(symbols)),
        )

    monkeypatch.setattr(
        live_runner,
        "fetch_shioaji_historical_stock_0901_vwaps",
        fake_fetch,
    )
    monkeypatch.setattr(
        live_runner,
        "load_local_stock_0901_vwaps",
        lambda *_args, **_kwargs: (
            {},
            {"requested_symbols": 2, "resolved_symbols": 0, "error_counts": {}},
        ),
    )
    first_prices, first_receipt = live_runner._resolve_missed_opening_prices(
        tmp_path,
        datetime(2026, 8, 13, 9, 1, 5, tzinfo=TAIPEI),
        {"1101", "2330"},
    )
    assert len(first_prices) == 1
    assert first_receipt["source_settling"] is True

    second_prices, second_receipt = live_runner._resolve_missed_opening_prices(
        tmp_path,
        datetime(2026, 8, 13, 9, 1, 30, tzinfo=TAIPEI),
        {"1101", "2330"},
    )
    assert calls == [["1101", "2330"], ["2330"]]
    assert set(second_prices) == {"1101", "2330"}
    assert second_receipt["source_settling"] is False


def test_live_missed_opening_finalizes_empty_source_after_settle_deadline(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        live_runner,
        "fetch_shioaji_historical_stock_0901_vwaps",
        lambda symbols, **_kwargs: (
            {},
            _complete_0901_query_receipt(resolved=0, requested=len(symbols)),
        ),
    )
    monkeypatch.setattr(
        live_runner,
        "load_local_stock_0901_vwaps",
        lambda *_args, **_kwargs: (
            {},
            {"requested_symbols": 1, "resolved_symbols": 0, "error_counts": {}},
        ),
    )
    _prices, settling = live_runner._resolve_missed_opening_prices(
        tmp_path,
        datetime(2026, 8, 13, 9, 1, 5, tzinfo=TAIPEI),
        {"2330"},
    )
    assert settling["source_settling"] is True

    def unexpected_fetch(*_args, **_kwargs):
        raise AssertionError("terminal source-empty must not be queried forever")

    monkeypatch.setattr(
        live_runner,
        "fetch_shioaji_historical_stock_0901_vwaps",
        unexpected_fetch,
    )
    prices, finalized = live_runner._resolve_missed_opening_prices(
        tmp_path,
        datetime(2026, 8, 13, 9, 3, tzinfo=TAIPEI),
        {"2330"},
    )
    assert prices == {}
    assert finalized["source_settling"] is False
    assert finalized["unresolved_union_symbols"] == 1


def test_completed_0901_query_is_scoped_and_new_account_symbols_are_queried(tmp_path, monkeypatch):
    calls = []
    def fetch(symbols, **kwargs):
        calls.append(list(symbols))
        return {}, _complete_0901_query_receipt(resolved=0, requested=len(symbols))
    monkeypatch.setattr(live_runner, "fetch_shioaji_historical_stock_0901_vwaps", fetch)
    monkeypatch.setattr(
        live_runner,
        "load_local_stock_0901_vwaps",
        lambda *_args, **_kwargs: (
            {},
            {"requested_symbols": 1, "resolved_symbols": 0, "error_counts": {}},
        ),
    )
    now = datetime(2026, 8, 13, 11, 0, tzinfo=TAIPEI)
    live_runner._resolve_missed_opening_prices(tmp_path, now, {"2330"})
    live_runner._resolve_missed_opening_prices(tmp_path, now, {"2330", "4905"})
    live_runner._resolve_missed_opening_prices(tmp_path, now, {"2330", "4905"})
    assert calls == [["2330"], ["4905"]]
    _, receipt = live_runner._load_missed_opening_prices(tmp_path, now)
    assert receipt["attempted_symbols"] == ["2330", "4905"]


def test_live_missed_opening_reads_local_minutes_before_remote_gaps(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    remote_calls: list[list[str]] = []

    monkeypatch.setattr(
        live_runner,
        "load_local_stock_0901_vwaps",
        lambda _roots, symbols, **_kwargs: (
            {
                "2330": {
                    "symbol": "2330",
                    "execution_price_0901": 101.0,
                    "source": "local_minute_parquet_0901_minute_close:fixture",
                }
            },
            {
                "requested_symbols": len(symbols),
                "resolved_symbols": 1,
                "error_counts": {},
            },
        ),
    )

    def fetch(symbols, **_kwargs):
        remote_calls.append(list(symbols))
        return (
            {
                "4905": {
                    "symbol": "4905",
                    "execution_price_0901": 50.0,
                    "source": "fixture_remote_0901_vwap",
                }
            },
            _complete_0901_query_receipt(resolved=1, requested=len(symbols)),
        )

    monkeypatch.setattr(
        live_runner,
        "fetch_shioaji_historical_stock_0901_vwaps",
        fetch,
    )

    prices, receipt = live_runner._resolve_missed_opening_prices(
        tmp_path,
        datetime(2026, 8, 13, 9, 3, tzinfo=TAIPEI),
        {"2330", "4905"},
    )

    assert set(prices) == {"2330", "4905"}
    assert remote_calls == [["4905"]]
    assert receipt["source"] == "local_first_then_shioaji_0901_minute_price"
    assert receipt["local"]["resolved_symbols"] == 1
    assert receipt["remote"]["queried_symbols"] == 1


def test_executor_runtime_status_reports_registered_entries_not_waiting() -> None:
    class Engine:
        state = {
            "modes": {
                "mode_a": {
                    "session_date": "2026-08-13",
                    "entry_completed_at": "2026-08-13T09:01:00+08:00",
                    "positions": {"2330": {"signed_shares": 1_000}},
                },
                "mode_b": {
                    "session_date": "2026-08-13",
                    "entry_completed_at": "2026-08-13T09:01:01+08:00",
                    "positions": {},
                },
            }
        }

    specs = [
        SimpleNamespace(market="mode_a"),
        SimpleNamespace(market="mode_b"),
    ]
    status = live_runner._executor_runtime_status(
        Engine(),
        specs,
        datetime(2026, 8, 13, 9, 10, tzinfo=TAIPEI),
    )

    assert "entries registered=2/2" in status
    assert "open positions=1" in status
    assert "waiting" not in status

    closed = live_runner._executor_runtime_status(
        Engine(),
        specs,
        datetime(2026, 9, 25, 9, 10, tzinfo=TAIPEI),
        session_errors={"mode_a": "official TWSE schedule as-of 2026-09-16: 中秋節"},
    )
    assert "verified closed session" in closed
    assert "carried paper positions=1" in closed
    assert "today entries registered" not in closed
    unknown = live_runner._executor_runtime_status(
        Engine(),
        specs,
        datetime(2026, 9, 25, 9, 10, tzinfo=TAIPEI),
        session_errors={"mode_a": "official TWSE holiday schedule is missing"},
    )
    assert "session gate not verified" in unknown


def test_reload_notification_refreshes_status_even_after_ready() -> None:
    engine = SimpleNamespace(state={"modes": {"m": {
        "session_date": "2026-08-13", "entry_completed_at": "2026-08-13T09:00:01+08:00",
        "positions": {"2330": {"signed_shares": 1000}},
    }}})
    specs = [SimpleNamespace(market="m")]
    observed = datetime(2026, 8, 13, 13, 0, tzinfo=TAIPEI)
    first = live_runner._executor_reload_notification(engine, specs, observed, already_ready=False)
    assert first.startswith("READY=1\nSTATUS=") and "open positions=1" in first
    engine.state["modes"]["m"]["positions"]["2330"]["signed_shares"] = 0
    later = live_runner._executor_reload_notification(engine, specs, observed, already_ready=True)
    assert later.startswith("STATUS=") and "open positions=0" in later
    assert "READY=1" not in later


def test_replay_candidate_retains_complete_benchmark_history(tmp_path: Path) -> None:
    source = tmp_path / "source" / "benchmark_history.json"
    source.parent.mkdir()
    payload = {
        "marks": [{"benchmark_id": "benchmark_0050"}],
        "origins": {
            "benchmark_0050": {},
            "benchmark_2330": {},
            "benchmark_tx_continuous": {},
        },
    }
    source.write_text(json.dumps(payload), encoding="utf-8")

    receipt = replay._retain_benchmark_history(source, tmp_path / "candidate")

    retained = tmp_path / "candidate" / "benchmark_history.json"
    assert retained.read_bytes() == source.read_bytes()
    assert receipt["marks"] == 1
    assert receipt["origins"] == sorted(payload["origins"])


def test_missing_retained_book_is_explicit_only_when_fallback_is_authorized(
    tmp_path: Path,
) -> None:
    day = date(2026, 8, 24)
    with pytest.raises(FileNotFoundError):
        replay._load_retained_historical_entry_books(
            historical_book_root=tmp_path,
            trading_date=day,
        )

    books, receipt = replay._load_retained_historical_entry_books(
        historical_book_root=tmp_path,
        trading_date=day,
        allow_missing=True,
    )
    assert books == {}
    assert receipt["source_missing"] is True
    assert receipt["fallback_authorized"] is True
    assert receipt["additional_shioaji_requests"] == 0


def test_new_completed_session_can_rebuild_a_missing_retained_book_locally() -> None:
    assert replay._may_rebuild_missing_retained_book_locally(
        minute_price_at_0901=True,
        allow_adverse_tick_fallback=False,
        paper_market_at_best=False,
    )
    assert not replay._may_rebuild_missing_retained_book_locally(
        minute_price_at_0901=False,
        allow_adverse_tick_fallback=False,
        paper_market_at_best=False,
    )


@pytest.mark.parametrize("schema_version", [2, 3])
def test_retained_missed_opening_price_receipt_replays_without_broker_query(
    tmp_path: Path,
    schema_version: int,
) -> None:
    day = date(2026, 9, 22)
    (tmp_path / f"{day.isoformat()}.json").write_text(
        json.dumps({
            "schema_version": schema_version,
            "query_contract": "bounded_incremental_per_mode_source_queries_v3",
            "session_date": day.isoformat(),
            "simulation_only": True,
            "production_order_possible": False,
            "execution_price_contract": (
                "source_backed_right_labelled_09_01_minute_price_vwap_else_kbar_close"
            ),
            "query_receipt": {
                "attempted_symbols": ["2330", "0050", "2317"],
                "unqueried_symbols": 0,
                "error_counts": {},
                "stopped_for_traffic": False,
            },
            "prices": {
                "2330": {
                    "symbol": "2330",
                    "source": "shioaji:historical_ticks_0900_090059_vwap_right_label_0901",
                    "execution_price_0901": 100.0,
                    "tick_volume_units_0901": 4.0,
                },
                "0050": {
                    "symbol": "0050",
                    "source": "shioaji:historical_kbar_0901_minute_close",
                    "execution_price_0901": 70.0,
                    "execution_price_0901_method": "minute_close",
                    "tick_volume_units_0901": 0.0,
                    "observed_volume_unit_0901": "shares",
                    "session_open_price_0900": None,
                }
            },
        }),
        encoding="utf-8",
    )

    books, receipt = replay._load_retained_historical_entry_books(
        historical_book_root=tmp_path, trading_date=day
    )

    assert replay.observed_0901_minute_volume_lots(books["2330"]) == 4.0
    assert receipt["source"] == "retained_missed_opening_0901_price_receipt"
    assert receipt["additional_shioaji_requests"] == 0

    source_ledger = tmp_path / "source_ledger"
    source_root = source_ledger / "missed_opening_0901_prices"
    source_root.mkdir(parents=True)
    (source_root / f"{day.isoformat()}.json").write_text(
        (tmp_path / f"{day.isoformat()}.json").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    retained, retained_receipt = replay._retained_missed_opening_0901_rows(
        source_ledger_dir=source_ledger,
        symbols=["2330", "0050", "2317"],
        trading_date=day,
    )
    assert set(retained) == {"2330", "0050"}
    assert retained_receipt["resolved_symbols"] == 2
    assert retained_receipt["additional_shioaji_requests"] == 0
    # A missing response is not evidence of no trade.
    assert retained_receipt["verified_no_trade_through_0901_symbols"] == ["0050"]
    missing, missing_receipt = replay._retained_missed_opening_0901_rows(
        source_ledger_dir=source_ledger,
        symbols=["2330"],
        trading_date=date(2026, 9, 21),
    )
    assert missing == {}
    assert missing_receipt["resolved_symbols"] == 0


def test_legacy_retained_tick_receipt_requires_exact_session_and_lot_unit(
    tmp_path: Path,
) -> None:
    day = date(2026, 9, 2)
    path = tmp_path / f"{day.isoformat()}.json"
    payload = {
        "schema_version": 1,
        "session_date": day.isoformat(),
        "simulation_only": True,
        "production_order_possible": False,
        "execution_price_contract": (
            "right_labelled_09_01_minute_vwap_from_09_00_00_to_09_00_59_ticks"
        ),
        "prices": {
            "2330": {
                "symbol": "2330",
                "source": "shioaji:historical_ticks_0900_090059_vwap_right_label_0901",
                "execution_price_0901": 100.5,
                "tick_volume_units_0901": 4.0,
                "tick_count_0901": 2,
                "quote_at": "2026-09-02T09:01:00+08:00",
                "source_window_start": "2026-09-02T09:00:01+08:00",
                "source_window_end": "2026-09-02T09:00:59+08:00",
            }
        },
    }
    path.write_text(json.dumps(payload), encoding="utf-8")

    books, receipt = replay._load_retained_historical_entry_books(
        historical_book_root=tmp_path, trading_date=day
    )
    assert replay.observed_0901_minute_volume_lots(books["2330"]) == 4.0
    assert receipt["source"] == "retained_legacy_tick_0901_price_receipt"

    payload["prices"]["2330"]["quote_at"] = "2026-09-03T09:01:00+08:00"
    path.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ValueError, match="invalid legacy 09:01 tick receipt row"):
        replay._load_retained_historical_entry_books(
            historical_book_root=tmp_path, trading_date=day
        )


def test_open_only_replay_cannot_fabricate_best_bid_ask() -> None:
    spec = type(
        "Spec",
        (),
        {
            "market": "tw_day_trade",
            "entry_fill_policy": ENTRY_FILL_POLICY_CAUSAL_BOOK,
            "initial_capital_twd": 10_000_000.0,
            "lot_size": 1_000,
        },
    )()

    with pytest.raises(RuntimeError, match="no received best bid/ask"):
        replay._entry_quotes(
            [{"symbol": "2330", "target_weight": 0.1, "open_price": 1_000.0}],
            {
                "2330": {
                    "upper_limit_price": 1_100.0,
                    "lower_limit_price": 900.0,
                    "reference_price": 1_000.0,
                }
            },
            quote_at=datetime(2026, 8, 13, 9, 0, tzinfo=TAIPEI),
            spec=spec,
            canonical_open_by_symbol={"2330": 1_000.0},
            canonical_open_source="official_daily_session_open",
        )

    with pytest.raises(RuntimeError, match="open-only replay is retired"):
        replay._require_received_entry_book([spec])


def test_hybrid_entry_quotes_use_required_book_side_and_label_missing_side() -> None:
    spec = type(
        "Spec",
        (),
        {
            "market": "tw_day_trade",
            "entry_fill_policy": ENTRY_FILL_POLICY_CAUSAL_BOOK_ELSE_OPEN_TICK,
            "historical_open_price_fallback": False,
            "initial_capital_twd": 10_000_000.0,
            "lot_size": 1_000,
        },
    )()
    rows = [
        {"symbol": "2330", "target_weight": 0.5, "open_price": 1_000.0},
        {"symbol": "2317", "target_weight": -0.5, "open_price": 200.0},
    ]
    limits = {
        symbol: {
            "upper_limit_price": 1_100.0,
            "lower_limit_price": 900.0,
            "reference_price": 1_000.0,
        }
        for symbol in ("2330", "2317")
    }
    quotes, quality = replay._entry_quotes(
        rows,
        limits,
        quote_at=datetime(2026, 8, 13, 9, 0, tzinfo=TAIPEI),
        spec=spec,
        canonical_open_by_symbol={"2330": 1_000.0, "2317": 200.0},
        canonical_open_source="official_daily_session_open",
        historical_books={
            "2330": {
                "ask": 1_005.0,
                "ask_volume": 7.0,
                "ask_quote_at": "2026-08-13T09:00:07+08:00",
                "source": "shioaji:historical_stock_tick_best_quote",
            },
            "2317": {
                "ask": 201.0,
                "ask_volume": 10.0,
                "ask_quote_at": "2026-08-13T09:00:02+08:00",
                "source": "shioaji:historical_stock_tick_best_quote",
            },
        },
    )

    assert quotes["2330"]["ask"] == 1_005.0
    assert quotes["2330"]["ask_volume"] == 7.0
    assert quotes["2330"]["entry_price_is_synthetic_fallback"] is False
    assert quotes["2330"]["historical_source_quote_at"].startswith(
        "2026-08-13T09:00:07"
    )
    assert quotes["2317"]["bid"] is None
    assert quotes["2317"]["entry_price_is_synthetic_fallback"] is True
    assert quality["exact_best_quote_symbols"] == ["2330"]
    assert quality["adverse_tick_fallback_symbols"] == ["2317"]


def test_official_open_entry_quotes_do_not_require_or_fabricate_book() -> None:
    spec = type(
        "Spec",
        (),
        {
            "market": "tw_day_trade",
            "entry_fill_policy": ENTRY_FILL_POLICY_OFFICIAL_OPEN_AT_0901,
            "historical_open_price_fallback": False,
            "initial_capital_twd": 10_000_000.0,
            "lot_size": 1_000,
        },
    )()
    quotes, quality = replay._entry_quotes(
        [{"symbol": "2330", "target_weight": 0.1, "open_price": 1_000.0}],
        {
            "2330": {
                "upper_limit_price": 1_100.0,
                "lower_limit_price": 900.0,
                "reference_price": 1_000.0,
            }
        },
        quote_at=datetime(2026, 8, 13, 9, 1, tzinfo=TAIPEI),
        spec=spec,
        canonical_open_by_symbol={"2330": 1_000.0},
        canonical_open_source="official_daily_session_open",
    )

    assert quotes["2330"]["open"] == 1_000.0
    assert quotes["2330"]["bid"] is None
    assert quotes["2330"]["ask"] is None
    assert quotes["2330"]["entry_price_is_synthetic_fallback"] is False
    assert quality["adverse_tick_fallback_rows"] == 0


def test_0901_vwap_entry_quotes_keep_open_and_execution_prices_separate() -> None:
    spec = type(
        "Spec",
        (),
        {
            "market": "tw_day_trade",
            "entry_fill_policy": ENTRY_FILL_POLICY_0901_MINUTE_VWAP,
            "historical_open_price_fallback": False,
            "initial_capital_twd": 10_000_000.0,
            "lot_size": 1_000,
        },
    )()
    quotes, quality = replay._entry_quotes(
        [{"symbol": "2330", "target_weight": 0.1, "open_price": 1_000.0}],
        {
            "2330": {
                "upper_limit_price": 1_100.0,
                "lower_limit_price": 900.0,
                "reference_price": 1_000.0,
            }
        },
        quote_at=datetime(2026, 8, 13, 9, 1, tzinfo=TAIPEI),
        spec=spec,
        canonical_open_by_symbol={"2330": 1_000.0},
        canonical_open_source="official_daily_session_open",
        historical_books={
            "2330": {
                "execution_price_0901": 1_006.25,
                "tick_volume_units_0901": 4.0,
                "source_window_end": "2026-08-13T09:00:59.500000+08:00",
                "source": (
                    "shioaji:historical_ticks_0900_090059_vwap_right_label_0901"
                ),
            }
        },
    )

    assert quotes["2330"]["open"] == 1_000.0
    assert quotes["2330"]["execution_price_0901"] == 1_006.25
    assert quotes["2330"]["minute_volume_lots"] == 4.0
    assert quotes["2330"]["last"] == 1_006.25
    assert quotes["2330"]["bid"] is None
    assert quotes["2330"]["ask"] is None
    assert quality["observed_0901_vwap_symbols"] == ["2330"]
    assert quality["missing_0901_vwap_symbols"] == []


def test_0901_entry_quotes_carry_verified_no_trade_without_fabricated_fill() -> None:
    spec = type(
        "Spec",
        (),
        {
            "market": "tw_day_trade",
            "entry_fill_policy": ENTRY_FILL_POLICY_0901_MINUTE_VWAP,
            "historical_open_price_fallback": False,
            "initial_capital_twd": 10_000_000.0,
            "lot_size": 1_000,
        },
    )()
    quotes, quality = replay._entry_quotes(
        [{"symbol": "2330", "target_weight": 0.0, "open_price": None}],
        {
            "2330": {
                "upper_limit_price": 1_100.0,
                "lower_limit_price": 900.0,
                "reference_price": 1_000.0,
            }
        },
        quote_at=datetime(2026, 8, 13, 9, 1, tzinfo=TAIPEI),
        spec=spec,
        canonical_open_by_symbol={},
        canonical_open_source="official_daily_session_open",
        historical_books={},
        observed_no_trade_through_0901_symbols={"2330"},
    )

    assert quotes["2330"]["open"] is None
    assert quotes["2330"]["execution_price_0901"] is None
    assert quotes["2330"]["opening_no_trade_print_through_0901"] is True
    assert quality["observed_no_trade_through_0901_symbols"] == ["2330"]


def test_zero_volume_0901_kbar_is_no_trade_evidence_not_liquidity() -> None:
    books = {
        "4562": {
            "source": "shioaji:historical_kbar_0901_minute_close",
            "execution_price_0901": 30.45,
            "execution_price_0901_method": "minute_close",
            "observed_volume_unit_0901": "shares",
            "tick_volume_units_0901": 0.0,
            "session_open_price_0900": None,
        }
    }
    verified = replay._verified_no_trade_through_0901(
        requested_symbols={"4562", "6212"},
        books=books,
        query_receipt={
            "attempted_symbols": ["4562", "6212"],
            "unqueried_symbols": 0,
            "error_counts": {},
            "stopped_for_traffic": False,
        },
    )

    assert verified == {"4562"}
    assert replay.observed_0901_minute_volume_lots(books["4562"]) == 0.0


def test_local_no_trade_requires_matching_unmodified_source_receipt(tmp_path: Path) -> None:
    day = date(2026, 8, 13)
    root = tmp_path / "minute"
    path = root / "minute_chunks" / "4562" / "2026-08-13_2026-08-13.parquet"
    path.parent.mkdir(parents=True)
    pl.DataFrame({
        "symbol": ["4562"], "date": [day], "ts": [datetime(2026, 8, 13, 9, 1)],
        "Open": [30.45], "Low": [30.45], "High": [30.45], "Close": [30.45],
        "Volume": [0.0], "volume_shares": [0.0], "Amount": [0.0],
        "volume_unit_proof": ["zero_trade"],
    }).write_parquet(path)
    books, _ = replay._local_0901_vwap_rows(
        minute_roots=(root,), symbols=["4562"], trading_date=day)
    assert books["4562"]["observed_volume_known_0901"] is True
    assert not replay._verified_local_no_trade_through_0901(books=books, trading_date=day)
    receipt = {
        "schema_version": 1, "source": "shioaji_kbars_1m", "storage_frequency": "minute",
        "symbol": "4562", "start_date": day.isoformat(), "end_date": day.isoformat(),
        "status": "ok", "query_performed": True, "rows": 1, "returned_dates": [day.isoformat()],
        "output_receipt": {"path": str(path), "size": path.stat().st_size,
                           "sha256": hashlib.sha256(path.read_bytes()).hexdigest()},
    }
    path.with_suffix(".receipt.json").write_text(json.dumps(receipt), encoding="utf-8")
    assert replay._verified_local_no_trade_through_0901(books=books, trading_date=day) == {"4562"}
    # A valid receipt for the old bytes must not authenticate changed evidence.
    pl.DataFrame({"symbol": ["4562"], "ts": [datetime(2026, 8, 13, 9, 1)],
                 "Volume": [1.0], "volume_shares": [1_000.0]}).write_parquet(path)
    assert not replay._verified_local_no_trade_through_0901(books=books, trading_date=day)


def test_0901_reference_never_uses_later_first_open_and_requires_prior_trade(tmp_path: Path) -> None:
    twse = tmp_path / "twse.parquet"
    tpex = tmp_path / "tpex.parquet"
    pl.DataFrame({
        "證券代號": ["0051", "0051", "0051", "0051"],
        "date": ["2026-10-26", "2026-10-27", "2026-10-28", "2026-10-29"],
        "開盤價": ["90", "--", "150", "160"],
        "收盤價": ["100", "100", "155", "165"],
        "成交股數": ["1,000", "0", "9,000", "9,000"],
    }).write_parquet(twse)
    pl.DataFrame({"代號": [], "date": [], "開盤": [], "收盤": [], "成交股數": []},
                 schema={"代號": pl.String, "date": pl.String, "開盤": pl.String,
                         "收盤": pl.String, "成交股數": pl.String}).write_parquet(tpex)
    prior = replay._previous_official_last_trades(
        symbols={"0051", "00642U"}, trading_date=date(2026, 10, 28),
        twse_path=twse, tpex_path=tpex,
    )
    assert prior == {"0051": {"price": 100.0, "session_date": "2026-10-26",
                              "source": "twse_daily_ohlcv"}}
    result, proof = replay._causal_0901_reference_map(
        symbols={"0051", "00642U", "2330", "4562"},
        official_daily_opens={"0051": 150.0, "00642U": 33.0, "2330": 1000.0, "4562": 90.0},
        first_minute_opens={"2330": 1000.0, "4562": 91.0},
        no_trade={"0051"}, prior_trades=prior,
    )
    assert result == {"0051": 100.0, "2330": 1000.0}
    assert proof["reference_only_not_execution_price"] is True
    assert proof["conflicting_source_symbols"] == ["4562"]
    assert proof["unresolved_symbols"] == ["00642U", "4562"]
    assert proof["prior_trade_references"]["0051"]["session_date"] == "2026-10-26"


@pytest.mark.parametrize("volume,ohlc,expected", [
    (0, None, True), (None, None, False), (464, None, False),
    (-1, None, False), (0, 10, False), (float("nan"), None, False),
])
def test_official_no_trade_requires_explicit_zero_volume_and_empty_ohlc(volume, ohlc, expected):
    assert replay._official_zero_volume_no_ohlc({
        "volume_shares": volume, "open": ohlc, "max": None, "min": None, "close": None,
    }) is expected


@pytest.mark.parametrize("quantity", [None, -1, float("nan"), "unknown"])
def test_unknown_opening_quantity_is_not_no_trade_evidence(quantity) -> None:
    book = {"source": "shioaji:historical_kbar_0901_minute_close",
            "execution_price_0901_method": "minute_close", "observed_volume_unit_0901": "shares",
            "tick_volume_units_0901": quantity, "session_open_price_0900": None}
    assert not replay._verified_no_trade_through_0901(
        requested_symbols={"4562"}, books={"4562": book},
        query_receipt={"attempted_symbols": ["4562"], "unqueried_symbols": 0, "error_counts": {}},
    )


def test_first_minute_open_overlay_uses_only_positive_0901_bar(
    tmp_path: Path,
) -> None:
    partition = tmp_path / "trade_date=2026-08-13"
    partition.mkdir(parents=True)
    pl.DataFrame(
        {
            "symbol": ["2330", "2317", "2317"],
            "ts": [
                datetime(2026, 8, 13, 9, 1),
                datetime(2026, 8, 13, 9, 1),
                datetime(2026, 8, 13, 9, 2),
            ],
            "Open": [100.0, 50.0, 51.0],
            "High": [101.0, 50.0, 52.0],
            "Low": [99.0, 50.0, 50.5],
            "Close": [100.5, 50.0, 51.5],
            "volume_shares": [2_000.0, 0.0, 3_000.0],
            "Amount": [201_000.0, 0.0, 154_500.0],
        }
    ).write_parquet(partition / "data.parquet")

    opens, receipt = replay._local_first_minute_session_opens(
        (tmp_path,),
        trading_date=date(2026, 8, 13),
        symbols={"2330", "2317"},
    )

    assert opens == {"2330": 100.0}
    assert receipt["resolved_first_minute_open_symbols"] == 1
    assert receipt["additional_shioaji_requests"] == 0


@pytest.mark.parametrize("opening,volume,expected", [
    (100.0, 1_000.0, 100.0),
    (None, 1_000.0, None),
    (100.0, 0.0, None),
    (105.0, 1_000.0, None),
])
def test_local_first_print_open_is_distinct_from_execution_and_mark(
    tmp_path: Path, opening: float | None, volume: float, expected: float | None,
) -> None:
    partition = tmp_path / "trade_date=2026-08-13"
    partition.mkdir()
    pl.DataFrame({
        "symbol": ["2330"], "ts": [datetime(2026, 8, 13, 9, 1)],
        "Open": [opening], "Low": [99.0], "High": [102.0],
        "Close": [101.0], "volume_shares": [volume],
        "Amount": [100.5 * volume],
    }).write_parquet(partition / "data.parquet")
    rows, receipt = replay._local_0901_vwap_rows(
        minute_roots=(tmp_path,), symbols=["2330"], trading_date=date(2026, 8, 13),
    )
    assert rows["2330"]["session_open_price_0900"] == expected
    assert rows["2330"]["execution_price_0901"] == (100.5 if volume else 101.0)
    assert receipt["resolved_session_open_symbols"] == int(expected is not None)
    if expected is not None:
        assert "first_print_open:" in rows["2330"]["session_open_price_source"]
    opens, _ = replay._local_first_minute_session_opens(
        (tmp_path,), symbols={"2330"}, trading_date=date(2026, 8, 13),
    )
    assert opens == ({"2330": expected} if expected is not None else {})


@pytest.mark.parametrize("layout", ["partition", "chunk"])
@pytest.mark.parametrize("clock", ["missing", "conflicting_minute", "conflicting_date", "conflicting_offset"])
def test_local_0901_loader_rejects_ambiguous_or_conflicting_clocks(
    tmp_path: Path, clock: str, layout: str,
) -> None:
    path = (tmp_path / "trade_date=2026-08-13/data.parquet" if layout == "partition"
            else tmp_path / "minute_chunks/2330/2026-08-13_2026-08-13.parquet")
    path.parent.mkdir(parents=True)
    row = {"symbol": "2330", "Close": 101.0, "volume_shares": 1_000.0}
    if clock != "missing":
        row.update(minutes_from_open=1, date=date(2026, 8, 13))
        row["ts"] = datetime(2026, 8, 13, 9, 1)
        if clock == "conflicting_minute":
            row["ts"] = datetime(2026, 8, 13, 9, 2)
        elif clock == "conflicting_date":
            row["ts"] = datetime(2026, 8, 12, 9, 1)
        elif clock == "conflicting_offset":
            row["minutes_from_open"] = 2
    pl.DataFrame([row]).write_parquet(path)
    rows, receipt = replay._local_0901_vwap_rows(
        minute_roots=(tmp_path,), symbols=["2330"], trading_date=date(2026, 8, 13),
    )
    assert rows == {}
    assert receipt["unresolved_symbols"] == 1
    if clock == "missing":
        assert receipt["error_counts"] == {
            "missing_minute_clock" if layout == "partition" else "missing_symbol_or_timestamp": 1}


@pytest.mark.parametrize("layout", ["partition", "chunk"])
@pytest.mark.parametrize("timezone", ["UTC", "Asia/Taipei"])
def test_local_0901_clock_uses_taipei_session_for_explicit_timezone(
    tmp_path: Path, layout: str, timezone: str,
) -> None:
    path = (tmp_path / "trade_date=2026-08-13/data.parquet" if layout == "partition"
            else tmp_path / "minute_chunks/2330/2026-08-13_2026-08-13.parquet")
    path.parent.mkdir(parents=True)
    pl.DataFrame({
        "symbol": ["2330"],
        "ts": [datetime(2026, 8, 13, 9, 1, tzinfo=TAIPEI).astimezone(ZoneInfo(timezone))],
        "Open": [100.0], "Close": [101.0], "Low": [99.0], "High": [102.0],
        "volume_shares": [1_000.0], "Amount": [100_500.0],
    }).write_parquet(path)
    rows, receipt = replay._local_0901_vwap_rows(
        minute_roots=(tmp_path,), symbols=["2330"], trading_date=date(2026, 8, 13),
    )
    assert receipt["error_counts"] == {}
    assert rows["2330"]["execution_price_0901"] == 100.5
    assert rows["2330"]["session_open_price_0900"] == 100.0
    assert rows["2330"]["quote_at"] == "2026-08-13T09:01:00+08:00"


def test_local_0901_vwap_loader_uses_amount_over_normalized_shares(
    tmp_path: Path,
) -> None:
    partition = tmp_path / "minute" / "trade_date=2026-08-13"
    partition.mkdir(parents=True)
    pl.DataFrame(
        {
            "symbol": ["2330", "2330"],
            "date": [date(2026, 8, 13), date(2026, 8, 13)],
            "ts": [
                datetime(2026, 8, 13, 9, 1),
                datetime(2026, 8, 13, 9, 2),
            ],
            "minutes_from_open": [1, 2],
            "Amount": [100_750.0, 999_000.0],
            "volume_shares": [1_000.0, 1_000.0],
            "Low": [100.0, 999.0],
            "High": [102.0, 999.0],
        }
    ).write_parquet(partition / "data.parquet")

    rows, receipt = replay._local_0901_vwap_rows(
        minute_roots=(tmp_path / "minute",),
        symbols=["2330"],
        trading_date=date(2026, 8, 13),
    )

    assert rows["2330"]["execution_price_0901"] == 100.75
    assert rows["2330"]["execution_price_0901_method"] == "minute_vwap"
    assert rows["2330"]["quote_at"] == "2026-08-13T09:01:00+08:00"
    assert receipt["resolved_symbols"] == 1
    assert receipt["additional_shioaji_requests"] == 0


def test_local_0901_price_loader_uses_source_kbar_close_without_tick_or_vwap(
    tmp_path: Path,
) -> None:
    partition = tmp_path / "minute" / "trade_date=2026-08-13"
    partition.mkdir(parents=True)
    pl.DataFrame(
        {
            "symbol": ["2330"],
            "date": [date(2026, 8, 13)],
            "ts": [datetime(2026, 8, 13, 9, 1)],
            "minutes_from_open": [1],
            "Open": [100.0],
            "High": [102.0],
            "Low": [99.0],
            "Close": [101.0],
            "Amount": [0.0],
            "volume_shares": [0.0],
        }
    ).write_parquet(partition / "data.parquet")

    rows, receipt = replay._local_0901_vwap_rows(
        minute_roots=(tmp_path / "minute",),
        symbols=["2330"],
        trading_date=date(2026, 8, 13),
    )

    assert rows["2330"]["execution_price_0901"] == 101.0
    assert rows["2330"]["execution_price_0901_method"] == "minute_close"
    assert rows["2330"]["tick_count_0901"] == 0
    assert rows["2330"]["valuation_price_0901"] is None
    assert receipt["price_method_counts"] == {"minute_close": 1}


@pytest.mark.parametrize("unit_valid", [False, None])
def test_local_0901_loader_rejects_invalid_normalized_volume_for_capacity(
    tmp_path: Path, unit_valid: bool | None,
) -> None:
    partition = tmp_path / "minute" / "trade_date=2026-08-13"
    partition.mkdir(parents=True)
    pl.DataFrame({
        "symbol": ["2330"],
        "date": [date(2026, 8, 13)],
        "ts": [datetime(2026, 8, 13, 9, 1)],
        "minutes_from_open": [1],
        "Close": [101.0],
        "Low": [100.0],
        "High": [102.0],
        "Amount": [100_500.0],
        "volume_shares": [1_000.0],
        "source_volume_unit_valid": [unit_valid],
    }).write_parquet(partition / "data.parquet")

    rows, receipt = replay._local_0901_vwap_rows(
        minute_roots=(tmp_path / "minute",),
        symbols=["2330"],
        trading_date=date(2026, 8, 13),
    )

    assert rows["2330"]["execution_price_0901"] == 101.0
    assert rows["2330"]["execution_price_0901_method"] == "minute_close"
    assert rows["2330"]["tick_volume_units_0901"] == 0.0
    assert rows["2330"]["observed_volume_known_0901"] is False
    assert rows["2330"]["valuation_price_0901"] is None
    assert receipt["invalid_volume_unit_rows"] == 1


def test_local_0901_loader_does_not_use_wrong_date_from_minute_chunk(
    tmp_path: Path,
) -> None:
    chunk_dir = tmp_path / "minute" / "minute_chunks" / "2330"
    chunk_dir.mkdir(parents=True)
    pl.DataFrame({
        "symbol": ["2330", "2330"],
        "ts": [
            datetime(2026, 8, 12, 9, 1),
            datetime(2026, 8, 13, 9, 2),
        ],
        "Close": [100.0, 200.0],
        "Amount": [100_000.0, 200_000.0],
        "Volume": [1.0, 1.0],
        "contract_unit": [1_000.0, 1_000.0],
    }).write_parquet(chunk_dir / "2026-08-12_2026-08-13.parquet")

    rows, receipt = replay._local_0901_vwap_rows(
        minute_roots=(tmp_path / "minute",),
        symbols=["2330"],
        trading_date=date(2026, 8, 13),
    )

    assert rows == {}
    assert receipt["unresolved_symbols"] == 1


def test_local_raw_minute_chunk_converts_source_lots_to_shares(
    tmp_path: Path,
) -> None:
    chunk_dir = tmp_path / "minute" / "minute_chunks" / "2330"
    chunk_dir.mkdir(parents=True)
    pl.DataFrame({
        "symbol": ["2330"],
        "date": [date(2026, 8, 13)],
        "ts": [datetime(2026, 8, 13, 9, 1)],
        "Close": [101.0],
        "Low": [100.0],
        "High": [101.0],
        "Amount": [201_000.0],
        "Volume": [2.0],
        "contract_unit": [1_000.0],
    }).write_parquet(chunk_dir / "2026-08-12_2026-08-13.parquet")

    rows, receipt = replay._local_0901_vwap_rows(
        minute_roots=(tmp_path / "minute",),
        symbols=["2330"],
        trading_date=date(2026, 8, 13),
    )

    assert rows["2330"]["execution_price_0901"] == 100.5
    assert rows["2330"]["tick_volume_units_0901"] == 2_000.0
    assert replay.observed_0901_minute_volume_lots(rows["2330"]) == 2.0
    assert receipt["resolved_symbols"] == 1


def test_previous_official_session_ignores_malformed_legacy_date(
    tmp_path: Path,
) -> None:
    twse = tmp_path / "twse.parquet"
    tpex = tmp_path / "tpex.parquet"
    pl.DataFrame({"date": ["2014-12-;1", "2026-02-24", "2026-02-25"]}).write_parquet(
        twse
    )
    pl.DataFrame({"date": ["2026-02-23", "2026-02-24"]}).write_parquet(tpex)

    assert signal_backfill._previous_official_session_date(
        twse, tpex, date(2026, 2, 25)
    ) == date(2026, 2, 24)


def test_intraday_bar_loader_preserves_right_label_and_observed_vwap(
    tmp_path: Path,
) -> None:
    root = tmp_path / "minute"
    partition = root / "trade_date=2026-02-25"
    partition.mkdir(parents=True)
    pl.DataFrame(
        {
            "symbol": ["2330"],
            "ts": [datetime(2026, 2, 25, 13, 24)],
            "Open": [100.0],
            "High": [102.0],
            "Low": [99.0],
            "Close": [101.0],
            "Amount": [100_500.0],
            "volume_shares": [1_000.0],
        }
    ).write_parquet(partition / "data.parquet")

    bars, receipt = replay._minute_bar_rows(
        (root,),
        trading_date=date(2026, 2, 25),
        symbols={"2330"},
    )

    row = bars["2330"]["2026-02-25T13:24+08:00"]
    assert row["vwap"] == 100.5
    assert row["high"] == 102.0
    assert row["low"] == 99.0
    assert receipt["resolved_symbols"] == 1
    assert receipt["missing_symbols"] == []
    assert receipt["source_files"] == [
        {
            "path": str((partition / "data.parquet").resolve()),
            "size_bytes": (partition / "data.parquet").stat().st_size,
            "mtime_ns": (partition / "data.parquet").stat().st_mtime_ns,
            "sha256": replay._sha256(partition / "data.parquet"),
            "symbols": ["2330"],
            "symbol_count": 1,
        }
    ]


def test_requested_minute_preserves_full_session_source_selection(tmp_path: Path) -> None:
    primary = tmp_path / "primary" / "trade_date=2026-02-25" / "data.parquet"
    secondary = tmp_path / "secondary" / "trade_date=2026-02-25" / "data.parquet"
    primary.parent.mkdir(parents=True)
    secondary.parent.mkdir(parents=True)
    stamps = [datetime(2026, 2, 25, 9, 1) + timedelta(minutes=i) for i in range(270)]
    symbols = ["2330"] * 270 + ["2454"] * 269
    primary_stamps = stamps + stamps[:-1]
    pl.DataFrame({
        "symbol": symbols, "ts": primary_stamps,
        **{name: [100.0] * len(symbols) for name in ("Open", "High", "Low", "Close")},
        "volume_shares": [1000.0] * len(symbols),
    }).write_parquet(primary)
    pl.DataFrame({
        "symbol": ["2454"], "ts": [stamps[-1]],
        **{name: [101.0] for name in ("Open", "High", "Low", "Close")},
        "volume_shares": [1000.0],
    }).write_parquet(secondary)
    args = ((primary.parent.parent, secondary.parent.parent),)
    kwargs = {"trading_date": date(2026, 2, 25), "symbols": {"2330", "2454"}}

    full, full_receipt = replay._minute_bar_rows(*args, **kwargs)
    terminal, terminal_receipt = replay._minute_bar_rows(
        *args, **kwargs, requested_minutes=frozenset({time(13, 30)})
    )

    key = "2026-02-25T13:30+08:00"
    assert len(full["2330"]) == 270
    assert terminal == {"2330": {key: full["2330"][key]}}
    assert terminal_receipt["missing_symbols"] == ["2454"]
    assert terminal_receipt["source_files"] == full_receipt["source_files"]
    assert terminal_receipt["source_counts"] == full_receipt["source_counts"]
    assert all(item["path"] != str(secondary) for item in terminal_receipt["source_files"])


@pytest.mark.parametrize("layout", ["partition", "chunk"])
@pytest.mark.parametrize("redirected", [False, True])
def test_minute_provenance_resolution_is_per_file_with_redirect_fence(tmp_path, monkeypatch, layout, redirected):
    root = tmp_path / "minute"
    if layout == "partition":
        path = root / "trade_date=2026-02-25/data.parquet"
    else:
        path = root / "minute_chunks/2330/2026-02-25_2026-02-25.parquet"
    path.parent.mkdir(parents=True)
    stamps = [datetime(2026, 2, 25, 9, minute) for minute in range(1, 60)]
    pl.DataFrame({"symbol": ["2330"] * len(stamps), "ts": stamps,
        **{name: [100.0] * len(stamps) for name in ("Open", "High", "Low", "Close")},
        "Amount": [100_000.0] * len(stamps), "volume_shares": [1_000.0] * len(stamps)}).write_parquet(path)
    original = Path.resolve
    resolutions = 0

    def resolve(self, *args, **kwargs):
        nonlocal resolutions
        if self == path:
            resolutions += 1
            if redirected and resolutions == 2:
                return tmp_path / "redirected.parquet"
        return original(self, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", resolve)
    if redirected:
        with pytest.raises(ValueError, match="redirected during frame read"):
            replay._minute_bar_rows((root,), trading_date=date(2026, 2, 25), symbols={"2330"})
    else:
        bars, receipt = replay._minute_bar_rows((root,), trading_date=date(2026, 2, 25), symbols={"2330"})
        assert len(bars["2330"]) == len(stamps)
        assert all(row["vwap"] == 100.0 and row["volume_shares"] == 1_000 for row in bars["2330"].values())
        assert receipt["source_counts"] == {str(path): 1}
        assert receipt["source_files"][0]["sha256"] == replay._sha256(path)
    assert resolutions == 2


@pytest.mark.parametrize("layout", ["partition", "chunk"])
@pytest.mark.parametrize(
    ("raw_volume", "amount", "canonical_shares", "expected_shares"),
    [
        (1_000.0, 100_500.0, None, 1_000.0),
        (1.0, 100_500.0, None, 1_000.0),
        (1.0, None, None, None),
        (1.0, 5_000.0, None, None),
        (1_000.0, None, 1_000.0, 1_000.0),
        (1.0, 100_500.0, 1_000.5, None),
    ],
)
def test_intraday_legacy_volume_requires_observed_unit_proof(
    tmp_path: Path,
    layout: str,
    raw_volume: float,
    amount: float | None,
    canonical_shares: float | None,
    expected_shares: float | None,
) -> None:
    root = tmp_path / "minute"
    if layout == "partition":
        source = root / "trade_date=2026-02-25" / "data.parquet"
    else:
        source = root / "minute_chunks" / "2330" / "2026-02-01_2026-02-28.parquet"
    source.parent.mkdir(parents=True)
    values = {
        "symbol": ["2330"],
        "ts": [datetime(2026, 2, 25, 13, 24)],
        "Open": [100.0], "High": [102.0], "Low": [99.0], "Close": [101.0],
        "Volume": [raw_volume], "contract_unit": [1_000.0],
    }
    if amount is not None:
        values["Amount"] = [amount]
    if canonical_shares is not None:
        values["volume_shares"] = [canonical_shares]
    pl.DataFrame(values).write_parquet(source)

    bars, receipt = replay._minute_bar_rows(
        (root,), trading_date=date(2026, 2, 25), symbols={"2330"},
    )

    if expected_shares is None:
        assert bars == {}
        assert receipt["missing_symbols"] == ["2330"]
        assert receipt["ignored_unverified_volume_rows"] == 1
        assert receipt["ignored_zero_volume_rows"] == 0
    else:
        row = bars["2330"]["2026-02-25T13:24+08:00"]
        assert row["volume_shares"] == expected_shares
        assert row["vwap"] == (100.5 if amount is not None else 101.0)
        assert receipt["ignored_unverified_volume_rows"] == 0


@pytest.mark.parametrize(
    "kwargs",
    [
        {"raw_volume": 1.0, "amount": 10_000.0, "low": 10.0, "high": 100.0},
        {"raw_volume": 1.5, "amount": 150.0, "low": 99.0, "high": 101.0},
        {"raw_volume": 0.001, "amount": 1.0, "low": 1.0, "high": 10.0},
        {"volume_shares": 1.5, "amount": 150.0},
        {"volume_shares": 0.0000001, "amount": 0.00001},
        {"volume_shares": 1.5, "raw_volume": 1.0, "amount": 100_000.0,
         "low": 99.0, "high": 101.0},
    ],
)
def test_minute_price_rejects_ambiguous_or_fractional_share_capacity(kwargs) -> None:
    price, method, shares = replay.resolve_observed_minute_execution_price(
        close=100.0, contract_unit=1_000.0, **kwargs,
    )
    assert (price, method, shares) == (100.0, "minute_close", None)


def test_minute_price_share_tolerance_matches_ingestion() -> None:
    assert replay.resolve_observed_minute_execution_price(
        close=100.0, amount=100_000.0, volume_shares=1_000.0000001,
    ) == (100.0, "minute_vwap", 1_000.0)


def test_intraday_zero_volume_padding_cannot_refresh_price_or_trigger_orders(tmp_path):
    root = tmp_path / "minute"
    partition = root / "trade_date=2026-09-07"
    partition.mkdir(parents=True)
    pl.DataFrame({"symbol": ["8342", "8342"],
        "ts": [datetime(2026, 9, 7, 9, 2), datetime(2026, 9, 7, 10, 1)],
        "Open": [87., 88.], "High": [87., 88.], "Low": [87., 88.], "Close": [87., 88.],
        "Amount": [0., 88000.], "volume_shares": [0., 1000.]}).write_parquet(partition / "data.parquet")
    bars, proof = replay._minute_bar_rows((root,), trading_date=date(2026, 9, 7), symbols={"8342"})
    assert list(bars["8342"]) == ["2026-09-07T10:01+08:00"]
    assert proof["ignored_zero_volume_rows"] == 1


def _write_signal_candidate(
    root: Path,
    *,
    market: str,
    trading_date: date,
    generated_at: datetime,
    counterfactual: bool = False,
    signal_dir: str = "signal",
) -> object:
    signal_root = root / f"{trading_date.isoformat()} 09:00:00" / signal_dir
    signal_root.mkdir(parents=True)
    input_path = root / "official_open.csv"
    input_path.write_text("symbol,price,open_price\n2330,1000,1000\n", encoding="utf-8")
    summary = {
        "market": market,
        "execution_mode": "tw_day_trade",
        "generated_at": generated_at.isoformat(),
        "live_session_open_feature_applied": True,
        "counterfactual_signal_regeneration": counterfactual,
        "simulation_only": counterfactual,
        "production_order_possible": False,
        "replay_effective_signal_at": datetime.combine(
            trading_date,
            datetime.min.time().replace(hour=9),
            tzinfo=TAIPEI,
        ).isoformat(),
        "counterfactual_open_provenance": {
            "source": "official_daily_session_open",
            "input_path": str(input_path),
            "input_sha256": replay._sha256(input_path),
        },
    }
    (signal_root / "summary.json").write_text(json.dumps(summary), encoding="utf-8")
    pl.DataFrame(
        {"symbol": ["2330"], "target_weight": [0.5], "open_price": [1000.0]}
    ).write_parquet(signal_root / "target_weights.parquet")
    return type(
        "Spec",
        (),
        {"market": market, "signal_market": None, "live_output_dir": root},
    )()


def test_latest_valid_signal_accepts_explicit_counterfactual_contract(
    tmp_path: Path,
) -> None:
    trading_date = date(2026, 8, 13)
    spec = _write_signal_candidate(
        tmp_path,
        market="new_mode",
        trading_date=trading_date,
        generated_at=datetime(2026, 8, 20, 20, 0, tzinfo=TAIPEI),
        counterfactual=True,
    )

    generated_at, _summary_path, _weights_path, summary, rows = (
        replay._latest_valid_signal(spec, trading_date)
    )

    assert generated_at.date() == date(2026, 8, 20)
    assert summary["counterfactual_signal_regeneration"] is True
    assert rows[0]["symbol"] == "2330"


def test_latest_valid_signal_rejects_backdated_signal_without_contract(
    tmp_path: Path,
) -> None:
    trading_date = date(2026, 8, 13)
    spec = _write_signal_candidate(
        tmp_path,
        market="new_mode",
        trading_date=trading_date,
        generated_at=datetime(2026, 8, 20, 20, 0, tzinfo=TAIPEI),
        counterfactual=False,
    )

    with pytest.raises(FileNotFoundError, match="no open-feature-applied"):
        replay._latest_valid_signal(spec, trading_date)


def _compact_signal_candidate(tmp_path):
    day = date(2026, 8, 13)
    spec = _write_signal_candidate(tmp_path, market="mode_a", trading_date=day,
        generated_at=datetime(2026, 8, 13, 9, 0, 2, tzinfo=TAIPEI), signal_dir="compact-signal")
    spec.uses_realistic_execution = False
    summary_path = next(tmp_path.rglob("summary.json"))
    parquet = summary_path.with_name("target_weights.parquet")
    rows = pl.read_parquet(parquet).to_dicts()
    compact = summary_path.with_name("execution_weights.json")
    compact.write_text(json.dumps({"schema_version": 1, "market": spec.market,
        "signal_id": "compact-signal", "rows": rows}))
    summary = json.loads(summary_path.read_text()) | {"signal_id": "compact-signal",
        "symbol_count": len(rows), "execution_weights_path": str(compact),
        "asof_date": "2026-08-13 09:00:02",
        "signal_ready_at": "2026-08-13T09:00:02+08:00",
        "artifact_published_at": "2026-08-13T09:00:02+08:00"}
    summary_path.write_text(json.dumps(summary))
    parquet.unlink()
    return spec, day, summary_path, compact, rows


def test_compact_only_signal_is_shared_with_live_and_pinned_without_recreation(tmp_path):
    spec, day, summary_path, compact, rows = _compact_signal_candidate(tmp_path)
    result = replay._preflight_replay_signals([spec], {day}, source_signal_ids={},
        source_signal_artifacts={}, missing_signal_root=None)
    assert result["status"] == "accepted_sources_only"
    proof, = result["artifacts"]
    assert proof["weights_path"] == str(compact)
    # A compact candidate is not visible to the live executor until the
    # canonical pointer has been published.
    assert live_runner._latest_signal(spec, datetime(2026, 8, 13, 9, 0, 3, tzinfo=TAIPEI)) is None
    (spec.live_output_dir / "latest_signal.json").write_text(json.dumps({"schema_version": 2,
        "market": spec.market, "signal_id": "compact-signal",
        "signal_ready_at": "2026-08-13T09:00:02+08:00",
        "artifact_published_at": "2026-08-13T09:00:02+08:00",
        "summary_path": str(summary_path), "weights_path": str(summary_path.with_name("target_weights.parquet")),
        "execution_weights_path": str(compact)}))
    live = live_runner._latest_signal(spec, datetime(2026, 8, 13, 9, 0, 3, tzinfo=TAIPEI))
    assert live is not None and live[1] == rows
    assert not summary_path.with_name("target_weights.parquet").exists()
    # Later full-artifact publication must not replace the preflight's bytes.
    pl.DataFrame([{"symbol": "2330", "target_weight": -1.}]).write_parquet(
        summary_path.with_name("target_weights.parquet"))
    actual = replay._latest_valid_signal(spec, day,
        preferred_signal_id=proof["signal_id"], pinned_artifact=proof)
    assert actual[2] == compact and actual[4] == rows
    compact.write_text(compact.read_text() + " ")
    with pytest.raises(ValueError, match="hash changed"):
        replay._latest_valid_signal(spec, day,
            preferred_signal_id=proof["signal_id"], pinned_artifact=proof)


@pytest.mark.parametrize("field,value", [
    ("schema_version", 2), ("market", "other"), ("signal_id", "other"),
    ("rows", {}), ("rows", ["not-a-row"]),
])
def test_compact_signal_rejects_wrong_identity_or_schema(tmp_path, field, value):
    spec, day, _summary, compact, _rows = _compact_signal_candidate(tmp_path)
    data = json.loads(compact.read_text()) | {field: value}
    compact.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="identity/schema mismatch"):
        replay._latest_valid_signal(spec, day)


def test_compact_signal_rejects_truncation_and_path_substitution(tmp_path):
    spec, day, summary_path, compact, _rows = _compact_signal_candidate(tmp_path)
    summary = json.loads(summary_path.read_text())
    summary_path.write_text(json.dumps(summary | {"symbol_count": 2}))
    with pytest.raises(ValueError, match="row count differs"):
        replay._latest_valid_signal(spec, day)
    summary_path.write_text(json.dumps(summary | {"execution_weights_path": str(tmp_path / "outside.json")}))
    with pytest.raises(ValueError, match="escaped signal directory"):
        replay._latest_valid_signal(spec, day)


def test_missing_explicit_parquet_pin_cannot_fall_back_to_compact(tmp_path):
    spec, day, summary_path, compact, _rows = _compact_signal_candidate(tmp_path)
    proof = {"summary_path": str(summary_path), "summary_sha256": replay._sha256(summary_path),
             "weights_path": str(summary_path.with_name("target_weights.parquet")),
             "weights_sha256": replay._sha256(compact)}
    with pytest.raises(FileNotFoundError):
        replay._latest_valid_signal(spec, day, preferred_signal_id="compact-signal", pinned_artifact=proof)


def test_replay_resolves_accepted_isolated_artifact_not_same_id_live_copy(tmp_path):
    day = date(2026, 8, 13)
    specs = []
    for name in ("accepted", "live"):
        spec = _write_signal_candidate(tmp_path / name, market="mode_a", trading_date=day,
            generated_at=datetime(2026, 8, 20, 20, 0, tzinfo=TAIPEI), counterfactual=True)
        path = next(spec.live_output_dir.rglob("summary.json"))
        data = json.loads(path.read_text()) | {"signal_id": "same-id", "version": name}
        path.write_text(json.dumps(data))
        specs.append(spec)
    accepted = next(specs[0].live_output_dir.rglob("summary.json"))
    row = {"market": "mode_a", "signal_id": "same-id", "summary_path": str(accepted),
           "weights_path": str(accepted.with_name("target_weights.parquet")),
           "summary_sha256": replay._sha256(accepted)}
    source = tmp_path / "ledger"
    nested = source / "account_receipts" / "mode_a"
    nested.mkdir(parents=True)
    (nested / "rebuild_receipt.json").write_text(json.dumps({"sessions": [
        {"session_date": str(day), "modes": [row]}]}))
    pins = replay._source_ledger_signal_artifacts(source, {(str(day), "mode_a"): "same-id"})
    proof = pins[(str(day), "mode_a")]
    result = replay._latest_valid_signal(specs[1], day, preferred_signal_id="same-id", pinned_artifact=proof)
    assert result[3]["version"] == "accepted"
    input_path = Path(proof["open_input_path"])
    original_input = input_path.read_bytes()
    input_path.write_bytes(original_input + b" ")
    with pytest.raises(ValueError, match="open input hash changed"):
        replay._latest_valid_signal(specs[1], day, preferred_signal_id="same-id", pinned_artifact=proof)
    with pytest.raises(ValueError, match="open input hash changed"):
        replay._source_ledger_signal_artifacts(source, {(str(day), "mode_a"): "same-id"})
    input_path.write_bytes(original_input)
    accepted.write_text(accepted.read_text() + " ")
    with pytest.raises(ValueError, match="hash changed"):
        replay._latest_valid_signal(specs[1], day, preferred_signal_id="same-id", pinned_artifact=proof)
    with pytest.raises(ValueError, match="hash changed"):
        replay._source_ledger_signal_artifacts(source, {(str(day), "mode_a"): "same-id"})
    # Explicit replacement removed the old pin; stale old artifacts do not
    # become an authority for a newly requested model.
    assert replay._source_ledger_signal_artifacts(source, {}) == {}


def test_declared_missing_signal_artifact_never_falls_back_to_live_directory(tmp_path):
    path = tmp_path / "missing" / "summary.json"
    (tmp_path / "rebuild_receipt.json").write_text(json.dumps({"sessions": [
        {"session_date": "2026-08-13", "modes": [{"market": "mode_a", "signal_id": "id",
         "summary_path": str(path), "weights_path": str(path.with_name("target_weights.parquet"))}]}]}))
    with pytest.raises(FileNotFoundError):
        replay._source_ledger_signal_artifacts(tmp_path, {("2026-08-13", "mode_a"): "id"})


def _additive_signal_receipt_fixture(tmp_path):
    source = tmp_path / "ledger"
    evidence = source / "addition_evidence"
    component = evidence / "new_mode"
    component.mkdir(parents=True)
    day = date(2026, 8, 13)
    rows = []
    for market in ("prior_mode", "added_mode"):
        spec = _write_signal_candidate(tmp_path / market, market=market, trading_date=day,
            generated_at=datetime(2026, 8, 13, 9, 0, tzinfo=TAIPEI))
        path = next(spec.live_output_dir.rglob("summary.json"))
        summary = json.loads(path.read_text()) | {"signal_id": market + "-original"}
        path.write_text(json.dumps(summary))
        weights = path.with_name("target_weights.parquet")
        rows.append({"market": market, "signal_id": summary["signal_id"],
                     "summary_path": str(path), "weights_path": str(weights),
                     "summary_sha256": replay._sha256(path), "weights_sha256": replay._sha256(weights)})
    prior = evidence / "prior_rebuild_receipt.json"
    prior.write_text(json.dumps({"sessions": [{"session_date": str(day), "modes": rows[:1]}]}))
    (component / "rebuild_receipt.json").write_text(json.dumps({"sessions": [
        {"session_date": str(day), "modes": rows[1:]}]}))
    receipt = {"contract": "additive_independent_paper_mode_v1", "simulation_only": True,
               "production_order_possible": False, "old_signal_pins_and_executions_unchanged": True,
               "prior_rebuild_receipt": "addition_evidence/prior_rebuild_receipt.json",
               "new_mode_component": "addition_evidence/new_mode", "sessions": []}
    (source / "rebuild_receipt.json").write_text(json.dumps(receipt))
    ids = {(str(day), row["market"]): row["signal_id"] for row in rows}
    return source, receipt, ids, rows


def test_source_artifact_pins_follow_declared_additive_evidence(tmp_path):
    source, receipt, ids, rows = _additive_signal_receipt_fixture(tmp_path)
    pins = replay._source_ledger_signal_artifacts(source, ids)
    assert set(pins) == set(ids)
    for row in rows:
        assert pins[("2026-08-13", row["market"])]["weights_sha256"] == row["weights_sha256"]
    # A missing declared original is fatal, even if same-ID output could exist.
    Path(rows[0]["summary_path"]).unlink()
    with pytest.raises(FileNotFoundError):
        replay._source_ledger_signal_artifacts(source, ids)


@pytest.mark.parametrize("failure", ["cycle", "escape", "symlink", "production", "mutable", "nested_component"])
def test_additive_signal_evidence_rejects_unsafe_graph(tmp_path, failure):
    source, receipt, ids, _ = _additive_signal_receipt_fixture(tmp_path)
    if failure == "cycle":
        receipt["prior_rebuild_receipt"] = "rebuild_receipt.json"
    elif failure == "escape":
        receipt["prior_rebuild_receipt"] = "../outside.json"
        (tmp_path / "outside.json").write_text("{}")
    elif failure == "symlink":
        outside = tmp_path / "outside.json"
        outside.write_text("{}")
        (source / "escaped.json").symlink_to(outside)
        receipt["prior_rebuild_receipt"] = "escaped.json"
    elif failure == "production":
        receipt["production_order_possible"] = True
    elif failure == "mutable":
        receipt["old_signal_pins_and_executions_unchanged"] = False
    else:
        (source / "addition_evidence/new_mode/rebuild_receipt.json").write_text(json.dumps(receipt))
    (source / "rebuild_receipt.json").write_text(json.dumps(receipt))
    with pytest.raises(ValueError):
        replay._source_ledger_signal_artifacts(source, ids)


def test_conflicting_accepted_artifacts_with_same_id_are_rejected(tmp_path):
    day = date(2026, 8, 13)
    rows = []
    for name in ("first", "second"):
        spec = _write_signal_candidate(tmp_path / name, market="mode_a", trading_date=day,
            generated_at=datetime(2026, 8, 20, 20, 0, tzinfo=TAIPEI), counterfactual=True)
        path = next(spec.live_output_dir.rglob("summary.json"))
        data = json.loads(path.read_text()) | {"signal_id": "id", "version": name}
        path.write_text(json.dumps(data))
        rows.append({"market": "mode_a", "signal_id": "id", "summary_path": str(path),
                     "weights_path": str(path.with_name("target_weights.parquet"))})
    (tmp_path / "rebuild_receipt.json").write_text(json.dumps({"sessions": [
        {"session_date": str(day), "modes": rows}]}))
    with pytest.raises(ValueError, match="conflicting accepted signal artifacts"):
        replay._source_ledger_signal_artifacts(tmp_path, {(str(day), "mode_a"): "id"})


def test_current_session_uses_state_artifact_when_no_history_receipt_exists(tmp_path):
    day = date(2026, 8, 13)
    spec = _write_signal_candidate(tmp_path / "live", market="mode_a", trading_date=day,
        generated_at=datetime(2026, 8, 13, 9, 0, tzinfo=TAIPEI))
    path = next(spec.live_output_dir.rglob("summary.json"))
    data = json.loads(path.read_text()) | {"signal_id": "current"}
    path.write_text(json.dumps(data))
    (tmp_path / "state.json").write_text(json.dumps({"modes": {"mode_a": {
        "session_date": str(day), "signal_id": "current", "signal_source_path": str(path),
        "target_weights_path": str(path.with_name("target_weights.parquet"))}}}))
    pins = replay._source_ledger_signal_artifacts(tmp_path, {(str(day), "mode_a"): "current"})
    result = replay._latest_valid_signal(spec, day, preferred_signal_id="current",
                                        pinned_artifact=pins[(str(day), "mode_a")])
    assert result[3]["signal_id"] == "current"


def test_realistic_replay_policy_preflight_rejects_unversioned_signal():
    spec = type("Spec", (), {"market": "mode_a", "uses_realistic_execution": True})()
    with pytest.raises(RuntimeError, match="exact-session policy mask"):
        replay._validate_replay_policy_summary(spec, date(2026, 8, 13), {})
    replay._validate_replay_policy_summary(spec, date(2026, 8, 13), {
        "day_trade_policy_mask_contract": "exact_session_eligibility_before_forward_v1"})


def test_signal_preflight_reports_all_missing_sessions_before_replay(tmp_path):
    spec = type("Spec", (), {"market": "mode_a", "live_output_dir": tmp_path,
                             "signal_market": None, "uses_realistic_execution": False})()
    result = replay._preflight_replay_signals([spec], {date(2026, 1, 2), date(2026, 1, 5)},
        source_signal_ids={}, source_signal_artifacts={}, missing_signal_root=None)
    assert result["status"] == "rejected"
    assert result["expected_signals"] == 2
    assert len(result["failures"]) == 2
    assert result["artifacts"] == []
    assert result["execution_or_minute_coverage_accepted"] is False


def test_signal_preflight_freezes_discovered_counterfactual_bytes(tmp_path):
    day = date(2026, 1, 2)
    spec = _write_signal_candidate(tmp_path, market="mode_a", trading_date=day,
        generated_at=datetime(2026, 10, 18, 17, 0, tzinfo=TAIPEI), counterfactual=True)
    spec.uses_realistic_execution = True
    summary_path = next(tmp_path.rglob("summary.json"))
    data = json.loads(summary_path.read_text()) | {"signal_id": "prefix-replay",
        "day_trade_policy_mask_contract": "exact_session_eligibility_before_forward_v1"}
    summary_path.write_text(json.dumps(data))
    result = replay._preflight_replay_signals([spec], {day}, source_signal_ids={},
        source_signal_artifacts={}, missing_signal_root=None)
    assert result["status"] == "accepted_sources_only"
    assert result["accepted_signals"] == 1
    proof = result["artifacts"][0]
    replay._latest_valid_signal(spec, day, preferred_signal_id=proof["signal_id"], pinned_artifact=proof)
    summary_path.write_text(summary_path.read_text() + " ")
    with pytest.raises(ValueError, match="hash changed"):
        replay._latest_valid_signal(spec, day, preferred_signal_id=proof["signal_id"], pinned_artifact=proof)


def test_signal_preflight_checks_actual_counterfactual_input_hash(tmp_path):
    day = date(2026, 1, 2)
    spec = _write_signal_candidate(tmp_path, market="mode_a", trading_date=day,
        generated_at=datetime(2026, 10, 18, 17, 0, tzinfo=TAIPEI), counterfactual=True)
    spec.uses_realistic_execution = False
    path = next(tmp_path.rglob("summary.json"))
    data = json.loads(path.read_text()) | {"signal_id": "prefix-replay"}
    path.write_text(json.dumps(data))
    Path(data["counterfactual_open_provenance"]["input_path"]).write_text("changed")
    result = replay._preflight_replay_signals([spec], {day}, source_signal_ids={},
        source_signal_artifacts={}, missing_signal_root=None)
    assert result["status"] == "rejected"
    assert "open input hash changed" in result["failures"][0]["error"]


def test_retained_twse_openapi_rule_receipt_uses_exact_parser() -> None:
    raw = json.dumps(
        [
            {
                "Date": "1150817",
                "Code": "2330",
                "Name": "台積電",
                "Suspension": "",
            }
        ],
        ensure_ascii=False,
    ).encode("utf-8")

    assert (
        replay._retained_rule_response_kind("twse_day_trade_eligibility", raw)
        == "twse_day_trade_openapi_json"
    )
    assert (
        replay._retained_rule_response_kind("tpex_day_trade_eligibility", raw) == "json"
    )


def test_replay_range_can_skip_weekend_non_sessions() -> None:
    assert replay._is_weekend(date(2026, 8, 15))
    assert replay._is_weekend(date(2026, 8, 16))
    assert not replay._is_weekend(date(2026, 8, 17))


def test_source_ledger_pins_each_date_mode_signal_identity(tmp_path: Path) -> None:
    events = [
        {
            "event": "signal_registered",
            "recorded_at": "2026-08-13T09:00:00+08:00",
            "market": "mode_a",
            "signal_id": "original-a",
        },
        {
            "event": "signal_registered",
            "recorded_at": "2026-08-13T09:00:00+08:00",
            "market": "mode_b",
            "signal_id": "original-b",
        },
        {
            "event": "mark",
            "recorded_at": "2026-08-13T09:01:00+08:00",
            "market": "mode_a",
        },
    ]
    (tmp_path / "events.jsonl").write_text(
        "".join(json.dumps(row) + "\n" for row in events),
        encoding="utf-8",
    )

    identities, provenance = replay._source_ledger_signal_ids(
        tmp_path,
        start_date=date(2026, 8, 13),
        end_date=date(2026, 8, 13),
    )

    assert identities == {
        ("2026-08-13", "mode_a"): "original-a",
        ("2026-08-13", "mode_b"): "original-b",
    }
    assert provenance["signal_registrations"] == 2
    assert len(provenance["sha256"]) == 64


def test_source_ledger_selected_market_does_not_hide_conflicts_in_scope(tmp_path: Path) -> None:
    rows = [
        {"event": "signal_registered", "recorded_at": "2026-10-28T09:00:00+08:00",
         "market": "once", "signal_id": "first"},
        {"event": "signal_registered", "recorded_at": "2026-10-28T09:00:01+08:00",
         "market": "progressive", "signal_id": "one"},
        {"event": "signal_registered", "recorded_at": "2026-10-28T09:00:02+08:00",
         "market": "progressive", "signal_id": "two"},
    ]
    (tmp_path / "events.jsonl").write_text("".join(json.dumps(row) + "\n" for row in rows))
    kwargs = {"start_date": date(2026, 10, 28), "end_date": date(2026, 10, 28)}
    ids, proof = replay._source_ledger_signal_ids(tmp_path, selected_markets={"once"}, **kwargs)
    assert ids == {("2026-10-28", "once"): "first"}
    assert proof["selected_markets"] == ["once"]
    with pytest.raises(ValueError, match="conflicting source signal ids"):
        replay._source_ledger_signal_ids(tmp_path, selected_markets={"progressive"}, **kwargs)
    with pytest.raises(ValueError, match="conflicting source signal ids"):
        replay._source_ledger_signal_ids(tmp_path, **kwargs)


def test_preflight_does_not_coerce_progressive_execution_contract(tmp_path: Path, monkeypatch) -> None:
    from stockagent.live.tw_day_trade_simulation import (
        ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET,
        OPENING_PROVISIONAL_REFERENCE_POLICY,
        SIGNAL_UPDATE_PROGRESSIVE,
    )

    spec = replay.ModeSpec(market="mode_a", label="a", initial_capital_twd=10_000_000,
        config_path="", checkpoint_path=None, fee_schedule=None, live_output_dir=tmp_path,
        parquet_root=tmp_path, entry_fill_policy=ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET,
        opening_reference_policy=OPENING_PROVISIONAL_REFERENCE_POLICY,
        signal_update_policy=SIGNAL_UPDATE_PROGRESSIVE)
    twse, tpex = tmp_path / "twse.parquet", tmp_path / "tpex.parquet"
    twse.touch()
    tpex.touch()
    monkeypatch.setattr(replay, "_mode_specs", lambda *_a, **_kw: ([spec], {}, {}))
    monkeypatch.setattr(replay, "_validated_taiex_session_dates",
                        lambda *_a, **_kw: ({date(2026, 10, 28)}, "calendar-hash"))
    monkeypatch.setattr(replay, "_known_delisting_last_session_liquidations",
                        lambda *_a, **_kw: ({}, {}))
    seen = []
    def preflight(specs, *_a, **_kw):
        seen.extend(specs)
        return {"status": "accepted_sources_only", "failures": [], "artifacts": []}
    monkeypatch.setattr(replay, "_preflight_replay_signals", preflight)
    monkeypatch.setattr(sys, "argv", ["replay", "--preflight-only", "--state-dir", str(tmp_path / "out"),
        "--start-date", "2026-10-28", "--end-date", "2026-10-28",
        "--twse-daily-ohlcv-path", str(twse), "--tpex-daily-ohlcv-path", str(tpex)])
    replay.main()
    assert seen == [spec]
    assert seen[0].signal_update_policy == SIGNAL_UPDATE_PROGRESSIVE
    assert seen[0].entry_fill_policy == ENTRY_FILL_POLICY_CAUSAL_MARKET_FULL_TARGET


def _applied_repair_lineage_fixture(tmp_path, *, preserve_original):
    source = tmp_path / "ledger"
    source.mkdir()
    original_dir = tmp_path / "original"
    original_dir.mkdir()
    original_summary = original_dir / "summary.json"
    original_weights = original_dir / "target_weights.parquet"
    original_summary.write_text(json.dumps({"signal_id": "original"}))
    original_weights.write_bytes(b"original weights")
    contract = ("never_filled_original_signal_append_only_minute_repair_v2" if preserve_original
                else "never_filled_missing_open_append_only_minute_repair_v1")
    repaired_id = "original:minute-repair:accepted" if preserve_original else "regenerated"
    canonical_id = "original" if preserve_original else repaired_id
    if preserve_original:
        summary, weights = original_summary, original_weights
    else:
        repair_dir = tmp_path / "repaired"
        repair_dir.mkdir()
        summary, weights = repair_dir / "summary.json", repair_dir / "target_weights.parquet"
        summary.write_text(json.dumps({"signal_id": repaired_id}))
        weights.write_bytes(b"regenerated weights")
    manifest = {"contract": contract, "status": "applied", "market": "mode_a",
                "simulation_only": True, "production_order_possible": False,
                "original_journals_retained": True, "live_dir": str(source),
                "preserve_original_signal": preserve_original,
                "sessions": [{"session_date": "2026-10-06", "summary_path": str(summary),
                              "original": {"signal_id": "original", "summary_path": str(original_summary),
                                           "weights_path": str(original_weights),
                                           "original_weights_preserved": preserve_original}}],
                "applied_sessions": [{"session_date": "2026-10-06", "signal_id": repaired_id}],
                "source_pins": [{"path": str(path), "sha256": replay._sha256(path)}
                                for path in sorted({original_summary, original_weights, summary, weights})]}
    path = tmp_path / "ledger_repair_manifest.json"
    path.write_text(json.dumps(manifest))
    events = [{"event": "signal_registered", "recorded_at": "2026-10-06T09:00:03+08:00",
               "market": "mode_a", "signal_id": "original"},
              {"event": "signal_registered", "recorded_at": "2026-10-06T09:01:00+08:00",
               "market": "mode_a", "signal_id": repaired_id, "simulation_replay": True,
               "replay_basis": contract}]
    (source / "events.jsonl").write_text("".join(json.dumps(row) + "\n" for row in events))
    return source, path, manifest, events, canonical_id, weights


@pytest.mark.parametrize("preserve_original", [False, True])
def test_source_lineage_requires_explicit_applied_repair_and_preserves_decision_identity(tmp_path, preserve_original):
    source, manifest, _payload, _events, canonical, weights = _applied_repair_lineage_fixture(
        tmp_path, preserve_original=preserve_original)
    kwargs = {"start_date": date(2026, 10, 6), "end_date": date(2026, 10, 6)}
    with pytest.raises(ValueError, match="conflicting source signal ids"):
        replay._source_ledger_signal_ids(source, **kwargs)
    ids, provenance = replay._source_ledger_signal_ids(source, accepted_repair_manifests=(manifest,), **kwargs)
    assert ids == {("2026-10-06", "mode_a"): canonical}
    assert provenance["accepted_repair_lineage"][0]["manifest_sha256"] == replay._sha256(manifest)
    pins = replay._source_ledger_signal_artifacts(source, ids, accepted_repair_manifests=(manifest,))
    assert pins[("2026-10-06", "mode_a")]["weights_sha256"] == replay._sha256(weights)


@pytest.mark.parametrize("invalid", [None, "same_day", "unmarked", "different_identity"])
def test_missing_completed_session_lineage_cannot_replace_a_previous_session(tmp_path, invalid):
    source, path, payload, events, canonical, _ = _applied_repair_lineage_fixture(tmp_path, preserve_original=False)
    payload.update(contract="missing_completed_session_append_only_minute_repair_v1",
                   append_missing_session=True, anchor={"session_date": "2026-10-05"})
    payload["sessions"][0]["original"] = {
        "signal_id": canonical, "summary_path": payload["sessions"][0]["summary_path"],
        "weights_path": str(Path(payload["sessions"][0]["summary_path"]).with_name("target_weights.parquet"))}
    events = [{**events[-1], "replay_basis": payload["contract"]}]
    if invalid == "same_day":
        payload["anchor"]["session_date"] = "2026-10-06"
    elif invalid == "unmarked":
        payload["append_missing_session"] = False
    elif invalid == "different_identity":
        payload["sessions"][0]["original"]["signal_id"] = "different"
    path.write_text(json.dumps(payload))
    (source / "events.jsonl").write_text("".join(json.dumps(row)+"\n" for row in events))
    kwargs = dict(start_date=date(2026, 10, 6), end_date=date(2026, 10, 6), accepted_repair_manifests=(path,))
    if invalid:
        with pytest.raises(ValueError, match="incomplete applied repair identity"):
            replay._source_ledger_signal_ids(source, **kwargs)
    else:
        ids, _ = replay._source_ledger_signal_ids(source, **kwargs)
        assert ids == {("2026-10-06", "mode_a"): canonical}


def test_scoped_official_close_quotes_do_not_inspect_unselected_accounts(tmp_path, monkeypatch):
    from types import SimpleNamespace
    import stockagent.live.tw_share_replacement as shares

    monkeypatch.setattr(shares, "halted_symbols", lambda *_: set())
    engine = SimpleNamespace(state={"modes": {
        "target": {"session_date": "2026-10-19", "positions": {}},
        "unrelated": {"session_date": "2026-10-19", "positions": {"foreign": {"signed_shares": 1000}}}}})
    spec = SimpleNamespace(terminal_liquidation_unlimited_capacity=False, margin_corporate_action_reference_path=None)
    quotes, proof = replay._close_quotes(engine, {"target": spec}, trading_date=date(2026, 10, 19),
        quote_at=datetime(2026, 10, 19, 13, 30, tzinfo=replay.TAIPEI),
        twse_daily_ohlcv_path=tmp_path / "twse.parquet", tpex_daily_ohlcv_path=tmp_path / "tpex.parquet")
    assert not quotes and proof["position_symbols"] == 0


@pytest.mark.parametrize("invalid", ["candidate", "changed_weights", "third_signal", "uncommitted", "wrong_ledger", "unmarked_repair"])
def test_source_lineage_rejects_unapproved_or_changed_repair(tmp_path, invalid):
    source, manifest, payload, events, _canonical, weights = _applied_repair_lineage_fixture(
        tmp_path, preserve_original=True)
    if invalid == "candidate":
        payload["status"] = "candidate_validated"
    elif invalid == "changed_weights":
        weights.write_bytes(b"changed source")
    elif invalid == "third_signal":
        events.append({**events[0], "signal_id": "unrelated-newer"})
    elif invalid == "uncommitted":
        events = events[:1]
    elif invalid == "wrong_ledger":
        payload["live_dir"] = str(tmp_path / "different-ledger")
    elif invalid == "unmarked_repair":
        events[1]["simulation_replay"] = False
    manifest.write_text(json.dumps(payload))
    (source / "events.jsonl").write_text("".join(json.dumps(row) + "\n" for row in events))
    with pytest.raises(ValueError):
        replay._source_ledger_signal_ids(source, start_date=date(2026, 10, 6),
                                        end_date=date(2026, 10, 6), accepted_repair_manifests=(manifest,))


def test_missing_signal_supplement_cannot_override_a_retained_identity(tmp_path):
    from dataclasses import replace
    spec = replay.ModeSpec(market="mode_a", label="a", initial_capital_twd=10_000_000,
                           config_path="", checkpoint_path=None, fee_schedule=None,
                           live_output_dir=tmp_path / "retained", parquet_root=tmp_path)
    day = date(2026, 1, 2)
    root = tmp_path / "supplement"
    selected = replay._retained_or_missing_signal_spec(spec, day, source_signal_ids={}, missing_signal_root=root)
    assert selected == replace(spec, live_output_dir=root / "mode_a")
    assert replay._retained_or_missing_signal_spec(spec, day,
        source_signal_ids={(day.isoformat(), "mode_a"): "retained-id"}, missing_signal_root=root) is spec


def test_missing_pending_entry_path_is_not_missing_held_valuation():
    assert replay._classify_missing_intraday_paths({"unfilled", "held", "official_no_trade"},
        held_symbols={"held", "official_no_trade"}, official_no_trade_carries={"official_no_trade"}) == {
            "missing_held_symbols": ["held"], "unavailable_unopened_entry_symbols": ["unfilled"]}
    assert replay._classify_missing_intraday_paths({"unfilled"}, held_symbols=set(),
        official_no_trade_carries=set()) == {
            "missing_held_symbols": [], "unavailable_unopened_entry_symbols": ["unfilled"]}


def test_source_signal_pins_replace_only_the_selected_stable_market() -> None:
    expected = {
        ("2026-08-13", "stable"),
        ("2026-08-13", "control"),
        ("2026-08-14", "stable"),
        ("2026-08-14", "control"),
    }
    source = {
        key: f"old-{day}-{market}"
        for day, market in expected
        for key in [(day, market)]
    }

    pins, provenance = replay._resolve_source_signal_pins(
        source,
        expected_signal_keys=expected,
        known_markets={"stable", "control"},
        allowed_unpinned_markets=set(),
        replacement_signal_markets={"stable"},
    )

    assert set(pins) == {
        ("2026-08-13", "control"),
        ("2026-08-14", "control"),
    }
    assert provenance == {
        "allowed_unpinned_markets": [],
        "replacement_signal_markets": ["stable"],
        "replaced_pinned_signal_keys": 2,
        "discovered_signal_keys": 2,
        "pinned_signal_keys": 2,
    }


def test_source_signal_pins_fail_closed_for_unselected_missing_mode() -> None:
    expected = {
        ("2026-08-13", "stable"),
        ("2026-08-13", "control"),
    }

    with pytest.raises(ValueError, match="missing replay signal identities"):
        replay._resolve_source_signal_pins(
            {("2026-08-13", "stable"): "old-stable"},
            expected_signal_keys=expected,
            known_markets={"stable", "control"},
            allowed_unpinned_markets=set(),
            replacement_signal_markets={"stable"},
        )


def test_counterfactual_open_input_excludes_intraday_high_low_close() -> None:
    rows, missing_limits = signal_backfill._open_input_rows(
        official_rows={
            "2330": {
                "open": 1_000.0,
                "max": 1_050.0,
                "min": 990.0,
                "close": 1_040.0,
            }
        },
        limits={
            "2330": {
                "reference_price": 990.0,
                "upper_limit_price": 1_085.0,
                "lower_limit_price": 895.0,
            }
        },
    )

    assert missing_limits == 0
    assert rows == [
        {
            "symbol": "2330",
            "price": 1_000.0,
            "open_price": 1_000.0,
            "upper_limit_price": 1_085.0,
            "lower_limit_price": 895.0,
            "reference_price": 990.0,
        }
    ]
    assert not ({"high", "low", "close"} & set(rows[0]))


def test_previous_counterfactual_panel_date_uses_exchange_sessions(
    tmp_path: Path,
) -> None:
    twse_path = tmp_path / "twse.parquet"
    tpex_path = tmp_path / "tpex.parquet"
    pl.DataFrame({"date": ["2026-08-13", "2026-08-14"]}).write_parquet(twse_path)
    pl.DataFrame({"date": ["2026-08-13", "2026-08-14"]}).write_parquet(tpex_path)

    assert signal_backfill._previous_official_session_date(
        twse_path, tpex_path, date(2026, 8, 17)
    ) == date(2026, 8, 14)


def _retained_signal(
    tmp_path: Path,
    *,
    market: str,
    opening: float,
    price_source: str = "fixture",
) -> tuple[datetime, Path, Path, dict[str, object], list[dict[str, object]]]:
    root = tmp_path / market
    root.mkdir()
    summary_path = root / "summary.json"
    weights_path = root / "target_weights.parquet"
    summary = {
        "live_session_open_feature_applied": True,
        "price_source": price_source,
    }
    summary_path.write_text(json.dumps(summary), encoding="utf-8")
    pl.DataFrame(
        {"symbol": ["2330"], "target_weight": [0.5], "open_price": [opening]}
    ).write_parquet(weights_path)
    generated_at = datetime(2026, 8, 20, 9, 1, tzinfo=TAIPEI)
    return (
        generated_at,
        summary_path,
        weights_path,
        summary,
        pl.read_parquet(weights_path).to_dicts(),
    )


def test_retained_signal_opens_are_materialized_with_provenance(tmp_path: Path) -> None:
    selected = {
        "mode_a": _retained_signal(tmp_path, market="mode_a", opening=1_000.0),
        "mode_b": _retained_signal(tmp_path, market="mode_b", opening=1_000.0),
    }
    specs = [
        type("Spec", (), {"market": "mode_a"})(),
        type("Spec", (), {"market": "mode_b"})(),
    ]

    resolved, receipt = replay._reuse_retained_signal_open_map(
        specs=specs,
        selected=selected,
        state_dir=tmp_path / "state",
        trading_date=date(2026, 8, 20),
    )

    assert resolved == {"2330": 1_000.0}
    assert receipt["additional_shioaji_requests"] == 0
    assert receipt["cross_mode_open_conflicts"] == 0
    assert len(receipt["source_signal_evidence"]) == 2
    row = pl.read_parquet(receipt["path"]).row(0, named=True)
    assert row["source"] == "retained_live_signal_open_feature:fixture"
    assert sorted(row["markets"]) == ["mode_a", "mode_b"]


def test_retained_signal_open_conflict_fails_closed(tmp_path: Path) -> None:
    selected = {
        "mode_a": _retained_signal(tmp_path, market="mode_a", opening=1_000.0),
        "mode_b": _retained_signal(tmp_path, market="mode_b", opening=1_005.0),
    }
    specs = [
        type("Spec", (), {"market": "mode_a"})(),
        type("Spec", (), {"market": "mode_b"})(),
    ]

    with pytest.raises(ValueError, match="session-open conflict"):
        replay._reuse_retained_signal_open_map(
            specs=specs,
            selected=selected,
            state_dir=tmp_path / "state",
            trading_date=date(2026, 8, 20),
        )


def test_retained_official_mis_open_is_canonical_over_shioaji(tmp_path: Path) -> None:
    selected = {
        "mode_a": _retained_signal(
            tmp_path,
            market="mode_a",
            opening=995.0,
            price_source="shioaji:stock_snapshot",
        ),
        "mode_b": _retained_signal(
            tmp_path,
            market="mode_b",
            opening=1_000.0,
            price_source="twse_tpex:mis",
        ),
    }
    specs = [
        type("Spec", (), {"market": "mode_a"})(),
        type("Spec", (), {"market": "mode_b"})(),
    ]

    resolved, receipt = replay._reuse_retained_signal_open_map(
        specs=specs,
        selected=selected,
        state_dir=tmp_path / "state",
        trading_date=date(2026, 8, 20),
    )

    assert resolved == {"2330": 1_000.0}
    assert receipt["noncanonical_open_mismatch_count"] == 1
    mismatch = receipt["noncanonical_open_mismatches"][0]
    assert mismatch["canonical_source"] == "twse_tpex:mis"
    assert mismatch["noncanonical_source"] == "shioaji:stock_snapshot"


def _write_official_aggregate_fixtures(tmp_path: Path) -> tuple[Path, Path]:
    twse_path = tmp_path / "twse_daily_ohlcv.parquet"
    tpex_path = tmp_path / "tpex_daily_ohlcv.parquet"
    pl.DataFrame(
        {
            "date": ["2026-08-20"],
            "證券代號": ["2330"],
            "開盤價": ["1,200.00"],
            "最高價": ["1,215.00"],
            "最低價": ["1,190.00"],
            "收盤價": ["1,210.00"],
        }
    ).write_parquet(twse_path)
    pl.DataFrame(
        {
            "date": ["2026-08-20"],
            "代號": ["6488"],
            "開盤": ["900.00"],
            "最高": ["920.00"],
            "最低": ["895.00"],
            "收盤": ["910.00"],
        }
    ).write_parquet(tpex_path)
    return twse_path, tpex_path


def test_official_daily_batch_keeps_exact_session_values_and_missingness(
    tmp_path: Path,
) -> None:
    twse, tpex = _write_official_aggregate_fixtures(tmp_path)
    pl.DataFrame({
        "date": ["2026-08-20", "2026-08-21", "2026-08-21"],
        "證券代號": [" 2330 ", "2330", " 1234 "],
        "開盤價": ["1,200.00", "--", "25.0"],
        "最高價": ["1,215.00", "--", "26.0"],
        "最低價": ["1,190.00", "--", "24.0"],
        "收盤價": ["1,210.00", "1,210.00", "25.0"],
        "成交股數": ["2,000", "0", "1,000"],
    }).write_parquet(twse)
    first, second, absent = (date(2026, 8, day) for day in (20, 21, 24))

    actual = replay._official_aggregate_daily_rows_batch(
        twse, tpex, (first, second, absent, first)
    )

    assert actual[first]["2330"] == {
        "date": first, "open": 1200.0, "max": 1215.0, "min": 1190.0,
        "close": 1210.0, "volume_shares": 2000.0,
        "_official_source": "twse_daily_ohlcv",
    }
    assert actual[first]["6488"]["volume_shares"] is None
    assert actual[second]["2330"]["open"] is None
    assert actual[second]["2330"]["volume_shares"] == 0.0
    assert actual[second]["2330"]["close"] == 1210.0
    assert actual[second]["1234"]["open"] == 25.0
    assert actual[absent] == {}
    assert replay._official_aggregate_daily_rows(twse, tpex, second) == actual[second]
    assert replay._official_aggregate_daily_rows_batch(twse, tpex, ()) == {}


def test_official_daily_batch_rejects_duplicate_symbol_within_session(
    tmp_path: Path,
) -> None:
    twse, tpex = _write_official_aggregate_fixtures(tmp_path)
    pl.DataFrame({
        "date": ["2026-08-20"], "代號": ["2330"], "開盤": ["1"],
        "最高": ["1"], "最低": ["1"], "收盤": ["1"],
    }).write_parquet(tpex)

    with pytest.raises(ValueError, match="duplicate official aggregate daily row for 2330 on 2026-08-20"):
        replay._official_aggregate_daily_rows_batch(twse, tpex, (date(2026, 8, 20),))


def test_prior_session_index_matches_per_day_reference_and_never_uses_future(
    tmp_path: Path,
) -> None:
    twse = tmp_path / "twse.parquet"
    tpex = tmp_path / "tpex.parquet"
    pl.DataFrame({"date": ["2014-12-;1", "2025-12-31", "2026-01-02", "2026-01-06"]}).write_parquet(twse)
    pl.DataFrame({"date": ["2025-12-31", "2026-01-05", "2026-01-06"]}).write_parquet(tpex)
    sessions = signal_backfill._official_session_index(twse, tpex)

    assert sessions == tuple(date.fromisoformat(day) for day in (
        "2025-12-31", "2026-01-02", "2026-01-05", "2026-01-06"
    ))
    for day in (date(2026, 1, 2), date(2026, 1, 5), date(2026, 1, 7)):
        assert signal_backfill._previous_indexed_official_session_date(sessions, day) == (
            signal_backfill._previous_official_session_date(twse, tpex, day)
        )
    with pytest.raises(ValueError, match="no completed session"):
        signal_backfill._previous_indexed_official_session_date(sessions, date(2025, 12, 31))


def test_official_daily_row_falls_back_to_fresh_venue_aggregate(
    tmp_path: Path,
) -> None:
    twse_path, tpex_path = _write_official_aggregate_fixtures(tmp_path)
    stock_root = tmp_path / "stocks"
    stock_root.mkdir()
    replay._official_daily_row.cache_clear()
    replay._official_aggregate_daily_rows.cache_clear()

    row = replay._official_daily_row(
        stock_root,
        "2330",
        date(2026, 8, 20),
        twse_path,
        tpex_path,
    )

    assert row is not None
    assert row["open"] == 1_200.0
    assert row["close"] == 1_210.0
    assert row["_official_source"] == "twse_daily_ohlcv"


def test_benchmark_stock_row_uses_same_official_aggregate_fallback(
    tmp_path: Path,
) -> None:
    twse_path, tpex_path = _write_official_aggregate_fixtures(tmp_path)

    row = benchmark_replay._stock_daily_row(
        tmp_path / "missing_2330_features.parquet",
        date(2026, 8, 20),
        symbol="2330",
        twse_daily_ohlcv_path=twse_path,
        tpex_daily_ohlcv_path=tpex_path,
    )

    assert row == {
        "date": date(2026, 8, 20),
        "adjclose": None,
        "data_source": "twse_daily_ohlcv",
        "open": 1_200.0,
        "close": 1_210.0,
    }


def test_benchmark_uses_incremental_source_and_does_not_mix_adjustment_scales(tmp_path):
    from stockagent.data.working_parquet import write_working_parquet
    twse,tpex = _write_official_aggregate_fixtures(tmp_path)
    old = pl.read_parquet(twse)
    changed = old.with_columns(pl.lit("2026-08-21").alias("date"),pl.lit("1,220.00").alias("收盤價"))
    write_working_parquet(twse, pl.concat([old,changed]).to_arrow())
    stock = tmp_path/"2330_features.parquet"
    pl.DataFrame({"date":[date(2026,8,20)],"open":[1200.],"close":[1210.],"adjclose":[500.]}).write_parquet(stock)
    options = dict(symbol="2330",twse_daily_ohlcv_path=twse,tpex_daily_ohlcv_path=tpex)
    current = benchmark_replay._stock_daily_row(stock,date(2026,8,21),**options)
    previous = benchmark_replay._stock_previous_daily_row(stock,date(2026,8,21),**options)
    assert current["close"]==1220 and current["adjclose"] is None
    assert benchmark_replay._stock_daily_reference_price(previous,current)==1210
    assert benchmark_replay._stock_previous_daily_row(stock,date(2026,8,24),**options)==current


def test_benchmark_sessions_follow_own_official_sources_not_strategy_receipt(
    tmp_path: Path,
) -> None:
    stock_root = tmp_path / "stocks"
    stock_root.mkdir()
    for symbol in ("0050", "2330"):
        pl.DataFrame(
            {
                "date": [date(2026, 8, 26), date(2026, 8, 27)],
                "open": [100.0, 101.0],
                "close": [101.0, 102.0],
            }
        ).write_parquet(stock_root / f"{symbol}_features.parquet")

    sessions = benchmark_replay._completed_stock_benchmark_sessions(
        start=date(2026, 8, 26),
        end=date(2026, 8, 27),
        stock_parquet_root=stock_root,
        twse_daily_ohlcv_path=tmp_path / "unused_twse.parquet",
        tpex_daily_ohlcv_path=tmp_path / "unused_tpex.parquet",
    )

    assert sessions == [date(2026, 8, 26), date(2026, 8, 27)]


def test_benchmark_current_session_adjustment_uses_retained_reference_receipt() -> None:
    captured: dict[str, object] = {}

    class Engine:
        def _stock_total_return_adjustment(self, **kwargs):
            captured.update(kwargs)
            return 1.0, [], "official_reference_complete_with_current_session_reference"

    context = {
        "corporate_action_coverage_end": "2026-09-02",
        "current_session_reference_price": 108.45,
        "current_session_reference_source": "shioaji:stock_snapshot+prepared_limits",
        "previous_official_close": 108.45,
        "previous_official_close_date": "2026-09-01",
        "previous_official_close_source": "twse_official:0050_features.parquet",
    }

    factor, actions = benchmark_replay._required_stock_adjustment(
        Engine(),
        symbol="0050",
        entry_at=datetime(2026, 8, 20, 9, 0, tzinfo=TAIPEI),
        mark_date=date(2026, 9, 2),
        current_session_reference=context,
    )

    assert factor == 1.0
    assert actions == []
    assert captured["current_reference_price"] == 108.45
    assert captured["previous_close"] == 108.45
    assert captured["previous_close_date"] == "2026-09-01"


def test_replay_rows_cannot_fall_back_to_noncanonical_signal_open() -> None:
    rows = [
        {"symbol": "2330", "open_price": 1_195.0, "target_weight": 0.5},
        {"symbol": "3531", "open_price": 40.0, "target_weight": -0.5},
    ]

    canonicalized = replay._canonicalize_signal_rows_for_replay(
        rows,
        {"2330": 1_200.0},
    )

    assert canonicalized[0]["open_price"] == 1_200.0
    assert canonicalized[0]["source_signal_open_price"] == 1_195.0
    assert canonicalized[1]["open_price"] is None
    assert canonicalized[1]["source_signal_open_price"] == 40.0
    assert rows[1]["open_price"] == 40.0


def test_tx_front_contract_comes_from_each_sessions_capture_manifest(
    tmp_path: Path,
) -> None:
    manifest_root = tmp_path / "manifests" / "trade_date=2026-08-20"
    manifest_root.mkdir(parents=True)
    (manifest_root / "worker=00.json").write_text(
        json.dumps(
            {
                "status": "complete",
                "contract_metadata": [
                    {
                        "logical_code": "TXFR1",
                        "code": "TXFI6",
                        "delivery_month": "202609",
                        "last_trading_date": "2026-09-16",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    metadata, receipts = benchmark_replay._tx_front_contract_metadata(
        capture_root=tmp_path,
        trading_date=date(2026, 8, 20),
    )

    assert metadata == {
        "code": "TXFI6",
        "delivery_month": "202609",
        "last_trading_date": "2026-09-16",
    }
    assert len(receipts) == 1
    assert len(receipts[0]["sha256"]) == 64


def test_tx_future_expiry_uses_matching_retained_capture_only(tmp_path: Path) -> None:
    manifest_root = tmp_path / "manifests" / "trade_date=2026-09-18"
    manifest_root.mkdir(parents=True)
    (manifest_root / "worker=00.json").write_text(
        json.dumps(
            {
                "status": "complete",
                "contract_metadata": [
                    {
                        "logical_code": "TXFR1",
                        "code": "TXFJ6",
                        "delivery_month": "202610",
                        "last_trading_date": "2026-10-21",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    metadata, receipts = benchmark_replay._tx_retained_contract_metadata(
        capture_root=tmp_path,
        trading_date=date(2026, 9, 21),
        resolved_target_code="TXFJ6",
    )
    assert metadata["last_trading_date"] == "2026-10-21"
    assert len(receipts) == 1

    with pytest.raises(RuntimeError, match="disagrees"):
        benchmark_replay._tx_retained_contract_metadata(
            capture_root=tmp_path,
            trading_date=date(2026, 9, 21),
            resolved_target_code="TXFI6",
        )
    with pytest.raises(RuntimeError, match="target code missing"):
        benchmark_replay._tx_retained_contract_metadata(
            capture_root=tmp_path,
            trading_date=date(2026, 9, 21),
            resolved_target_code="",
        )


def test_tx_history_minute_grid_is_complete_without_interpolation() -> None:
    day = date(2026, 2, 25)
    books = pl.DataFrame(
        {
            "event_ts": [
                datetime(2026, 2, 25, 8, 45, 1),
                datetime(2026, 2, 25, 8, 47, 1),
            ],
            "bid_price_1": [35_200.0, 35_210.0],
            "ask_price_1": [35_205.0, 35_215.0],
        }
    )

    minutes = benchmark_replay._tx_complete_minute_books(
        books,
        trading_date=day,
        timestamp_column="event_ts",
        epoch_utc=False,
    )

    assert len(minutes) == 300
    assert minutes[0][0].strftime("%H:%M") == "08:45"
    assert minutes[-1][0].strftime("%H:%M") == "13:44"
    assert minutes[1][1]["bid_price_1"] == 35_200.0
    assert minutes[1][2] is False
    assert minutes[2][1]["bid_price_1"] == 35_210.0
    assert benchmark_replay._tx_contract_code("202603") == "TXFC6"
