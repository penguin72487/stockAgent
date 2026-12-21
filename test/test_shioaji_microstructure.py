from __future__ import annotations

import subprocess
import sys
from datetime import date, datetime, time
from decimal import Decimal
import json
from pathlib import Path

import polars as pl
import pytest

from downloader.build_tw_top_market_cap_universe import build_universe
from downloader.shioaji_capture_parts import (
    read_capture_manifest_groups,
    select_capture_part_paths,
)
from downloader.stream_shioaji_tw_microstructure import (
    BOOK_SCHEMA,
    EventSink,
    PartWriter,
    normalize_book,
    normalize_fop_book,
    normalize_fop_tick,
    normalize_tick,
)
from downloader.stream_shioaji_taifex_bidask import (
    bidask_stream_stale,
    bidask_watchdog_hedge,
    bidask_watchdog_reference_ns,
    bidask_watchdog_session_active,
    first_required_tick_reference_ns,
    partition_contract_infos,
    prioritize_required_option_pairs,
    select_balanced_option_strips,
    select_option_strip,
)
from scripts.audit_shioaji_taifex_bidask_capture import (
    capture_book_metrics,
    strategy_hedge_tail_gap_seconds,
)
from stockagent.live.taifex_strategy_state import (
    load_held_option_codes,
    load_required_option_codes,
)


def test_taifex_capture_module_cli_imports_from_repo_root() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "downloader.stream_shioaji_taifex_bidask",
            "--help",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    assert "Capture TX front-month" in completed.stdout


def test_taifex_bidask_watchdog_requires_prior_book_and_active_session() -> None:
    assert not bidask_stream_stale(
        now_monotonic_ns=1_000_000_000_000,
        last_book_monotonic_ns=0,
        in_capture_session=True,
    )
    assert not bidask_stream_stale(
        now_monotonic_ns=1_000_000_000_000,
        last_book_monotonic_ns=800_000_000_000,
        in_capture_session=False,
    )
    assert not bidask_stream_stale(
        now_monotonic_ns=1_000_000_000_000,
        last_book_monotonic_ns=820_000_000_000,
        in_capture_session=True,
    )
    assert bidask_stream_stale(
        now_monotonic_ns=1_000_000_000_001,
        last_book_monotonic_ns=820_000_000_000,
        in_capture_session=True,
    )
    assert bidask_watchdog_reference_ns(
        first_book_monotonic_ns=100,
        last_required_book_monotonic_ns=200,
        active_session_start_monotonic_ns=1_000,
    ) == 1_000
    assert bidask_watchdog_reference_ns(
        first_book_monotonic_ns=0,
        last_required_book_monotonic_ns=0,
        active_session_start_monotonic_ns=1_000,
    ) == 0
    assert bidask_watchdog_session_active(
        now=datetime.fromisoformat("2026-09-16T13:29:59+08:00"),
        capture_session="day",
        required_book_last_trading_date=date(2026, 9, 16),
    )
    assert not bidask_watchdog_session_active(
        now=datetime.fromisoformat("2026-09-16T13:30:00+08:00"),
        capture_session="day",
        required_book_last_trading_date=date(2026, 9, 16),
    )
    assert bidask_watchdog_session_active(
        now=datetime.fromisoformat("2026-09-17T13:35:00+08:00"),
        capture_session="day",
        required_book_last_trading_date=date(2026, 10, 21),
    )


def _required_hedge_tick(
    event_at: str = "2026-09-18T09:00:00+08:00",
    received_at: str = "2026-09-18T09:00:00.100000+08:00",
) -> dict[str, object]:
    return normalize_fop_tick(
        Payload(
            {
                "code": "TMFJ6",
                "datetime": datetime.fromisoformat(event_at),
                "close": 47_000,
                "volume": 1,
                "simtrade": False,
            }
        ),
        event_seq=1,
        worker_index=0,
        receive_ts_ns=int(datetime.fromisoformat(received_at).timestamp() * 1e9),
        receive_monotonic_ns=10_000_000_000,
    )


def test_hedge_watchdog_follows_subscriptions_without_a_strategy_engine() -> None:
    assert bidask_watchdog_hedge(
        hedge_code="TMFJ6",
        hedge_last_trading_date=date(2026, 10, 21),
        subscribed_codes={"TXFJ6", "TMFJ6", "TXO47000I6"},
    ) == ("TMFJ6", date(2026, 10, 21))
    assert bidask_watchdog_hedge(
        hedge_code="TMFJ6",
        hedge_last_trading_date=date(2026, 10, 21),
        subscribed_codes={"TXO47000I6"},
    ) == (None, None)
    with pytest.raises(RuntimeError, match="subscribed hedge has no last trading date"):
        bidask_watchdog_hedge(
            hedge_code="TMFJ6",
            hedge_last_trading_date=None,
            subscribed_codes={"TMFJ6"},
        )


def test_required_hedge_tick_starts_a_fixed_first_book_deadline() -> None:
    tick = _required_hedge_tick()
    arguments = {
        "required_book_code": "TMFJ6",
        "required_book_last_trading_date": date(2026, 10, 21),
        "capture_session": "day",
        "capture_trade_date": date(2026, 9, 18),
        "maximum_age_seconds": 2.0,
    }
    first_tick = first_required_tick_reference_ns(
        first_required_tick_monotonic_ns=0, tick=tick, **arguments
    )
    assert first_tick == 10_000_000_000
    later_tick = {**tick, "receive_monotonic_ns": 189_000_000_000}
    assert first_required_tick_reference_ns(
        first_required_tick_monotonic_ns=first_tick,
        tick=later_tick,
        **arguments,
    ) == first_tick

    # A later option book is not proof that the required hedge book recovered.
    reference = bidask_watchdog_reference_ns(
        first_book_monotonic_ns=189_000_000_000,
        last_required_book_monotonic_ns=0,
        active_session_start_monotonic_ns=9_000_000_000,
        first_required_tick_monotonic_ns=first_tick,
    )
    assert reference == first_tick
    assert not bidask_stream_stale(
        now_monotonic_ns=190_000_000_000,
        last_book_monotonic_ns=reference,
        in_capture_session=True,
    )
    assert bidask_stream_stale(
        now_monotonic_ns=190_000_000_001,
        last_book_monotonic_ns=reference,
        in_capture_session=True,
    )
    assert bidask_watchdog_reference_ns(
        first_book_monotonic_ns=0,
        last_required_book_monotonic_ns=0,
        active_session_start_monotonic_ns=11_000_000_000,
        first_required_tick_monotonic_ns=first_tick,
    ) == 11_000_000_000
    assert bidask_watchdog_reference_ns(
        first_book_monotonic_ns=189_000_000_000,
        last_required_book_monotonic_ns=189_000_000_000,
        active_session_start_monotonic_ns=9_000_000_000,
        first_required_tick_monotonic_ns=first_tick,
    ) == 189_000_000_000
    # Once a hedge book was received, a later first Tick must not extend its age.
    assert bidask_watchdog_reference_ns(
        first_book_monotonic_ns=first_tick,
        last_required_book_monotonic_ns=first_tick,
        active_session_start_monotonic_ns=9_000_000_000,
        first_required_tick_monotonic_ns=189_000_000_000,
    ) == first_tick
    assert bidask_watchdog_reference_ns(
        first_book_monotonic_ns=0,
        last_required_book_monotonic_ns=0,
        active_session_start_monotonic_ns=0,
        first_required_tick_monotonic_ns=first_tick,
    ) == 0


@pytest.mark.parametrize(
    "overrides",
    [
        {"code": "TXO47000I6"},
        {"simtrade": True},
        {"suspend": True},
        {"volume": 0},
        {"close": float("nan")},
        {"close": 0},
        {"trade_date": date(2026, 9, 17)},
        {"exchange_ts_ns": int(datetime.fromisoformat(
            "2026-09-18T08:59:57+08:00"
        ).timestamp() * 1e9)},
        {"exchange_ts_ns": int(datetime.fromisoformat(
            "2026-09-18T09:00:01+08:00"
        ).timestamp() * 1e9)},
    ],
)
def test_required_hedge_first_book_deadline_rejects_unproven_ticks(
    overrides: dict[str, object],
) -> None:
    assert first_required_tick_reference_ns(
        first_required_tick_monotonic_ns=0,
        tick={**_required_hedge_tick(), **overrides},
        required_book_code="TMFJ6",
        required_book_last_trading_date=date(2026, 10, 21),
        capture_session="day",
        capture_trade_date=date(2026, 9, 18),
        maximum_age_seconds=2.0,
    ) == 0


@pytest.mark.parametrize(
    "event_at,received_at,session,trade_date,expiry,expected",
    [
        ("2026-09-18T08:44:59+08:00", "2026-09-18T08:45:00+08:00",
         "day", "2026-09-18", "2026-10-21", False),
        ("2026-09-18T14:59:59+08:00", "2026-09-18T15:00:00+08:00",
         "night", "2026-09-21", "2026-10-21", False),
        ("2026-09-18T14:00:00+08:00", "2026-09-18T14:00:00+08:00",
         "day", "2026-09-18", "2026-10-21", False),
        ("2026-09-19T09:00:00+08:00", "2026-09-19T09:00:00+08:00",
         "day", "2026-09-19", "2026-10-21", False),
        ("2026-09-20T15:00:00+08:00", "2026-09-20T15:00:00+08:00",
         "night", "2026-09-21", "2026-10-21", False),
        ("2026-09-19T04:59:00+08:00", "2026-09-19T04:59:00+08:00",
         "night", "2026-09-21", "2026-10-21", True),
        ("2026-09-16T13:29:59+08:00", "2026-09-16T13:30:00+08:00",
         "day", "2026-09-16", "2026-09-16", False),
        ("2026-09-16T13:30:00+08:00", "2026-09-16T13:30:00+08:00",
         "day", "2026-09-16", "2026-10-21", True),
        ("2026-09-18T15:00:00+08:00", "2026-09-18T15:00:00+08:00",
         "night", "2026-09-21", "2026-10-21", True),
        ("2026-09-18T13:35:00+08:00", "2026-09-18T13:35:00+08:00",
         "day", "2026-09-18", "2026-10-21", True),
    ],
)
def test_required_hedge_first_book_deadline_obeys_event_and_session_clock(
    event_at: str, received_at: str, session: str,
    trade_date: str, expiry: str, expected: bool,
) -> None:
    reference = first_required_tick_reference_ns(
        first_required_tick_monotonic_ns=0,
        tick=_required_hedge_tick(event_at, received_at),
        required_book_code="TMFJ6",
        required_book_last_trading_date=date.fromisoformat(expiry),
        capture_session=session,
        capture_trade_date=date.fromisoformat(trade_date),
        maximum_age_seconds=2.0,
    )
    assert bool(reference) is expected


def test_options_worker_without_required_hedge_keeps_first_book_unknown() -> None:
    assert first_required_tick_reference_ns(
        first_required_tick_monotonic_ns=0,
        tick=_required_hedge_tick(),
        required_book_code=None,
        required_book_last_trading_date=None,
        capture_session="day",
        capture_trade_date=date(2026, 9, 18),
        maximum_age_seconds=2.0,
    ) == 0
    reference = bidask_watchdog_reference_ns(
        first_book_monotonic_ns=0,
        last_required_book_monotonic_ns=0,
        active_session_start_monotonic_ns=10_000_000_000,
    )
    assert not bidask_stream_stale(
        now_monotonic_ns=610_000_000_000,
        last_book_monotonic_ns=reference,
        in_capture_session=True,
    )


def test_taifex_audit_uses_strategy_hedge_tail_not_other_workers() -> None:
    manifest = {
        "worker_index": 0,
        "capture_session": "day",
        "strategy_simulation": {"enabled": True},
        "selection": {"resolved_hedge_future_code": "TMFJ6"},
        "contract_metadata": [
            {"code": "TMFJ6", "last_trading_date": "2026-10-21"}
        ],
        "finished_at_utc": "2026-09-18T05:45:00+00:00",
    }
    books = pl.DataFrame(
        {
            "worker_index": [0, 1],
            "code": ["TMFJ6", "TXO123"],
            "receive_ts_ns": [
                int(datetime.fromisoformat("2026-09-18T01:24:41+00:00").timestamp() * 1e9),
                int(datetime.fromisoformat("2026-09-18T05:44:59+00:00").timestamp() * 1e9),
            ],
        }
    )
    assert strategy_hedge_tail_gap_seconds(manifest, books) == pytest.approx(
        4 * 3600 + 20 * 60 + 19
    )
    assert strategy_hedge_tail_gap_seconds(
        {**manifest, "strategy_simulation": {"enabled": False}}, books
    ) is None


def test_taifex_audit_caps_expiring_hedge_at_official_1330() -> None:
    manifest = {
        "worker_index": 0,
        "capture_session": "day",
        "strategy_simulation": {"enabled": True},
        "selection": {"resolved_hedge_future_code": "TMFI6"},
        "contract_metadata": [
            {"code": "TMFI6", "last_trading_date": "2026-09-16"}
        ],
        "finished_at_utc": "2026-09-16T05:45:05+00:00",
    }
    books = pl.DataFrame(
        {
            "worker_index": [0],
            "code": ["TMFI6"],
            "receive_ts_ns": [
                int(datetime.fromisoformat("2026-09-16T05:29:54+00:00").timestamp() * 1e9)
            ],
        }
    )
    assert strategy_hedge_tail_gap_seconds(manifest, books) == pytest.approx(6.0)


@pytest.mark.parametrize("with_worker", [False, True])
@pytest.mark.parametrize("length", [1, 2, 101, 1000])
def test_streaming_capture_metrics_match_full_eager_population(tmp_path, monkeypatch, with_worker, length):
    """Keep nearest-quantile ties, NULL simtrade and full valid population."""
    receive = [1_800_000_000_000_000_000 + i * 1000001 for i in range(length)]
    books = pl.DataFrame({
        "code": ["TX" if i % 2 else "TXO" for i in range(length)],
        "worker_index": [i % 2 for i in range(length)],
        "receive_ts_ns": receive,
        "exchange_ts_ns": [v - ((i % 17) - 2) * 1000003 for i, v in enumerate(receive)],
        "simtrade": [True if i % 9 == 1 else None if i % 7 == 2 else False for i in range(length)],
        "bid_price_1": [0. if i % 13 == 3 else 100. for i in range(length)],
        "ask_price_1": [99. if i % 11 == 4 else 101. for i in range(length)],
        "bid_volume_1": [0 if i % 5 == 2 else 1 for i in range(length)],
        "ask_volume_1": [0 if i % 3 == 1 else 2 for i in range(length)],
        # Unused deep-book payload must not cross the Python collect boundary.
        "unused_deep_book": ["0123456789" * 100 for _ in range(length)],
    })
    if not with_worker:
        books = books.drop("worker_index")
    path = tmp_path / "books.parquet"
    books.write_parquet(path, row_group_size=13)
    valid = books.filter(
        (~pl.col("simtrade").fill_null(False)) & (pl.col("bid_price_1") > 0.)
        & (pl.col("ask_price_1") >= pl.col("bid_price_1"))
        & (pl.col("bid_volume_1") > 0) & (pl.col("ask_volume_1") > 0)
    )
    transport = (valid["receive_ts_ns"] - valid["exchange_ts_ns"]).cast(pl.Float64) / 1e6
    expected = {
        "contracts": books["code"].n_unique(), "book_rows": length,
        "valid_book_rows": valid.height, "valid_book_fraction": valid.height / length,
        "transport_delay_ms_p50": float(transport.quantile(.5, "nearest")),
        "transport_delay_ms_p99": float(transport.quantile(.99, "nearest")),
        "receive_ts_min_ns": int(valid["receive_ts_ns"].min()),
        "receive_ts_max_ns": int(valid["receive_ts_ns"].max()),
        "strategy_hedge_tail_gap_seconds": None,
    }
    collected = []
    original = pl.LazyFrame.collect
    manifests = [{"contract_metadata": [{"code": code} for code in books["code"].unique()]}]

    def collect_projected(query, *args, **kwargs):
        frame = original(query, *args, **kwargs)
        assert "unused_deep_book" not in frame.columns
        # Small eager Series operations internally use LazyFrame.collect too.
        if kwargs.get("engine") == "streaming":
            collected.append((frame.height, frame.width))
        return frame

    monkeypatch.setattr(pl.LazyFrame, "collect", collect_projected)
    assert capture_book_metrics(manifests, pl.scan_parquet(path)) == expected
    assert len(collected) == 2 and all(height <= 2 and width <= 5 for height, width in collected)


def test_streaming_capture_metrics_reject_missing_contracts_without_fabrication():
    books = pl.DataFrame({"code": ["TX"], "receive_ts_ns": [10]})
    with pytest.raises(RuntimeError, match=r"captured books miss subscribed contracts: \['TXO'\]"):
        capture_book_metrics([{"contract_metadata": [{"code": "TXO"}]}], books.lazy())


def test_streaming_capture_metrics_reject_all_invalid_books():
    books = pl.DataFrame({"code": ["TX"], "receive_ts_ns": [10], "exchange_ts_ns": [1],
                          "simtrade": [True], "bid_price_1": [100.], "ask_price_1": [101.],
                          "bid_volume_1": [1], "ask_volume_1": [1]})
    with pytest.raises(RuntimeError, match="capture has no valid non-crossed best BidAsk"):
        capture_book_metrics([{"contract_metadata": [{"code": "TX"}]}], books.lazy())


@pytest.mark.parametrize("stale", [False, True])
def test_streaming_capture_metrics_preserve_worker_hedge_tail_gate(stale):
    from scripts.audit_shioaji_taifex_bidask_capture import BIDASK_STALE_TIMEOUT_SECONDS
    finish = datetime.fromisoformat("2026-10-15T05:45:05+00:00")
    gap = BIDASK_STALE_TIMEOUT_SECONDS + (1 if stale else 0)
    receive = int((finish.timestamp() - gap) * 1e9)
    books = pl.DataFrame({"worker_index": [0, 1, 0], "code": ["TX", "TX", "TX"],
        "receive_ts_ns": [receive, int(finish.timestamp() * 1e9), receive - 1000000000],
        "exchange_ts_ns": [receive - 1, int(finish.timestamp() * 1e9), receive - 1000000001],
        "simtrade": [False] * 3, "bid_price_1": [100.] * 3, "ask_price_1": [101.] * 3,
        "bid_volume_1": [1] * 3, "ask_volume_1": [1] * 3})
    manifest = {"worker_index": 0, "capture_session": "day", "strategy_simulation": {"enabled": True},
        "selection": {"resolved_hedge_future_code": "TX"},
        "contract_metadata": [{"code": "TX", "last_trading_date": "2026-10-21"}],
        "finished_at_utc": finish.isoformat()}
    if stale:
        with pytest.raises(RuntimeError, match="strategy hedge BidAsk stream ended before capture close"):
            capture_book_metrics([manifest], books.lazy())
    else:
        assert capture_book_metrics([manifest], books.lazy())["strategy_hedge_tail_gap_seconds"] == gap


class Payload:
    def __init__(self, values: dict[str, object]) -> None:
        self.values = values

    def to_dict(self) -> dict[str, object]:
        return dict(self.values)


def test_market_cap_universe_combines_twse_and_tpex_company_stocks() -> None:
    output = build_universe(
        [
            {
                "公司代號": "2330",
                "公司簡稱": "台積電",
                "已發行普通股數或TDR原股發行股數": "1000",
            },
            {
                "公司代號": "2317",
                "公司簡稱": "鴻海",
                "已發行普通股數或TDR原股發行股數": "2000",
            },
        ],
        [
            {"Date": "1150717", "Code": "2330", "ClosingPrice": "1000"},
            {"Date": "1150717", "Code": "2317", "ClosingPrice": "100"},
            # ETF/non-company quote must be excluded by the company master join.
            {"Date": "1150717", "Code": "0050", "ClosingPrice": "200"},
        ],
        [
            {
                "SecuritiesCompanyCode": "6488",
                "CompanyAbbreviation": "環球晶",
            }
        ],
        [
            {
                "Date": "1150717",
                "SecuritiesCompanyCode": "6488",
                "ClosePrice": "500",
                "Capitals": "1000",
                "MarketValue": "0.8",
            }
        ],
        count=2,
    )
    assert output["symbol"].to_list() == ["2330", "6488"]
    assert output["market_cap_rank"].to_list() == [1, 2]
    assert output["market"].to_list() == ["twse", "tpex"]


@pytest.mark.parametrize("reader", [normalize_tick, normalize_book])
@pytest.mark.parametrize(("value", "expected"), [
    (None, None), ("0", None), ("False", None), (2, None), (0.0, None),
    (True, True), (False, False), (1, True), (0, False),
])
def test_stock_capture_preserves_explicit_flags_only(reader, value, expected, tmp_path):
    data = {"code": "2330", "date": date(2026, 7, 20), "datetime": datetime(2026, 7, 20, 9, 1)}
    args = dict(event_seq=1, worker_index=0, receive_ts_ns=10, receive_monotonic_ns=3)
    missing = reader("TSE", Payload(data), **args)
    marked = reader("TSE", Payload(dict(data, simtrade=value, suspend=value, intraday_odd=value)), **args)
    names = ("simtrade", "suspend", "intraday_odd")
    path = tmp_path / "flags.parquet"
    pl.DataFrame([{n: r[n] for n in names} for r in [missing, marked]],
                 schema={n: pl.Boolean for n in names}).write_parquet(path)
    unknown, saved = pl.read_parquet(path).rows()
    assert all(flag is None for flag in unknown)
    assert all(flag is expected for flag in saved)


def test_tick_and_book_normalization_preserve_event_and_receive_time() -> None:
    event_dt = datetime(2026, 7, 20, 9, 0, 1, 123456)
    common = {
        "code": "2330",
        "date": date(2026, 7, 20),
        "time": time(9, 0, 1, 123456),
        "datetime": event_dt,
    }
    tick = normalize_tick(
        "TSE",
        Payload(
            {
                **common,
                "open": Decimal("1000"),
                "avg_price": Decimal("1001"),
                "close": Decimal("1002"),
                "high": Decimal("1003"),
                "low": Decimal("999"),
                "amount": Decimal("1002000"),
                "total_amount": Decimal("2000000"),
                "volume": 1,
                "total_volume": 2,
                "tick_type": 1,
                "chg_type": 2,
                "price_chg": Decimal("2"),
                "pct_chg": 20,
            }
        ),
        event_seq=7,
        worker_index=0,
        receive_ts_ns=10,
        receive_monotonic_ns=20,
    )
    assert tick["code"] == "2330"
    assert tick["close"] == 1002.0
    assert tick["event_seq"] == 7
    assert tick["receive_ts_ns"] == 10

    book = normalize_book(
        "TSE",
        Payload(
            {
                **common,
                "bid_price": [Decimal("1001"), Decimal("1000")],
                "bid_volume": [1, 2],
                "diff_bid_vol": [1, -1],
                "ask_price": [Decimal("1002"), Decimal("1003")],
                "ask_volume": [3, 4],
                "diff_ask_vol": [0, 2],
            }
        ),
        event_seq=8,
        worker_index=0,
        receive_ts_ns=11,
        receive_monotonic_ns=21,
    )
    assert book["bid_price_1"] == 1001.0
    assert book["ask_volume_2"] == 4
    assert book["bid_price_5"] is None


def test_fop_normalization_derives_trade_date_and_preserves_five_levels() -> None:
    event_dt = datetime(2026, 8, 7, 8, 45, 1, 123456)
    tick = normalize_fop_tick(
        Payload(
            {
                "code": "TXFH6",
                "datetime": event_dt,
                "open": Decimal("20000"),
                "close": Decimal("20001"),
                "high": Decimal("20002"),
                "low": Decimal("19999"),
                "volume": 2,
                "total_volume": 10,
                "underlying_price": Decimal("20001"),
            }
        ),
        event_seq=1,
        worker_index=0,
        receive_ts_ns=100,
        receive_monotonic_ns=200,
    )
    book = normalize_fop_book(
        Payload(
            {
                "code": "TX1H6",
                "datetime": event_dt,
                "bid_price": [100, 99, 98, 97, 96],
                "bid_volume": [1, 2, 3, 4, 5],
                "ask_price": [101, 102, 103, 104, 105],
                "ask_volume": [6, 7, 8, 9, 10],
            }
        ),
        event_seq=2,
        worker_index=0,
        receive_ts_ns=101,
        receive_monotonic_ns=201,
    )
    assert tick["trade_date"] == date(2026, 8, 7)
    assert tick["close"] == 20001.0
    assert book["trade_date"] == date(2026, 8, 7)
    assert book["bid_price_1"] == 100.0
    assert book["ask_volume_5"] == 10


def test_fop_night_session_is_assigned_to_following_trading_date() -> None:
    monday_night = datetime(2026, 8, 10, 15, 0, 1)
    saturday_early = datetime(2026, 8, 15, 2, 0, 1)
    saturday_close_grace = datetime(2026, 8, 15, 5, 0, 4)
    saturday_final_snapshot = datetime(2026, 8, 15, 5, 0, 5)
    for event_dt, expected in (
        (monday_night, date(2026, 8, 11)),
        (saturday_early, date(2026, 8, 17)),
        (saturday_close_grace, date(2026, 8, 17)),
        (saturday_final_snapshot, date(2026, 8, 17)),
    ):
        tick = normalize_fop_tick(
            Payload({"code": "TXFH6", "datetime": event_dt, "close": 20_000}),
            event_seq=1,
            worker_index=0,
            receive_ts_ns=100,
            receive_monotonic_ns=200,
        )
        book = normalize_fop_book(
            Payload(
                {
                    "code": "TXFH6",
                    "datetime": event_dt,
                    "bid_price": [19_999],
                    "bid_volume": [1],
                    "ask_price": [20_001],
                    "ask_volume": [1],
                }
            ),
            event_seq=2,
            worker_index=0,
            receive_ts_ns=101,
            receive_monotonic_ns=201,
        )
        assert tick["trade_date"] == expected
        assert book["trade_date"] == expected


def test_option_strip_is_paired_bounded_and_nearest_atm() -> None:
    class Base:
        def __init__(self, code: str) -> None:
            self.code = code

    class Info:
        def __init__(self, expiry: date, strike: float, right: str) -> None:
            self.delivery_date = expiry
            self.last_trading_date = expiry
            self.strike_price = strike
            self.option_right = right
            self.base = Base(f"{expiry:%m%d}-{strike:.0f}-{right}")

    infos = [
        Info(expiry, strike, right)
        for expiry in (date(2026, 8, 7), date(2026, 8, 12), date(2026, 8, 19))
        for strike in (19_900.0, 20_000.0, 20_100.0)
        for right in ("C", "P")
    ]
    selected = select_option_strip(
        infos,
        trade_date=date(2026, 8, 6),
        underlying_reference=20_030.0,
        expiry_count=2,
        strikes_per_expiry=2,
    )
    assert len(selected) == 8
    assert {item.delivery_date for item in selected} == {
        date(2026, 8, 7),
        date(2026, 8, 12),
    }
    assert {item.strike_price for item in selected} == {20_000.0, 20_100.0}


def test_balanced_option_strips_keep_only_nearest_monthly_and_weekly() -> None:
    class Base:
        def __init__(self, code: str) -> None:
            self.code = code

    class Info:
        def __init__(self, root: str, expiry: date, strike: float, right: str) -> None:
            self.root = root
            self.delivery_date = expiry
            self.last_trading_date = expiry
            self.strike_price = strike
            self.option_right = right
            self.base = Base(f"{root}-{expiry:%m%d}-{strike:.0f}-{right}")

    infos = [
        Info(root, expiry, strike, right)
        for root, expiry in (
            ("TX2", date(2026, 8, 12)),
            ("TXV", date(2026, 8, 14)),
            ("TXO", date(2026, 8, 19)),
            ("TXO", date(2026, 9, 16)),
        )
        for strike in (19_900.0, 20_000.0, 20_100.0)
        for right in ("C", "P")
    ]
    selected = select_balanced_option_strips(
        infos,
        trade_date=date(2026, 8, 11),
        underlying_reference=20_030.0,
        monthly_expiry_count=1,
        weekly_expiry_count=1,
        strikes_per_expiry=3,
        max_pairs=5,
    )
    assert len(selected) == 10
    selected_series = {(item.root, item.delivery_date) for item in selected}
    assert selected_series == {
        ("TX2", date(2026, 8, 12)),
        ("TXO", date(2026, 8, 19)),
    }
    assert all(item.strike_price in {19_900.0, 20_000.0, 20_100.0} for item in selected)


def test_contract_partition_keeps_pairs_and_reserves_two_futures_on_worker_zero() -> (
    None
):
    futures = ["TX", "MTX"]
    options = [f"pair-{pair}-{right}" for pair in range(149) for right in ("C", "P")]
    partitions = [
        partition_contract_infos(
            futures_infos=futures,
            option_infos=options,
            worker_index=worker,
            workers=3,
        )
        for worker in range(3)
    ]
    assert [len(items) for items in partitions] == [100, 100, 100]
    assert partitions[0][:2] == futures
    assert not ({"TX", "MTX"} & set(partitions[1] + partitions[2]))
    observed_options = [
        item for items in partitions for item in items if item not in futures
    ]
    assert observed_options == options
    for items in partitions:
        option_items = [item for item in items if item not in futures]
        assert all(
            option_items[index].rsplit("-", 1)[0]
            == option_items[index + 1].rsplit("-", 1)[0]
            for index in range(0, len(option_items), 2)
        )


def test_held_option_pair_is_pinned_to_strategy_worker_without_growing_selection(
    tmp_path: Path,
) -> None:
    class Base:
        def __init__(self, code: str) -> None:
            self.code = code

    class Info:
        def __init__(self, strike: float, right: str) -> None:
            self.root = "TXV"
            self.delivery_date = date(2026, 8, 14)
            self.last_trading_date = self.delivery_date
            self.strike_price = strike
            self.option_right = right
            self.base = Base(f"TXV-{strike:.0f}-{right}")

    infos = [
        Info(strike, right)
        for strike in (44_900.0, 45_000.0, 45_100.0)
        for right in ("C", "P")
    ]
    selected = infos[2:]
    prioritized = prioritize_required_option_pairs(
        infos,
        selected,
        trade_date=date(2026, 8, 13),
        required_codes=("TXV-44900-C",),
        priority_pair_capacity=1,
    )

    assert len(prioritized) == len(selected) == 4
    assert [item.base.code for item in prioritized[:2]] == [
        "TXV-44900-C",
        "TXV-44900-P",
    ]
    worker_zero = partition_contract_infos(
        futures_infos=["TX", "TMF"],
        option_infos=prioritized,
        worker_index=0,
        workers=2,
        contracts_per_worker=4,
    )
    assert [item.base.code for item in worker_zero[2:]] == [
        "TXV-44900-C",
        "TXV-44900-P",
    ]

    state_dir = tmp_path / "state"
    state_dir.mkdir()
    (state_dir / "state.json").write_text(
        json.dumps(
            {
                "strategies": {
                    "long": {
                        "option_positions": {
                            "TXV-44900-C": 1,
                            "ignored-flat": 0,
                        },
                        "pending_option_roll": {
                            "legs": [
                                {
                                    "old_code": "TXV-44900-C",
                                    "new_code": "TXV-45000-C",
                                }
                            ]
                        },
                    },
                    "short": {"option_positions": {"TXV-44900-P": -2}},
                }
            }
        ),
        encoding="utf-8",
    )
    assert load_held_option_codes(state_dir) == (
        "TXV-44900-C",
        "TXV-44900-P",
    )
    assert load_required_option_codes(state_dir) == (
        "TXV-44900-C",
        "TXV-44900-P",
        "TXV-45000-C",
    )


def test_missing_held_option_contract_fails_selection_closed() -> None:
    with pytest.raises(RuntimeError, match="held option contracts are unavailable"):
        prioritize_required_option_pairs(
            [],
            [],
            trade_date=date(2026, 8, 13),
            required_codes=("TXV-MISSING",),
            priority_pair_capacity=49,
        )


def test_part_writer_uses_atomic_partitioned_parquet(tmp_path: Path) -> None:
    writer = PartWriter(
        tmp_path,
        "book_events",
        BOOK_SCHEMA,
        worker_index=0,
        capture_id="capture_a",
        flush_rows=1,
        flush_seconds=60.0,
    )
    event_dt = datetime(2026, 7, 20, 9, 0, 1)
    row = normalize_book(
        "TSE",
        Payload(
            {
                "code": "2330",
                "date": date(2026, 7, 20),
                "time": event_dt.time(),
                "datetime": event_dt,
                "bid_price": [1000] * 5,
                "bid_volume": [1] * 5,
                "diff_bid_vol": [0] * 5,
                "ask_price": [1001] * 5,
                "ask_volume": [1] * 5,
                "diff_ask_vol": [0] * 5,
            }
        ),
        event_seq=1,
        worker_index=0,
        receive_ts_ns=1,
        receive_monotonic_ns=2,
    )
    writer.append(row)
    writer.maybe_flush()
    paths = list(tmp_path.rglob("*.parquet"))
    assert len(paths) == 1
    assert "trade_date=2026-07-20" in str(paths[0])
    assert "hour=09" in str(paths[0])
    assert paths[0].name.startswith("capture=capture_a-worker=00-")
    output = pl.read_parquet(paths[0])
    assert output.height == 1
    assert output["code"].item() == "2330"
    assert not list(tmp_path.rglob("*.tmp"))


def test_event_sink_rejects_cached_event_from_another_trade_date(
    tmp_path: Path,
) -> None:
    sink = EventSink(
        tmp_path,
        worker_index=0,
        capture_id="capture_scoped",
        queue_size=10,
        flush_rows=1,
        flush_seconds=60.0,
        stale_ms=2_000.0,
        accepted_trade_date=date(2026, 8, 27),
    )
    sink.enqueue(
        "book",
        {
            "trade_date": date(2026, 8, 26),
        },
    )

    assert sink.queue.empty()
    assert sink.stats.out_of_scope_events == 1


def test_capture_part_selection_excludes_same_day_previous_run(tmp_path: Path) -> None:
    partition = tmp_path / "ticks" / "trade_date=2026-07-22" / "hour=09"
    partition.mkdir(parents=True)
    old = partition / "capture=old-worker=00-part=000001-1.parquet"
    current = partition / "capture=current-worker=00-part=000001-2.parquet"
    old.touch()
    current.touch()
    manifests = [
        {
            "schema_version": 3,
            "capture_id": "current",
            "worker_index": 0,
            "tick_parts": 1,
        }
    ]

    selected = select_capture_part_paths(
        capture_root=tmp_path,
        kind="ticks",
        trade_date="2026-07-22",
        manifests=manifests,
    )

    assert selected == [current]


def test_capture_part_count_includes_cross_date_cached_initial_part(
    tmp_path: Path,
) -> None:
    previous_partition = tmp_path / "book_events" / "trade_date=2026-07-21" / "hour=13"
    target_partition = tmp_path / "book_events" / "trade_date=2026-07-22" / "hour=15"
    previous_partition.mkdir(parents=True)
    target_partition.mkdir(parents=True)
    cached = (
        previous_partition
        / "capture=current-worker=00-part=000001-1.parquet"
    )
    current = (
        target_partition
        / "capture=current-worker=00-part=000002-2.parquet"
    )
    cached.touch()
    current.touch()
    manifests = [
        {
            "schema_version": 3,
            "capture_id": "current",
            "worker_index": 0,
            "trade_date": "2026-07-22",
            "book_parts": 2,
        }
    ]

    selected = select_capture_part_paths(
        capture_root=tmp_path,
        kind="book_events",
        trade_date="2026-07-22",
        manifests=manifests,
    )

    assert selected == [current]


def test_capture_manifest_groups_prefer_session_receipts_over_day_mirror(
    tmp_path: Path,
) -> None:
    root = tmp_path / "manifests" / "trade_date=2026-08-12"
    for session, capture_id in (("day", "day_capture"), ("night", "night_capture")):
        target = root / f"session={session}"
        target.mkdir(parents=True)
        (target / "worker=00.json").write_text(
            json.dumps(
                {
                    "schema_version": 3,
                    "capture_id": capture_id,
                    "worker_index": 0,
                }
            )
        )
    (root / "worker=00.json").write_text(
        (root / "session=day" / "worker=00.json").read_text()
    )

    groups = read_capture_manifest_groups(tmp_path, "2026-08-12")

    assert [session for session, _manifests in groups] == ["night", "day"]
    assert [manifests[0]["capture_id"] for _session, manifests in groups] == [
        "night_capture",
        "day_capture",
    ]


def test_legacy_capture_part_selection_uses_manifest_write_window(
    tmp_path: Path,
) -> None:
    partition = tmp_path / "ticks" / "trade_date=2026-07-22" / "hour=09"
    partition.mkdir(parents=True)
    old = partition / "worker=00-part=000001-1784680200000000000.parquet"
    current = partition / "worker=00-part=000001-1784683800000000000.parquet"
    old.touch()
    current.touch()
    manifests = [
        {
            "schema_version": 2,
            "worker_index": 0,
            "tick_parts": 1,
            "started_at_utc": "2026-07-22T01:00:00+00:00",
            "finished_at_utc": "2026-07-22T02:00:00+00:00",
        }
    ]

    selected = select_capture_part_paths(
        capture_root=tmp_path,
        kind="ticks",
        trade_date="2026-07-22",
        manifests=manifests,
    )

    assert selected == [current]
