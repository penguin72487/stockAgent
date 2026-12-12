#!/usr/bin/env python3
"""Backfill the read-only 0050, 2330, and continuous-TX dashboard baselines.

No broker order or Shioaji request is made.  Completed stock sessions come
from the retained official daily files, the current stock open comes from the
same-session snapshot parquet, and TX uses the locally captured executable
front-month book.  The output is a small immutable origin/mark file consumed
by the dashboard; it never mutates the running paper-execution state.
"""

from __future__ import annotations

import argparse
from datetime import date, datetime, time, timedelta, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import sys
import tempfile
from typing import Any, Mapping
from zoneinfo import ZoneInfo

import polars as pl

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from stockagent.live.benchmark_accounting import (  # noqa: E402
    DAILY_RETURN_BASIS_PREVIOUS_CLOSE,
    MARKET_BENCHMARK_ACCOUNTING_CONTRACT_VERSION,
    TX_FULLY_COLLATERALIZED_CAPITAL_BASIS,
    previous_close_return,
)
from stockagent.live.benchmark_history_projection import (  # noqa: E402
    write_benchmark_projection,
)
from stockagent.data import polars_io
from stockagent.data.parquet_lineage import ParquetLineage, receipt_fields
from stockagent.data.partitioned_parquet import resolve_source, source_exists
from stockagent.live.tw_day_trade_dashboard import (  # noqa: E402
    BENCHMARK_HISTORY_FILENAME,
)
from stockagent.live.tw_day_trade_simulation import (  # noqa: E402
    DEFAULT_TAIFEX_INDEX_FINAL_SETTLEMENT_PATH,
    STOCK_BENCHMARKS,
    TX_CONTINUOUS_BENCHMARK_ID,
    TwDayTradeSimulationEngine,
)
from stockagent.data.tw_index_futures import (  # noqa: E402
    TAIFEX_INDEX_FUTURES_MULTIPLIERS,
)
from stockagent.research.taifex_transaction_tax import (  # noqa: E402
    stock_index_futures_tax_rate,
    taifex_tax_per_contract_twd,
)


TAIPEI = ZoneInfo("Asia/Taipei")
TX_FEE_PER_SIDE_TWD = 60.0
DEFAULT_TWSE_DAILY_OHLCV_PATH = Path(
    "/srv/stockagent-live/data_tw_public/twse_daily_ohlcv.parquet"
)
DEFAULT_TPEX_DAILY_OHLCV_PATH = Path(
    "/srv/stockagent-live/data_tw_public/tpex_daily_ohlcv.parquet"
)
DEFAULT_TX_HISTORY_ROOT = Path("data_tw_index_futures/shioaji_history/TXFR1")
DEFAULT_TX_DAY_SESSION_PATH = Path("data_tw_index_futures/day_session_contracts.parquet")
TX_SESSION_MINUTES = 300


class MissingOfficialMonthlyExpiry(RuntimeError):
    """The completed-settlement archive has no future monthly expiry yet."""


class IncompleteTXCapture(ValueError):
    """An unambiguously interrupted capture is not a completed source."""

    def __init__(self, paths: list[Path], claimed_contract: dict[str, Any] | None):
        super().__init__(f"incomplete FOP capture manifest: {', '.join(map(str, paths))}")
        self.claimed_contract = claimed_contract


class _OfflineBenchmarkEngine(TwDayTradeSimulationEngine):
    """Apply the native valuation rules without a second temporary journal."""

    def _append_benchmark_mark(self, benchmark, *, now) -> None:
        # The canonical builder captures this exact state in
        # _tx_engine_history_mark, validates the full grid, then durably
        # publishes one history and its projection. A second fsync per
        # minute in a disposable directory does not certify anything.
        return None


BENCHMARK_HISTORY_MARK_FIELDS = frozenset(
    {
        "benchmark_id", "label", "instrument_type", "symbol", "logical_code",
        "contract_code", "contract_delivery_month", "quantity", "adjusted_quantity",
        "entry_price", "entry_at", "origin_entry_price", "origin_entry_at",
        "initial_capital_twd", "capital_basis", "multiplier_twd_per_point",
        "recorded_at", "minute", "session_date", "last_mark_price",
        "last_mark_at", "last_quote_at", "total_equity_twd", "performance_pnl_twd",
        "gross_pnl_twd", "net_pnl_twd", "return_fraction", "return_pct",
        "buy_hold_wealth_index", "settled_buy_hold_wealth_index",
        "daily_return_fraction", "daily_return_pct", "daily_return_basis",
        "daily_return_reference_price", "daily_return_previous_close",
        "daily_return_previous_close_date", "daily_return_previous_close_source",
        "return_type", "holding_period", "tracking_costs_excluded_from_return",
        "benchmark_accounting_contract_version", "fixed_fees_twd",
        "transaction_tax_twd", "liquidation_cost_twd", "estimated_entry_cost_twd",
        "estimated_fixed_fees_twd", "estimated_transaction_tax_twd",
        "estimated_liquidation_cost_twd", "estimated_tracking_cost_twd",
        "current_contract_notional_twd", "fully_collateralized_account_equity_twd",
        "collateral_coverage_ratio", "maximum_leverage", "roll_count", "last_roll_at",
        "last_roll_funding_flow_twd", "last_margin_top_up_twd",
        "last_margin_withdrawal_twd", "cumulative_external_funding_flow_twd",
        "cumulative_margin_top_up_twd", "cumulative_margin_withdrawal_twd",
        "total_return_contract", "corporate_action_factor", "corporate_action_count",
        "last_corporate_action_date", "corporate_action_coverage",
        "corporate_action_status", "corporate_action_coverage_end", "source",
        "valuation_source", "valuation_stale", "fresh_quote_in_minute",
        "last_quote_carried", "historical_minute_replay", "minute_valuation_contract",
        "fresh_trade_position_count", "last_trade_carried_position_count",
        "missing_price_position_count", "fresh_trade_notional_coverage_ratio",
        "valuation_executable", "benchmark_origin_rebased",
        "benchmark_origin_session_date", "counterfactual_open_replay", "replay_basis",
    }
)


def _compact_benchmark_mark(row: Mapping[str, Any]) -> dict[str, Any]:
    """Remove repeated state that neither charting nor row-level audit consumes."""

    return {key: value for key, value in row.items() if key in BENCHMARK_HISTORY_MARK_FIELDS}


def _sha256(path: Path) -> str:
    from stockagent.live.paper_journal import open_paper_journal
    digest = hashlib.sha256()
    with open_paper_journal(path) as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _atomic_json(
    path: Path,
    payload: Mapping[str, Any],
    *,
    compact: bool = False,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + f".{os.getpid()}.tmp")
    temporary.write_text(
        json.dumps(
            payload,
            ensure_ascii=False,
            indent=None if compact else 2,
            separators=(",", ":") if compact else None,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    os.replace(temporary, path)


def _write_json_if_semantically_changed(
    path: Path,
    payload: Mapping[str, Any],
    *,
    compact: bool = False,
    volatile_fields: frozenset[str] = frozenset({"created_at"}),
) -> bool:
    """Avoid publishing an identical benchmark for live-state metadata churn."""

    def semantic(value: Mapping[str, Any]) -> dict[str, Any]:
        stable = {key: item for key, item in value.items() if key not in volatile_fields}
        provenance = stable.get("provenance")
        if isinstance(provenance, Mapping):
            # The live engine updates unrelated fields in state.json while the
            # historical marks, origins and verified market inputs stay equal.
            # Keep the old source hash with the unchanged published bytes.
            stable["provenance"] = {
                key: item for key, item in provenance.items() if key != "state_sha256"
            }
        return stable

    if path.is_file():
        try:
            existing = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            existing = None
        if isinstance(existing, Mapping):
            if semantic(existing) == semantic(payload):
                return False
    _atomic_json(path, payload, compact=compact)
    return True


def _finite(value: object) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _minute(value: datetime) -> str:
    return value.replace(second=0, microsecond=0).isoformat(timespec="minutes")


def _mark_base(
    *,
    benchmark_id: str,
    label: str,
    instrument_type: str,
    observed: datetime,
) -> dict[str, Any]:
    return {
        "benchmark_id": benchmark_id,
        "label": label,
        "instrument_type": instrument_type,
        "recorded_at": observed.isoformat(timespec="seconds"),
        "minute": _minute(observed),
        "session_date": observed.date().isoformat(),
        "benchmark_origin_rebased": True,
        "benchmark_origin_session_date": observed.date().isoformat(),
        "counterfactual_open_replay": False,
        "replay_basis": "cross_session_buy_and_hold_from_previous_close",
        "holding_period": "cross_session_buy_and_hold",
        "daily_return_basis": DAILY_RETURN_BASIS_PREVIOUS_CLOSE,
        "benchmark_accounting_contract_version": (
            MARKET_BENCHMARK_ACCOUNTING_CONTRACT_VERSION
        ),
        "tracking_costs_excluded_from_return": True,
        "valuation_stale": False,
    }


def _stock_daily_row(
    path: Path,
    trading_date: date,
    *,
    symbol: str,
    twse_daily_ohlcv_path: Path,
    tpex_daily_ohlcv_path: Path,
) -> dict[str, Any] | None:
    if source_exists(path):
        schema = polars_io.read_parquet_schema(path)
        columns = ["date", "open", "close"]
        columns.extend(
            name for name in ("adjclose", "data_source") if name in schema.names()
        )
        frame = (
            polars_io.scan_parquet(path)
            .filter(pl.col("date").cast(pl.Date) == trading_date)
            .with_columns(pl.col("date").cast(pl.Date))
            .select(columns)
            .collect()
        )
        if frame.height > 1:
            raise ValueError(
                f"duplicate per-symbol daily row for {symbol} on {trading_date}"
            )
        if frame.height == 1:
            return frame.row(0, named=True)

    return _official_stock_row(symbol, trading_date, twse_daily_ohlcv_path, tpex_daily_ohlcv_path)


def _official_stock_row(symbol, day, twse_path, tpex_path, *, preceding=False, after=None):
    """The physical base can coexist with a newer authoritative partition manifest."""
    def _price(column: str, alias: str) -> pl.Expr:
        return (
            pl.col(column)
            .cast(pl.String)
            .str.strip_chars()
            .str.replace_all(",", "")
            .cast(pl.Float64, strict=False)
            .alias(alias)
        )

    venue_specs = (
        (twse_path, "證券代號", "開盤價", "收盤價", "twse_daily_ohlcv"),
        (tpex_path, "代號", "開盤", "收盤", "tpex_daily_ohlcv"),
    )
    matches: list[dict[str, Any]] = []
    for aggregate_path, symbol_column, open_column, close_column, venue in venue_specs:
        if not source_exists(aggregate_path):
            continue
        clock = pl.col("date").cast(pl.Date)
        date_filter = (clock < day) if preceding else (clock == day)
        if after is not None:
            date_filter &= clock > after
        query = (
            polars_io.scan_parquet(aggregate_path)
            .filter(
                date_filter
                & (pl.col(symbol_column).cast(pl.String).str.strip_chars() == symbol)
            )
            .select(
                clock.alias("date"), pl.lit(venue).alias("data_source"),
                _price(open_column, "open"),
                _price(close_column, "close"),
            )
        )
        if preceding:
            query = query.sort("date",descending=True).head(2)
        matches.extend(query.collect(engine="streaming").to_dicts())
    if preceding and matches:
        last = max(r["date"] for r in matches)
        matches = [r for r in matches if r["date"]==last]
    if len(matches) > 1:
        raise ValueError(
            f"duplicate official aggregate row for {symbol} on {matches[0]['date']}"
        )
    if matches:
        # A published raw close is not an adjusted close. Mixing it with an
        # adjusted value from a different series creates a fictitious return.
        return {**matches[0], "adjclose": None}
    return None


def _stock_previous_daily_row(
    path: Path,
    trading_date: date,
    *,
    symbol: str,
    twse_daily_ohlcv_path: Path,
    tpex_daily_ohlcv_path: Path,
) -> dict[str, Any] | None:
    """Return the last actual trading row before ``trading_date``."""

    prior = None
    if source_exists(path):
        schema = polars_io.read_parquet_schema(path)
        columns = ["date", "open", "close"]
        columns.extend(
            name for name in ("adjclose", "data_source") if name in schema.names()
        )
        frame = (
            polars_io.scan_parquet(path)
            .filter(pl.col("date").cast(pl.Date) < trading_date)
            .with_columns(pl.col("date").cast(pl.Date))
            .select(columns)
            .sort("date")
            .tail(2)
            .collect()
        )
        if frame.height:
            prior = frame.row(-1, named=True)
            if frame.height==2 and frame["date"][0]==prior["date"]:
                raise ValueError(f"duplicate per-symbol preceding close for {symbol}")
            if prior["date"]==trading_date-timedelta(days=1):
                return prior
    return _official_stock_row(symbol,trading_date,twse_daily_ohlcv_path,tpex_daily_ohlcv_path,
        preceding=True,after=prior["date"] if prior else None) or prior


def _stock_daily_reference_price(
    previous: Mapping[str, Any],
    current: Mapping[str, Any] | None,
) -> float | None:
    """Map adjusted-close total return back onto today's raw price scale."""

    previous_close = _finite(previous.get("close"))
    previous_adjusted = _finite(previous.get("adjclose"))
    current_close = _finite((current or {}).get("close"))
    current_adjusted = _finite((current or {}).get("adjclose"))
    if (
        previous_adjusted is not None
        and previous_adjusted > 0.0
        and current_adjusted is not None
        and current_adjusted > 0.0
        and current_close is not None
        and current_close > 0.0
    ):
        return previous_adjusted / (current_adjusted / current_close)
    return previous_close if previous_close is not None and previous_close > 0.0 else None


def _current_open_rows(path: Path, trading_date: date) -> dict[str, float]:
    if not path.is_file():
        return {}
    frame = pl.read_parquet(path).filter(pl.col("trading_date") == trading_date)
    return {
        str(row["symbol"]): float(row["open_price"])
        for row in frame.to_dicts()
        if bool(row.get("snapshot_available"))
        and _finite(row.get("open_price")) is not None
        and float(row["open_price"]) > 0.0
    }


def _stock_mark(
    *,
    benchmark_id: str,
    symbol: str,
    label: str,
    quantity: int,
    entry_price: float,
    entry_at: datetime,
    entry_fee: float,
    mark_price: float,
    observed: datetime,
    buy_rate: float,
    sell_rate: float,
    fee_schedule: Any,
    source: str,
    corporate_action_factor: float,
    corporate_actions: list[dict[str, Any]],
    daily_reference_price: float,
    previous_close: float,
    previous_close_date: date,
    previous_close_source: str,
) -> dict[str, Any]:
    adjusted_quantity = quantity * corporate_action_factor
    liquidation_notional = adjusted_quantity * mark_price
    commission, tax = TwDayTradeSimulationEngine._stock_benchmark_order_cost(
        notional=liquidation_notional,
        commission_rate=buy_rate,
        tax_rate=max(0.0, sell_rate - buy_rate),
        fee_schedule=fee_schedule,
    )
    initial_capital = quantity * entry_price
    gross_pnl = liquidation_notional - initial_capital
    total_equity = initial_capital + gross_pnl
    daily_return_fraction, daily_return_pct = previous_close_return(
        mark_price,
        daily_reference_price,
    )
    row = _mark_base(
        benchmark_id=benchmark_id,
        label=label,
        instrument_type="stock_buy_and_hold",
        observed=observed,
    )
    row.update(
        {
            "benchmark_origin_session_date": entry_at.date().isoformat(),
            "symbol": symbol,
            "quantity": quantity,
            "adjusted_quantity": adjusted_quantity,
            "entry_price": entry_price,
            "entry_at": entry_at.isoformat(timespec="seconds"),
            "initial_capital_twd": initial_capital,
            "capital_basis": "one_board_lot_previous_close_notional",
            "initial_fixed_fees_twd": 0.0,
            "fixed_fees_twd": 0.0,
            "transaction_tax_twd": 0.0,
            "last_mark_price": mark_price,
            "last_mark_at": observed.isoformat(timespec="seconds"),
            "last_quote_at": observed.isoformat(timespec="seconds"),
            "liquidation_cost_twd": 0.0,
            "estimated_entry_cost_twd": entry_fee,
            "estimated_liquidation_cost_twd": commission + tax,
            "estimated_tracking_cost_twd": entry_fee + commission + tax,
            "performance_pnl_twd": gross_pnl,
            "gross_pnl_twd": gross_pnl,
            "net_pnl_twd": gross_pnl,
            "total_equity_twd": total_equity,
            "return_fraction": gross_pnl / initial_capital,
            "return_pct": gross_pnl / initial_capital * 100.0,
            "buy_hold_wealth_index": total_equity / initial_capital,
            "daily_return_fraction": daily_return_fraction,
            "daily_return_pct": daily_return_pct,
            "daily_return_reference_price": daily_reference_price,
            "daily_return_previous_close": previous_close,
            "daily_return_previous_close_date": previous_close_date.isoformat(),
            "daily_return_previous_close_source": previous_close_source,
            "return_type": "total_return",
            "total_return_contract": "official_ex_date_reference_reinvestment_v1",
            "corporate_action_factor": corporate_action_factor,
            "corporate_action_count": len(corporate_actions),
            "last_corporate_action_date": (
                corporate_actions[-1]["date"] if corporate_actions else None
            ),
            "corporate_action_coverage": True,
            "corporate_action_status": "official_reference_complete",
            "applied_corporate_actions": corporate_actions,
            "source": source,
            "valuation_source": (
                "gross_total_return_buy_and_hold_units_at_recorded_price"
            ),
        }
    )
    return row


def _tx_tax(price: float, trading_date: date) -> float:
    return taifex_tax_per_contract_twd(
        price,
        multiplier_twd_per_point=TAIFEX_INDEX_FUTURES_MULTIPLIERS["TX"],
        tax_rate=stock_index_futures_tax_rate(trading_date),
    )


def _tx_day_books(
    *,
    capture_root: Path,
    trading_date: date,
    contract_code: str,
    end_at: datetime,
) -> pl.DataFrame:
    partition = capture_root / "book_1s" / f"trade_date={trading_date.isoformat()}"
    if not partition.is_dir():
        raise FileNotFoundError(partition)
    start = datetime.combine(trading_date, time(8, 45), tzinfo=TAIPEI)
    start_ns = int(start.timestamp() * 1_000_000_000)
    end_ns = int(end_at.timestamp() * 1_000_000_000)
    # The book_1s writer partitions by the Taipei hour of snapshot_ts_ns
    # (not book_exchange_ts_ns). Never open an unrelated night-session part.
    local_end = end_at.astimezone(TAIPEI)
    if local_end.date() != trading_date or local_end < start:
        raise ValueError("TX benchmark end must lie in the selected day")
    parts = sorted(path for hour in range(start.hour, local_end.hour + 1)
                   for path in (partition / f"hour={hour:02d}").glob("*.parquet"))
    if not parts:
        raise FileNotFoundError(f"no day-session TX parts: {partition}")
    frame = (
        pl.scan_parquet(parts)
        .filter(
            (pl.col("code") == contract_code)
            & (pl.col("snapshot_ts_ns") >= start_ns)
            & (pl.col("snapshot_ts_ns") <= end_ns)
            & (~pl.col("stale"))
            & (~pl.col("suspend"))
            & (~pl.col("simtrade"))
            & (pl.col("bid_price_1") > 0.0)
            & (pl.col("ask_price_1") > 0.0)
            & (pl.col("bid_price_1") <= pl.col("ask_price_1"))
        )
        .select("snapshot_ts_ns", "bid_price_1", "ask_price_1")
        .sort("snapshot_ts_ns")
        .collect(engine="streaming")
    )
    if frame.is_empty():
        raise ValueError(
            f"no valid local TX book for {contract_code} on {trading_date}"
        )
    return frame


def _tx_front_contract_metadata(
    *,
    capture_root: Path,
    trading_date: date,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    manifest_root = (
        capture_root / "manifests" / f"trade_date={trading_date.isoformat()}"
    )
    manifest_paths = sorted(manifest_root.glob("worker=*.json"))
    if not manifest_paths:
        raise FileNotFoundError(manifest_root)
    matches: list[dict[str, Any]] = []
    receipts: list[dict[str, Any]] = []
    interrupted: list[Path] = []
    for path in manifest_paths:
        raw = path.read_bytes()
        payload = json.loads(raw)
        if not isinstance(payload, dict):
            raise ValueError(f"invalid FOP capture manifest: {path}")
        status = str(payload.get("status") or "")
        if status != "complete":
            if status != "stopped_by_signal" and not status.startswith("failed_"):
                raise ValueError(f"unknown FOP capture status {status!r}: {path}")
            interrupted.append(path)
        receipts.append({"path": str(path.resolve()), "sha256": hashlib.sha256(raw).hexdigest()})
        for row in payload.get("contract_metadata") or ():
            if not isinstance(row, dict):
                raise ValueError(f"invalid FOP capture contract metadata: {path}")
            if str(row.get("logical_code") or "").strip().upper() == "TXFR1":
                matches.append(row)
    identities = {
        (
            str(row.get("code") or "").strip().upper(),
            str(row.get("delivery_month") or "").strip(),
            str(row.get("last_trading_date") or "").strip(),
        )
        for row in matches
    }
    if not identities and interrupted:
        raise IncompleteTXCapture(interrupted, None)
    if len(identities) != 1:
        raise ValueError(
            f"ambiguous TXFR1 capture metadata on {trading_date}: {sorted(identities)}"
        )
    code, delivery_month, last_trading_date = next(iter(identities))
    if (not code or _tx_contract_code(delivery_month) != code
            or date.fromisoformat(last_trading_date) < trading_date):
        raise ValueError(
            f"incomplete TXFR1 capture metadata on {trading_date}: {identities}"
        )
    metadata = {
        "code": code,
        "delivery_month": delivery_month,
        "last_trading_date": last_trading_date,
    }
    if interrupted:
        raise IncompleteTXCapture(interrupted, metadata)
    return metadata, receipts


def _tx_contract_code(delivery_month: str) -> str:
    month_codes = "ABCDEFGHIJKL"
    if len(delivery_month) != 6 or not delivery_month.isdigit():
        raise ValueError(f"invalid TX delivery month: {delivery_month!r}")
    month = int(delivery_month[4:])
    if not 1 <= month <= 12:
        raise ValueError(f"invalid TX delivery month: {delivery_month!r}")
    return f"TXF{month_codes[month - 1]}{delivery_month[3]}"


def _tx_historical_contract_metadata(
    *,
    final_settlement_path: Path,
    trading_date: date,
) -> dict[str, Any]:
    """Resolve the held monthly TX contract from official expiry history."""

    from stockagent.data import polars_io
    rows = (
        polars_io.scan_parquet(final_settlement_path)
        .filter(
            (pl.col("product") == "TXO")
            & pl.col("option_series").cast(pl.String).str.contains(r"^\d{6}$")
            & (pl.col("settlement_date") >= trading_date)
        )
        .select("settlement_date", "option_series")
        .sort("settlement_date")
        .limit(1)
        .collect()
    )
    if rows.height != 1:
        raise MissingOfficialMonthlyExpiry(
            f"official monthly TX expiry is unavailable for {trading_date}"
        )
    row = rows.row(0, named=True)
    delivery_month = str(row["option_series"])
    return {
        "code": _tx_contract_code(delivery_month),
        "delivery_month": delivery_month,
        "last_trading_date": row["settlement_date"].isoformat(),
    }


def _tx_retained_contract_metadata(
    *,
    capture_root: Path,
    trading_date: date,
    resolved_target_code: str,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Use a recent, completed capture only when its physical code agrees.

    The final-settlement archive contains past expiries, not the next expiry
    during an unexpired month.  A historical TXFR1 Tick receipt pins the code
    resolved at query time; a retained capture supplies its dated expiry.  A
    mismatched nearest capture must fail closed rather than silently cross a
    front-month roll.
    """

    code = resolved_target_code.strip().upper()
    if not code:
        raise RuntimeError(f"TXFR1 historical target code missing for {trading_date}")
    for days_back in range(1, 15):
        captured_date = trading_date - timedelta(days=days_back)
        manifest_root = (
            capture_root / "manifests" / f"trade_date={captured_date.isoformat()}"
        )
        if not any(manifest_root.glob("worker=*.json")):
            continue
        try:
            metadata, receipts = _tx_front_contract_metadata(
                capture_root=capture_root, trading_date=captured_date,
            )
        except IncompleteTXCapture:
            continue  # Not independent proof of the contract or its expiry.
        if (
            metadata["code"] != code
            or _tx_contract_code(metadata["delivery_month"]) != code
            or date.fromisoformat(metadata["last_trading_date"]) < trading_date
        ):
            raise RuntimeError(
                f"TXFR1 historical target {code} disagrees with nearest "
                f"retained capture {captured_date}: {metadata}"
            )
        return metadata, receipts
    raise RuntimeError(
        f"no recent retained TXFR1 contract metadata for {trading_date}: {code}"
    )


def _tx_historical_day_books(
    *,
    history_root: Path,
    trading_date: date,
) -> tuple[pl.DataFrame, dict[str, Any]]:
    from downloader.download_shioaji_tx_futures_ticks import LEGACY_TX_SOURCE, RECEIPT_SCHEMA_VERSION, SOURCE
    from stockagent.live.dashboard_updates import metadata_signature

    receipt_path = (
        history_root / "receipts" / (f"trading_date={trading_date.isoformat()}.json")
    )
    receipt_generation = metadata_signature(receipt_path.stat())
    raw = receipt_path.read_bytes()
    receipt = json.loads(raw)
    if (
        not isinstance(receipt, dict)
        or receipt.get("schema_version") != RECEIPT_SCHEMA_VERSION
        or receipt.get("source") not in (SOURCE, LEGACY_TX_SOURCE)
        or receipt.get("session_finalized") is False
        or str(receipt.get("status") or "") != "complete"
        or str(receipt.get("contract") or "").upper() != "TXFR1"
        or str(receipt.get("trading_date") or "") != trading_date.isoformat()
    ):
        raise ValueError(f"invalid TXFR1 historical receipt: {receipt_path}")
    data_path = Path(str(receipt.get("path") or ""))
    if not data_path.is_absolute():
        data_path = REPO_ROOT / data_path
    expected_path = history_root / "ticks" / f"trading_date={trading_date}" / "data.parquet"
    if data_path.resolve() != expected_path.resolve():
        raise ValueError(f"TXFR1 receipt points outside its canonical date partition: {receipt_path}")
    data_generation = metadata_signature(data_path.stat())
    data_sha = _sha256(data_path)
    if data_sha != str(receipt.get("sha256") or ""):
        raise RuntimeError(f"TXFR1 historical hash mismatch: {data_path}")
    frame = (
        pl.scan_parquet(data_path)
        .filter(
            (pl.col("event_ts").dt.date() == trading_date)
            & (pl.col("event_ts").dt.time() >= time(8, 45))
            & (pl.col("event_ts").dt.time() < time(13, 45))
            & (pl.col("bid_price") > 0.0)
            & (pl.col("ask_price") > 0.0)
            & (pl.col("bid_price") <= pl.col("ask_price"))
        )
        .select(
            "event_ts",
            pl.col("bid_price").alias("bid_price_1"),
            pl.col("ask_price").alias("ask_price_1"),
        )
        .sort("event_ts")
        .collect(engine="streaming")
    )
    if (metadata_signature(data_path.stat()) != data_generation
            or metadata_signature(receipt_path.stat()) != receipt_generation):
        raise OSError(f"TXFR1 history changed during read: {receipt_path}")
    if frame.is_empty():
        raise RuntimeError(
            f"no valid receipt-backed TXFR1 historical quote on {trading_date}"
        )
    return frame, {
        "path": str(receipt_path.resolve()),
        "sha256": hashlib.sha256(raw).hexdigest(),
        "data_path": str(data_path.resolve()),
        "data_sha256": data_sha,
        "rows": int(receipt.get("rows") or 0),
        "source": receipt.get("source"),
        "resolved_target_code_at_query": receipt.get(
            "resolved_target_code_at_query"
        ),
    }


def _tx_historical_fallback(
    *,
    history_root: Path,
    capture_root: Path | None,
    final_settlement_path: Path,
    trading_date: date,
    captured_contract: dict[str, Any] | None,
    interrupted: IncompleteTXCapture | None,
):
    """One physical-contract check for the watchdog and the replay writer."""
    books, receipt = _tx_historical_day_books(history_root=history_root, trading_date=trading_date)
    resolved_code = str(receipt.get("resolved_target_code_at_query") or "").strip().upper()
    metadata = captured_contract
    retained = []
    if metadata is None:
        try:
            metadata = _tx_historical_contract_metadata(
                final_settlement_path=final_settlement_path, trading_date=trading_date,
            )
        except MissingOfficialMonthlyExpiry:
            if capture_root is None:
                raise
            metadata, retained = _tx_retained_contract_metadata(
                capture_root=capture_root, trading_date=trading_date,
                resolved_target_code=resolved_code,
            )
    # Some old, never-captured days have official expiry proof but a legacy
    # downloader receipt without the physical code. Losing a live capture
    # does not confer that exception; the recovery receipt must pin the code.
    if ((resolved_code or captured_contract is not None or interrupted is not None)
            and resolved_code != metadata["code"]):
        raise ValueError(f"TX historical fallback has no matching physical contract on {trading_date}")
    if interrupted is not None and interrupted.claimed_contract not in (None, metadata):
        raise ValueError(f"failed TX capture and independent expiry evidence disagree on {trading_date}")
    minutes = _tx_complete_minute_books(
        books, trading_date=trading_date, timestamp_column="event_ts", epoch_utc=False,
    )
    return minutes, metadata, receipt, retained


def _tx_complete_minute_books(
    books: pl.DataFrame,
    *,
    trading_date: date,
    timestamp_column: str,
    epoch_utc: bool,
) -> list[tuple[datetime, dict[str, Any], bool]]:
    """Return exactly 08:45..13:44, carrying only an observed prior quote."""

    by_minute: dict[str, dict[str, Any]] = {}
    # Preserve the input's last observation in each bucket (including its
    # original timestamp), but materialize only those rows in Python.
    bucket = (pl.col(timestamp_column) // 60_000_000_000 if epoch_utc
              else pl.col(timestamp_column).dt.truncate("1m"))
    last_per_minute = books.group_by(bucket.alias("_minute_bucket")).last().drop("_minute_bucket")
    for book in last_per_minute.iter_rows(named=True):
        if epoch_utc:
            observed = datetime.fromtimestamp(
                int(book[timestamp_column]) / 1e9, tz=timezone.utc
            ).astimezone(TAIPEI)
        else:
            raw = book[timestamp_column]
            if not isinstance(raw, datetime):
                raise TypeError(f"invalid TX history timestamp: {raw!r}")
            observed = raw.replace(tzinfo=TAIPEI)
        by_minute[_minute(observed)] = book

    start = datetime.combine(trading_date, time(8, 45), tzinfo=TAIPEI)
    current: dict[str, Any] | None = None
    output: list[tuple[datetime, dict[str, Any], bool]] = []
    for offset in range(TX_SESSION_MINUTES):
        observed = start + timedelta(minutes=offset)
        fresh = _minute(observed) in by_minute
        if fresh:
            current = by_minute[_minute(observed)]
        if current is None:
            raise RuntimeError(f"TX first minute has no valid quote on {trading_date}")
        output.append((observed, dict(current), fresh))
    return output


def _tx_engine_history_mark(
    engine: TwDayTradeSimulationEngine,
    *,
    observed: datetime,
) -> dict[str, Any]:
    source = dict(engine.state["benchmarks"][TX_CONTINUOUS_BENCHMARK_ID])
    source.pop("roll_history", None)
    row = _mark_base(
        benchmark_id=TX_CONTINUOUS_BENCHMARK_ID,
        label="台指期無限轉倉（大台一口）",
        instrument_type="continuous_long_future",
        observed=observed,
    )
    row.update(source)
    entry_at = datetime.fromisoformat(str(source["origin_entry_at"])).astimezone(TAIPEI)
    row.update(
        {
            "recorded_at": observed.isoformat(timespec="seconds"),
            "minute": _minute(observed),
            "session_date": observed.date().isoformat(),
            "benchmark_origin_rebased": True,
            "benchmark_origin_session_date": entry_at.date().isoformat(),
            "counterfactual_open_replay": False,
            "replay_basis": (
                "cross_session_fully_collateralized_tx_buy_and_hold_with_"
                "same_contract_previous_close_and_official_expiry_settlement"
            ),
        }
    )
    return row


def _tx_mark(
    *,
    entry_price: float,
    entry_at: datetime,
    initial_capital: float,
    initial_tax: float,
    mark_price: float,
    observed: datetime,
    contract_code: str,
) -> dict[str, Any]:
    multiplier = TAIFEX_INDEX_FUTURES_MULTIPLIERS["TX"]
    liquidation_tax = _tx_tax(mark_price, observed.date())
    liquidation_cost = TX_FEE_PER_SIDE_TWD + liquidation_tax
    net_pnl = (
        (mark_price - entry_price) * multiplier
        - TX_FEE_PER_SIDE_TWD
        - initial_tax
        - liquidation_cost
    )
    total_equity = initial_capital + net_pnl
    row = _mark_base(
        benchmark_id=TX_CONTINUOUS_BENCHMARK_ID,
        label="台指期無限轉倉（大台一口）",
        instrument_type="continuous_long_future",
        observed=observed,
    )
    row.update(
        {
            "benchmark_origin_session_date": entry_at.date().isoformat(),
            "logical_code": "TXFR1",
            "contract_code": contract_code,
            "multiplier_twd_per_point": multiplier,
            "entry_price": entry_price,
            "entry_at": entry_at.isoformat(timespec="seconds"),
            "initial_capital_twd": initial_capital,
            "capital_basis": "official_taifex_initial_margin_at_actual_open",
            "initial_fixed_fees_twd": TX_FEE_PER_SIDE_TWD,
            "initial_transaction_tax_twd": initial_tax,
            "fixed_fees_twd": TX_FEE_PER_SIDE_TWD,
            "transaction_tax_twd": initial_tax,
            "realized_gross_pnl_twd": 0.0,
            "last_mark_price": mark_price,
            "last_mark_at": observed.isoformat(timespec="seconds"),
            "last_quote_at": observed.isoformat(timespec="seconds"),
            "liquidation_cost_twd": liquidation_cost,
            "net_pnl_twd": net_pnl,
            "total_equity_twd": total_equity,
            "return_fraction": net_pnl / initial_capital,
            "return_pct": net_pnl / initial_capital * 100.0,
            "roll_count": 0,
            "source": "retained_shioaji_fop_book_1s",
            "valuation_source": (
                "actual_front_month_ask_entry_bid_liquidation_with_fee_and_tax"
            ),
        }
    )
    return row


def _iter_dates(start: date, end: date):
    current = start
    while current <= end:
        yield current
        current += timedelta(days=1)


def _completed_stock_benchmark_sessions(
    *,
    start: date,
    end: date,
    stock_parquet_root: Path,
    twse_daily_ohlcv_path: Path,
    tpex_daily_ohlcv_path: Path,
) -> list[date]:
    """Resolve completed sessions from each benchmark's official price source.

    Benchmark history is independently reproducible and must not be capped by
    the strategy replay receipt.  A date is admitted only when both stock
    benchmarks have valid official OHLC endpoints; partial coverage fails
    closed instead of silently dropping one benchmark.
    """

    sessions: list[date] = []
    for trading_date in _iter_dates(start, end):
        rows: dict[str, dict[str, Any] | None] = {}
        for _benchmark_id, symbol, _label, _security_type in STOCK_BENCHMARKS:
            rows[symbol] = _stock_daily_row(
                stock_parquet_root / f"{symbol}_features.parquet",
                trading_date,
                symbol=symbol,
                twse_daily_ohlcv_path=twse_daily_ohlcv_path,
                tpex_daily_ohlcv_path=tpex_daily_ohlcv_path,
            )
        available = {symbol: row is not None for symbol, row in rows.items()}
        if not any(available.values()):
            continue
        if not all(available.values()):
            raise RuntimeError(
                "partial official stock benchmark session coverage on "
                f"{trading_date}: {available}"
            )
        for symbol, row in rows.items():
            assert row is not None
            for column in ("open", "close"):
                value = _finite(row.get(column))
                if value is None or value <= 0.0:
                    raise RuntimeError(
                        f"invalid official {symbol} {column} on {trading_date}"
                    )
        sessions.append(trading_date)
    return sessions


def _required_stock_adjustment(
    engine: TwDayTradeSimulationEngine,
    *,
    symbol: str,
    entry_at: datetime,
    mark_date: date,
    current_session_reference: dict[str, Any] | None = None,
) -> tuple[float, list[dict[str, Any]]]:
    current_kwargs: dict[str, Any] = {}
    if (
        isinstance(current_session_reference, dict)
        and str(current_session_reference.get("corporate_action_coverage_end") or "")
        == mark_date.isoformat()
    ):
        current_kwargs = {
            "current_reference_price": current_session_reference.get(
                "current_session_reference_price"
            ),
            "current_reference_source": current_session_reference.get(
                "current_session_reference_source"
            ),
            "previous_close": current_session_reference.get("previous_official_close"),
            "previous_close_date": current_session_reference.get(
                "previous_official_close_date"
            ),
            "previous_close_source": current_session_reference.get(
                "previous_official_close_source"
            ),
        }
    factor, actions, status = engine._stock_total_return_adjustment(
        symbol=symbol,
        entry_at=entry_at,
        mark_date=mark_date,
        **current_kwargs,
    )
    if factor is None:
        raise RuntimeError(
            f"{symbol} corporate-action coverage failed at {mark_date}: {status}"
        )
    return factor, actions


def _retained_tx_prefix(
    path: Path, *, expected_sha256: str, session_dates: list[date]
) -> tuple[dict[str, Any], list[dict[str, Any]], dict[str, Any]]:
    """Reuse a complete, pinned TX prefix only for same-contract extension.

    Chart rows are not general execution checkpoints: they omit realized roll
    bookkeeping.  The caller must therefore reject any new contract, rather
    than manufacture state for a later roll.  Wealth, origin and collateral
    inputs needed by the unchanged same-contract marker remain exact.
    """
    if len(expected_sha256) != 64 or _sha256(path) != expected_sha256:
        raise ValueError("retained TX history source SHA differs")
    payload = json.loads(path.read_bytes())
    if payload.get("simulation_only") is not True or payload.get("production_order_possible") is not False:
        raise ValueError("retained TX history is not explicitly simulation-only")
    rows = [dict(row) for row in payload.get("marks") or ()
            if isinstance(row, Mapping) and row.get("benchmark_id") == TX_CONTINUOUS_BENCHMARK_ID]
    by_session: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        by_session.setdefault(str(row.get("session_date") or ""), []).append(row)
    days = sorted(by_session)
    if not days or days != [day.isoformat() for day in session_dates[:len(days)]]:
        raise ValueError("retained TX history is not an exact requested session prefix")
    for day in days:
        start = datetime.combine(date.fromisoformat(day), time(8, 45), tzinfo=TAIPEI)
        expected = {start + timedelta(minutes=i) for i in range(TX_SESSION_MINUTES)}
        observed = [datetime.fromisoformat(str(row.get("minute") or "")) for row in by_session[day]]
        if len(observed) != TX_SESSION_MINUTES or set(observed) != expected:
            raise ValueError(f"retained TX history minute grid differs: {day}")
    rows.sort(key=lambda row: str(row["minute"]))
    seed = dict(rows[-1])
    from stockagent.live.benchmark_accounting import current_roll_linked_wealth
    for field in ("entry_price", "origin_entry_price", "initial_capital_twd",
                  "settled_buy_hold_wealth_index", "buy_hold_wealth_index", "last_mark_price"):
        value = _finite(seed.get(field))
        if value is None or value <= 0:
            raise ValueError(f"retained TX history has invalid continuation input: {field}")
    wealth = current_roll_linked_wealth(seed["settled_buy_hold_wealth_index"],
                                      seed["last_mark_price"], seed["entry_price"])
    if (seed.get("benchmark_accounting_contract_version") != MARKET_BENCHMARK_ACCOUNTING_CONTRACT_VERSION
            or seed.get("capital_basis") != TX_FULLY_COLLATERALIZED_CAPITAL_BASIS
            or not str(seed.get("contract_code") or "")
            or not math.isclose(float(seed["buy_hold_wealth_index"]), float(wealth), rel_tol=1e-12, abs_tol=1e-12)
            or not math.isclose(float(seed["initial_capital_twd"]), float(seed["origin_entry_price"]) * TAIFEX_INDEX_FUTURES_MULTIPLIERS["TX"], rel_tol=1e-12)):
        raise ValueError("retained TX history financial continuation contract differs")
    seed["roll_history"] = list(payload.get("roll_history") or ())
    if len(seed["roll_history"]) != int(seed.get("roll_count") or 0):
        raise ValueError("retained TX history roll evidence is incomplete")
    if _sha256(path) != expected_sha256:
        raise ValueError("retained TX history changed during readback")
    return seed, rows, dict(payload.get("provenance") or {})


def _restore_expiry_checkpoint(engine, rows, seed):
    """Replay the omitted realized-cash field from the original, dated official roll chain."""
    changes = [row for prior, row in zip(rows, rows[1:]) if prior["contract_code"] != row["contract_code"]]
    rolls = seed["roll_history"]
    if len(changes) != len(rolls):
        raise ValueError("dated TX prefix transitions differ from the roll journal")
    held, entry = rows[0]["contract_code"], float(seed["origin_entry_price"])
    gross, funding = 0., 0.
    for change, roll in zip(changes, rolls, strict=True):
        receipt = roll.get("official_final_settlement") or {}
        expiry, month = date.fromisoformat(receipt["settlement_date"]), receipt["delivery_month"]
        official = engine._official_tx_final_settlement(delivery_date=expiry, delivery_month=month)
        new_entry = _finite(roll.get("new_previous_close"))
        if (not official or _tx_contract_code(month) != held or roll["from_contract"] != held
                or roll["to_contract"] != change["contract_code"] or new_entry is None or new_entry <= 0
                or _minute(datetime.fromisoformat(roll["rolled_at"])) != change["minute"]
                or new_entry != change["entry_price"] or roll["old_exit_price"] != official["price"]
                or receipt["price"] != official["price"] or roll["old_exit_price_source"] != "official_taifex_index_final_settlement"):
            raise ValueError("TX prefix roll differs from its before/after book or official expiry")
        gross += (official["price"] - entry) * TAIFEX_INDEX_FUTURES_MULTIPLIERS["TX"]
        funding += roll["funding_flow_twd"]
        held, entry = roll["to_contract"], new_entry
    meta = _tx_historical_contract_metadata(final_settlement_path=engine.final_settlement_path,
                                            trading_date=date.fromisoformat(seed["session_date"]))
    if (meta["code"] != held or meta["delivery_month"] != seed["contract_delivery_month"]
            or seed["contract_code"] != held or entry != seed["entry_price"]
            or funding != (seed.get("cumulative_external_funding_flow_twd") or 0)):
        raise ValueError("TX prefix collateral or terminal physical contract differs")
    return {"realized_gross_pnl_twd": gross, "contract_last_trading_date": meta["last_trading_date"]}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date", required=True)
    parser.add_argument("--resume-history", type=Path,
                        help="Pinned complete TX history prefix; only same-contract tail extension is supported.")
    parser.add_argument("--resume-history-sha256")
    parser.add_argument(
        "--markets-dir", type=Path, default=Path("services/discord_bot/markets")
    )
    parser.add_argument(
        "--stock-parquet-root",
        type=Path,
        default=Path("/srv/stockagent-live/data_tw_public/stocks"),
    )
    parser.add_argument(
        "--corporate-action-reference",
        type=Path,
        default=Path(
            "/srv/stockagent-live/data_tw_public/tw_corporate_action_reference.parquet"
        ),
    )
    parser.add_argument(
        "--twse-daily-ohlcv-path",
        type=Path,
        default=DEFAULT_TWSE_DAILY_OHLCV_PATH,
    )
    parser.add_argument(
        "--tpex-daily-ohlcv-path",
        type=Path,
        default=DEFAULT_TPEX_DAILY_OHLCV_PATH,
    )
    parser.add_argument(
        "--fop-capture-root",
        type=Path,
        default=Path("data_tw_index_derivatives_ticks/shioaji_fop_captures"),
    )
    parser.add_argument(
        "--tx-history-root",
        type=Path,
        default=DEFAULT_TX_HISTORY_ROOT,
        help=(
            "Receipt-backed Shioaji TXFR1 historical Tick root used before "
            "retained realtime book_1s capture coverage begins."
        ),
    )
    parser.add_argument(
        "--tx-day-session-path",
        type=Path,
        default=DEFAULT_TX_DAY_SESSION_PATH,
        help="Official all-contract TX daily table used for same-contract prior close.",
    )
    parser.add_argument(
        "--final-settlement-path",
        type=Path,
        default=DEFAULT_TAIFEX_INDEX_FINAL_SETTLEMENT_PATH,
    )
    return parser


def main() -> None:
    # The read-only maintenance preflight imports this module only to validate
    # retained TX books. Only the existing stock fee config is needed to
    # estimate benchmark tracking costs, not any strategy's execution addon.
    args = build_parser().parse_args()
    state_dir = args.state_dir.resolve()
    start = date.fromisoformat(args.start_date)
    end = date.fromisoformat(args.end_date)
    if start > end:
        raise ValueError("--start-date must not be after --end-date")
    if bool(args.resume_history) != bool(args.resume_history_sha256):
        raise ValueError("retained history path and SHA must be supplied together")
    state_path = state_dir / "state.json"
    from stockagent.live.paper_mode_snapshot import read_paper_state
    state = read_paper_state(state_path)
    replay_receipt_path = state_dir / "rebuild_receipt.json"
    replay_receipt = json.loads(replay_receipt_path.read_text(encoding="utf-8"))
    replay_session_dates = [
        date.fromisoformat(str(session["session_date"]))
        for session in replay_receipt.get("sessions") or ()
        if start <= date.fromisoformat(str(session["session_date"])) <= end
    ]
    live_benchmarks = state.get("benchmarks") or {}
    required_ids = {
        *(benchmark_id for benchmark_id, *_rest in STOCK_BENCHMARKS),
        TX_CONTINUOUS_BENCHMARK_ID,
    }
    if not required_ids.issubset(live_benchmarks):
        raise ValueError(
            f"live benchmark state is incomplete: {sorted(required_ids - set(live_benchmarks))}"
        )

    fee_schedule, fee_receipt, adjustment_engine = _stock_benchmark_inputs(args)
    corporate_action_path = args.corporate_action_reference.resolve()
    now = datetime.now(TAIPEI)
    current_session_unclosed = end == now.date() and now.timetz().replace(
        tzinfo=None
    ) < time(13, 30)
    current_open_path = state_dir / "replay_open_data" / f"{end.isoformat()}.parquet"
    current_opens = (
        _current_open_rows(current_open_path, end) if current_session_unclosed else {}
    )
    twse_daily_ohlcv_path = args.twse_daily_ohlcv_path.resolve()
    tpex_daily_ohlcv_path = args.tpex_daily_ohlcv_path.resolve()
    for official_path in (twse_daily_ohlcv_path, tpex_daily_ohlcv_path):
        if not source_exists(official_path):
            raise FileNotFoundError(official_path)
    completed_end = end - timedelta(days=1) if current_session_unclosed else end
    session_dates = (
        _completed_stock_benchmark_sessions(
            start=start,
            end=completed_end,
            stock_parquet_root=args.stock_parquet_root.resolve(),
            twse_daily_ohlcv_path=twse_daily_ohlcv_path,
            tpex_daily_ohlcv_path=tpex_daily_ohlcv_path,
        )
        if completed_end >= start
        else []
    )
    if current_session_unclosed:
        if end not in replay_session_dates or not current_opens:
            raise ValueError(
                "unclosed benchmark session requires retained replay receipt and opens"
            )
        session_dates.append(end)
    if not session_dates or session_dates[0] != start or session_dates[-1] != end:
        raise ValueError(
            "benchmark range must exactly match official benchmark session boundaries"
        )
    unknown_replay_sessions = sorted(set(replay_session_dates) - set(session_dates))
    if unknown_replay_sessions:
        raise ValueError(
            "strategy replay receipt contains sessions absent from official benchmark "
            f"sources: {[day.isoformat() for day in unknown_replay_sessions]}"
        )

    origins: dict[str, dict[str, Any]] = {}
    marks: list[dict[str, Any]] = []
    provenance: dict[str, Any] = {
        "state_path": str(state_path),
        "state_sha256": _sha256(state_path),
        "replay_receipt_path": str(replay_receipt_path),
        "replay_receipt_sha256": _sha256(replay_receipt_path),
        "stock_benchmark_fee_config": fee_receipt,
        "stock_files": {},
        "current_open_path": (
            str(current_open_path) if current_session_unclosed else None
        ),
        "current_open_sha256": (
            _sha256(current_open_path) if current_session_unclosed else None
        ),
        "twse_daily_ohlcv_path": str(twse_daily_ohlcv_path),
        "tpex_daily_ohlcv_path": str(tpex_daily_ohlcv_path),
        "fop_capture_root": str(args.fop_capture_root.resolve()),
        "tx_history_root": str(args.tx_history_root.resolve()),
        "tx_day_session_path": str(args.tx_day_session_path.resolve()),
        "tx_day_session_sha256": _sha256(args.tx_day_session_path.resolve()),
        "corporate_action_reference_path": str(corporate_action_path),
        "corporate_action_reference_sha256": _sha256(corporate_action_path),
        "corporate_action_reference_summary_path": str(
            corporate_action_path.with_suffix(".summary.json")
        ),
        "corporate_action_reference_summary_sha256": _sha256(
            corporate_action_path.with_suffix(".summary.json")
        ),
        "benchmark_session_authority": (
            "official 0050 and 2330 daily endpoints plus complete retained TXFR1 "
            "capture manifests; strategy replay receipt does not cap benchmark dates"
        ),
        "strategy_replay_sessions": [
            trading_date.isoformat() for trading_date in replay_session_dates
        ],
        "benchmark_only_sessions": [
            trading_date.isoformat()
            for trading_date in session_dates
            if trading_date not in set(replay_session_dates)
        ],
    }

    _append_stock_endpoints(args, start=start, end=end, session_dates=session_dates, live_benchmarks=live_benchmarks,
        current_session_unclosed=current_session_unclosed, current_opens=current_opens, fee_schedule=fee_schedule,
        adjustment_engine=adjustment_engine, provenance=provenance, origins=origins, marks=marks)
    output = _replay_tx_tail(args, start=start, end=end, now=now,
                            session_dates=session_dates, current_session_unclosed=current_session_unclosed,
                            live_tx=live_benchmarks[TX_CONTINUOUS_BENCHMARK_ID],
                            origins=origins, marks=marks, provenance=provenance)
    _publish_native_history(state_dir, output)


def _stock_benchmark_inputs(args):
    from scripts.run_tw_day_trade_simulation import _fee_schedule, _repo_path, load_config, load_market_configs

    fee_mode = next((item for item in load_market_configs(args.markets_dir).values()
                     if item.enabled and item.day_trade_simulation_enabled), None)
    if fee_mode is None:
        raise RuntimeError("cannot resolve the same first enabled stock fee configuration as the live engine")
    fee_path = _repo_path(fee_mode.config_path)
    fee_sha = _sha256(fee_path)
    fee_config = load_config(fee_path)
    if str(fee_config.trading.execution_mode) != "tw_day_trade" or _sha256(fee_path) != fee_sha:
        raise RuntimeError("stock benchmark fee configuration changed or was invalid")
    engine = _stock_action_engine(args.corporate_action_reference)
    return _fee_schedule(fee_config), {"market":fee_mode.market, "sha256":fee_sha}, engine


def _stock_action_engine(reference):
    """Use the same verified action source for building and checking a stock chart."""
    # Never construct an engine over a running strategy ledger.
    with tempfile.TemporaryDirectory(prefix="stockagent-stock-benchmark-valuation-") as temp:
        engine = _OfflineBenchmarkEngine(Path(temp))
    engine._load_corporate_actions(reference.resolve())
    if engine._corporate_action_load_error is not None:
        raise RuntimeError(f"corporate-action reference is required for total-return benchmarks: {engine._corporate_action_load_error}")
    return engine


def _append_stock_endpoints(args, *, start, end, session_dates, live_benchmarks, current_session_unclosed,
        current_opens, fee_schedule, adjustment_engine, provenance, origins, marks):
    """Shared original account genesis, dated distributions, preceding close and actual day endpoints."""
    twse_daily_ohlcv_path, tpex_daily_ohlcv_path = args.twse_daily_ohlcv_path.resolve(), args.tpex_daily_ohlcv_path.resolve()
    inputs = []
    for venue, path in (("twse",twse_daily_ohlcv_path),("tpex",tpex_daily_ohlcv_path)):
        if source_exists(path):
            proof = ParquetLineage(path)
            inputs.append((path,proof))
            provenance.update(receipt_fields(proof.identity,hash_key=f"{venue}_daily_ohlcv_sha256",
                                             source_key=f"{venue}_daily_ohlcv_source"))
    for benchmark_id, symbol, label, security_type in STOCK_BENCHMARKS:
        daily_path = (args.stock_parquet_root / f"{symbol}_features.parquet").resolve()
        daily_proof = ParquetLineage(daily_path) if source_exists(daily_path) else None
        if daily_proof:
            inputs.append((daily_path,daily_proof))
        first_daily = _stock_daily_row(
            daily_path,
            start,
            symbol=symbol,
            twse_daily_ohlcv_path=twse_daily_ohlcv_path,
            tpex_daily_ohlcv_path=tpex_daily_ohlcv_path,
        )
        first_previous = _stock_previous_daily_row(
            daily_path,
            start,
            symbol=symbol,
            twse_daily_ohlcv_path=twse_daily_ohlcv_path,
            tpex_daily_ohlcv_path=tpex_daily_ohlcv_path,
        )
        entry_price = _finite((first_previous or {}).get("close"))
        if entry_price is None or entry_price <= 0.0:
            raise ValueError(
                f"official {symbol} previous close is unavailable before {start}"
            )
        entry_session = first_previous["date"]
        entry_at = datetime.combine(entry_session, time(13, 30), tzinfo=TAIPEI)
        quantity = 1_000
        buy_rate, sell_rate = TwDayTradeSimulationEngine._stock_benchmark_fee_rates(
            symbol=symbol,
            security_type=security_type,
            fee_schedule=fee_schedule,
        )
        entry_fee, _ = TwDayTradeSimulationEngine._stock_benchmark_order_cost(
            notional=quantity * entry_price,
            commission_rate=buy_rate,
            tax_rate=0.0,
            fee_schedule=fee_schedule,
        )
        live = live_benchmarks[benchmark_id]
        origins[benchmark_id] = {
            "benchmark_id": benchmark_id,
            "session_date": start.isoformat(),
            "entry_at": entry_at.isoformat(timespec="seconds"),
            "entry_price": entry_price,
            "initial_capital_twd": quantity * entry_price,
            "capital_basis": "one_board_lot_previous_close_notional",
            "initial_fixed_fees_twd": 0.0,
            "estimated_initial_fixed_fees_twd": entry_fee,
            "initial_transaction_tax_twd": 0.0,
            "gross_pnl_multiplier": quantity,
            "return_type": "total_return",
            "holding_period": "cross_session_buy_and_hold",
            "daily_return_basis": DAILY_RETURN_BASIS_PREVIOUS_CLOSE,
            "tracking_costs_excluded_from_return": True,
            "benchmark_accounting_contract_version": (
                MARKET_BENCHMARK_ACCOUNTING_CONTRACT_VERSION
            ),
            "total_return_contract": "official_ex_date_reference_reinvestment_v1",
            "source": "official_previous_session_close",
            "live_origin": {
                "entry_at": live.get("entry_at"),
                "entry_price": live.get("entry_price"),
                "initial_fixed_fees_twd": live.get("fixed_fees_twd"),
                "initial_transaction_tax_twd": 0.0,
            },
        }
        provenance["stock_files"][symbol] = {
            "path": str(daily_path),
            **(receipt_fields(daily_proof.identity) if daily_proof else {"available":False}),
        }
        for trading_date in session_dates:
            daily = _stock_daily_row(
                daily_path,
                trading_date,
                symbol=symbol,
                twse_daily_ohlcv_path=twse_daily_ohlcv_path,
                tpex_daily_ohlcv_path=tpex_daily_ohlcv_path,
            )
            previous_daily = _stock_previous_daily_row(
                daily_path,
                trading_date,
                symbol=symbol,
                twse_daily_ohlcv_path=twse_daily_ohlcv_path,
                tpex_daily_ohlcv_path=tpex_daily_ohlcv_path,
            )
            if previous_daily is None:
                raise ValueError(
                    f"official {symbol} previous close is unavailable for {trading_date}"
                )
            previous_close = _finite(previous_daily.get("close"))
            previous_close_date = previous_daily.get("date")
            if previous_close is None or previous_close <= 0.0 or not isinstance(
                previous_close_date, date
            ):
                raise ValueError(
                    f"invalid official {symbol} previous close for {trading_date}"
                )
            daily_reference_price = _stock_daily_reference_price(
                previous_daily,
                daily,
            )
            if trading_date == end and current_session_unclosed:
                daily_reference_price = _finite(live.get("current_session_reference_price")) or _finite(
                    live.get("previous_official_close")
                ) or daily_reference_price
            if daily_reference_price is None or daily_reference_price <= 0.0:
                raise ValueError(
                    f"official {symbol} daily return reference is unavailable for {trading_date}"
                )
            previous_close_source = str(
                previous_daily.get("data_source") or "official_daily_close"
            )
            if trading_date == end and current_session_unclosed:
                opening = current_opens.get(symbol)
                if opening is None:
                    raise ValueError(
                        f"retained same-session {symbol} open is unavailable for {trading_date}"
                    )
                action_factor, actions = _required_stock_adjustment(
                    adjustment_engine,
                    symbol=symbol,
                    entry_at=entry_at,
                    mark_date=trading_date,
                    current_session_reference=live,
                )
                marks.append(
                    _stock_mark(
                        benchmark_id=benchmark_id,
                        symbol=symbol,
                        label=label,
                        quantity=quantity,
                        entry_price=entry_price,
                        entry_at=entry_at,
                        entry_fee=entry_fee,
                        mark_price=opening,
                        observed=datetime.combine(
                            trading_date, time(9, 0), tzinfo=TAIPEI
                        ),
                        buy_rate=buy_rate,
                        sell_rate=sell_rate,
                        fee_schedule=fee_schedule,
                        source="retained_same_session_shioaji_snapshot_open",
                        corporate_action_factor=action_factor,
                        corporate_actions=actions,
                        daily_reference_price=daily_reference_price,
                        previous_close=previous_close,
                        previous_close_date=previous_close_date,
                        previous_close_source=previous_close_source,
                    )
                )
                continue
            if daily is None:
                raise ValueError(
                    f"official {symbol} daily row is unavailable for {trading_date}"
                )
            for at, price_key, source in (
                (time(9, 0), "open", "official_daily_session_open"),
                (time(13, 30), "close", "official_daily_session_close"),
            ):
                price = _finite(daily.get(price_key))
                if price is None or price <= 0.0:
                    raise ValueError(
                        f"official {symbol} {price_key} is unavailable for {trading_date}"
                    )
                action_factor, actions = _required_stock_adjustment(
                    adjustment_engine,
                    symbol=symbol,
                    entry_at=entry_at,
                    mark_date=trading_date,
                    current_session_reference=live,
                )
                marks.append(
                    _stock_mark(
                        benchmark_id=benchmark_id,
                        symbol=symbol,
                        label=label,
                        quantity=quantity,
                        entry_price=entry_price,
                        entry_at=entry_at,
                        entry_fee=entry_fee,
                        mark_price=price,
                        observed=datetime.combine(trading_date, at, tzinfo=TAIPEI),
                        buy_rate=buy_rate,
                        sell_rate=sell_rate,
                        fee_schedule=fee_schedule,
                        source=source,
                        corporate_action_factor=action_factor,
                        corporate_actions=actions,
                        daily_reference_price=daily_reference_price,
                        previous_close=previous_close,
                        previous_close_date=previous_close_date,
                        previous_close_source=previous_close_source,
                    )
                )

        live_entry_at = datetime.fromisoformat(str(live["entry_at"])).astimezone(TAIPEI)
        pre_live_factor, pre_live_actions = _required_stock_adjustment(
            adjustment_engine,
            symbol=symbol,
            entry_at=entry_at,
            mark_date=live_entry_at.date(),
            current_session_reference=live,
        )
        origins[benchmark_id]["corporate_action_factor_to_live_entry"] = pre_live_factor
        origins[benchmark_id]["corporate_action_count_to_live_entry"] = len(
            pre_live_actions
        )
        origins[benchmark_id]["corporate_action_coverage_end"] = (
            adjustment_engine._corporate_action_coverage_end.isoformat()
            if adjustment_engine._corporate_action_coverage_end is not None
            else None
        )
    for path, proof in inputs:
        if resolve_source(path) != proof.source.path:
            raise ValueError("benchmark daily source advanced during reconstruction")
        proof.verify()

def _replay_tx_tail(args, *, start, end, now, session_dates, current_session_unclosed,
                    live_tx, origins, marks, provenance):
    """One valuation path for full rebuilds and closed-session TX-only extensions."""
    from scripts.run_tw_day_trade_simulation import _attach_tx_benchmark_previous_close_context

    final_settlement_path = args.final_settlement_path.resolve()
    if not final_settlement_path.is_file():
        raise FileNotFoundError(final_settlement_path)
    provenance["tx_final_settlement_path"] = str(final_settlement_path)
    from stockagent.data.parquet_lineage import ParquetLineage, receipt_fields
    final_lineage = ParquetLineage(final_settlement_path)
    provenance.update(receipt_fields(final_lineage.identity, hash_key="tx_final_settlement_sha256",
                                     source_key="tx_final_settlement_source"))
    seed, retained_rows, retained_provenance = ({}, [], {})
    if args.resume_history is not None:
        seed, retained_rows, retained_provenance = _retained_tx_prefix(
            args.resume_history.resolve(), expected_sha256=args.resume_history_sha256,
            session_dates=session_dates)
        provenance["retained_tx_prefix"] = {"path": str(args.resume_history.resolve()),
            "sha256": args.resume_history_sha256, "rows": len(retained_rows),
            "last_session_date": retained_rows[-1]["session_date"],
            "scope": "verified same-contract continuation; no omitted-state roll"}
    provenance["tx_capture_manifests"] = dict(retained_provenance.get("tx_capture_manifests") or {})
    provenance["tx_history_receipts"] = dict(retained_provenance.get("tx_history_receipts") or {})
    marks.extend(retained_rows)
    retained_days = {row["session_date"] for row in retained_rows}
    tx_rows = len(retained_rows)
    with tempfile.TemporaryDirectory(prefix="stockagent-tx-benchmark-replay-") as temp:
        tx_engine = _OfflineBenchmarkEngine(
            Path(temp),
            final_settlement_path=final_settlement_path,
        )
        if seed:
            tx_engine.state["benchmarks"][TX_CONTINUOUS_BENCHMARK_ID] = seed
        for trading_date in session_dates:
            day_key = trading_date.isoformat()
            if day_key in retained_days:
                continue
            manifest_root = (
                args.fop_capture_root
                / "manifests"
                / f"trade_date={trading_date.isoformat()}"
            )
            unclosed = trading_date == end and current_session_unclosed
            capture_contract = None
            interrupted = None
            capture_error = None
            minute_books = None
            if any(manifest_root.glob("worker=*.json")):
                try:
                    capture_contract, manifest_receipts = _tx_front_contract_metadata(
                        capture_root=args.fop_capture_root, trading_date=trading_date,
                    )
                except IncompleteTXCapture as exc:
                    if unclosed:
                        raise
                    interrupted = exc
                    capture_error = str(exc)
            if capture_contract is not None:
                provenance["tx_capture_manifests"][day_key] = {
                    "contract": capture_contract,
                    "receipts": manifest_receipts,
                }
                end_at = datetime.combine(trading_date, time(13, 45), tzinfo=TAIPEI)
                if unclosed:
                    end_at = now
                try:
                    books = _tx_day_books(
                        capture_root=args.fop_capture_root,
                        trading_date=trading_date,
                        contract_code=str(capture_contract["code"]),
                        end_at=end_at,
                    )
                    minute_books = _tx_complete_minute_books(
                        books,
                        trading_date=trading_date,
                        timestamp_column="snapshot_ts_ns",
                        epoch_utc=True,
                    )
                except (FileNotFoundError, ValueError, RuntimeError, pl.exceptions.PolarsError) as exc:
                    if unclosed:
                        raise
                    capture_error = f"{type(exc).__name__}: {exc}"
                    provenance["tx_capture_manifests"][day_key]["minute_coverage_error"] = capture_error
            if minute_books is not None:
                metadata = capture_contract
                quote_source = "retained_shioaji_fop_book_1s"
            else:
                if unclosed:
                    raise ValueError(f"no completed live TX capture for unfinished session {day_key}")
                minute_books, metadata, history_receipt, capture_receipts = _tx_historical_fallback(
                    history_root=args.tx_history_root.resolve(),
                    capture_root=args.fop_capture_root.resolve(),
                    final_settlement_path=final_settlement_path,
                    trading_date=trading_date, captured_contract=capture_contract, interrupted=interrupted,
                )
                if capture_receipts:
                    provenance["tx_capture_manifests"][day_key] = {
                        "contract": metadata,
                        "receipts": capture_receipts,
                        "fallback_reason": "future_expiry_not_in_final_settlement_history",
                    }
                history_proof = {
                    "contract": metadata,
                    "receipt": history_receipt,
                }
                if capture_error:
                    history_proof.update(
                        fallback_reason="realtime_capture_unavailable_or_missing_session_open",
                        realtime_capture_error=capture_error,
                    )
                provenance["tx_history_receipts"][day_key] = history_proof
                quote_source = "receipt_backed_shioaji_txfr1_historical_tick_l1"
            if seed and metadata["code"] != seed["contract_code"] and "expiry_checkpoint" not in provenance["retained_tx_prefix"]:
                checkpoint = _restore_expiry_checkpoint(tx_engine, retained_rows, seed)
                tx_engine.state["benchmarks"][TX_CONTINUOUS_BENCHMARK_ID].update(checkpoint)
                provenance["retained_tx_prefix"].update(expiry_checkpoint=checkpoint,
                    scope="verified dated official expiry chain; collateral flows excluded from trading PnL")
            close_context = {"delivery_month": metadata["delivery_month"]}
            _attach_tx_benchmark_previous_close_context(
                close_context,
                current_contract_code=str(metadata["code"]),
                trading_date=minute_books[0][0],
                day_session_path=args.tx_day_session_path.resolve(),
                history_root=args.tx_history_root.resolve(),
            )
            for observed, book, fresh in minute_books:
                quote = {
                    **close_context,
                    "bid": float(book["bid_price_1"]),
                    "ask": float(book["ask_price_1"]),
                    "quote_at": observed.isoformat(timespec="seconds"),
                    "source": quote_source,
                    "last_trading_date": metadata["last_trading_date"],
                }
                tx_engine._mark_tx_continuous_benchmark(
                    current_contract_code=str(metadata["code"]),
                    current_quote=quote,
                    previous_contract_quote={},
                    now=observed,
                )
                tx_mark = _tx_engine_history_mark(tx_engine, observed=observed)
                if tx_mark.get("contract_code") != metadata["code"] or tx_mark.get("roll_blocked_reason"):
                    raise RuntimeError(f"native physical TX roll was not accepted on {trading_date}")
                tx_mark["source"] = quote_source
                tx_mark["valuation_stale"] = not fresh
                tx_mark["fresh_quote_in_minute"] = bool(fresh)
                tx_mark["last_quote_carried"] = not fresh
                if bool(tx_mark.get("valuation_stale")):
                    tx_mark["valuation_source"] = (
                        "last_observed_best_bid_carried_without_interpolation"
                    )
                marks.append(tx_mark)
                tx_rows += 1
        tx_replayed = dict(tx_engine.state["benchmarks"][TX_CONTINUOUS_BENCHMARK_ID])

    entry_at = datetime.fromisoformat(str(tx_replayed["origin_entry_at"])).astimezone(
        TAIPEI
    )
    entry_price = float(tx_replayed["origin_entry_price"])
    live_tx_entry_at = datetime.fromisoformat(str(live_tx["entry_at"])).astimezone(
        TAIPEI
    )
    live_tx_entry_price = float(live_tx["entry_price"])
    tx_multiplier = TAIFEX_INDEX_FUTURES_MULTIPLIERS["TX"]
    before_live_origin = [
        row
        for row in marks
        if row.get("benchmark_id") == TX_CONTINUOUS_BENCHMARK_ID
        and datetime.fromisoformat(str(row["recorded_at"])).astimezone(TAIPEI)
        <= live_tx_entry_at
        and _finite(row.get("buy_hold_wealth_index")) is not None
    ]
    canonical_wealth_at_live_origin = (
        float(before_live_origin[-1]["buy_hold_wealth_index"])
        if before_live_origin
        else None
    )
    latest_close_context: dict[str, Any] = {
        "delivery_month": tx_replayed.get("contract_delivery_month")
    }
    _attach_tx_benchmark_previous_close_context(
        latest_close_context,
        current_contract_code=str(tx_replayed.get("contract_code") or ""),
        trading_date=datetime.combine(
            end + timedelta(days=1), time(8, 45), tzinfo=TAIPEI
        ),
        day_session_path=args.tx_day_session_path.resolve(),
        history_root=args.tx_history_root.resolve(),
    )
    origins[TX_CONTINUOUS_BENCHMARK_ID] = {
        "benchmark_id": TX_CONTINUOUS_BENCHMARK_ID,
        "session_date": start.isoformat(),
        "entry_at": entry_at.isoformat(timespec="seconds"),
        "entry_price": entry_price,
        "initial_capital_twd": float(tx_replayed["initial_capital_twd"]),
        "initial_fixed_fees_twd": 0.0,
        "initial_transaction_tax_twd": 0.0,
        "estimated_initial_fixed_fees_twd": TX_FEE_PER_SIDE_TWD,
        "estimated_initial_transaction_tax_twd": _tx_tax(entry_price, start),
        "gross_pnl_multiplier": tx_multiplier,
        "capital_basis": TX_FULLY_COLLATERALIZED_CAPITAL_BASIS,
        "maximum_leverage": 1.0,
        "holding_period": "cross_session_buy_and_hold_with_continuous_roll",
        "daily_return_basis": DAILY_RETURN_BASIS_PREVIOUS_CLOSE,
        "tracking_costs_excluded_from_return": True,
        "benchmark_accounting_contract_version": (
            MARKET_BENCHMARK_ACCOUNTING_CONTRACT_VERSION
        ),
        "source": "receipt_backed_same_contract_previous_close",
        "contract_code": (
            provenance["tx_capture_manifests"][start.isoformat()]["contract"]["code"]
            if start.isoformat() in provenance["tx_capture_manifests"]
            else provenance["tx_history_receipts"][start.isoformat()]["contract"][
                "code"
            ]
        ),
        "roll_contract": (
            "official final settlement after expiry; new front-month ask; "
            "calendar spread never booked as return"
        ),
        "canonical_buy_hold_wealth_at_live_origin": (
            canonical_wealth_at_live_origin
        ),
        "latest_completed_contract_code": tx_replayed.get("contract_code"),
        "latest_completed_close": latest_close_context.get("previous_close"),
        "latest_completed_close_date": latest_close_context.get(
            "previous_close_date"
        ),
        "latest_completed_close_source": latest_close_context.get(
            "previous_close_source"
        ),
        "live_origin": {
            "entry_at": live_tx.get("entry_at"),
            "entry_price": live_tx.get("entry_price"),
            "initial_fixed_fees_twd": 0.0,
            "initial_transaction_tax_twd": 0.0,
        },
    }

    marks = [_compact_benchmark_mark(row) for row in marks]
    marks.sort(key=lambda row: (str(row["recorded_at"]), str(row["benchmark_id"])))
    output = {
        # Keep the envelope at v1 so the already-running read-only dashboard
        # can consume an atomically rebuilt file without a process restart.
        # Row-level accounting semantics are versioned independently.
        "schema_version": 1,
        "created_at": now.isoformat(timespec="seconds"),
        "simulation_only": True,
        "production_order_possible": False,
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "origin_contract": {
            "stocks": (
                "one board lot held from the preceding official close; each day's "
                "return is current value divided by its preceding total-return "
                "close equivalent; official ex-date factors are applied once"
            ),
            "tx": (
                "one front-month TX held with cash equal to 100% of contract "
                "notional; each day uses the same physical contract's preceding "
                "close; rolls are chain-linked and their notional difference is "
                "an external collateral top-up or withdrawal, never return"
            ),
            "calendar_spread_return": "never booked as investment return",
            "missing_data": "fail closed; no synthetic price",
            "additional_shioaji_requests": 0,
        },
        "origins": origins,
        "marks": marks,
        "roll_history": list(tx_replayed.get("roll_history") or ()),
        "counts": {
            "marks": len(marks),
            "tx_minute_marks": tx_rows,
            "stock_marks": len(marks) - tx_rows,
        },
        "provenance": provenance,
    }
    expected_tx_rows = len(session_dates) * TX_SESSION_MINUTES
    if tx_rows != expected_tx_rows:
        raise RuntimeError(
            f"TX benchmark minute cardinality mismatch: {tx_rows} != {expected_tx_rows}"
        )
    if ParquetLineage(final_settlement_path).identity != final_lineage.identity:
        raise RuntimeError("official settlement source generation changed during benchmark rebuild")
    return output


def _publish_native_history(state_dir, output):
    destination = state_dir / BENCHMARK_HISTORY_FILENAME
    origins, marks = output["origins"], output["marks"]
    provenance = output["provenance"]
    changed = _write_json_if_semantically_changed(destination, output, compact=True)
    source_sha256 = _sha256(destination)
    projection = write_benchmark_projection(
        state_dir=state_dir,
        source_path=destination,
        source_sha256=source_sha256,
        origins=origins,
        marks=marks,
        created_at=str(output["created_at"]),
    )
    print(
        json.dumps(
            {
                "destination": str(destination),
                "sha256": source_sha256,
                "start_date": output["start_date"],
                "end_date": output["end_date"],
                "contract_codes": sorted(
                    {
                        item["contract"]["code"]
                        for item in provenance["tx_capture_manifests"].values()
                    }
                    | {
                        item["contract"]["code"]
                        for item in provenance["tx_history_receipts"].values()
                    }
                ),
                **output["counts"],
                "additional_shioaji_requests": 0,
                "changed": changed,
                **projection,
            },
            ensure_ascii=False,
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
