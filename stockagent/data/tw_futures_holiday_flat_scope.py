"""Receipt-bound research eligibility that leaves the account flat over excluded holidays."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import json
from pathlib import Path

import numpy as np
import polars as pl

from downloader.artifact_io import sha256_file
from stockagent.data.polars_io import scan_parquet


HOLIDAY_FLAT_POLICY = "verified_terminal_before_excluded_holiday_v1"
_KEYS = ["date", "physical_contract"]
_HOLIDAY_INPUT_CONTRACT = "tw_futures_existing_source_holiday_research_scope_v1"


@dataclass(frozen=True, slots=True)
class FlatHolidayScope:
    segments: pl.DataFrame
    excluded_dates: tuple[date, ...]
    sha256: str


def read_flat_holiday_scope(
    path: Path, digest: str, decision_dates: np.ndarray, *, required_exclusions: set[str],
) -> FlatHolidayScope:
    if sha256_file(path) != digest:
        raise ValueError("holiday exclusion scope differs from its configured SHA-256")
    document = json.loads(path.read_bytes())
    if (document.get("contract") != _HOLIDAY_INPUT_CONTRACT
            or document.get("historical_broker_receipts_inferred") is not False
            or document.get("continuous_benchmark_replay_admitted") is not False):
        raise ValueError("holiday exclusion scope must identify unavailable original account events")

    def read_table(name: str, columns: list[str]) -> pl.DataFrame:
        record = document["outputs"][name]
        table = path.parent / record["path"]
        if sha256_file(table) != record["sha256"]:
            raise ValueError(f"holiday exclusion table differs from its receipt: {name}")
        frame = pl.read_parquet(table, columns=columns)
        if frame.height != record["rows"]:
            raise ValueError(f"holiday exclusion table row count differs: {name}")
        return frame

    windows = read_table("market_decision_segments", ["date", "segment", "new_account_required"])
    gaps = read_table("excluded_account_days", [
        "account_date", "last_market_date", "next_market_date", "excluded_from_continuous_account",
    ])
    if (windows.schema != {"date": pl.Date, "segment": pl.Int64, "new_account_required": pl.Boolean}
            or gaps.schema != {"account_date": pl.Date, "last_market_date": pl.Date,
                                "next_market_date": pl.Date, "excluded_from_continuous_account": pl.Boolean}
            or any(windows.null_count().row(0)) or any(gaps.null_count().row(0))
            or not np.array_equal(windows["date"].to_numpy(), decision_dates)
            or not gaps["excluded_from_continuous_account"].all()
            or gaps["account_date"].is_duplicated().any()):
        raise ValueError("holiday exclusion must preserve the exact decision calendar and dated omissions")
    excluded_dates = tuple(gaps["account_date"].sort().to_list())
    if {str(day) for day in excluded_dates} != required_exclusions:
        raise ValueError("holiday exclusion dates differ from the required historical scope")
    starts = {decision_dates[0]}
    for gap, left, right, _ in gaps.iter_rows():
        next_day = np.datetime64(right, "D")
        i = int(np.searchsorted(decision_dates, next_day))
        if (i == 0 or i == len(decision_dates)
                or decision_dates[i] != next_day or decision_dates[i - 1] != np.datetime64(left, "D")
                or not left < gap < right):
            raise ValueError("excluded holiday must be bounded by adjacent original decisions")
        starts.add(next_day)
    boundaries = np.isin(decision_dates, sorted(starts))
    if (not np.array_equal(windows["new_account_required"].to_numpy(), boundaries)
            or not np.array_equal(windows["segment"].to_numpy(), boundaries.cumsum())):
        raise ValueError("holiday scope segment boundaries disagree with the accounted exclusions")
    return FlatHolidayScope(windows.select("date", "segment"), excluded_dates, digest)


def flat_holiday_entry_scope(
    scope: FlatHolidayScope, *, daily_path: Path, rules_path: Path,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Return rejected physical rows and the prior market cash events that prove flatness.

    Eligibility uses a real final cash settlement in the same period. An
    outgoing adjustment can transfer inventory to another physical generation,
    so its source is ineligible in periods with an excluded close. The final
    period has no later excluded holiday and retains ordinary carry admission.
    """
    bounded_periods = scope.segments["segment"].max()
    decision_scope = scope.segments.with_row_index("session_index").lazy()
    daily = scan_parquet(daily_path).select(
        *_KEYS, "symbol", "first_observed_date", "calendar_end", "official_expiry",
        "cash_settlement", "accounting_only_date", "final_settlement_price",
        "valuation_research_terminal_assumption",
    ).join(decision_scope, on="date", how="inner")
    rules = scan_parquet(rules_path).select(
        *_KEYS, "terminal_contract_value_twd", "carry_from_physical_contract",
    )
    # The source of each transfer can have been opened on any earlier day in
    # that physical life. Deny it in every bounded period, including when the
    # transfer posts on an omitted account day.
    transfer_sources = rules.filter(
        pl.col("carry_from_physical_contract").is_not_null()
        & (pl.col("carry_from_physical_contract") != "")
        & (pl.col("carry_from_physical_contract") != pl.col("physical_contract"))
    ).select(
        pl.col("carry_from_physical_contract").alias("physical_contract"),
    ).unique()
    closed_periods = daily.filter(pl.col("segment") < bounded_periods)
    life = closed_periods.group_by("segment", "physical_contract").agg(
        pl.col("symbol").n_unique().alias("slot_count"),
        pl.col("session_index").n_unique().alias("observed_sessions"),
        pl.col("session_index").min().alias("start_index"),
        pl.col("session_index").max().alias("end_index"),
    ).filter(
        (pl.col("slot_count") == 1)
        & (pl.col("observed_sessions") == pl.col("end_index") - pl.col("start_index") + 1)
    ).select("segment", "physical_contract", "end_index")
    final_cash = closed_periods.filter(
        pl.col("cash_settlement")
        & ~pl.col("accounting_only_date")
        & ~pl.col("valuation_research_terminal_assumption").fill_null(True)
        & (pl.col("date") == pl.col("calendar_end"))
        & (pl.col("date") == pl.col("official_expiry"))
        & pl.col("final_settlement_price").is_finite()
        & (pl.col("final_settlement_price") > 0)
    ).join(life, on=["segment", "physical_contract"], how="inner", validate="m:1").filter(
        pl.col("session_index") == pl.col("end_index")
    ).join(rules.select(*_KEYS, "terminal_contract_value_twd"), on=_KEYS, how="inner", validate="1:1").filter(
        pl.col("terminal_contract_value_twd").is_finite() & (pl.col("terminal_contract_value_twd") > 0)
    ).join(transfer_sources, on="physical_contract", how="anti").select(
        "segment", "physical_contract", pl.col("date").alias("terminal_date"),
        pl.col("symbol").alias("terminal_symbol"),
    ).collect()
    if final_cash.select(pl.struct("segment", "physical_contract").n_unique()).item() != final_cash.height:
        raise ValueError("holiday flatness requires a unique dated cash event per physical life")
    exclusions = daily.join(final_cash.lazy(), on=["segment", "physical_contract"], how="left",
                            validate="m:1")
    exclusions = exclusions.filter(
        pl.col("accounting_only_date")
        | pl.col("first_observed_date").is_null()
        | (pl.col("first_observed_date") >= pl.col("date"))
        | ((pl.col("segment") < bounded_periods) & (
            pl.col("terminal_date").is_null() | (pl.col("date") > pl.col("terminal_date"))
            | (pl.col("symbol") != pl.col("terminal_symbol"))))
    ).select(*_KEYS, "symbol").collect()
    return exclusions, final_cash


def apply_flat_holiday_entry_scope(daily, calendar, rejected: pl.DataFrame, final_cash: pl.DataFrame) -> None:
    """Mask only entry capacity and verify the exact ledger will retire admitted inventory."""
    from stockagent.data import tw_futures_margin as margin

    def indices(frame: pl.DataFrame, date_column: str, symbol_column: str):
        dates = frame[date_column].to_numpy()
        day_indices = np.searchsorted(calendar.dates, dates)
        slots = frame[symbol_column].str.extract(r"^TAIFEX_SLOT_(\d+)$").cast(pl.Int64)
        if (np.any(day_indices >= len(calendar.dates))
                or not np.array_equal(calendar.dates[day_indices], dates)
                or slots.null_count()):
            raise ValueError("holiday flatness scope changed the physical account axes")
        slot_indices = slots.to_numpy() - 1
        if np.any((slot_indices < 0) | (slot_indices >= len(daily.symbols))):
            raise ValueError("holiday flatness scope has an invalid slot")
        return day_indices, slot_indices

    tape = daily.integer_execution
    terminal_days, terminal_slots = indices(final_cash, "terminal_date", "terminal_symbol")
    if (not np.all(tape[terminal_days, terminal_slots, 2] == 1)
            or not np.all(daily.must_liquidate_mask[terminal_days, terminal_slots])
            or not np.all(tape[terminal_days, terminal_slots, margin.CASH_SETTLEMENT] == 1)):
        raise ValueError("holiday flatness terminal proof disagrees with the whole-contract executor")
    days, slots = indices(rejected, "date", "symbol")
    tape[days, slots, 1] = 0
    tape[days, slots, 8] = 0
