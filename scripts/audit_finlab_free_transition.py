#!/usr/bin/env python3
"""Inventory exact FinLab keys and export receipt-pinned daily fallback deltas."""
from __future__ import annotations

import argparse
from bisect import bisect_right
from collections import Counter, defaultdict
from contextlib import closing
import csv
from datetime import UTC, date, datetime
import io
import json
from pathlib import Path
import sqlite3
import sys
from tempfile import NamedTemporaryFile

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from downloader.artifact_io import atomic_write_bytes, atomic_write_json, durable_replace
from downloader.parquet_integrity import parquet_receipt_error, sha256_file
from scripts.download_finlab_history import has_local_download, local_plan_reads, read_key_state
from stockagent.data.finlab_acquisition_contract import read_verified_empty_evidence, utc_time
from stockagent.data.finlab_plan_access import catalog_access, is_windowed_key, read_object
from stockagent.data.partitioned_parquet import ParquetSource
from stockagent.data.tw_public_cross_source_fill import MAPPINGS, missing_only, unique_values


INSTITUTIONAL_GROUPS = (
    ("外陸資", "(不含外資自營商)", "Foreign_Investor"),
    ("外資自營商", "", "Foreign_Dealer_Self"),
    ("投信", "", "Investment_Trust"),
    ("自營商", "(自行買賣)", "Dealer_self"),
    ("自營商", "(避險)", "Dealer_Hedging"),
)
INSTITUTIONAL_TRADES = "TaiwanStockInstitutionalInvestorsBuySell"

DAILY_FIELDS = {
    "TaiwanStockPrice": {
        "price:開盤價": ("open", "TWD"), "price:最高價": ("max", "TWD"),
        "price:最低價": ("min", "TWD"), "price:收盤價": ("close", "TWD"),
        "price:成交股數": ("Trading_Volume", "shares"),
        "price:成交筆數": ("Trading_turnover", "transactions"),
        "price:成交金額": ("Trading_money", "TWD"),
    },
    "TaiwanStockDayTrading": {
        "intraday_trading:當日沖銷交易成交股數": ("Volume", "shares"),
        "intraday_trading:當日沖銷交易買進成交金額": ("BuyAmount", "TWD"),
        "intraday_trading:當日沖銷交易賣出成交金額": ("SellAmount", "TWD"),
    },
    "TaiwanStockAfterHoursFixedPriceTrading": {
        "after_market_fixed_price:成交價": ("price", "TWD"),
        "after_market_fixed_price:成交筆數": ("trading_turnover", "transactions"),
        "after_market_fixed_price:成交金額": ("trading_money", "TWD"),
    },
    "TaiwanStockConvertibleBondDaily": {
        "cb_price:開盤價": ("open", "percent_of_par"), "cb_price:最高價": ("max", "percent_of_par"),
        "cb_price:最低價": ("min", "percent_of_par"), "cb_price:收盤價": ("close", "percent_of_par"),
        "cb_price:成交張數": ("unit", "convertible_bond_lots"),
        "cb_price:成交筆數": ("no_of_transactions", "transactions"),
        "cb_price:成交金額": ("trading_value", "TWD"),
    },
    INSTITUTIONAL_TRADES: {
        f"institutional_investors_trading_summary:{prefix}{label}股數{suffix}": (f"{name}/{field}", "shares")
        for prefix, suffix, name in INSTITUTIONAL_GROUPS
        for field, label in (("buy", "買進"), ("sell", "賣出"), ("net", "買賣超"))
    },
}


def _daily_receipts(finmind: Path, dataset: str, from_date: str) -> dict:
    with closing(sqlite3.connect(f"{(finmind/'queue.sqlite3').resolve().as_uri()}?mode=ro", uri=True)) as conn:
        return dict(conn.execute("SELECT partition,receipt_path FROM tasks WHERE dataset=? AND data_id='' "
                                 "AND partition>=? AND kind='day' AND state='complete' ORDER BY partition",
                                 (dataset, from_date)))


def _read_daily(finmind: Path, dataset: str, day: str, relative: str):
    path = finmind / relative
    if not path.resolve().is_relative_to(finmind.resolve()):
        raise ValueError("unsafe FinMind receipt path")
    r = read_object(path)
    if (r.get("dataset") != dataset or r.get("partition") != day or r.get("data_id") != ""
            or r.get("status") != "complete" or utc_time(r.get("fetched_at_utc")) is None
            or parquet_receipt_error(finmind, r)):
        raise ValueError(f"unverified FinMind day {dataset} {day}")
    with ParquetSource(finmind / r["parquet_path"]) as source:
        frame = source.scan().collect(engine="streaming")
    if set(frame["date"].cast(pl.String).str.slice(0, 10)) != {day}:
        raise ValueError(f"FinMind foreign date in {dataset} {day}")
    if dataset == "TaiwanStockConvertibleBondDaily":
        frame = frame.filter(pl.col("transaction_type") == "等價").rename({"cb_id": "stock_id"})
    elif dataset == INSTITUTIONAL_TRADES:
        frame = frame.with_columns((pl.col("buy") - pl.col("sell")).alias("net"))
    return frame, r


def daily_deltas(finlab: Path, finmind: Path, *, from_date: str):
    """Check overlap in current receipts, then use only dates beyond the FinLab head."""
    audits, deltas = {}, []
    for dataset, fields in DAILY_FIELDS.items():
        paths = _daily_receipts(finmind, dataset, from_date)
        days = list(paths)
        snapshots = {}
        for key, (field, unit) in fields.items():
            r = read_key_state(key, finlab)
            last = str(r.get("last_non_null_source_index") or "")[:10]
            index = bisect_right(days, last)
            if not index or not has_local_download(key, finlab):
                continue

            def candidate(day, symbols):
                if day not in snapshots:
                    snapshots[day] = _read_daily(finmind, dataset, day, paths[day])
                frame, receipt = snapshots[day]
                column = field
                if dataset == INSTITUTIONAL_TRADES:
                    group, column = field.split("/")
                    frame = frame.filter(pl.col("name") == group)
                return unique_values(frame.filter(pl.col("stock_id").is_in(symbols)).select(
                    pl.col("stock_id").alias("symbol"), pl.lit(day).alias("period"),
                    pl.col(column).cast(pl.Float64).alias("value")), ["period", "symbol"])[0], receipt

            sample_day = days[index - 1]
            with ParquetSource(finlab / r["parquet_path"]) as source:
                symbols = [name for name in source.schema.names if name not in r.get("source_index_columns", ["source_index"])]
                sample, source_receipt = candidate(sample_day, symbols)
                if not sample.height:
                    continue
                primary = source.scan().filter(pl.col("source_index").str.starts_with(sample_day)) \
                    .select(sample["symbol"].to_list()).collect(engine="streaming")
            primary = primary.unpivot(variable_name="symbol", value_name="value").with_columns(
                pl.lit(sample_day).alias("period"), pl.col("value").cast(pl.Float64))
            _, proof, _ = missing_only(primary, sample, min_agreement=1., absolute_tolerance=1e-6,
                                       relative_tolerance=0.)
            added = 0
            if proof["accepted"]:
                for day in days[index:]:
                    values, future_receipt = candidate(day, symbols)
                    if values.height:
                        deltas.append(values.with_columns(
                            pl.lit(key).alias("dataset"), pl.lit(unit).alias("unit"),
                            pl.lit(dataset).alias("source_dataset"), pl.lit(paths[day]).alias("source_receipt"),
                            pl.lit(future_receipt["sha256"]).alias("source_object_sha256"),
                            pl.lit(future_receipt["fetched_at_utc"]).alias("observed_at_utc"),
                            pl.lit(r["sha256"]).alias("finlab_head_sha256")))
                        added += values.height
            audits[key] = {**proof, "sample_date": sample_day, "finlab_through": last,
                           "filled_keys": added, "source_dataset": dataset, "source_field": field, "unit": unit,
                           "sample_source_sha256": source_receipt["sha256"], "finlab_head_sha256": r["sha256"]}
    return audits, deltas


def write_inventory(finlab: Path, target: Path, audits: dict) -> dict:
    document = read_object(finlab / "catalog/plan_access.json")
    access = catalog_access(finlab)
    if not access:
        raise ValueError("verified FinLab access catalogue is missing")
    markets = defaultdict(list)
    for market, rows in document["markets"].items():
        for row in rows:
            markets[row["dataset"]].append(market)
    result = io.StringIO()
    columns = ["dataset", "markets", "access", "free_until", "finlab_state", "first_index", "last_index",
               "rows", "source_checked_at_utc", "last_attempt_status", "alternate_state",
               "alternate_source", "alternate_field", "new_alternate_cells", "receipt_sha256"]
    csv_output = csv.DictWriter(result, columns)
    csv_output.writeheader()
    counts = Counter()
    with local_plan_reads():
        for key, scope in access.items():
            r = read_key_state(key, finlab)
            attempt = read_key_state(key, finlab, "attempts")
            if scope.requires_date_range or is_windowed_key(key):
                state = "partitioned_family_example"
            elif has_local_download(key, finlab):
                state = "verified_local_receipt"
            elif read_verified_empty_evidence(key, finlab, attempt):
                state = "source_all_null"
            else:
                state = "missing_verified_receipt"
            counts[state] += 1
            alternate = audits.get(key, {})
            mapping = MAPPINGS.get(key)
            if alternate.get("accepted"):
                alt = ("matching_overlap", "FinMind/" + alternate["source_dataset"], alternate["source_field"])
            elif alternate:
                alt = ("review_sample_difference", "FinMind/" + alternate["source_dataset"], alternate["source_field"])
            elif mapping:
                alt = ("existing_semantic_adapter", "FinMind/" + mapping.dataset, mapping.field)
            elif key.startswith("tw_minute:"):
                alt = ("different_coverage", "Shioaji minute and FinMind/TaiwanStockKBar", "")
            elif key.startswith("tw_tick:"):
                alt = ("different_coverage", "FinMind/TaiwanStockPriceTick and Shioaji", "")
            elif key.startswith("tw_futures_minute:"):
                alt = ("different_sessions_and_coverage", "TAIFEX and Shioaji FOP", "")
            elif key == "broker_transactions":
                alt = ("different_coverage", "FinMind/TaiwanStockTradingDailyReport", "")
            else:
                alt = ("no_equivalent_verified", "", "")
            csv_output.writerow(dict(dataset=key, markets="|".join(markets[key]), access=scope.auth or "unknown",
                free_until=scope.free_until, finlab_state=state, first_index=r.get("first_non_null_source_index"),
                last_index=r.get("last_non_null_source_index"), rows=r.get("rows"),
                source_checked_at_utc=r.get("source_checked_at_utc"), last_attempt_status=attempt.get("status"),
                alternate_state=alt[0], alternate_source=alt[1], alternate_field=alt[2],
                new_alternate_cells=alternate.get("filled_keys", 0), receipt_sha256=r.get("sha256")))
    atomic_write_bytes(target, result.getvalue().encode("utf-8"), mode=0o600)
    return dict(counts)


def _write_daily_delta(output: Path, frame: pl.DataFrame) -> dict:
    with NamedTemporaryFile(dir=output, suffix=".parquet.tmp", delete=False) as handle:
        temp = Path(handle.name)
    try:
        frame.write_parquet(temp, compression="zstd")
        with ParquetSource(temp) as snapshot:
            if not snapshot.scan().collect().equals(frame):
                raise ValueError("supplemental readback mismatch")
        digest = sha256_file(temp)
        path = output / f"finmind-daily-delta-{digest[:16]}.parquet"
        if not path.exists() or sha256_file(path) != digest:
            durable_replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)
    return {"path": path.name, "sha256": digest, "date": frame["period"][0], "rows": frame.height}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--from-date", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    finlab, finmind = args.root / "data_finlab", args.root / "data_finmind/sponsor"
    output = args.output_dir
    output.mkdir(parents=True, exist_ok=True, mode=0o700)
    audits, deltas = daily_deltas(finlab, finmind, from_date=args.from_date.isoformat())
    delta_receipt = None
    if deltas:
        delta = pl.concat(deltas).sort("period", "dataset", "symbol")
        if delta.select(pl.struct("dataset", "period", "symbol").is_duplicated().any()).item():
            raise ValueError("duplicate supplemental observation")
        partitions = [_write_daily_delta(output, frame) for frame in delta.partition_by("period")]
        delta_receipt = {"partitions": partitions, "rows": delta.height,
                         "first": delta["period"].min(), "last": delta["period"].max(),
                         "historical_release_timestamp": False}
    inventory = output / "catalog.csv"
    counts = write_inventory(finlab, inventory, audits)
    summary = {"observed_at_utc": datetime.now(UTC).isoformat(), "provider_calls": 0,
               "catalog_states": counts, "catalog_sha256": sha256_file(inventory),
               "finmind_mapped_keys": len(MAPPINGS), "daily_field_audits": audits, "delta": delta_receipt}
    atomic_write_json(output / "fallback-readback.json", summary)
    print(json.dumps({k: v for k, v in summary.items() if k != "daily_field_audits"}, ensure_ascii=False))


if __name__ == "__main__":
    main()
