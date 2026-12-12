"""Adapt receipt-backed one-minute futures KBars to the existing daily executor.

No transaction archive is read. Shioaji futures Amount is price * contracts
(not TWD notional); Amount / Volume preserves the executor's minute VWAP.
"""
from __future__ import annotations

from datetime import date, datetime, time
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import re
from zoneinfo import ZoneInfo

import polars as pl
from stockagent.data.partitioned_parquet import resolve_source
from stockagent.data.polars_io import read_parquet as read_source_parquet
from stockagent.data.working_parquet import source_is_file

from downloader.artifact_io import sha256_file
from stockagent.data.tw_stock_futures_minute import EVENT_MINUTES

KBAR_SOURCE = "shioaji_exact_futures_kbars_1m"


def contract_sources_digest(contracts: list[dict]) -> str:
    return hashlib.sha256(json.dumps(contracts, sort_keys=True).encode()).hexdigest()


def validate_kbar_completion(item: dict, *, product: str | None = None,
                             asset_class: str = "stock_future", through: date | None = None) -> None:
    start, end = date.fromisoformat(item["start"]), date.fromisoformat(item["end"])
    finished = datetime.fromisoformat(item["finished_at_utc"].replace("Z", "+00:00"))
    if start > end or finished.tzinfo is None:
        raise ValueError("invalid KBar query interval or completion timezone")
    # A long collector query may extend beyond the reviewed rule horizon.
    # A consumer of an earlier subset proves that subset's close, without
    # claiming either the query end or unreviewed product rules are complete.
    selected_end = end if through is None else through
    if not start <= selected_end <= end:
        raise ValueError("selected KBar completion date outside query interval")
    end_minute = 825
    if product is not None:
        from stockagent.data.tw_price_rules import taifex_futures_day_session_minutes
        _, end_minute = taifex_futures_day_session_minutes(
            selected_end, product_code=product, asset_class=asset_class,
        )
    close = time(*divmod(end_minute, 60))
    if finished.astimezone(ZoneInfo("Asia/Taipei")) < datetime.combine(selected_end, close, ZoneInfo("Asia/Taipei")):
        raise ValueError("KBar query finished before the completed day session")


def kbar_day_session_proof(day: date, *, product: str, asset_class: str) -> dict:
    """Bind an all-futures observed day to its dated product/session contract."""
    from stockagent.data.tw_price_rules import (
        TAIFEX_FUTURES_HISTORY_CONTRACT_VERSION, taifex_futures_day_session_minutes,
    )
    start, end = taifex_futures_day_session_minutes(day, product_code=product, asset_class=asset_class)
    return {"contract_version": TAIFEX_FUTURES_HISTORY_CONTRACT_VERSION,
            "date": str(day), "start_minute": start, "end_minute": end}


def validate_kbar_product_session(item: dict, *, day: date) -> None:
    """Old stock receipts remain valid; all-futures receipts need explicit proof."""
    product, asset_class = item.get("product"), item.get("asset_class")
    if (not isinstance(product, str) or not isinstance(asset_class, str)
            or item.get("physical_contract", "").split(":", 1)[0] != product):
        raise ValueError("all-futures KBar receipt lacks its physical product/session identity")
    current = kbar_day_session_proof(day, product=product, asset_class=asset_class)
    recorded = item.get("day_session")
    # Version 8 adds I5F and leaves the prior products' exact intervals intact.
    legacy = product.upper() != "I5F" and recorded == {**current, "contract_version": 7}
    if recorded != current and not legacy:
        raise ValueError("all-futures KBar dated session proof differs from the product rules")
    validate_kbar_completion(item, product=product, asset_class=asset_class)


def empty_minute_bars() -> pl.DataFrame:
    return pl.DataFrame(schema={
        "date": pl.Date, "physical_contract": pl.String, "minute": pl.Int32,
        **{field: pl.Float64 for field in ("vwap", "high", "low", "close", "volume")},
        "source_file_sha256": pl.String,
    })


def normalize_futures_kbars(frame: pl.DataFrame, *, code: str,
                           physical_contract: str, source_sha256: str,
                           full_session: bool = False, product: str | None = None,
                           asset_class: str = "stock_future") -> pl.DataFrame:
    required = {"ts", "trading_date", "query_contract", "security_type",
                "Open", "High", "Low", "Close", "Volume", "Amount"}
    if not required <= set(frame.columns):
        raise ValueError(f"incomplete one-minute KBar schema: {code}")
    if frame.select(pl.any_horizontal(pl.col(c).is_null() for c in required).any()).item():
        raise ValueError(f"null one-minute KBar facts: {code}")
    if frame["ts"].is_duplicated().any():
        raise ValueError(f"duplicate KBar timestamp: {code}")
    frame = frame.with_columns(
        pl.col("ts").cast(pl.Datetime("ns")).alias("bar_end"),
        pl.col("trading_date").cast(pl.Date),
        *(pl.col(c).cast(pl.Float64) for c in ("Open", "High", "Low", "Close", "Volume", "Amount")),
    )
    if frame.filter(
        (pl.col("query_contract") != code) | (pl.col("security_type") != "FUT")
        | (pl.col("ts") % 60_000_000_000 != 0)
        | ~pl.all_horizontal(pl.col(c).is_finite() for c in ("Open", "High", "Low", "Close", "Volume", "Amount"))
        | (pl.col("Volume") < 0) | (pl.col("Volume") != pl.col("Volume").floor())
        | (pl.col("Amount") < 0)
        | ((pl.col("Volume") == 0) & (pl.col("Amount") != 0))
    ).height:
        raise ValueError(f"invalid KBar identity, minute timestamp or quantity: {code}")
    frame = frame.filter(pl.col("Volume") > 0).with_columns(
        (pl.col("Amount") / pl.col("Volume")).alias("vwap"),
    )
    if product is not None and frame.height:
        from stockagent.data.tw_price_rules import price_on_taifex_futures_tick_grid_numpy
        for field in ("Open", "High", "Low", "Close"):
            if not price_on_taifex_futures_tick_grid_numpy(
                frame[field].to_numpy(), frame["trading_date"].to_numpy(),
                product_codes=product, asset_classes=asset_class,
            ).all():
                raise ValueError(f"off-grid dated futures KBar {field}: {code}")
    if frame.filter(
        (pl.col("Low") <= 0) | (pl.col("High") < pl.col("Low"))
        | ~pl.col("Open").is_between(pl.col("Low"), pl.col("High"))
        | ~pl.col("Close").is_between(pl.col("Low"), pl.col("High"))
        | ~pl.col("vwap").is_between(pl.col("Low") - 1e-8, pl.col("High") + 1e-8)
    ).height:
        raise ValueError(f"KBar OHLC or Amount/Volume price scale mismatch: {code}")
    full_session_filter = pl.col("minute").is_between(526, 825)
    if product is not None and full_session:
        from stockagent.data.tw_price_rules import taifex_futures_day_session_minutes
        limits = []
        for day in frame["trading_date"].unique().to_list():
            start, end = taifex_futures_day_session_minutes(day, product_code=product, asset_class=asset_class)
            limits.append({"trading_date": day, "_session_start": start + 1, "_session_end": end})
        if limits:
            frame = frame.join(pl.DataFrame(limits), on="trading_date", how="left", validate="m:1")
            full_session_filter = pl.col("minute").is_between(pl.col("_session_start"), pl.col("_session_end"))
    return (
        frame.with_columns(
            (pl.col("bar_end").dt.hour().cast(pl.Int32) * 60
             + pl.col("bar_end").dt.minute()).alias("minute"),
        )
        .filter((pl.col("bar_end").dt.date() == pl.col("trading_date"))
                & (full_session_filter if full_session else pl.col("minute").is_in(EVENT_MINUTES)))
        .select(
            pl.col("trading_date").alias("date"),
            pl.lit(physical_contract).alias("physical_contract"), "minute", "vwap",
            pl.col("High").alias("high"), pl.col("Low").alias("low"),
            pl.col("Close").alias("close"), pl.col("Volume").alias("volume"),
            pl.lit(source_sha256).alias("source_file_sha256"),
        )
    )


def read_futures_kbar_sources(root: Path, selected: pl.DataFrame,
                             expected_dates: list[date], *,
                             all_futures: bool = False,
                             full_session: bool = False,
                             invalid_source_days: list[dict] | None = None) -> tuple[pl.DataFrame, list[dict], list[dict]]:
    """Use the existing collector's inventory/chunks; missing != zero volume."""
    from downloader.download_shioaji_historical_market_data import load_inventory, _valid_receipt

    needed = {(str(r["date"]), r["physical_contract"]): r for r in selected.iter_rows(named=True)}
    wanted_by_contract = defaultdict(set)
    for d, contract in needed:
        wanted_by_contract[contract].add(d)
    physical_by_alias = defaultdict(set)
    if all_futures:
        for item in needed.values():
            # A canonical lifetime can include expiry/generation suffixes.
            # Use the explicitly dated delivery field when supplied, never
            # parse those identity suffixes as a broker delivery month.
            month = str(item.get("contract") or item["physical_contract"].rsplit(":", 1)[-1])
            for alias in {item["product"], *str(item.get("shioaji_roots") or item["product"]).split(",")}:
                physical_by_alias[(alias.strip(), month)].add(item["physical_contract"])
        for alias, physicals in physical_by_alias.items():
            by_day = {}
            for physical in physicals:
                for day in wanted_by_contract[physical]:
                    if day in by_day and by_day[day] != physical:
                        raise ValueError(f"ambiguous dated physical KBar root: {day} {alias}")
                    by_day[day] = physical

    def inventory_targets(rows):
        for row in rows:
            if (row.collection != "exact_futures" or row.security_type != "FUT"
                    or row.code.endswith(("R1", "R2")) or not re.fullmatch(r"\d{6}", row.delivery_month)):
                continue
            physicals = (physical_by_alias.get((row.root, row.delivery_month), set()) if all_futures
                         else {f"{row.root}:{row.delivery_month}"})
            for physical in sorted(physicals):
                yield row, physical
    covered: dict[tuple[str, str], dict] = {}
    observed_days: dict[tuple[str, str], pl.DataFrame] = {}
    frames = []
    inventory = root / "inventory" / "contracts.parquet"
    if source_is_file(inventory):
        inventory_source = resolve_source(inventory)
        digest = sha256_file(inventory_source)
        manifest_path = inventory.with_name('manifest.json')
        manifest_bytes = manifest_path.read_bytes()
        manifest = json.loads(manifest_bytes)
        if manifest.get("source") != "shioaji_contract_v2" or manifest.get("contracts_sha256") != digest:
            raise ValueError("KBar physical-contract inventory SHA mismatch")
        for row, physical in inventory_targets(load_inventory(root)):
            wanted = wanted_by_contract[physical]
            if not wanted:
                continue
            base = root / "contracts" / row.asset_class / row.code / "kbars"
            for receipt_path in sorted(base.glob("*/receipt.json")):
                data_path = receipt_path.with_name("data.parquet")
                receipt = _valid_receipt(receipt_path, data_path, method="kbars", code=row.code)
                if receipt is None:
                    raise ValueError(f"invalid KBar chunk receipt or SHA: {receipt_path}")
                start, end = date.fromisoformat(receipt["start"]), date.fromisoformat(receipt["end"])
                if start > end or start < row.begin_date or end > row.end_date:
                    raise ValueError(f"KBar query interval outside contract inventory: {receipt_path}")
                dates = sorted(d for d in wanted if str(start) <= d <= str(end))
                if not dates:
                    continue
                # A completed API request during the session is still partial history.
                metadata = needed[(dates[0], physical)]
                validate_kbar_completion(
                    receipt, product=metadata["product"] if all_futures else None,
                    asset_class=metadata.get("asset_class", "stock_future"),
                    through=date.fromisoformat(dates[-1]) if all_futures else None,
                )
                receipt_sha = sha256_file(receipt_path)
                chunk_sha = receipt.get("sha256") if receipt["status"] == "complete" else receipt_sha
                raw = read_source_parquet(data_path) if receipt["status"] == "complete" else pl.DataFrame()
                if raw.height != receipt.get("rows"):
                    raise ValueError(f"KBar receipt row count mismatch: {receipt_path}")
                if raw.height:
                    def normalize(frame):
                        return normalize_futures_kbars(frame, code=row.code, physical_contract=physical,
                            source_sha256=chunk_sha, product=metadata["product"] if all_futures else None,
                            asset_class=metadata.get("asset_class", "stock_future"), full_session=full_session)
                    selected_raw = raw.filter(pl.col("trading_date").cast(pl.String).is_in(dates)) if all_futures else raw
                    try:
                        bars = normalize(selected_raw)
                    except ValueError:
                        if invalid_source_days is None:
                            raise
                        # Preserve invalid source days as explicit repair work.
                        # The default reader still rejects invalid observations.
                        valid_dates, valid_bars = [], []
                        for day in dates:
                            try:
                                daily_bars = normalize(raw.filter(pl.col("trading_date").cast(pl.String) == day))
                            except ValueError as exc:
                                invalid_source_days.append({"date": day, "physical_contract": physical,
                                    "query_contract": row.code, "path": str(data_path), "sha256": chunk_sha,
                                    "receipt_path": str(receipt_path), "receipt_sha256": receipt_sha,
                                    "error": str(exc), "status": "rejected_source_day"})
                            else:
                                valid_dates.append(day)
                                valid_bars.append(daily_bars)
                        dates = valid_dates
                        bars = pl.concat(valid_bars, how="vertical_relaxed") if valid_bars else empty_minute_bars()
                    raw_dates = set(map(str, raw["trading_date"].unique()))
                    if raw_dates != set(receipt["observed_trading_dates"]):
                        raise ValueError(f"KBar chunk dates disagree with receipt: {receipt_path}")
                    # A query's last evening can belong to the next trading date.
                    # Only same-date completed day-session bars establish coverage here.
                    bar_end = pl.col("ts").cast(pl.Datetime("ns"))
                    minute = bar_end.dt.hour().cast(pl.Int32) * 60 + bar_end.dt.minute()
                    if all_futures:
                        from stockagent.data.tw_price_rules import taifex_futures_day_session_minutes
                        limits = []
                        for wanted_date in dates:
                            start_minute, end_minute = taifex_futures_day_session_minutes(
                                date.fromisoformat(wanted_date), product_code=metadata["product"],
                                asset_class=metadata["asset_class"],
                            )
                            limits.append({"trading_date": date.fromisoformat(wanted_date),
                                           "_session_start": start_minute + 1, "_session_end": end_minute})
                        volume_source = raw.join(pl.DataFrame(limits, schema={"trading_date": pl.Date,
                            "_session_start": pl.Int32, "_session_end": pl.Int32}), on="trading_date", how="inner")
                        session_minutes = minute.is_between(pl.col("_session_start"), pl.col("_session_end"))
                    else:
                        volume_source, session_minutes = raw, minute.is_between(526, 825)
                    day_volume = (volume_source.filter((bar_end.dt.date() == pl.col("trading_date")) & session_minutes)
                                  .group_by("trading_date").agg(pl.col("Volume").sum()))
                    volumes = {str(d): v for d, v in day_volume.iter_rows()}
                    if sha256_file(data_path) != chunk_sha:
                        raise ValueError(f"KBar source changed during read: {data_path}")
                else:
                    if receipt.get("observed_trading_dates"):
                        raise ValueError(f"empty KBar receipt claims observed trading dates: {receipt_path}")
                    volumes = {}
                if sha256_file(receipt_path) != receipt_sha:
                    raise ValueError(f"KBar receipt changed during read: {receipt_path}")
                for d in dates:
                    if all_futures and volumes.get(d, 0) <= 0:
                        # An empty provider day alone is not a verified absence
                        # of trades. The history/official-evidence path handles
                        # independent no-trade proofs for these contract-days.
                        continue
                    if needed[(d, physical)]["volume"] > 0 and volumes.get(d, 0) <= 0:
                        continue  # Missing provider history is not a no-trade day.
                    # Incremental collector queries can overlap when the final
                    # chunk grows. Compare the completed day's actual trades,
                    # not whole-chunk hashes or receipt timestamps. Zero-volume
                    # carried prices are not execution observations.
                    day_observed = (volume_source.filter(
                        (pl.col("trading_date").cast(pl.String) == d)
                        & (bar_end.dt.date() == pl.col("trading_date"))
                        & session_minutes & (pl.col("Volume") > 0)
                    ).select("ts", "Open", "High", "Low", "Close", "Volume", "Amount")
                        .sort("ts")) if raw.height else pl.DataFrame()
                    if (d, physical) in covered:
                        previous = observed_days[(d, physical)]
                        if (previous.height != day_observed.height
                                or (previous.height and not previous.equals(day_observed))):
                            raise ValueError(f"conflicting overlapping KBar chunks for {d} {physical}")
                        continue
                    observed_days[(d, physical)] = day_observed
                    if raw.height:
                        frames.append(bars.filter(pl.col("date").cast(pl.String) == d))
                    covered[(d, physical)] = {
                        "physical_contract": physical, "sha256": chunk_sha,
                        "query_contract": row.code, "inventory_sha256": digest,
                        "path": str(data_path), "receipt_path": str(receipt_path),
                        "receipt_sha256": receipt_sha, "status": receipt["status"],
                        "start": str(start), "end": str(end), "finished_at_utc": receipt["finished_at_utc"],
                        "observed_day_volume": int(volumes.get(d, 0)),
                        **({"product": metadata["product"], "asset_class": metadata["asset_class"],
                            "day_session": kbar_day_session_proof(
                                date.fromisoformat(d), product=metadata["product"],
                                asset_class=metadata["asset_class"],
                            )} if all_futures else {}),
                    }
        if (resolve_source(inventory) != inventory_source or manifest_path.read_bytes() != manifest_bytes
                or sha256_file(inventory_source) != digest):
            raise ValueError("KBar contract inventory changed during read")
    missing = [{"date": d, "physical_contract": contract} for d, contract in sorted(needed.keys() - covered.keys())]
    sources = []
    by_date = defaultdict(list)
    for (d, _), value in sorted(covered.items()):
        by_date[d].append(value)
    for d in expected_dates:
        contracts = by_date[str(d)]
        sources.append({"date": str(d), "contracts": contracts, "sha256": contract_sources_digest(contracts)})
    output = pl.concat(frames, how="vertical_relaxed") if frames else empty_minute_bars()
    return output.sort("date", "physical_contract", "minute"), sources, missing
