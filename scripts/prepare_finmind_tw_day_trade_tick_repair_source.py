#!/usr/bin/env python3
"""Private FinMind minute replay source with receipt-bound tick fallback.

Only symbols absent from the all-market K-bar object use observed ticks. This
is retrospective paper-replay input, never a claim of an executable 09:00
quote, broker fill, or a zero-trade minute where no source row exists.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import math
from pathlib import Path

import polars as pl

from downloader.artifact_io import atomic_write_json
from downloader.finmind_storage_objects import validate_parquet
from downloader.finmind_volume_units import (
    FINMIND_CASH_INTRADAY_SHARE_MULTIPLIERS,
    FINMIND_CASH_INTRADAY_UNIT_CONTRACT,
    FINMIND_CASH_INTRADAY_UNIT_SOURCE,
)
from scripts import prepare_finmind_tw_day_trade_repair_source as kbar_source
from stockagent.data.tw_minute_unit_evidence import (
    pin_official_market_inputs,
    read_official_market_evidence,
)
from stockagent.data_sync import workspace_volume


ROOT = Path(__file__).resolve().parents[1]
CONTRACT = "finmind_tw_day_trade_private_replay_source_v5_venue_daily_scope"
MANIFEST = kbar_source.MANIFEST
TICK_DATASET = "TaiwanStockPriceTick"
KBAR_DATASET = "TaiwanStockKBar"


def _native_object(root: Path, dataset: str, day: str) -> tuple[Path, list[dict], dict]:
    receipt_path = root / "receipts" / dataset / "all" / f"{day}.json"
    if (receipt_path.is_symlink() or not receipt_path.resolve(strict=True).is_relative_to(root)):
        raise ValueError("FinMind native receipt escapes its owner")
    receipt = kbar_source._json(receipt_path)
    if (receipt.get("status") != "complete" or receipt.get("dataset") != dataset
            or receipt.get("data_id") != "" or receipt.get("partition") != day
            or receipt.get("source_first_date") != day or receipt.get("source_last_date") != day):
        raise ValueError(f"FinMind {dataset} receipt does not cover the exact session")
    units = receipt.get("volume_units") or {}
    if (units.get("contract") != FINMIND_CASH_INTRADAY_UNIT_CONTRACT
            or units.get("stock_share_unit_status") != "mixed_market_lots_or_shares_preserved"
            or units.get("documented_share_multipliers_by_market")
            != FINMIND_CASH_INTRADAY_SHARE_MULTIPLIERS
            or units.get("unit_source") != FINMIND_CASH_INTRADAY_UNIT_SOURCE
            or units.get("requires_same_symbol_dated_market_evidence") is not True):
        raise ValueError(f"FinMind {dataset} volume unit is unverified")
    relative = Path(str(receipt.get("parquet_path") or ""))
    if relative.is_absolute() or ".." in relative.parts:
        raise ValueError("FinMind native data path escapes its owner")
    source = (root / relative).resolve(strict=True)
    if not source.is_relative_to(root):
        raise ValueError("FinMind native data path escapes its owner")
    pins = [kbar_source._pin(receipt_path), kbar_source._pin(source)]
    if (pins[1]["sha256"] != receipt.get("sha256")
            or pins[1]["size_bytes"] != receipt.get("parquet_size_bytes")
            or validate_parquet(source, dataset, day)["rows"] != receipt.get("rows")):
        raise ValueError(f"FinMind {dataset} native object differs from receipt")
    return source, pins, receipt


def _tick_minutes(raw: pl.DataFrame, *, day: str, symbols: set[str]) -> pl.DataFrame:
    """Keep observed trade order and right-label only valid regular auctions."""
    columns = {"date", "Time", "stock_id", "deal_price", "volume"}
    if not columns <= set(raw.columns):
        raise ValueError("FinMind tick schema is incomplete")
    selected = raw.filter(pl.col("date") == day)
    if set(selected["stock_id"].to_list()) != symbols:
        raise ValueError("FinMind tick fallback lacks a requested symbol")
    selected = selected.with_row_index("source_row").with_columns(
        pl.concat_str("date", pl.lit(" "), "Time")
        .str.to_datetime(time_unit="us", strict=False).alias("trade_at"),
        pl.col("deal_price").cast(pl.Float64, strict=False),
        pl.col("volume").cast(pl.Float64, strict=False),
    )
    if selected.filter(
        pl.col("trade_at").is_null() | pl.col("deal_price").is_null()
        | ~pl.col("deal_price").is_finite() | (pl.col("deal_price") <= 0)
        | pl.col("volume").is_null() | ~pl.col("volume").is_finite()
        | (pl.col("volume") <= 0)
        | (pl.col("volume") != pl.col("volume").round(0))
    ).height:
        raise ValueError("FinMind tick fallback contains invalid trade/quantity")
    minute_of_day = (pl.col("trade_at").dt.hour().cast(pl.Int16) * 60
                     + pl.col("trade_at").dt.minute().cast(pl.Int16))
    ordinary = minute_of_day.is_between(540, 804)
    auction = minute_of_day.is_in([810, 813]) & (pl.col("trade_at").dt.second() == 0)
    afterhours = (minute_of_day == 870) & (pl.col("trade_at").dt.second() == 0)
    if selected.filter(~(ordinary | auction | afterhours)).height:
        raise ValueError("FinMind tick fallback has trades outside valid matching windows")
    selected = selected.filter(ordinary | auction)
    if set(selected["stock_id"].to_list()) != symbols:
        raise ValueError("FinMind tick fallback has no regular-session observation")
    selected = selected.sort("stock_id", "trade_at", "source_row").with_columns(
        pl.col("trade_at").dt.truncate("1m").dt.strftime("%H:%M:%S").alias("minute"))
    return selected.group_by("stock_id", "date", "minute", maintain_order=True).agg(
        pl.col("deal_price").first().alias("open"),
        pl.col("deal_price").max().alias("high"),
        pl.col("deal_price").min().alias("low"),
        pl.col("deal_price").last().alias("close"),
        pl.col("volume").sum().alias("volume"),
    ).sort("stock_id", "minute")


def _verify_tick_full_day_shares(raw: pl.DataFrame, *, symbols: set[str],
                                 official: dict[str, dict]) -> dict:
    """Compare only the auction phases included by each dated daily report.

    TPEx's `afterTrading/otc` is explicitly `每日收盤行情(不含定價)`, so its
    separately matched 14:30 ticks cannot be added to that total. TWSE's
    daily report includes post-close fixed-price trading. A smaller tick sum
    remains a disclosed scope difference, not proof of missing regular
    minutes or zero trading. A larger comparable sum is a source conflict.
    """
    totals = raw.group_by("stock_id").agg(
        pl.col("volume").sum().alias("native_volume"),
        pl.col("volume").filter(pl.col("Time").str.starts_with("14:30:"))
        .sum().alias("afterhours_native_volume"),
    )
    if set(totals["stock_id"].to_list()) != symbols:
        raise ValueError("FinMind tick full-day source lacks a fallback symbol")
    equal, below, excluded_afterhours = [], [], []
    for row in totals.iter_rows(named=True):
        symbol = row["stock_id"]
        expected = official[symbol]
        multiplier = FINMIND_CASH_INTRADAY_SHARE_MULTIPLIERS[expected["venue"]]
        afterhours_shares = float(row["afterhours_native_volume"] or 0) * multiplier
        observed_shares = float(row["native_volume"]) * multiplier
        if expected["venue"] == "tpex":
            observed_shares -= afterhours_shares
            if afterhours_shares:
                excluded_afterhours.append({"symbol": symbol, "shares": afterhours_shares})
        official_shares = float(expected["volume_shares"])
        if not math.isfinite(observed_shares) or observed_shares <= 0:
            raise ValueError(f"FinMind tick full-day volume is invalid: {symbol}")
        if observed_shares > official_shares + 1e-6:
            raise ValueError(f"FinMind tick exceeds official venue daily shares: {symbol}")
        if math.isclose(observed_shares, official_shares, rel_tol=0, abs_tol=1e-6):
            equal.append(symbol)
        else:
            below.append({"symbol": symbol, "tick_shares": observed_shares,
                          "official_venue_daily_shares": official_shares,
                          "difference_shares": official_shares - observed_shares})
    return {"contract": "tick_vs_venue_daily_scope_v1",
            "same_scope_completeness_claim": False,
            "equal_symbols": sorted(equal),
            "below_venue_daily_symbols": sorted(below, key=lambda item: item["symbol"]),
            "tpex_afterhours_excluded_from_daily_comparison": sorted(
                excluded_afterhours, key=lambda item: item["symbol"])}


def _inputs(day: str, finmind_root: Path, public_root: Path,
            inventory_root: Path) -> tuple[pl.DataFrame, dict, list[dict]]:
    if (finmind_root.resolve(strict=True) != (ROOT / "data_finmind/complement").resolve(strict=True)
            or public_root.resolve(strict=True) != (ROOT / "data_tw_public").resolve(strict=True)):
        raise ValueError("provider or official source is not its canonical owner")
    inventory_path = inventory_root / "source_inventory.json"
    plan_path = inventory_root / "published_revision_plan.json"
    inventory = kbar_source._json(inventory_path)
    plan = kbar_source._json(plan_path)
    symbols = set(inventory.get("minute_symbols") or [])
    if (inventory.get("session_date") != day or inventory.get("ledger_modified") is not False
            or plan.get("plan_sha256") != inventory.get("plan_sha256")
            or not symbols or len(symbols) != len(inventory["minute_symbols"])):
        raise ValueError("selected exact-session revision inventory is invalid")
    pins = [kbar_source._pin(inventory_path), kbar_source._pin(plan_path)]
    source_root = finmind_root.resolve(strict=True)
    kbar_path, kbar_pins, kbar_receipt = _native_object(source_root, KBAR_DATASET, day)
    pins.extend(kbar_pins)
    raw_kbars = pl.read_parquet(kbar_path).filter(
        pl.col("stock_id").is_in(sorted(symbols)) & (pl.col("date") == day))
    kbar_symbols = set(raw_kbars["stock_id"].to_list())
    missing = symbols - kbar_symbols
    tick_symbols: set[str] = set()
    tick_receipt = None
    raw_ticks = None
    if missing:
        tick_path, tick_pins, tick_receipt = _native_object(source_root, TICK_DATASET, day)
        pins.extend(tick_pins)
        raw_ticks = pl.scan_parquet(tick_path).filter(
            pl.col("stock_id").is_in(sorted(missing)) & (pl.col("date") == day)).collect()
        ignored_afterhours = raw_ticks.filter(pl.col("Time").str.starts_with("14:30:")).height
        tick_bars = _tick_minutes(raw_ticks, day=day, symbols=missing)
        raw_kbars = pl.concat([raw_kbars, tick_bars.select(raw_kbars.columns)], how="vertical_relaxed")
        tick_symbols = missing
    records = pin_official_market_inputs(public_root, {day})
    if {item["venue"] for item in records} != {"twse", "tpex"}:
        raise ValueError("official dated market sources are incomplete")
    official = kbar_source._official_prices(records, symbols)
    venues = pl.concat([read_official_market_evidence(item, symbols=sorted(symbols))
                        for item in records], how="vertical")
    data, summary = kbar_source.normalize_source(
        raw_kbars, day=day, symbols=symbols, venues=venues, official=official)
    tick_daily_comparison = None
    if raw_ticks is not None:
        # The separately matched 14:30 phase never becomes a regular-session
        # bar or a 13:30 executable quote. The TPEx daily source explicitly
        # excludes that phase; the TWSE daily source includes it.
        tick_daily_comparison = _verify_tick_full_day_shares(
            raw_ticks, symbols=tick_symbols, official=official)
    for item in records:
        pin = kbar_source._pin(Path(item["path"]))
        if pin["sha256"] != item["sha256"] or pin["size_bytes"] != item["size"]:
            raise ValueError("official raw response changed during tick fallback")
        pins.append(pin)
    for name in (
        "scripts/prepare_finmind_tw_day_trade_tick_repair_source.py",
        "scripts/prepare_finmind_tw_day_trade_repair_source.py",
        "stockagent/data/tw_minute_sources.py",
        "stockagent/data/tw_minute_unit_evidence.py",
        "downloader/finmind_storage_objects.py",
        "downloader/finmind_volume_units.py",
        "downloader/download_tw_public_data.py",
    ):
        pins.append(kbar_source._pin(ROOT / name))
    if any(kbar_source._pin(Path(pin["path"])) != pin for pin in pins):
        raise RuntimeError("tick fallback source changed during projection")
    summary.update({"kbar_symbols": sorted(kbar_symbols), "tick_fallback_symbols": sorted(tick_symbols),
        "tick_official_daily_volume_comparison": tick_daily_comparison,
        "kbar_native_source_sha256": kbar_receipt["sha256"],
        "tick_native_source_sha256": tick_receipt["sha256"] if tick_receipt else None,
        "tick_afterhours_rows_excluded": ignored_afterhours if missing else 0,
        "tick_afterhours_separate_from_regular_replay": True,
        "historical_availability_not_proven": True,
        "missing_minutes_are_unknown_not_zero": True})
    return data, summary, pins


def build(*, day: str, finmind_root: Path, public_root: Path,
          inventory_root: Path, output_root: Path) -> dict:
    workspace = workspace_volume.configuration()
    expected = Path(workspace["mount_point"]) / "build"
    destination = output_root.resolve()
    if not destination.is_relative_to(expected) or destination == expected:
        raise ValueError("private tick projection requires a new E build subdirectory")
    workspace_volume.admit(required_bytes=128 * 1024**2, c=workspace)
    data, summary, pins = _inputs(day, finmind_root, public_root, inventory_root)
    workspace_volume.admit(required_bytes=max(128 * 1024**2, data.estimated_size() * 2), c=workspace)
    destination.mkdir(mode=0o700, parents=True, exist_ok=False)
    partition = destination / f"trade_date={day}"
    partition.mkdir(mode=0o700)
    output = partition / "data.parquet"
    data.write_parquet(output, compression="zstd")
    manifest = {"contract": CONTRACT, "session_date": day,
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "simulation_only": True, "production_order_possible": False,
        "public_export_authorized": False,
        "finmind_root": str(finmind_root.resolve()), "public_root": str(public_root.resolve()),
        "inventory_root": str(inventory_root.resolve()),
        "output": kbar_source._pin(output), "source_pins": pins, "summary": summary}
    atomic_write_json(destination / MANIFEST, manifest)
    return verify(destination)


def verify(output_root: Path) -> dict:
    root = output_root.resolve(strict=True)
    if (root / MANIFEST).is_symlink():
        raise ValueError("redirected private tick replay manifest")
    manifest = kbar_source._json(root / MANIFEST)
    if (manifest.get("contract") != CONTRACT or manifest.get("simulation_only") is not True
            or manifest.get("production_order_possible") is not False
            or manifest.get("public_export_authorized") is not False):
        raise ValueError("invalid private tick replay source contract")
    expected = root / f"trade_date={manifest['session_date']}" / "data.parquet"
    if (expected.is_symlink() or expected.resolve(strict=True) != expected
            or manifest.get("output", {}).get("path") != str(expected)):
        raise ValueError("private tick replay projection escaped source root")
    for pin in [manifest["output"], *manifest["source_pins"]]:
        if kbar_source._pin(Path(pin["path"])) != pin:
            raise RuntimeError(f"pinned tick replay input changed: {pin['path']}")
    data, summary, pins = _inputs(manifest["session_date"], Path(manifest["finmind_root"]),
        Path(manifest["public_root"]), Path(manifest["inventory_root"]))
    if (pins != manifest["source_pins"] or summary != manifest["summary"]
            or not data.equals(pl.read_parquet(expected))):
        raise RuntimeError("private tick replay projection differs from source reconstruction")
    return {"contract": CONTRACT, "status": "source_verified_not_ledger_applied",
        "root": str(root), "session_date": manifest["session_date"],
        "summary": summary, "source_pins": pins, "output": manifest["output"]}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("build", "verify"))
    parser.add_argument("--day", required=True)
    parser.add_argument("--inventory-root", type=Path, required=True)
    parser.add_argument("--output-root", type=Path, required=True)
    parser.add_argument("--finmind-root", type=Path, default=ROOT / "data_finmind/complement")
    parser.add_argument("--public-root", type=Path, default=Path("/srv/stockagent-live/data_tw_public"))
    args = parser.parse_args()
    result = (build(day=args.day, finmind_root=args.finmind_root, public_root=args.public_root,
                    inventory_root=args.inventory_root, output_root=args.output_root)
              if args.action == "build" else verify(args.output_root))
    if result["session_date"] != args.day:
        raise ValueError("verified tick source belongs to another session")
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()
