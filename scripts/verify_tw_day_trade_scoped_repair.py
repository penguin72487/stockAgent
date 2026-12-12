#!/usr/bin/env python3
"""Verify one append-only paper repair independently of its live writer."""
from __future__ import annotations

import argparse
from bisect import bisect_left
from datetime import datetime, timedelta
import hashlib
import json
import math
from collections import defaultdict
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import requests
import polars as pl

from scripts import repair_tw_day_trade_flat_opening as repair
from scripts import rebuild_tw_day_trade_open_price_replay as replay
from stockagent.live.paper_journal import open_paper_journal


def prefix_sha256(path: Path, length: int) -> str:
    digest = hashlib.sha256()
    with open_paper_journal(path) as handle:
        remaining = length
        while remaining:
            block = handle.read(min(8 * 1024 * 1024, remaining))
            if not block:
                raise RuntimeError(f"journal was truncated: {path}")
            digest.update(block)
            remaining -= len(block)
    return digest.hexdigest()


def suffix_rows(path: Path, offset: int):
    with open_paper_journal(path) as handle:
        handle.seek(offset)
        for line in handle:
            if line.endswith(b"\n"):
                yield json.loads(line)


def baseline(root: Path) -> dict:
    manifest = repair._object(root / "ledger_repair_manifest.json")
    if manifest["status"] != "candidate_validated_not_applied":
        raise RuntimeError("baseline requires an unapplied candidate")
    repair._assert_source_pins(manifest["source_pins"])
    result = {"status": "captured_before_apply", "market": manifest["market"],
              "recorded_at": datetime.now(repair.TAIPEI).isoformat(), "journals": {}}
    live = Path(manifest["live_dir"])
    for name in ("signals.jsonl", "orders.jsonl", "fills.jsonl", "marks.jsonl", "events.jsonl"):
        path = live / name
        stat = path.stat()
        digest = prefix_sha256(path, stat.st_size)
        after = path.stat()
        if (after.st_dev, after.st_ino) != (stat.st_dev, stat.st_ino) or after.st_size < stat.st_size:
            raise RuntimeError(f"journal identity changed during baseline: {path}")
        result["journals"][name] = {"prefix_bytes": stat.st_size, "sha256": digest,
                                    "device": stat.st_dev, "inode": stat.st_ino}
    repair._atomic_json(root / "journal_prefix_baseline.json", result)
    return result


def reuse_baseline(source_root: Path, target_root: Path) -> dict:
    """Share one exact pre-append hash pass across candidates of the same ledger.

    Reuse is allowed only before *any* journal has grown or changed identity.
    Each target still pins its own sources, and post-apply verification hashes
    the original prefix independently. This avoids repeatedly reading the
    large signal journal just to establish an identical starting point.
    """
    source_root, target_root = source_root.resolve(), target_root.resolve()
    if source_root == target_root:
        raise RuntimeError("baseline reuse requires distinct operation roots")
    source_manifest = repair._object(source_root / "ledger_repair_manifest.json")
    target_manifest = repair._object(target_root / "ledger_repair_manifest.json")
    if (source_manifest.get("status") != "candidate_validated_not_applied"
            or target_manifest.get("status") != "candidate_validated_not_applied"
            or source_manifest.get("live_dir") != target_manifest.get("live_dir")):
        raise RuntimeError("baseline reuse requires two unapplied candidates on the same ledger")
    repair._assert_source_pins(source_manifest["source_pins"])
    repair._assert_source_pins(target_manifest["source_pins"])
    source_path = source_root / "journal_prefix_baseline.json"
    if (target_root / "journal_prefix_baseline.json").exists():
        raise RuntimeError("target baseline already exists")
    proof = repair._object(source_path)
    names = ("signals.jsonl", "orders.jsonl", "fills.jsonl", "marks.jsonl", "events.jsonl")
    if (proof.get("status") != "captured_before_apply"
            or proof.get("market") != source_manifest["market"]
            or set(proof.get("journals") or {}) != set(names)):
        raise RuntimeError("source baseline does not match its candidate")
    live = Path(target_manifest["live_dir"])
    for name in names:
        record = proof["journals"][name]
        stat = (live / name).stat()
        if ((stat.st_dev, stat.st_ino, stat.st_size)
                != (record["device"], record["inode"], record["prefix_bytes"])):
            raise RuntimeError(f"ledger changed since shared baseline: {name}")
    result = {**proof, "market": target_manifest["market"],
              "recorded_at": datetime.now(repair.TAIPEI).isoformat(),
              "reused_from": str(source_path), "reused_from_sha256": repair._sha256(source_path)}
    repair._atomic_json(target_root / "journal_prefix_baseline.json", result)
    return result


def _api(base: str, path: str, params: dict) -> dict:
    response = requests.get(f"{base.rstrip('/')}/{path}", params=params, timeout=(10, 40))
    response.raise_for_status()
    value = response.json()
    if value.get("simulation_only") is not True or value.get("production_order_possible") is not False:
        raise RuntimeError(f"paper/read-only API boundary missing: {base}/{path}")
    return value


def source_no_trade_minutes(files: list[dict], day: str) -> dict[str, set[str]]:
    """Zero-volume source rows or an exact, reconciled board-lot tape."""
    result: dict[str, set[str]] = {}
    start = datetime.fromisoformat(f"{day}T09:01")
    grid = {(start + timedelta(minutes=i)).isoformat()[:16] for i in range(270)}
    for source in files:
        frame = pl.read_parquet(source["path"])
        if not {"ts", "symbol", "volume_shares", "Amount"} <= set(frame.columns):
            continue
        for row in frame.filter((pl.col("volume_shares") == 0) & (pl.col("Amount") == 0)).to_dicts():
            stamp = row["ts"]
            if stamp.date().isoformat() == day:
                result.setdefault(stamp.isoformat()[:16], set()).add(str(row["symbol"]))
        reconciled = set(source.get("reconciled_no_trade_symbols", []))
        if reconciled:
            if not reconciled <= set(source["symbols"]):
                raise RuntimeError("reconciled source extends outside the selected tape")
            positive = frame.filter((pl.col("volume_shares") > 0) & pl.col("symbol").is_in(sorted(reconciled)))
            by_symbol = {symbol: set() for symbol in reconciled}
            for symbol, stamp in positive.select("symbol", "ts").iter_rows():
                if stamp.date().isoformat() == day:
                    by_symbol[symbol].add(stamp.isoformat()[:16])
            for symbol, occupied in by_symbol.items():
                if not occupied:
                    raise RuntimeError(f"reconciled source does not contain any prints: {symbol}")
                for minute in grid - occupied:
                    result.setdefault(minute, set()).add(symbol)
    return result


def verify_carried_minute(row: dict, *, no_trade_symbols: set[str], held_symbols: set[str] | list[str]) -> None:
    carried = int(row.get("last_trade_carried_position_count") or 0)
    if (row.get("historical_minute_replay") is not True
            or row.get("minute_valuation_contract") != "right_labelled_historical_last_trade_mark_v1"
            or row.get("missing_price_position_count") != 0
            or carried <= 0 or carried != int(row.get("stale_position_count") or 0)
            or carried != sum(symbol in no_trade_symbols for symbol in held_symbols)):
        raise RuntimeError("carried valuation lacks explicit zero-trade source evidence")


def verify_minute_source_coverage(mode: dict, marks: list[dict], *, market: str, day: str,
                                  source_files: list[dict], allow_unverified_gaps: bool = False,
                                  bars: dict | None = None) -> dict:
    selected = [row for row in marks if row.get("market") == market and row.get("session_date") == day]
    by_minute = {str(row["minute"])[:16]: row for row in selected}
    start = datetime.fromisoformat(f"{day}T09:01:00+08:00")
    expected = {(start + timedelta(minutes=i)).isoformat()[:16] for i in range(270)}
    delayed = mode.get("delayed_paper_auction_settled_at")
    if delayed:
        if delayed != f"{day}T13:33:00+08:00":
            raise RuntimeError("invalid delayed closing event clock")
        expected.add(delayed[:16])
    if set(by_minute) != expected or len(selected) != len(expected):
        raise RuntimeError("exactly 270 source-backed marks, without duplicate minutes, required")
    if delayed:
        late = by_minute[delayed[:16]]
        if (late.get("valuation_source") != "source_pinned_delayed_auction_event_v1"
                or int(late.get("open_position_count") or 0) != 0
                or late.get("valuation_stale") is True):
            raise RuntimeError("invalid delayed closing event valuation")
    no_trades = source_no_trade_minutes(source_files, day)
    carried = []
    unknown_gaps = {}
    if allow_unverified_gaps and bars is None:
        raise RuntimeError("provisional replay requires the pinned observed minute bars")
    bar_minutes = ({symbol: sorted({key[:16] for key in values})
                    for symbol, values in bars.items()} if allow_unverified_gaps else {})
    bar_minute_sets = {symbol: set(minutes) for symbol, minutes in bar_minutes.items()}
    for minute, row in by_minute.items():
        if int(row.get("missing_price_position_count") or 0):
            raise RuntimeError(f"minute has an unsourced held position: {minute}")
        if row.get("valuation_stale"):
            held_positions = [position for position in mode["positions"].values()
                    if str(position["entry_at"])[:16] <= minute < str(
                        (position.get("nontrade_settlement") or {}).get("accounting_at")
                        or position.get("exit_at") or f"{day}T13:31")[:16]]
            held = [str(position["symbol"]) for position in held_positions]
            if allow_unverified_gaps:
                if (row.get("historical_minute_replay") is not True
                        or row.get("minute_valuation_contract") != "right_labelled_historical_last_trade_mark_v1"
                        or row.get("provisional_minute_source_coverage") is not True):
                    raise RuntimeError("provisional carried valuation lacks its explicit replay marker")
                no_trade_symbols = no_trades.get(minute, set())
                missing = [position for position in held_positions
                           if minute not in bar_minute_sets.get(str(position["symbol"]), set())]
                carried_count = int(row.get("last_trade_carried_position_count") or 0)
                if (carried_count <= 0 or carried_count != int(row.get("stale_position_count") or 0)
                        or carried_count != len(missing)):
                    raise RuntimeError(f"provisional carried count differs from observed bars: {minute}")
                for position in missing:
                    symbol = str(position["symbol"])
                    observed = bar_minutes.get(symbol, [])
                    index = bisect_left(observed, minute) - 1
                    if index < 0 or observed[index] < str(position["entry_at"])[:16]:
                        raise RuntimeError(f"provisional carried value lacks an earlier observed bar: {symbol}/{minute}")
                unknown = sorted({str(position["symbol"]) for position in missing
                                  if str(position["symbol"]) not in no_trade_symbols})
                if unknown:
                    unknown_gaps[minute] = unknown
            else:
                verify_carried_minute(row, no_trade_symbols=no_trades.get(minute, set()), held_symbols=held)
            carried.append(minute)
    return {"minute_points": 270, "duplicate_minute_points": 0,
            "explicit_zero_trade_carried_minutes": sorted(set(carried) - set(unknown_gaps)),
            "unsourced_held_price_minutes": len(unknown_gaps),
            **({"provisional_minute_source_coverage": True,
                "unknown_carried_minute_symbols": unknown_gaps} if allow_unverified_gaps else {}),
            **({"delayed_auction_event_at": delayed} if delayed else {})}


def verify_api_positions(rows: list[dict], expected: list[dict], signal_id: str | set[str]) -> dict:
    """Compare financial meaning even when the public DTO redacts private IDs."""
    fields = (
        "market", "session_date", "symbol", "side", "target_weight",
        "requested_shares", "filled_shares", "signed_shares", "entry_at",
        "entry_price", "exit_at", "exit_price", "realized_net_pnl_twd",
        "total_net_pnl_twd", "simulation_replay",
    )
    identity = lambda row: tuple(str(row.get(field) or "") for field in fields)
    signal_ids = {signal_id} if isinstance(signal_id, str) else signal_id
    actual = sorted(rows, key=identity)
    canonical = sorted(expected, key=identity)
    if len(actual) != len(canonical):
        raise RuntimeError("API repaired position count differs")
    for row, source in zip(actual, canonical, strict=True):
        if any(field not in row or row[field] != source.get(field) for field in fields):
            raise RuntimeError("API repaired position economics or provenance differ")
        if row.get("signal_id") is not None and row["signal_id"] not in signal_ids:
            raise RuntimeError("API disclosed a different repaired signal identity")
    return {"position_rows": len(actual),
            "private_signal_ids_redacted": all(row.get("signal_id") is None for row in actual),
            "exact_position_fields_verified": list(fields)}


def verify_published_fill_accounting(mode: dict, fills: list[dict], *, day: str,
                                     plan: dict, bars: dict, prior_realized: float,
                                     terminal_close_sources: list[dict] | tuple = (),
                                     minute_source_files: list[dict] | tuple = (),
                                     nontrade_events: list[dict] | tuple = (),
                                     require_observed_terminal_minute: bool = False) -> dict:
    """Independent quantity/price/fee oracle, not a second execution engine."""
    positions = {key: row for key, row in mode["positions"].items() if row.get("session_date") == day}
    totals = defaultdict(lambda: defaultdict(float))
    volume_used = defaultdict(int)
    selected = {row["signal_id"]: row for row in plan["versions"] if row["effective_entry_at"]}
    later_opening = repair._opening_minute_coverage(datetime.fromisoformat(day).date(), bars)[
        "first_positive_minute_after_0901"]
    later_opening_entries = {}
    source_ids = {position["signal_id"]: (position.get("signal_id") or "").split(":published-minute-repair:")[0]
                  for position in positions.values()}
    terminal_prices = {}
    for source_file in terminal_close_sources:
        path = Path(source_file["path"])
        exchange = {"twse_daily_ohlcv": "twse", "tpex_daily_ohlcv": "tpex"}.get(path.parent.name)
        if exchange is None or repair._sha256(path) != source_file["sha256"]:
            raise RuntimeError("terminal official source identity changed")
        from scripts.settle_tw_day_trade_official_close import official_closes
        prices, _ = official_closes(path.parent.parent, datetime.fromisoformat(day).date(), exchanges=(exchange,))
        if terminal_prices.keys() & prices.keys():
            raise RuntimeError("duplicate terminal official symbol")
        terminal_prices.update(prices)
    entry_shares = exit_shares = 0
    for fill in fills:
        if fill.get("market") != mode["market"] or fill.get("session_date") != day:
            raise RuntimeError("candidate append contains a non-target fill")
        position = positions.get(fill.get("position_id"))
        if position is None or fill.get("simulation_only") is not True or fill.get("simulation_replay") is not True:
            raise RuntimeError("unowned/non-replay fill")
        quantity, price = int(fill["quantity"]), float(fill["price"])
        if quantity <= 0 or quantity != fill["quantity"] or quantity % int(position["lot_size"]):
            raise RuntimeError("invalid share/whole-lot quantity")
        at = datetime.fromisoformat(fill["fill_at"])
        key = at.isoformat(timespec="minutes")
        is_entry = fill.get("purpose") in {"entry", "entry_completion"}
        source = selected[source_ids[position["signal_id"]]]
        if is_entry and (at < datetime.fromisoformat(source["effective_entry_at"])
                         or at.time() >= repair.time(13, 20)):
            raise RuntimeError("entry violates publication/full-minute/exit priority clock")
        symbol = str(position["symbol"])
        if is_entry and (first_bar := later_opening.get(symbol)) is not None:
            if at < datetime.fromisoformat(first_bar):
                raise RuntimeError(f"opening entry precedes first positive-volume minute: {symbol}/{key}")
            if (fill.get("counterfactual_minute_sweep_fill") is not True
                    or datetime.fromisoformat(fill["quote_at"]) != at):
                raise RuntimeError(f"late opening entry lacks its exact source minute: {symbol}/{key}")
            if fill["purpose"] == "entry":
                later_opening_entries.setdefault(symbol, at.isoformat())
        terminal = fill.get("purpose") in {"13_30_terminal_ledger_flatten", "official_close_reconciliation",
                                          "13_30_unlimited_close_paper_settlement",
                                          "13_33_delayed_close_paper_settlement"}
        if terminal:
            proof = terminal_prices.get(str(position["symbol"])) or {}
            receipt = fill.get("terminal_close_receipt") or {}
            evidence = receipt.get("source_evidence") or {}
            contract = "source_close_full_deliverable_residual_no_capacity_paper_only_v1"
            raw_row = proof.get("official_row") or {}
            try:
                volume = float(str(raw_row.get("成交股數", raw_row.get("成交量", ""))).replace(",", ""))
            except (ValueError, TypeError):
                volume = 0.
            delayed = fill.get("purpose") == "13_33_delayed_close_paper_settlement"
            expected_at = datetime.fromisoformat(f"{day}T{'13:33' if delayed else '13:30'}:00+08:00")
            if (at != expected_at or fill.get("fill_contract") != contract
                    or receipt.get("contract") != contract or receipt.get("broker_fill") is not False
                    or receipt.get("full_quantity_is_user_assumption") is not True
                    or receipt.get("effective_at") != expected_at.isoformat()
                    or proof.get("price") is None or not math.isfinite(volume) or volume <= 0
                    or not math.isclose(price, float(proof["price"]), rel_tol=0, abs_tol=1e-9)
                    or any(evidence.get(key) != value for key, value in {
                        "session_date": day, "price": proof.get("price"),
                        "source": proof.get("source"), "source_sha256": proof.get("source_sha256"),
                        "price_basis": "official_session_close"}.items())):
                raise RuntimeError("terminal fill lacks matching traded official close evidence")
            if require_observed_terminal_minute:
                observed_bar = (bars.get(str(position["symbol"])) or {}).get(
                    expected_at.isoformat(timespec="minutes")) or {}
                if (float(observed_bar.get("volume_shares") or 0) <= 0
                        or not math.isclose(float(observed_bar.get("close") or 0), price,
                                            rel_tol=0, abs_tol=1e-9)):
                    raise RuntimeError(f"terminal fill lacks an observed close-minute trade: {position['symbol']}/{key}")
            if delayed:
                clock = receipt.get("delayed_paper_auction") or {}
                symbol = str(position["symbol"])
                bar = (bars.get(symbol) or {}).get(expected_at.isoformat(timespec="minutes")) or {}
                matching_sources = [item for item in minute_source_files if symbol in (item.get("symbols") or [])]
                if (clock.get("contract") != repair.DELAYED_AUCTION_PAPER_REPLAY_CONTRACT
                        or clock.get("source_minute_at") != expected_at.isoformat()
                        or clock.get("session_date") != day or clock.get("symbol") != symbol
                        or clock.get("clock_basis") != "historical_source_minute_label_not_broker_match"
                        or len(matching_sources) != 1
                        or clock.get("source_path") != matching_sources[0].get("path")
                        or clock.get("source_sha256") != matching_sources[0].get("sha256")
                        or repair._sha256(Path(clock.get("source_path") or "")) != clock.get("source_sha256")
                        or not math.isclose(float(clock.get("observed_close") or 0), price, rel_tol=0, abs_tol=1e-9)
                        or not math.isclose(float(bar.get("close") or 0), price, rel_tol=0, abs_tol=1e-9)
                        or not math.isclose(float(bar.get("volume_shares") or 0), float(clock.get("volume_shares") or 0),
                                            rel_tol=0, abs_tol=1e-6)
                        or float(bar.get("volume_shares") or 0) <= 0
                        or f"{day}T13:30+08:00" in (bars.get(symbol) or {})):
                    raise RuntimeError("delayed terminal fill lacks pinned 13:33 minute evidence")
                source_rows = pl.read_parquet(clock["source_path"]).filter(pl.col("symbol") == symbol).to_dicts()
                def local_clock(row):
                    stamp = row.get("ts")
                    if not isinstance(stamp, datetime):
                        return None
                    return (stamp.replace(tzinfo=repair.TAIPEI) if stamp.tzinfo is None
                            else stamp.astimezone(repair.TAIPEI))
                exact = [row for row in source_rows if (stamp := local_clock(row)) is not None
                         and stamp.date().isoformat() == day and stamp.time() == repair.time(13, 33)]
                if (len(exact) != 1
                        or not math.isclose(float(exact[0].get("Close") or 0), price, rel_tol=0, abs_tol=1e-9)
                        or not math.isclose(float(exact[0].get("volume_shares") or 0),
                                            float(clock.get("volume_shares") or 0), rel_tol=0, abs_tol=1e-6)):
                    raise RuntimeError("delayed terminal fill differs from the pinned source row")
        else:
            bar = (bars.get(str(position["symbol"])) or {}).get(key)
            if bar is None or not float(bar["low"]) <= price <= float(bar["high"]):
                raise RuntimeError(f"fill lacks observed minute price range: {position['symbol']}/{key}")
            if is_entry:
                expected_price = float(bar["vwap"])
                if not math.isclose(price, expected_price, abs_tol=1e-8, rel_tol=1e-12):
                    raise RuntimeError("entry differs from source minute VWAP/Close")
            volume_used[(position["symbol"], key)] += quantity
        side = position["side"]
        rate = float(position[("buy_fee_rate" if side == "long" else "sell_fee_rate") if is_entry
                              else ("sell_fee_rate" if side == "long" else "buy_fee_rate")])
        fee = quantity * price * (rate - float(position.get("commission_rebate_rate") or 0))
        if not math.isclose(float(fill["fee_and_tax_twd"]), fee, rel_tol=1e-10, abs_tol=1e-6):
            raise RuntimeError("fill fee/tax differs from frozen per-security schedule")
        values = totals[fill["position_id"]]
        prefix = "entry" if is_entry else "exit"
        values[prefix + "_shares"] += quantity
        values[prefix + "_notional"] += quantity * price
        values[prefix + "_fees"] += fee
        if is_entry:
            entry_shares += quantity
            tp, sl = float(position["take_profit_price"]), float(position["stop_trigger_price"])
            if not (sl < price < tp if side == "long" else tp < price < sl):
                raise RuntimeError("entry violates original TP/SL price guard")
        else:
            exit_shares += quantity
    for (symbol, minute), quantity in volume_used.items():
        bar = bars[symbol][minute]
        capacity = int(float(bar["volume_shares"]) * .5 // 1000) * 1000
        if quantity > capacity:
            raise RuntimeError(f"shared minute volume consumed twice: {symbol}/{minute}: {quantity}>{capacity}")
    # Nontrade settlements never enter the simulated-fill journal. Independently
    # reload their pinned tick object and official closes before accounting for
    # their quantities or hypothetical costs.
    settlements = {key: position["nontrade_settlement"] for key, position in positions.items()
                   if position.get("nontrade_settlement")}
    nontrade_shares = 0
    if settlements:
        from stockagent.live.tw_day_trade_nontrade import CONTRACT, load_pinned_finmind_ticks
        receipt_paths = {row["reference"].get("receipt_path") for row in settlements.values()}
        if len(receipt_paths) != 1 or None in receipt_paths or mode.get("execution_evidence_complete") is not False:
            raise RuntimeError("nontrade settlement lacks one pinned source or falsely claims complete execution")
        symbols = {str(positions[key]["symbol"]) for key in settlements}
        official = {symbol: float(terminal_prices[symbol]["price"]) for symbol in symbols
                    if terminal_prices.get(symbol, {}).get("price") is not None}
        if set(official) != symbols:
            raise RuntimeError("nontrade settlement lacks independent official close")
        observations, _ = load_pinned_finmind_ticks(Path(next(iter(receipt_paths))),
            day=datetime.fromisoformat(day).date(), symbols=symbols, official_closes=official)
        events = [event for event in nontrade_events
                  if event.get("event") == "nontrade_last_observed_accounting_settlement"]
        if len(events) != len(settlements):
            raise RuntimeError("nontrade event count differs from position settlements")
        by_id = {event.get("position_id"): event for event in events}
        if len(by_id) != len(events) or set(by_id) != set(settlements):
            raise RuntimeError("nontrade settlement event identity mismatch")
        for key, details in settlements.items():
            position = positions[key]
            symbol = str(position["symbol"])
            reference = details.get("reference") or {}
            event = by_id[key]
            qty = int(details.get("quantity") or 0)
            official_proof = details.get("official_close_evidence") or {}
            expected_proof = terminal_prices[symbol]
            if (details.get("contract") != CONTRACT or details.get("accounting_at") != f"{day}T13:30:00+08:00"
                    or reference != observations[symbol] or qty <= 0 or qty % int(position["lot_size"])
                    or any(details.get(name) is not False for name in
                           ("exchange_fill", "broker_fill", "simulated_order", "simulated_fill", "source_completeness_verified"))
                    or details.get("simulation_only") is not True
                    or event.get("market") != mode["market"] or event.get("session_date") != day
                    or event.get("symbol") != symbol or any(event.get(k) != v for k, v in details.items())
                    or datetime.fromisoformat(event["recorded_at"]) < datetime.fromisoformat(details["accounting_at"])
                    or any(official_proof.get(k) != expected_proof.get(k) for k in
                           ("source", "source_sha256", "source_path", "price", "price_basis"))
                    or details.get("reference_before_simulated_entry") !=
                       (datetime.fromisoformat(reference["reference_observed_at"]) < datetime.fromisoformat(position["entry_at"]))
                    or position.get("status") != "nontrade_book_settled"):
                raise RuntimeError(f"invalid nontrade settlement provenance or event: {symbol}")
            expense = details.get("research_close_expense")
            if int(position["signed_shares"]) == 0 and position["side"] == "short" and float(
                    mode.get("research_short_limit_up_close_penalty_rate") or 0) > 0:
                if not isinstance(expense, dict) or (expense.get("cost") or {}).get("amount_twd") != 0:
                    raise RuntimeError("nontrade short research cost lacks exact zero-cost proof")
                from scripts.audit_tw_day_trade_margin_replay import _verify_research_close_source
                envelope = {"session_date": day, "symbol": symbol, "quantity": qty,
                    "side": "buy_to_cover", "price": expected_proof["price"],
                    "fill_at": details["accounting_at"],
                    "purpose": "13_30_unlimited_close_paper_settlement",
                    "research_close_expense": expense}
                amount, sources = _verify_research_close_source(
                    envelope, expense.get("source_context"),
                    rate=float(mode["research_short_limit_up_close_penalty_rate"]),
                    expected_used=0)
                if amount != 0 or any(repair._sha256(Path(path)) != digest
                                      for path, digest in sources.items()):
                    raise RuntimeError("nontrade short research zero-cost source changed")
            elif expense is not None:
                raise RuntimeError("unexpected nontrade research expense")
            rate = float(position["sell_fee_rate" if position["side"] == "long" else "buy_fee_rate"])
            assumed_fee = qty * float(reference["reference_price"]) * (rate - float(position.get("commission_rebate_rate") or 0))
            if not math.isclose(float(details["assumed_exit_fee_and_tax_twd"]), assumed_fee, rel_tol=1e-10, abs_tol=1e-6):
                raise RuntimeError("nontrade assumed fee differs from frozen schedule")
            values = totals[key]
            values["exit_shares"] += qty
            values["exit_notional"] += qty * float(reference["reference_price"])
            values["exit_fees"] += assumed_fee
            nontrade_shares += qty
        if (int(mode.get("nontrade_settlement_count") or 0) != len(settlements)
                or int(mode.get("nontrade_settlement_shares") or 0) != nontrade_shares):
            raise RuntimeError("nontrade settlement mode totals disagree")
    elif nontrade_events:
        raise RuntimeError("nontrade event without a settlement")
    realized = fees = 0.
    for key, position in positions.items():
        values = totals[key]
        quantity = int(position["filled_shares"])
        if (values["entry_shares"] != quantity or values["exit_shares"] != quantity
                or int(position.get("signed_shares") or 0) != 0):
            raise RuntimeError("position entry/exit quantities do not reconcile")
        direction = 1 if position["side"] == "long" else -1
        gross = direction * (values["exit_notional"] - values["entry_notional"])
        fee = values["entry_fees"] + values["exit_fees"]
        net = gross - fee
        for actual, expected in ((position["entry_price"], values["entry_notional"] / quantity),
                (position["realized_gross_pnl_twd"], gross), (position["entry_fee_twd"], values["entry_fees"]),
                (position["realized_exit_fee_twd"], values["exit_fees"]), (position["realized_net_pnl_twd"], net)):
            if not math.isclose(float(actual), expected, rel_tol=1e-9, abs_tol=1e-5):
                raise RuntimeError("position price/fee/PnL differs from independent fill reduction")
        realized += net
        fees += fee
    if entry_shares != exit_shares + nontrade_shares or not math.isclose(
            float(mode["cumulative_realized_net_pnl_twd"]) - prior_realized, realized,
            rel_tol=1e-9, abs_tol=1e-5):
        raise RuntimeError("daily realized PnL/closed inventory does not reconcile")
    return {"position_cohorts": len(positions), "entry_shares": entry_shares, "exit_shares": exit_shares,
            "net_fees_and_tax_twd": fees,
            **({"opening_fallback_observed_clocks": {
                symbol: {"first_positive_bar_at": later_opening[symbol], "first_simulated_entry_at": entry_at,
                         "simulation_replay": True}
                for symbol, entry_at in sorted(later_opening_entries.items())
            }} if later_opening_entries else {}),
            **({"nontrade_settlement_shares": nontrade_shares,
                "nontrade_settlement_positions": len(settlements),
                "session_bookkeeping_net_pnl_twd": realized,
                "contains_assumed_nontrade_costs": True} if settlements else
               {"session_realized_net_pnl_twd": realized}),
            "original_tp_sl_guards_verified": True, "shared_minute_capacity_verified": True,
            "publication_and_full_minute_clocks_verified": True}


def _verify_refreshed_daily_reference(manifest: dict, pin: dict) -> dict:
    """Accept a moving daily alias only when pinned session values are equal.

    Publication may advance the logical ``.source.json`` pointer after a
    completed replay. The original immutable generation and every part stay
    pinned; only its later download timestamp may differ for the selected day.
    No price, volume, legal-limit or source URL difference is waived.
    """
    from stockagent.data import polars_io

    sidecar = Path(pin["path"]).resolve(strict=True)
    logical = sidecar.with_name(sidecar.name.removesuffix(".source.json"))
    dataset = logical.name
    if dataset not in {"twse_daily_ohlcv.parquet", "tpex_daily_ohlcv.parquet"}:
        raise RuntimeError("unexpected refreshed daily reference")
    observed_sha = repair._sha256(sidecar)
    reference = repair._object(sidecar)
    if (reference.get("contract") != "provider_working_parquet_reference_v1"
            or reference.get("logical_name") != dataset
            or reference.get("source_identity") != {
                "contract": "provider_native_working_table_v1",
                "root": "data_tw_public", "logical_name": dataset}):
        raise RuntimeError("daily reference changed provider or logical identity")
    selected = (sidecar.parent / str(reference["source_path"])).resolve(strict=True)
    if (not selected.is_relative_to(sidecar.parent)
            or repair._sha256(selected) != reference["source_sha256"]):
        raise RuntimeError("current daily reference generation is not authenticated")
    pinned = {str(Path(row["path"]).resolve()): row["sha256"]
              for row in manifest["source_pins"]}
    sessions = []
    for session in manifest["sessions"]:
        old_lineage = next((value for alias, value in session["official_daily_lineages"].items()
            if Path(alias).resolve() == logical), None)
        if old_lineage is None or old_lineage.get("kind") != "partitioned":
            raise RuntimeError("pinned daily session lineage is absent")
        files = old_lineage["files"]
        old_parts = []
        for item in files:
            old_path = (logical.parent / item["path"]).resolve(strict=True)
            if (not old_path.is_relative_to(logical.parent)
                    or pinned.get(str(old_path)) != item["sha256"]):
                raise RuntimeError("old immutable daily generation is not completely pinned")
            if old_path.suffix == ".parquet":
                old_parts.append(old_path)
        if not old_parts:
            raise RuntimeError("pinned daily generation has no parquet parts")
        day = session["session_date"]
        original = pl.scan_parquet(old_parts).filter(pl.col("date") == day).collect()
        current = polars_io.scan_parquet(logical).filter(pl.col("date") == day).collect()
        values = [column for column in original.columns if column != "_downloaded_at_utc"]
        if (not values or original.height == 0 or original.columns != current.columns
                or original.height != current.height):
            raise RuntimeError(f"official daily values changed for replay session {day}: {dataset}")
        exact = original.select(values).sort(values).equals(current.select(values).sort(values))
        turnover_changes = 0
        metadata_changes = 0
        if not exact:
            # Official daily references may gain post-close odd-lot turnover
            # after this already-applied minute replay. Opening/closing prices,
            # legal-limit inputs, identities and no-trade classification must
            # remain identical; only monotone volume/count/amount additions
            # can be outside the replay's economic dependency set.
            turnover = {"成交股數", "成交筆數", "成交金額"}
            non_execution = {"本益比"}
            stable = [column for column in values if column not in turnover | non_execution]
            symbol = "證券代號" if dataset.startswith("twse") else "代號"
            if (not turnover <= set(values) or symbol not in stable
                    or original.select(pl.col(symbol).is_duplicated().any()).item()
                    or current.select(pl.col(symbol).is_duplicated().any()).item()
                    or not original.select(stable).sort(stable).equals(
                        current.select(stable).sort(stable))):
                raise RuntimeError(f"official daily values changed for replay session {day}: {dataset}")
            old = original.select(symbol, *[
                pl.col(column).cast(pl.String).str.replace_all(",", "")
                .cast(pl.Int64, strict=False).alias("old_" + column)
                for column in sorted(turnover)])
            new = current.select(symbol, *[
                pl.col(column).cast(pl.String).str.replace_all(",", "")
                .cast(pl.Int64, strict=False).alias("new_" + column)
                for column in sorted(turnover)])
            joined = old.join(new, on=symbol, how="inner", validate="1:1")
            if joined.height != original.height:
                raise RuntimeError(f"official daily symbols changed for replay session {day}: {dataset}")
            if "本益比" in values:
                ratios = original.select(symbol, pl.col("本益比").alias("old_ratio")).join(
                    current.select(symbol, pl.col("本益比").alias("new_ratio")),
                    on=symbol, how="inner", validate="1:1")
                metadata_changes = ratios.filter(
                    pl.col("old_ratio").cast(pl.String).fill_null("")
                    != pl.col("new_ratio").cast(pl.String).fill_null("")).height
            changed = pl.lit(False)
            for column in sorted(turnover):
                before, after = pl.col("old_" + column), pl.col("new_" + column)
                invalid = ((before.is_null() != after.is_null())
                           | (before.is_not_null() & ((before < 0) | (after < before)
                              | ((before == 0) != (after == 0)))))
                if joined.select(invalid.any()).item():
                    raise RuntimeError(f"official daily turnover classification changed for {day}: {dataset}")
                changed = changed | (before != after).fill_null(False)
            turnover_changes = joined.select(changed.sum()).item()
            if not turnover_changes and not metadata_changes:
                raise RuntimeError(f"unexplained official daily revision for {day}: {dataset}")
        sessions.append({"session_date": day, "rows": original.height,
                         "all_columns_except_download_receipt_identical": exact,
                         "retained_price_and_identity_fields_identical": True,
                         "monotone_turnover_change_rows": turnover_changes,
                         "non_execution_pe_ratio_change_rows": metadata_changes})
    if repair._sha256(sidecar) != observed_sha:
        raise RuntimeError("daily reference changed during verification")
    return {"dataset": dataset, "original_reference_sha256": pin["sha256"],
            "current_reference_sha256": observed_sha,
            "current_generation_path": str(selected),
            "current_generation_sha256": reference["source_sha256"],
            "sessions": sessions,
            "original_reference_bytes_unchanged_claim": False}


def _verify_extended_price_limit_snapshot(manifest: dict, pin: dict) -> dict:
    """Accept only an exact preserved old snapshot plus new symbol rows."""
    source = Path(pin["path"]).resolve(strict=True)
    day = source.stem
    datetime.fromisoformat(day)
    if (source.parent.name != "tw_price_limits"
            or day not in {session["session_date"] for session in manifest["sessions"]}):
        raise RuntimeError("unexpected extended price-limit snapshot")
    root = Path(manifest["operation_root"]).resolve(strict=True)
    archive_dir = root / f"accepted_source_snapshots_{day.replace('-', '')}"
    archive = archive_dir / source.name
    if (not archive.is_file() or archive.resolve().parent != archive_dir.resolve()
            or repair._sha256(archive) != pin["sha256"]):
        raise RuntimeError("original price-limit snapshot was not preserved exactly")
    observed_sha = repair._sha256(source)
    old, current = pl.read_parquet(archive), pl.read_parquet(source)
    if (old.schema != current.schema or not {"symbol", "trading_date", "reference_price",
            "upper_limit_price", "lower_limit_price", "prepared_at", "source"} <= set(old.columns)
            or old.height < 1 or current.height <= old.height
            or old.select(pl.col("symbol").is_duplicated().any()).item()
            or current.select(pl.col("symbol").is_duplicated().any()).item()
            or set(old["trading_date"].to_list()) != {day}
            or set(current["trading_date"].to_list()) != {day}):
        raise RuntimeError("price-limit source was not an exact same-day extension")
    old_symbols = set(old["symbol"].to_list())
    retained = current.filter(pl.col("symbol").is_in(sorted(old_symbols)))
    addition = current.filter(~pl.col("symbol").is_in(sorted(old_symbols)))
    if (retained.height != old.height or not retained.sort("symbol").equals(old.sort("symbol"))
            or addition.height != current.height - old.height):
        raise RuntimeError("original price-limit rows changed during extension")
    for row in addition.iter_rows(named=True):
        reference, upper, lower = (float(row[key]) for key in (
            "reference_price", "upper_limit_price", "lower_limit_price"))
        if (not all(math.isfinite(value) for value in (reference, upper, lower))
                or not 0 < lower <= reference <= upper
                or row["source"] != "twse_tpex:mis_static_limits"
                or not row["prepared_at"]):
            raise RuntimeError("new price-limit row lacks executable official bounds")
    if repair._sha256(source) != observed_sha:
        raise RuntimeError("price-limit snapshot changed during extension verification")
    return {"session_date": day, "original_snapshot_sha256": pin["sha256"],
        "archived_original_path": str(archive), "current_snapshot_sha256": observed_sha,
        "original_rows_preserved_exactly": old.height,
        "added_symbols": sorted(addition["symbol"].to_list()),
        "original_path_bytes_unchanged_claim": False}


def verify_applied_source_provenance(manifest: dict) -> dict:
    """After apply, a collector may refresh its mutable official rule alias.

    Never relax candidate/apply source pins. After application only, a declared
    eligibility alias may refresh with equal rule values, and the three replay
    code files may be checked against their exact retained SHA-verified copies.
    An archived copy proves prior bytes, not that the current path is unchanged.
    """
    if manifest.get("status") != "applied":
        raise RuntimeError("post-apply provenance verification requires applied status")
    references = {}
    for session in manifest["applied_sessions"]:
        for dataset, proof in session.get("eligibility_source_proof", {}).items():
            if dataset in {"twse_day_trade_eligibility", "tpex_day_trade_eligibility"}:
                references[proof["raw_path"]] = (session["session_date"], dataset, proof)
    fields = ["date", "證券代號", "證券名稱", "暫停現股賣出後現款買進當沖註記"]
    refreshed = []
    refreshed_daily = []
    extended_price_limits = []
    archived_code = []
    exact = 0
    for pin in manifest["source_pins"]:
        if repair._sha256(Path(pin["path"])) == pin["sha256"]:
            exact += 1
            continue
        code_paths = {
            str((ROOT / "scripts/repair_tw_day_trade_flat_opening.py").resolve()),
            str((ROOT / "scripts/verify_tw_day_trade_scoped_repair.py").resolve()),
            str((ROOT / "stockagent/live/tw_day_trade_simulation.py").resolve()),
        }
        root = manifest.get("operation_root")
        if root and str(Path(pin["path"]).resolve()) in code_paths:
            archive_dir = Path(root).resolve() / "accepted_code_snapshots_20261104"
            archive = archive_dir / Path(pin["path"]).name
            if (archive.is_file() and archive.resolve().parent == archive_dir.resolve()
                    and repair._sha256(archive) == pin["sha256"]):
                archived_code.append({"source_path": pin["path"], "original_sha256": pin["sha256"],
                    "archived_path": str(archive), "current_source_sha256": repair._sha256(Path(pin["path"])),
                    "original_path_bytes_unchanged_claim": False})
                continue
        if Path(pin["path"]).name in {
                "twse_daily_ohlcv.parquet.source.json", "tpex_daily_ohlcv.parquet.source.json"}:
            refreshed_daily.append(_verify_refreshed_daily_reference(manifest, pin))
            continue
        if Path(pin["path"]).parent.name == "tw_price_limits" and Path(pin["path"]).suffix == ".parquet":
            extended_price_limits.append(_verify_extended_price_limit_snapshot(manifest, pin))
            continue
        reference = references.get(pin["path"])
        if reference is None or reference[2]["raw_sha256"] != pin["sha256"]:
            raise RuntimeError(f"repair source changed: {pin['path']}")
        day, dataset, proof = reference
        normalized = Path(proof["normalized_path"])
        if (repair._sha256(normalized) != proof["normalized_sha256"]
                or not any(p["path"] == str(normalized) and p["sha256"] == proof["normalized_sha256"]
                           for p in manifest["source_pins"])):
            raise RuntimeError("original exact-session rule snapshot changed or was not pinned")
        raw = Path(pin["path"]).read_bytes()
        frame, _ = replay._parse_historical_response_content(
            replay.DEFAULT_DATASETS[dataset], datetime.fromisoformat(day).date(), raw,
            replay._retained_rule_response_kind(dataset, raw))
        original = pl.read_parquet(normalized)
        if (not set(fields) <= set(frame.columns) or not set(fields) <= set(original.columns)
                or frame.height != proof["rows"] or original.height != proof["rows"]
                or not original.select(fields).sort(fields).equals(frame.select(fields).sort(fields))):
            raise RuntimeError("refreshed official reference changed dated security/rule values")
        refreshed.append({"dataset": dataset, "session_date": day, "mutable_raw_path": pin["path"],
                          "original_raw_sha256_at_apply": pin["sha256"],
                          "current_raw_sha256": hashlib.sha256(raw).hexdigest(),
                          "original_normalized_snapshot": str(normalized),
                          "original_normalized_sha256": proof["normalized_sha256"],
                          "normalized_rows": frame.height, "exact_rule_fields_verified": fields,
                          "original_raw_bytes_unchanged_claim": False,
                          "dated_rule_values_unchanged": True})
    return {"source_pins_total": len(manifest["source_pins"]), "byte_identical_source_pins": exact,
            "mutable_official_reference_refreshes": refreshed,
            "mutable_daily_reference_refreshes": refreshed_daily,
            "extended_price_limit_snapshots": extended_price_limits,
            "archived_original_code_pins": archived_code}


def accounting_matches(actual: dict, expected: dict) -> bool:
    """Allow sub-micro-TWD reduction roundoff, never changed economic fields."""
    if actual.keys() != expected.keys():
        return False
    for key, value in actual.items():
        other = expected[key]
        if key in {"net_fees_and_tax_twd", "session_realized_net_pnl_twd", "session_bookkeeping_net_pnl_twd"}:
            if (isinstance(value, bool) or isinstance(other, bool)
                    or not isinstance(value, (int, float)) or not isinstance(other, (int, float))
                    or not math.isfinite(value) or not math.isfinite(other)
                    or not math.isclose(value, other, rel_tol=0, abs_tol=1e-7)):
                return False
        elif type(value) is not type(other) or value != other:
            return False
    return True


def verify(root: Path, api_bases: list[str]) -> dict:
    manifest = repair._object(root / "ledger_repair_manifest.json")
    if manifest["status"] != "applied" or manifest.get("non_target_modes_unchanged") is not True:
        raise RuntimeError("scoped append has not been accepted")
    for session in manifest.get("sessions") or []:
        observed, _ = repair._verified_finmind_replay_sources(
            manifest.get("finmind_replay_source_roots", []), datetime.fromisoformat(session["session_date"]).date())
        if observed != session.get("finmind_replay_source_lineages", []):
            raise RuntimeError("FinMind projection no longer matches the applied source lineage")
        if manifest.get("finmind_price_limit_source_root"):
            limits, _ = repair._verified_finmind_price_limits(
                manifest["finmind_price_limit_source_root"], datetime.fromisoformat(session["session_date"]).date(),
                Path(manifest["price_limit_dir"]))
            if limits != session.get("finmind_price_limit_source_lineage"):
                raise RuntimeError("FinMind price-limit projection no longer matches the applied source lineage")
    source_proof = verify_applied_source_provenance(manifest)
    original = repair._object(root / "journal_prefix_baseline.json")
    live, market = Path(manifest["live_dir"]), manifest["market"]
    for name, proof in original["journals"].items():
        path = live / name
        stat = path.stat()
        identity_matches = (stat.st_dev, stat.st_ino) == (proof["device"], proof["inode"])
        if not identity_matches and manifest.get("atomic_recovery"):
            recovery = manifest["atomic_recovery"]
            failed_path = Path(recovery["interrupted_manifest_path"])
            if repair._sha256(failed_path) != recovery["interrupted_manifest_sha256"]:
                raise RuntimeError("interrupted recovery manifest changed")
            rollback = Path(recovery["rollback_directory"]).resolve(strict=True)
            if rollback == live.resolve() or rollback.parent != live.resolve().parent:
                raise RuntimeError("recovery rollback is not a distinct same-parent directory")
            old_path = rollback / name
            old = old_path.stat()
            identity_matches = ((old.st_dev, old.st_ino) == (proof["device"], proof["inode"])
                and prefix_sha256(old_path, proof["prefix_bytes"]) == proof["sha256"])
        if (not identity_matches or prefix_sha256(path, proof["prefix_bytes"]) != proof["sha256"]):
            raise RuntimeError(f"original journal prefix changed: {name}")
    state = repair._object(live / "state.json")
    mode = state["modes"][market]
    if repair._outcome(mode) != manifest["candidate_final_outcome"]:
        raise RuntimeError("live economics differ from independently validated candidate")
    if mode.get("ledger_state_divergence") or mode.get("open_position_count"):
        raise RuntimeError("target is divergent or not flat")
    proofs = []
    marks = list(suffix_rows(live / "marks.jsonl", manifest["journal_prefix_bytes"]["marks.jsonl"]))
    fills = list(suffix_rows(live / "fills.jsonl", manifest["journal_prefix_bytes"]["fills.jsonl"]))
    events = list(suffix_rows(live / "events.jsonl", manifest["journal_prefix_bytes"]["events.jsonl"]))
    for item in manifest["applied_sessions"]:
        day, signal_id = item["session_date"], item["signal_id"]
        selected = [row for row in fills if row.get("market") == market and row.get("session_date") == day]
        entry = sum(int(row["quantity"]) for row in selected if row.get("purpose") in {"entry", "entry_completion"})
        exit_quantity = sum(int(row["quantity"]) for row in selected if row.get("purpose") not in {"entry", "entry_completion"})
        published = manifest.get("published_revisions") is True
        nontrade_events = [row for row in events if row.get("market") == market and row.get("session_date") == day
                           and row.get("event") == "nontrade_last_observed_accounting_settlement"]
        nontrade_quantity = sum(int(row.get("quantity") or 0) for row in nontrade_events)
        if ((not published and entry != item["entry_requested_shares"])
                or exit_quantity + nontrade_quantity != entry):
            raise RuntimeError("entry/exit journal quantities do not balance")
        by_minute = {str(row["minute"])[:16]: row for row in marks
                     if row.get("market") == market and row.get("session_date") == day}
        start = datetime.fromisoformat(f"{day}T09:01:00+08:00")
        expected = {(start+timedelta(minutes=i)).isoformat()[:16] for i in range(270)}
        if item.get("delayed_auction_event_at"):
            if item["delayed_auction_event_at"] != f"{day}T13:33:00+08:00":
                raise RuntimeError("invalid delayed auction event clock")
            expected.add(item["delayed_auction_event_at"][:16])
        if set(by_minute) != expected:
            raise RuntimeError("270 exact source-backed minute marks required")
        source = next(source for source in manifest["sessions"] if source["session_date"] == day)
        expected_positions = [position for position in mode["positions"].values()
                              if position.get("session_date") == day and (published or position.get("signal_id") == signal_id)]
        provisional = manifest.get("provisional_minute_source_coverage") is True
        if provisional and mode.get("provisional_minute_source_coverage") is not True:
            raise RuntimeError("live provisional replay marker is missing")
        bars = {}
        if published:
            bars, _ = replay._minute_bar_rows(tuple(Path(value) for value in manifest["minute_roots"]),
                trading_date=datetime.fromisoformat(day).date(), symbols={position["symbol"] for position in expected_positions})
        coverage = verify_minute_source_coverage(mode, marks, market=market, day=day,
            source_files=source["minute_source_after"]["source_files"],
            allow_unverified_gaps=provisional, bars=bars if provisional else None)
        carried_minutes = coverage["explicit_zero_trade_carried_minutes"]
        if published and coverage != manifest["candidate_minute_source_coverage"]:
            raise RuntimeError("applied minute source coverage differs from validated candidate")
        endpoints = []
        signal_ids = {position["signal_id"] for position in expected_positions} if published else signal_id
        accounting = {}
        if published:
            accounting = verify_published_fill_accounting(mode, selected, day=day,
                plan=manifest["published_revision_plan"], bars=bars,
                prior_realized=float(manifest["anchor"]["cumulative_realized_net_pnl_twd"]),
                terminal_close_sources=(item.get("closing_proof") or {}).get("terminal_close_sources", []),
                minute_source_files=source["minute_source_after"]["source_files"],
                nontrade_events=nontrade_events,
                require_observed_terminal_minute=provisional)
            if not accounting_matches(accounting, manifest["candidate_fill_accounting"]):
                raise RuntimeError("applied fill accounting differs from validated candidate")
        for base in api_bases:
            position_rows = []
            offset = 0
            while True:
                positions = _api(base, "positions", {"mode": market, "date": day, "limit": 200, "offset": offset})
                page = positions["rows"]
                position_rows.extend(page)
                if not positions.get("has_more"):
                    break
                if not page or len(position_rows) > len(expected_positions):
                    raise RuntimeError("position pagination did not make bounded progress")
                offset += len(page)
            position_proof = verify_api_positions(position_rows, expected_positions, signal_ids)
            history = _api(base, "history", {"range": "all", "resolution": "1m", "start_date": day, "end_date": day})
            series = next(row for row in history["minute_series"] if row["series_id"] == market)
            points = series["points"]
            event_count = 1 if item.get("delayed_auction_event_at") else 0
            last_offset = 272 if event_count else 269
            if (len(points) != 270 + event_count or points[0][0] != int(start.timestamp() // 60)
                    or points[-1][0]-points[0][0] != last_offset or history.get("downsampled") is True):
                raise RuntimeError(f"API does not expose the complete 270-minute curve: {base}")
            endpoints.append({"base": base, **position_proof, "minute_points": len(points),
                              "first_point": points[0], "last_point": points[-1]})
        proofs.append({"session_date": day, "entry_shares": entry, "exit_shares": exit_quantity,
                       "minute_points": len(by_minute), "explicit_zero_trade_carried_minutes": sorted(carried_minutes),
                       "unsourced_held_price_minutes": coverage["unsourced_held_price_minutes"],
                       **({"provisional_minute_source_coverage": True,
                           "unknown_carried_minute_symbols": coverage["unknown_carried_minute_symbols"]}
                          if provisional else {}), "api_evidence": endpoints,
                       **({"progressive_fill_accounting": accounting} if published else {})})
    unit = subprocess.run(["systemctl", "show", repair.SERVICE, "-p", "ActiveState", "-p", "InvocationID", "-p", "MainPID"],
                          check=True, text=True, capture_output=True).stdout
    if "ActiveState=active" not in unit:
        raise RuntimeError("native paper owner did not recover")
    result = {"status": "verified_with_data_gaps" if manifest.get("provisional_minute_source_coverage") else "accepted",
              "market": market, "recorded_at": datetime.now(repair.TAIPEI).isoformat(),
              "original_journal_prefixes_sha256_verified": True, "source_provenance": source_proof,
              "original_weights_unchanged": manifest.get("preserve_original_signal") is True or manifest.get("published_revisions") is True,
              "non_target_modes_unchanged_during_append": True, "candidate_live_economics_equal": True,
              "simulation_only": True, "production_order_possible": False, "sessions": proofs,
              "total_equity_twd": mode["total_equity_twd"], "native_owner": unit}
    repair._atomic_json(root / "acceptance.json", result)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("baseline", "verify"))
    parser.add_argument("--operation-root", type=Path, required=True)
    parser.add_argument("--api-base", action="append", default=[])
    args = parser.parse_args()
    result = baseline(args.operation_root) if args.action == "baseline" else verify(args.operation_root, args.api_base)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
