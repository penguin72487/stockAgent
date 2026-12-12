#!/usr/bin/env python3
"""Prepare and, after separate verification, append completed paper sessions."""

from __future__ import annotations

import argparse
from collections import defaultdict
from contextlib import ExitStack
from datetime import UTC, date, datetime, time, timedelta
import hashlib
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time as monotonic_clock
from types import SimpleNamespace

from downloader.artifact_io import atomic_write_bytes, atomic_write_json
from scripts import repair_tw_day_trade_flat_opening as repair
from stockagent.live.market_config import enabled_day_trade_markets
from stockagent.service_layout import service_path


RETAINED_CURVE_CONTRACT = "retained_paper_fill_book_minute_recovery_v1"


class SubscriptionElectionPending(ValueError):
    """A known right is not a cash dividend, a fill, or evidence of exercise."""


class MissingCarriedValuation(ValueError):
    def __init__(self, day: date):
        self.day = day
        super().__init__(f"intervening held session has no verified valuation: {day}")


def _accepted_carry_chain(previous, immediate_prior, market, *, preceding, readback):
    if previous > immediate_prior:
        raise RuntimeError("retained valuation needs a strictly preceding account")
    chain = [immediate_prior]
    while previous < chain[-1]:
        earlier = preceding(chain[-1])
        if not previous <= earlier < chain[-1]:
            raise ValueError("calendar does not reach the retained account date")
        chain.append(earlier)
    chain.reverse()
    if len(chain) > 1:
        # Same generation / same held market for the entire interval. The
        # native account anchor itself does not require a derived chart.
        verified = readback(start=chain[1], end=chain[-1], markets=(market,))
        for day in chain[1:]:
            if market not in verified.get(str(day), {}):
                raise MissingCarriedValuation(day)
    return chain


def _stage_carry_with_prerequisite(live, market, session, root, *, scheduled, row):
    def stage(day, target):
        return prepare_retained_carry_curve(live, market, day, target, publish_chart=scheduled)
    try:
        return stage(session, root / "valuation")
    except MissingCarriedValuation as exc:
        prerequisite = exc.day
        if not scheduled or prerequisite >= session:
            raise
    # Only the existing post-close owner may publish, at most one missing
    # predecessor per pass. Never enter a fill replay or an account writer.
    # A gap that cannot be verified remains a gap, including a rights election.
    row["prerequisite_day"] = str(prerequisite)
    if latest_postclose_recovery_session(datetime.now(repair.TAIPEI)) != session:
        raise RuntimeError("historical valuation repair yielded to stock live priority")
    if repair._has_live_fill(live, market, str(prerequisite)):
        raise ValueError(f"prior session has retained fills; its execution-curve owner is required: {prerequisite}")
    proof = stage(prerequisite, root / "prerequisites" / str(prerequisite))
    if not (proof.get("chart_view_published") is True and proof.get("journal_modified") is False
            and proof.get("orders") == proof.get("fills") == 0):
        raise ValueError("prerequisite has no verified marks-only publication")
    row["prerequisite_view_sha256"] = proof["chart_view_sha256"]
    if latest_postclose_recovery_session(datetime.now(repair.TAIPEI)) != session:
        raise RuntimeError("historical valuation repair yielded to stock live priority")
    return stage(session, root / "valuation")  # Revalidate the entire chain.


def _queue_carry_minute_evidence(error, *, session, observed):
    from downloader.provider_priority import CONTRACT, register
    from scripts.rebuild_tw_day_trade_minute_curves import CarryMinuteEvidenceMissing
    from sqlite3 import Error as SQLiteError

    if not isinstance(error, CarryMinuteEvidenceMissing) or latest_postclose_recovery_session(observed) != session:
        return None
    pairs = error.source_gaps
    if not pairs or any(day > session for _,day in pairs):
        return None
    days = sorted({str(day) for _,day in pairs})
    # One FinMind task per published market-wide object, NOT per missing holding.
    # Use a stable intent for all runs for this completed session, including
    # the following morning before the live-priority window. No provider login.
    created = datetime.combine(session, time(14,31), repair.TAIPEI).astimezone(UTC)
    plan = {"contract": CONTRACT, "provider":"finmind", "reason":"carried_valuation_verified_minute_or_tick_gap",
            "created_at_utc":created.isoformat(), "expires_at_utc":(created + timedelta(days=7)).isoformat(),
            "items":[{"dataset":dataset, "data_id":"", "partition":day}
                     for day in days for dataset in ("TaiwanStockKBar","TaiwanStockPriceTick")]}
    detail = {"missing_symbol_days":[[s,str(d)] for s,d in pairs], "dates":days}
    try:
        result = register(repair.ROOT / "data_finmind/complement", plan, now=observed.astimezone(UTC))
    except (OSError, RuntimeError, ValueError, SQLiteError) as exc:
        return {**detail, "status":"native_queue_not_registered", "error_type":type(exc).__name__}
    return {**detail, "status":"native_receipts_require_readback", "request_id":result["request_id"],
            "items":[{"key":item["key"],"state":item["state"]} for item in result["items"]]}


def _require_subscription_evidence_if_applicable(entitlement, symbol, ex):
    """Classify one exact, receipt-qualified noncash event; never value it here."""
    import polars as pl
    from stockagent.data.partitioned_parquet import ParquetSource

    fields = ("handling", "handling_reason", "cash_dividend_per_share", "stock_dividend_ratio",
              "stock_terms_complete", "subscription_ratio", "subscription_price")
    with ParquetSource(entitlement) as source:
        if not {"symbol", "date", *fields} <= set(source.schema.names):
            return
        terms = (source.scan().filter((pl.col("symbol") == symbol) & (pl.col("date") == ex))
                 .select(fields).head(2).collect().to_dicts())
    if len(terms) != 1:
        return  # Ambiguous/missing terms take the existing fail-closed path.
    item = terms[0]
    if (item["handling"] == "avoid" and item["handling_reason"] == "stock_or_subscription_action"
            and item["stock_terms_complete"] is True and item["cash_dividend_per_share"] == 0
            and item["stock_dividend_ratio"] == 0 and all(
                isinstance(item[k], (float, int)) and not isinstance(item[k], bool)
                and math.isfinite(item[k]) and item[k] > 0 for k in ("subscription_ratio","subscription_price"))):
        raise SubscriptionElectionPending(
            f"{symbol} {ex}: 已確認現金增資認購權；持倉帳本缺認購或處分證據。"
            "保留原成交、不假設認購、不發布未核實報酬")


def minute_gap_census(rows, *, day: date, markets: set[str]) -> dict:
    """Distinguish absent clocks, cash-only observations and unverified prices."""
    from scripts.rebuild_tw_day_trade_minute_curves import historical_minute_mark_has_source
    from stockagent.live.tw_day_trade_cash_valuation import CASH_WAITING_MARK

    start = datetime.combine(day, time(9, 1), tzinfo=repair.TAIPEI)
    grid = tuple((start + timedelta(minutes=i)).isoformat(timespec="minutes") for i in range(270))
    expected = set(grid)
    actual = {market: {} for market in markets}
    cash = {market: set() for market in markets}
    for row in rows:
        market, minute = row.get("market"), row.get("minute")
        if row.get("session_date") != str(day) or market not in markets or minute not in expected:
            continue
        if row.get("valuation_source") == CASH_WAITING_MARK:
            cash[market].add(minute)
        else:
            actual[market][minute] = row
    output = {}
    for market, book in sorted(actual.items()):
        missing = [key for key in grid if key not in book]
        unverified = [key for key in grid[:-1] if key in book and not historical_minute_mark_has_source(book[key])]
        endpoints = grid[0] in book and grid[-1] in book
        output[market] = {"observed_points": len(book), "cash_only_points": len(cash[market] - book.keys()),
            "missing_clocks": [key[11:16] for key in missing],
            "unverified_valuation_clocks": [key[11:16] for key in unverified],
            "stale_observed_points": sum(row.get("valuation_stale") is True for row in book.values()),
            "recovery_kind": ("execution_endpoints" if not endpoints else
                              "retained_valuations" if missing or unverified else "none")}
    return {"contract": "exact_270_clock_paper_minute_gap_census_v1", "session_date": str(day),
            "points_per_mode": len(grid), "modes": output}


def read_minute_gap_census(live: Path, *, day: date, markets: set[str]) -> dict:
    from stockagent.live.carried_valuation_view import verified_cash_closes
    from stockagent.live.tw_day_trade_dashboard import _object, _tail_for_session
    from stockagent.live.tw_day_trade_service_sync import captured_paper_read_guard

    # A heartbeat can publish a new status while a cold archive is decoding.
    # Pin the acknowledged pair, still fencing every journal and the engine owner.
    with captured_paper_read_guard(live, projection_names=("state.json", "status.json")) as commit:
        rows = _tail_for_session(live / "marks.jsonl", None, str(day))
        result = minute_gap_census(rows, day=day, markets=markets)
        cash = verified_cash_closes(rows, str(day))
        if cash and commit and commit.get("ledger_integrity_ready") is True:
            status = _object(live / "status.json")
            result["verified_cash_valuation_only"] = _cash_valuation_matches(result, cash, status)
        return result


def _cash_valuation_matches(census, cash, status):
    """No execution inferred. Only a prior, still flat, identical account can reuse its cash marks."""
    if (not isinstance(status, dict) or status.get("simulation_only") is not True
            or status.get("production_order_possible") is not False or not isinstance(status.get("modes"), dict)
            or not isinstance(status.get("ledger_integrity"), dict) or status["ledger_integrity"].get("ready") is not True):
        return []
    verified = []
    for market, values in cash.items():
        row = census["modes"].get(market, {})
        mode = (status.get("modes") or {}).get(market) or {}
        keys = ("total_equity_twd", "cumulative_realized_net_pnl_twd", "open_net_liquidation_pnl_twd",
                "initial_capital_twd", "open_position_count")
        try:
            earlier = date.fromisoformat(mode["session_date"]) < date.fromisoformat(census["session_date"])
        except (KeyError, ValueError, TypeError):
            continue
        if (earlier and mode.get("market")==market and row.get("cash_only_points")==270
                and row.get("observed_points")==0 and type(mode.get("open_position_count")) is int
                and all(type(mode.get(k)) in (float,int) and mode[k]==v for k,v in zip(keys,values,strict=True))):
            verified.append(market)
    return sorted(verified)


def verify_retained_execution(state: dict, fills: list[dict], marks: list[dict], *, day: date) -> dict:
    """Reduce recorded fills, not a second simulation of an already booked day."""
    from scripts.rebuild_tw_day_trade_minute_curves import historical_minute_mark_has_source

    if (state.get("session_date") != str(day) or state.get("production_order_possible") is True
            or state.get("execution_evidence_complete") is not True):
        raise RuntimeError("retained mode has no accepted execution for the requested session")
    positions = {key: value for key, value in state["positions"].items() if value.get("session_date") == str(day)}
    closed = defaultdict(lambda: defaultdict(float))
    seen = set()
    for fill in fills:
        identity = fill.get("order_id")
        key, quantity, price = fill["position_id"], fill["quantity"], float(fill["price"])
        if (identity in seen or not identity or key not in positions or type(quantity) is not int or quantity <= 0
                or not math.isfinite(price) or price <= 0 or fill.get("simulation_only") is not True):
            raise RuntimeError("retained fill ownership, price, identity or quantity is invalid")
        seen.add(identity)
        entrance = fill.get("purpose") in {"entry", "entry_completion"}
        pos = positions[key]
        direct = 1 if pos["side"] == "long" else -1
        is_buy = (direct == 1) == entrance
        fee = quantity * price * (float(pos["buy_fee_rate" if is_buy else "sell_fee_rate"])
                                 - float(pos.get("commission_rebate_rate") or 0))
        if not math.isclose(fee, float(fill["fee_and_tax_twd"]), rel_tol=1e-10, abs_tol=1e-6):
            raise RuntimeError("retained fill fee does not match its instrument schedule")
        closed[key]["entry" if entrance else "exit"] += quantity
        closed[key]["net"] += (-direct if entrance else direct) * quantity * price - fee
    for key, position in positions.items():
        settled = closed[key]
        if (position.get("signed_shares") != 0 or settled["entry"] != position.get("filled_shares")
                or settled["entry"] != settled["exit"]
                or not math.isclose(settled["net"], float(position["realized_net_pnl_twd"]),
                                    rel_tol=1e-9, abs_tol=1e-5)):
            raise RuntimeError("retained fills do not reconcile with closed position quantities or PnL")
    start = datetime.combine(day, time(9, 1), tzinfo=repair.TAIPEI)
    expected = [(start + timedelta(minutes=i)).isoformat(timespec="minutes") for i in range(270)]
    latest = {row["minute"]: row for row in marks}
    unknown = [key for key in expected[:-1] if key not in latest or not historical_minute_mark_has_source(latest[key])]
    close = latest.get(expected[-1]) or {}
    closing_verified = (close.get("open_position_count") == 0 and close.get("valuation_stale") is False
        and math.isclose(float(close.get("total_equity_twd") or 0), float(state["total_equity_twd"]),
                         rel_tol=1e-12, abs_tol=1e-6))
    return {"retained_fills": len(fills), "closed_position_cohorts": len(positions),
            "entry_shares": int(sum(row["entry"] for row in closed.values())),
            "exit_shares": int(sum(row["exit"] for row in closed.values())),
            "realized_net_pnl_twd": math.fsum(row["net"] for row in closed.values()),
            "minute_grid_points": sum(key in latest for key in expected), "retained_mark_rows": len(marks),
            "unverified_source_minutes": len(unknown), "close_endpoint_verified": closing_verified,
            "accepted_minute_curve": not unknown and closing_verified,
            "original_executions_preserved": True, "execution_replay": False}


def retained_account_proof(root: Path, market: str, day: date) -> dict:
    from stockagent.live.tw_day_trade_dashboard import _tail_for_session
    from stockagent.live.tw_day_trade_service_sync import committed_paper_read_guard

    with committed_paper_read_guard(root):
        mode = repair._object(root / "state.json")["modes"][market]
        fills, marks = ([row for row in _tail_for_session(root / name, None, str(day))
                         if row.get("market") == market] for name in ("fills.jsonl", "marks.jsonl"))
    return verify_retained_execution(mode, fills, marks, day=day)


def _retained_curve_inputs(live: Path, market: str, day: date, *, reconstructed_at: str):
    """Reconstruct valuation only from accepted native fills and local verified bars."""
    from scripts import rebuild_tw_day_trade_minute_curves as curve
    from stockagent.live.shioaji_schedule import previous_tw_stock_session
    from stockagent.live.tw_day_trade_dashboard import _tail_for_session
    from stockagent.live.tw_day_trade_service_sync import committed_paper_read_guard
    from stockagent.live.tw_day_trade_cash_valuation import CASH_WAITING_MARK

    date_key = str(day)
    opening_key = f"{date_key}T09:01+08:00"
    prior = None
    with committed_paper_read_guard(live):
        state = repair._object(live / "state.json")
        if state.get("simulation_only") is not True or state.get("production_order_possible") is not False:
            raise RuntimeError("retained minute revaluation requires a paper-only committed source")
        mode = state["modes"][market]
        if (any(mode.get(key) for key in ("ledger_state_divergence", "entry_retry_pending_commit",
                "research_terminal_pending_commit", "carry_cost_ledger", "corporate_action_ledger",
                "share_replacement_ledger", "cumulative_carry_cost_twd", "cumulative_corporate_action_net_twd",
                "nontrade_settlement_count", "cumulative_research_close_expense_twd"))
                or any(p.get("session_date") != date_key and p.get("signed_shares")
                       for p in mode["positions"].values())):
            raise RuntimeError("scope requires carried-account or nontrade valuation owner")
        fills, marks = ([row for row in _tail_for_session(live / filename, None, date_key)
                         if row.get("market") == market and row.get("valuation_source") != CASH_WAITING_MARK]
                        for filename in ("fills.jsonl", "marks.jsonl"))
        positions = curve.load_positions(live, start=day, end=day, fill_rows=fills)
        positions = {date_key: {market: positions[date_key][market]}}
        if not any(row["minute"] == opening_key for row in marks):
            previous_day = str(previous_tw_stock_session(datetime.combine(day, time(9), repair.TAIPEI),
                               parquet_root=repair.ROOT / "data_tw_public"))
            prior = next((row for row in reversed(_tail_for_session(live / "marks.jsonl", None, previous_day))
                          if row.get("market") == market and row.get("minute") == f"{previous_day}T13:30+08:00"
                          and row.get("valuation_source") != CASH_WAITING_MARK), None)
            if prior is None:
                raise RuntimeError("missing opening has no preceding official-session flat close")
    proof = verify_retained_execution(mode, fills, marks, day=day)
    if proof["retained_fills"] <= 0 or not proof["close_endpoint_verified"]:
        raise RuntimeError("no balanced retained same-day fill book and close endpoint")
    required = curve.required_symbol_dates(positions, [date_key], include_stock_benchmarks=False)
    store = curve.MinutePriceStore(curve.DEFAULT_LOCAL_MINUTE_ROOTS, curve.DEFAULT_LOCAL_MINUTE_CACHE_ROOTS,
        require_receipts=True, finmind_root=repair.ROOT / "data_finmind/complement", complete_opening_prices=True)
    store.prepare(required)
    coverage = store.coverage(required)
    if coverage["missing_pairs"]:
        raise RuntimeError(f"retained valuation source gaps: {coverage['missing_pair_sample']}")
    before_realized = float(mode["cumulative_realized_net_pnl_twd"]) - proof["realized_net_pnl_twd"]
    rows, _ = curve.rebuild_strategy_marks(marks, positions, store, start=day, end=day, fill_rows=fills,
        repair_unverified_existing=True, revalue_opening_marks=True,
        prior_close_realized={(date_key, market): before_realized},
        missing_opening_prior_closes={(date_key, market): prior} if prior is not None else None)
    store.assert_sources_unchanged()
    old = {row["minute"]: row for row in marks}
    close = f"{date_key}T13:30+08:00"
    if len(rows) != 270 or rows[-1] != old[close]:
        raise RuntimeError("retained mark recovery altered the close or minute grain")
    after = minute_gap_census(rows, day=day, markets={market})["modes"][market]
    if after["recovery_kind"] != "none":
        raise RuntimeError("retained valuation candidate still lacks verified minute values")
    delta = [{**row, "valuation_source": RETAINED_CURVE_CONTRACT, "valuation_reconstructed_at": reconstructed_at,
        "retained_original_fills": True, "production_order_possible": False,
        "timestamp_semantics": "derived_account_valuation_minute_not_historical_observation"}
        for row in rows if row != old.get(row["minute"])]
    result = {"retained_execution": proof, "source_coverage": coverage, "recovered_grid": after,
              "original_fills_sha256": repair._digest(fills), "original_marks_sha256": repair._digest(marks),
              "account_sha256": repair._digest(mode), "updated_minutes": len(delta)}
    if prior is not None:
        result["missing_opening_prior_close"] = {"session_date": prior["session_date"], "sha256": repair._digest(prior)}
    return delta, result, store.assert_sources_unchanged


def prepare_retained_curve(live: Path, market: str, day: date, root: Path) -> dict:
    stamp = datetime.now(repair.TAIPEI).isoformat()
    delta, proof, validate_sources = _retained_curve_inputs(live, market, day, reconstructed_at=stamp)
    if not delta:
        return {"status": "retained_curve_already_verified", **proof}
    root.mkdir(mode=0o700, parents=True, exist_ok=False)
    marks = root / "marks.jsonl"
    _write_retained_delta(marks, delta)
    validate_sources()
    manifest = root / "retained_minute_curve.json"
    atomic_write_json(manifest, {"contract": RETAINED_CURVE_CONTRACT, "session_date": str(day), "market": market,
        "created_at": stamp, "status": "candidate_validated_not_applied", "simulation_only": True, "live_dir": str(live.resolve()),
        "production_order_possible": False, "proof": proof, "marks_sha256": repair._sha256(marks)}, durable=True)
    return {"status": "retained_curve_candidate_validated_not_applied", "candidate_manifest": str(manifest), **proof}


_CARRIED_POSITION_FIELDS = (
    "position_id", "market", "session_date", "symbol", "side", "signed_shares",
    "entry_price", "inventory_basis_price", "entry_fee_twd", "remaining_entry_fee_twd",
    "buy_fee_rate", "sell_fee_rate", "cash_buy_fee_rate", "cash_sell_fee_rate",
    "commission_rebate_rate", "margin_carry_contract", "margin_converted_at",
    "share_replacement_halted_until", "realized_net_pnl_twd",
)


def _open_inventory_economics(positions) -> dict:
    opened = [p for p in positions if p.get("signed_shares")]
    result = {p["position_id"]: tuple(p.get(name) for name in _CARRIED_POSITION_FIELDS)
              for p in opened}
    if len(result) != len(opened) or not all(key for key in result):
        raise ValueError("duplicate or missing carried position identity")
    return result


def _prior_cash_terms(path, symbol, ex, amount, payment, *, security_type):
    """Require original pre-ex-date exchange bytes, not an untimed post-close master or a price factor."""
    from downloader import download_tw_corporate_action_entitlements as owner
    if security_type not in {"stock","etf"}:
        raise ValueError(f"no supported pre-ex cash source contract: {symbol} {security_type}")
    raw=path.parent/"raw/tw_corporate_action_entitlements"
    cutoff=datetime.combine(ex,time(0),repair.TAIPEI).timestamp()
    for offset in range(1,15):
        asof=ex-timedelta(days=offset)
        for venue in ("twse","tpex"):
            if security_type=="etf":
                body=raw/"etf_distributions"/f"{venue}-{ex.year}-asof-{asof}-etf-v1.html"
                parser=owner.parse_etf_distributions
            else:
                body=raw/"bulk_dividends"/f"{venue}-{ex.year-1911:03d}-asof-{asof:%Y%m%d}-v{owner.PARSER_CONTRACT_VERSION}.html"
                parser=owner.parse_mops_bulk_dividends
            if not body.is_file() or body.is_symlink(): continue
            st=body.stat()
            if st.st_size>16<<20 or st.st_mtime>=cutoff: continue
            content=body.read_bytes()
            # Narrow by symbol before invoking the original venue parser.
            if symbol.encode() not in content: continue
            sha=hashlib.sha256(content).hexdigest()
            key=owner.BulkDividendKey(venue,ex.year-1911)
            terms=[r for r in parser(content,key=key)
                   if r["symbol"]==symbol and r["date"]==ex]
            if not terms:
                continue
            if len(terms)!=1 or terms[0]["cash_dividend_per_share"]!=amount or str(terms[0]["cash_payment_date"])!=str(payment):
                raise ValueError("latest pre-ex-date cash observation conflicts with the final exact terms")
            if security_type=="stock" and (not terms[0].get("announcement_date")
                    or str(terms[0]["announcement_date"])[:10]>str(asof)
                    or terms[0].get("stock_dividend_ratio") not in (0,0.0)):
                raise ValueError("company cash disclosure has no causal, isolated cash terms")
            rel=body.relative_to(path.parent).as_posix()
            for mf in sorted((raw/"manifests").glob("*.jsonl")):
                info=mf.stat()
                if (mf.is_symlink() or info.st_size>16<<20 or not st.st_mtime-2<=info.st_mtime<cutoff
                        or not re.fullmatch("[0-9a-f]{64}",mf.stem)): continue
                data=mf.read_bytes()
                if rel.encode() not in data or hashlib.sha256(data).hexdigest()!=mf.stem: continue
                records=[json.loads(line) for line in data.splitlines() if rel.encode() in line]
                if not any(r.get("path")==rel and r.get("response_sha256")==sha and r.get("response_size")==len(content)
                           and r["request"]["url"]==terms[0]["source_url"] for r in records): continue
                return {"path":str(body),"sha256":sha,"manifest":str(mf),"manifest_sha256":mf.stem,
                        "source_asof":str(asof),"clock":"dated_original_observation_not_announcement_time",
                        "venue":venue,"url":terms[0]["source_url"]}
    raise ValueError(f"no verified pre-ex-date exact cash disclosure: {symbol} {ex}")


def _new_carry_claims(mode, events, terms, *, day):
    """Project signed NAV/cash in a private copy. A paid receivable never earns a second return."""
    from stockagent.live.tw_day_trade_simulation import TwDayTradeSimulationEngine
    retained=[dict(row) for row in mode.get("corporate_action_ledger") or ()]
    if any(c.get("paid_at") and datetime.fromisoformat(c["paid_at"]).astimezone(repair.TAIPEI).date()>day
           for c in retained):
        raise ValueError("a later settlement cannot be applied to an earlier valuation")
    claims={c["claim_id"]:c for c in retained}
    if len(claims)!=len(retained) or not math.isclose(sum(float(c["amount_twd"]) for c in retained),
            float(mode.get("cumulative_corporate_action_net_twd") or 0),rel_tol=0,abs_tol=1.e-8):
        raise ValueError("cash ledger does not reconcile to native account")
    for symbol,ex in events:
        amt,pay=terms[symbol,ex]
        if not math.isfinite(amt) or amt<=0 or pay<ex or ex>day:
            raise ValueError("invalid exact cash amount or payment date")
        for p in mode["positions"].values():
            if p["symbol"]!=symbol or not p["signed_shares"] or date.fromisoformat(p["session_date"])>=ex: continue
            shares=p["signed_shares"]
            if type(shares) is not int: raise ValueError("cash claim requires exact signed shares")
            cid=f"{p['position_id']}:{ex}:cash_distribution"
            row={"claim_id":cid,"position_id":p["position_id"],"symbol":symbol,"ex_date":str(ex),
                 "payment_date":str(pay),"cash_per_share":amt,"entitled_signed_shares":shares,
                 "amount_twd":shares*amt,"kind":"cash_distribution_receivable" if shares>0 else "assumed_short_distribution_compensation"}
            if cid in claims and any(claims[cid].get(k)!=v for k,v in row.items()):
                raise ValueError("differs from a previously posted cash claim")
            if cid not in claims:
                claims[cid]={**row,"paid_at":None,"valuation_only":True,
                    "contract":"signed_cash_entitlement_exdate_paydate_v1","investor_personal_tax_included":False}
    overlay={**mode,"corporate_action_ledger":list(claims.values())}
    TwDayTradeSimulationEngine._settle_corporate_action_claims(overlay,datetime.combine(day,time(9),repair.TAIPEI))
    original_claim_ids = {c["claim_id"] for c in retained}
    return overlay,[row for k,row in claims.items() if k not in original_claim_ids]


def _pre_exchange_halt_schedule(manifest: Path, event: dict, day: date) -> dict:
    """Verify the unchanged old-share interval, strictly before the exchange record date."""
    from downloader import download_tw_share_replacement_reference as owner

    symbol = event["symbol"]
    if (event.get("market") != "twse" or event.get("reason") != "彌補虧損"
            or event.get("historical_halt_evidence") is not True or event.get("executable_price") is not False
            or not isinstance(event.get("suspension_date"),date)
            or not event["suspension_date"] <= day < event["resume_date"]
            or any(type(event.get(key)) not in (int, float) or event[key] != 0 for key in (
                "cash_return_per_old_share", "cash_dividend_per_old_share", "subscription_shares_per_1000"))
            or event.get("cash_payment_date") is not None or event.get("subscription_terms_present")):
        raise ValueError(f"share event is not an unchanged first-day halt: {symbol}")
    manifest = manifest.absolute()
    if (manifest.resolve(strict=True) != manifest or manifest.parent.name != "manifests"
            or manifest.parents[1].name != "tw_share_replacement_reference"
            or manifest.parents[2].name != "raw" or not re.fullmatch(r"[0-9a-f]{64}\.jsonl", manifest.name)
            or manifest.stat().st_size > 1 << 20):
        raise ValueError("invalid native issuer archive manifest path")
    raw_root, archive = manifest.parents[1], manifest.parents[3]
    data = manifest.read_bytes()
    if hashlib.sha256(data).hexdigest() != manifest.stem:
        raise ValueError("native issuer archive manifest checksum mismatch")
    plans = []
    for line in data.splitlines():
        record = json.loads(line)
        request = record["request"]
        args = request.get("data", {})
        if (request.get("url") != owner.MOPS_ANNOUNCEMENT_URL or request.get("method", "POST") != "POST"
                or args.get("co_id") != symbol or not args.get("spoke_date") or not args.get("seq_no")):
            continue
        issued = datetime.strptime(args["spoke_date"], "%Y%m%d").date()
        if issued >= event["suspension_date"]:
            continue  # A later observation cannot move the known share basis backward.
        path = archive / record["path"]
        if (not path.is_relative_to(raw_root) or path.resolve(strict=True) != path
                or path.stat().st_size > 2 << 20
                or hashlib.sha256(json.dumps(request, ensure_ascii=True, separators=(",", ":"),
                                              sort_keys=True).encode()).hexdigest() != record["request_sha256"]):
            raise ValueError("invalid native issuer source path or request")
        content = path.read_bytes()
        digest = hashlib.sha256(content).hexdigest()
        if len(content) != record["response_size"] or digest != record["response_sha256"]:
            raise ValueError("native issuer response differs from its receipt")
        text = owner._issuer_text(content, symbol)
        resume = owner._issuer_dates(text, owner._RESUMPTION_LABELS)
        if event["resume_date"] not in resume:
            continue
        halt = owner._issuer_dates(text, r"舊股票停止(?:在(?:交易)?市場)?(?:買賣|交易)(?:期間|日期|日)?")
        basis = owner._issuer_dates(text, r"(?:減資)?換發(?:股票|新股)基準日")
        last_trade = owner._issuer_dates(text, r"舊股票最後(?:交易|買賣)(?:日期|日)")
        if (halt != {event["suspension_date"]} or resume != {event["resume_date"]}
                or len(basis) != 1 or not day < min(basis) <= event["resume_date"]
                or len(last_trade) != 1 or not min(last_trade) < event["suspension_date"]):
            raise ValueError(f"issuer dates do not prove a pre-exchange halt: {symbol}")
        plans.append({"symbol":symbol, "suspended_from":str(event["suspension_date"]), "resume_date":str(event["resume_date"]),
            "share_exchange_record_date":str(min(basis)), "last_old_share_trade_date":str(min(last_trade)),
            "issuer_announcement_date":str(issued), "issuer_source_url":owner.MOPS_ANNOUNCEMENT_URL,
            "issuer_bytes":str(path), "issuer_sha256":digest, "issuer_manifest":str(manifest),
            "issuer_manifest_sha256":manifest.stem, "exchange_detail_sha256":event["detail_source_sha256"],
            "exchange_ratio_shares_per_1000":event["new_shares_per_1000_old"]})
    if len(plans) != 1 or repair._sha256(manifest) != manifest.stem:
        raise ValueError(f"no unique unchanged pre-halt issuer schedule: {symbol}")
    return plans[0]


def _official_pre_halt_closes(public_root: Path, day: date, prior: date, suspensions: dict) -> tuple[dict, list]:
    """Bind the pre-halt close; a conflicting same-day venue row blocks this path."""
    from stockagent.data.tw_minute_unit_evidence import pin_official_market_inputs, read_official_dated_report
    import polars as pl

    if not suspensions:
        return {}, []
    from downloader.download_tw_public_data import _validated_taiex_session_dates
    last_days={s:date.fromisoformat(p["last_old_share_trade_date"]) for s,p in suspensions.items()}
    sessions,_=_validated_taiex_session_dates(public_root,min(last_days.values()),day)
    days=sorted(d for d in sessions if min(last_days.values())<=d<=day)
    if len(days)<2 or days[-2:]!=[prior,day]:
        raise ValueError("issuer window does not cover the dated official calendar")
    pins=pin_official_market_inputs(public_root,{str(d) for d in days})
    records={(p["venue"],p["day"]):read_official_dated_report(p).filter(
        pl.col("證券代號" if p["venue"]=="twse" else "代號").is_in(sorted(suspensions))) for p in pins}
    if set(records)!={(v,str(d)) for v in ("twse","tpex") for d in days}:
        raise ValueError("missing original daily report within share suspension")
    rows=[]
    for sym, last in last_days.items():
        later=[d for d in days if d>last]
        if last not in days or not later or str(later[0])!=suspensions[sym]["suspended_from"]:
            raise ValueError("issuer last trade does not immediately precede the halt")
        if any(sym in records[v,str(d)][col] for d in later for v,col in (("twse","證券代號"),("tpex","代號"))):
            raise ValueError(f"venue activity contradicts retained halt: {sym}")
        old=records["twse",str(last)].filter(pl.col("證券代號")==sym)
        if old.height!=1 or sym in records["tpex",str(last)]["代號"]:
            raise ValueError(f"no unique positive pre-halt close: {sym}")
        rows.extend(old.select("證券代號","收盤價","成交股數").to_dicts())
    old_closes = {}
    for row in rows:
        price = float(str(row["收盤價"]).replace(",", ""))
        volume = int(str(row["成交股數"]).replace(",", ""))
        if not math.isfinite(price) or price <= 0 or volume <= 0:
            raise ValueError("pre-halt close does not have positive official volume and price")
        old_closes[row["證券代號"]] = price
    return old_closes, [{k: row[k] for k in ("path", "sha256", "day", "url")} for row in pins]


def _retained_carry_action_fence(mode: dict, preceding: date, day: date, *, issuer_manifest=None):
    from stockagent.data.panel import _CorporateActionReferencePaths, _load_corporate_action_reference
    from stockagent.live.tw_share_replacement import load_share_replacements

    configured_path = mode.get("margin_corporate_action_reference_path")
    if not configured_path and mode.get("margin_carry_contract"):
        raise ValueError("carried margin account has no configured corporate-action reference")
    # A paper-only terminal residual is not a margin account. It still needs
    # independent evidence that no physical action altered the held shares.
    path = Path(configured_path or repair.ROOT / "data_tw_public/execution_actions/tw_corporate_action_reference.parquet").resolve(strict=True)
    summary = path.with_suffix(".summary.json")
    replacement = path.parent / "tw_share_replacement_reference.parquet"
    sources = [path, summary, replacement, replacement.with_suffix(".summary.json")]
    def generations():
        return tuple((str(p), s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns)
                     for p in sources for s in (p.stat(),))
    evidence = generations()
    # Event-free holdings need no cash terms. An event needs exact signed
    # terms AND pre-ex-date source evidence. A physical change stays blocked;
    # a separately proven, first-day halt before exchange can be valued on the old basis.
    reference = _load_corporate_action_reference(_CorporateActionReferencePaths(path, summary))
    replacements = load_share_replacements(path.parent, required_start=preceding, required_end=day)
    if str(reference.coverage_start) > str(preceding) or str(reference.coverage_end) < str(day):
        raise RuntimeError("corporate-action receipt does not cover the recovered session")
    symbols = {p["symbol"] for p in mode["positions"].values() if p["signed_shares"]}
    events=sorted({(symbol,date.fromisoformat(str(event)[:10])) for symbol in symbols
                   for event in reference.event_dates_by_symbol.get(symbol, ())
                   if str(preceding)<str(event)[:10]<=str(day)})
    suspensions = {}
    for event in replacements:
        symbol = event["symbol"]
        if (symbol not in symbols or event["resume_date"] <= preceding
                or event.get("suspension_date") is not None and event["suspension_date"] > day):
            continue
        if symbol in suspensions or any(s == symbol for s, _ in events):
            raise RuntimeError("retained carry day contains an unresolved corporate/share action")
        explicit = issuer_manifest
        if explicit is None:
            evidence_sha=event.get("detail_source_sha256") or ""
            if not re.fullmatch(r"[a-f0-9]{64}",evidence_sha):
                raise ValueError("missing exchange event fingerprint for issuer schedule")
            pointer=repair.ROOT/"artifacts/operations/tw_day_trade_minute_curves/issuer_proofs"/(evidence_sha+".json")
            if not pointer.is_file():
                raise RuntimeError("retained carry day contains an unresolved corporate/share action")
            cached=repair._object(pointer)
            if (cached.get("symbol")!=symbol or cached.get("exchange_detail_sha256")!=evidence_sha
                    or Path(cached["issuer_manifest"]).stem!=cached["issuer_manifest_sha256"]):
                raise ValueError("dated issuer cache identity differs")
            explicit=Path(cached["issuer_manifest"])
        suspensions[symbol] = _pre_exchange_halt_schedule(explicit, event, day)
    overlay,proof=mode,{}
    if events:
        entitlement=path.parent/"tw_corporate_action_entitlements.parquet"
        if generations()!=evidence: raise ValueError("corporate-action generation changed")
        sources.extend([entitlement,entitlement.with_suffix(".summary.json")])
        evidence=generations()
        exact=_load_corporate_action_reference(_CorporateActionReferencePaths(path,summary,*sources[-2:]))
        terms,pins={},[]
        for symbol,ex in events:
            relevant=(exact.exact_cash_terms_by_symbol or {}).get(symbol)
            hits=[] if relevant is None else [i for i,v in enumerate(relevant[0]) if str(v)[:10]==str(ex)]
            if (len(hits)!=1 or exact.exact_coverage_start is None or exact.exact_coverage_end is None
                    or not str(exact.exact_coverage_start)[:10]<=str(ex)<=str(exact.exact_coverage_end)[:10]):
                if (exact.exact_coverage_start is not None and exact.exact_coverage_end is not None
                        and str(exact.exact_coverage_start)[:10] <= str(ex) <= str(exact.exact_coverage_end)[:10]
                        and not hits):
                    _require_subscription_evidence_if_applicable(entitlement, symbol, ex)
                raise ValueError(f"missing unique exact signed cash entitlement: {symbol} {ex}")
            i=hits[0]; amount,payment=float(relevant[1][i]),date.fromisoformat(str(relevant[2][i])[:10])
            terms[symbol,ex]=amount,payment
            types={p.get("security_type") for p in mode["positions"].values()
                   if p.get("symbol")==symbol and p.get("signed_shares")}
            if len(types)!=1:
                raise ValueError(f"ambiguous retained cash instrument type: {symbol}")
            pins.append(_prior_cash_terms(path,symbol,ex,amount,payment,security_type=types.pop()))
        if generations()!=evidence: raise ValueError("cash entitlement generation changed")
        for pin in pins:
            sources.extend((Path(pin["path"]),Path(pin["manifest"])))
            if repair._sha256(Path(pin["path"]))!=pin["sha256"] or repair._sha256(Path(pin["manifest"]))!=pin["manifest_sha256"]:
                raise ValueError("pre-ex-date disclosure bytes changed")
        evidence=generations()
        overlay,claims=_new_carry_claims(mode,events,terms,day=day)
        proof={"source_pins":pins,"claims":claims,"cash_paid_twd":overlay["corporate_action_cash_net_twd"],
               "receivable_twd":overlay["corporate_action_receivable_twd"],"payable_twd":overlay["corporate_action_payable_twd"],
               "valuation_only":True,"native_account_modified":False}
    def validate():
        if evidence != generations():
            raise RuntimeError("retained carry corporate-action source changed")
        for suspended in suspensions.values():
            if (repair._sha256(Path(suspended["issuer_bytes"])) != suspended["issuer_sha256"]
                    or repair._sha256(Path(suspended["issuer_manifest"])) != suspended["issuer_manifest_sha256"]):
                raise RuntimeError("retained issuer schedule changed")
    validate()
    return evidence, validate, overlay, proof, suspensions


def _financial_journal_witness(live, decision, *, market=None):
    """Read, never materialize. Verify the original decision at its original logical offset."""
    from stockagent.live import paper_mode_commit as decisions
    from stockagent.live.paper_journal import JournalSnapshot, managed, open_paper_journal_range
    from stockagent.private_json import ledger_lines_bytes, loads
    names = {"orders.jsonl","fills.jsonl","events.jsonl"}
    if set(decision["parents"])!=names or set(decision["rows"])!=names:
        raise ValueError("restart valuation lacks a complete native economic-journal witness")
    result = {}
    for name in sorted(names):
        path = live/name
        parent = decision["parents"][name]
        start = parent["size"]
        if type(start) is not int or start<0 or parent["managed"] is not managed(path):
            raise ValueError("native financial parent type differs")
        encoded = ledger_lines_bytes(decision["rows"][name])
        if not encoded:
            raise ValueError("empty financial decision is not a restart anchor")
        if parent["managed"]:
            snap=JournalSnapshot(path,minimum_offset=max(0,start-1))
            if not snap.extends(parent["head"]["sha256"],start):
                raise ValueError("restart economic journal no longer descends from the decided parent")
            size=snap.size; identity=parent["head"]["sha256"]
        else:
            size=path.stat().st_size; identity=parent["prefix_sha256"]
            if start>size or decisions._prefix_digest(path,start)!=identity:
                raise ValueError("restart economic journal prefix changed")
        if size < start+len(encoded):
            raise ValueError("original financial rows are not completely present")
        with open_paper_journal_range(path,minimum_offset=start) as reader:
            if reader.read(len(encoded))!=encoded:
                raise ValueError("restart economic journal has different rows at decided offset")
            later=0
            if market is not None:
                for line in reader:
                    row=loads(line)
                    if not isinstance(row,dict) or not row.get("market") or row["market"]==market:
                        raise ValueError("later or unattributable economic journal row after retained account")
                    later+=1
        result[name]={"parent":identity,"start":start,"end":start+len(encoded),
                      "rows_sha256":hashlib.sha256(encoded).hexdigest(),"verified_through":size,"later_rows":later}
    return result


_RESTART_OBSERVATION_FIELDS = frozenset({"current_eligibility_coverage", "engine_status",
    "last_mark_at", "readiness_error", "research_prior_session_reconciliation_required"})


def _restart_economics(mode):
    # Positive proof includes every position (even closed), every fee and cash claim,
    # order/signal state, margin contracts and model/config IDs. The readiness
    # message is recomputed at boot; the actual divergence/pending commit flags
    # still compare and are checked independently. This is a valuation witness,
    # not permission to clear an error or resume trading.
    return {k:v for k,v in mode.items() if k not in _RESTART_OBSERVATION_FIELDS}


def _carried_chart_commit_projection(mode: dict) -> dict:
    """A quote heartbeat cannot invalidate an independent historical price read.

    Use only for publication of a non-executable chart, never as a restart
    or financial-write fence. Every other position field still has to match.
    """
    value = _restart_economics(mode)
    value["positions"] = {key: {field: v for field, v in position.items()
                               if field not in {"last_quote_at", "last_mark_at"}}
                          for key, position in mode["positions"].items()}
    return value


def _same_closed_day_valuation_book(original, latest, *, day, observed):
    """Only for this retrospective chart. Neither live NAV nor today's quote
    is a source for its historical minute prices. Retain all economic fences.
    """
    a, b = map(_carried_chart_commit_projection, (original, latest))
    if a == b:
        return True
    marks = {"last_mark_price","last_complete_net_pnl_twd","total_net_pnl_twd","valuation_stale"}
    sums = {"open_net_liquidation_pnl_twd","stale_position_count","total_equity_twd"}
    if (a.keys()!=b.keys() or any(a[k]!=b[k] for k in a if k!="positions" and k not in sums)
            or a["positions"].keys()!=b["positions"].keys()):
        return False
    changed_mark = False
    for pid, before in a["positions"].items():
        after=b["positions"][pid]
        if before == after:
            continue
        if (not before.get("signed_shares") or before.keys()!=after.keys()
                or any(before[k]!=after[k] for k in before if k not in marks)):
            return False
        for key in ("last_quote_at","last_mark_at"):
            try:
                stamps=[datetime.fromisoformat(m["positions"][pid][key]) for m in (original,latest)]
            except (ValueError,TypeError,KeyError):
                return False
            if (any(x.utcoffset() is None or x.astimezone(repair.TAIPEI).date() <= day for x in stamps)
                    or not stamps[0] <= stamps[1] <= observed):
                return False
        changed_mark = True
    # An unexplained aggregate change alone is not a quote-only transition.
    return changed_mark


def _quiet_restart_financial_witness(live, commit, decision, *, market):
    """Authorize marks only when a restart had no subsequent financial decision.

    An exact, durably acknowledged current book and a verified quiet journal
    suffix prove continuity without requiring a trade just to get a receipt.
    This proof cannot authorize changing the current book or claiming a fill.
    """
    from scripts.audit_tw_day_trade_restart import committed_financial_fence
    from stockagent.live.tw_day_trade_service_sync import SERVICE_SYNC_DURABLE_ACK_CONTRACT

    ack = commit.get("durability_ack") or {}
    if (ack.get("contract") != SERVICE_SYNC_DURABLE_ACK_CONTRACT or not ack.get("commit_id")
            or commit.get("ledger_integrity_ready") is not True):
        raise ValueError("quiet restart needs a durable, reconciled paper acknowledgment")
    expected = {"engine_run_id":commit["engine_run_id"], "state_revision":commit["state_revision"],
                "journals":commit["journal_generations"], "projections":commit["projection_generations"]}
    before = committed_financial_fence(live)
    if any(before[k] != val for k, val in expected.items()):
        raise ValueError("quiet restart acknowledgment no longer identifies the committed book")
    journals = _financial_journal_witness(live, decision, market=market)
    if committed_financial_fence(live) != before:
        raise ValueError("quiet restart financial generation changed during the journal witness")
    return {"witness":"durable_committed_book_and_quiet_economic_journals_v1",
            "next_engine":before["engine_run_id"], "next_revision":before["state_revision"],
            "next_durable_ack_id":ack["commit_id"], "previous_journals":journals}


def _recapture_quiet_witness(live, commit, decision, *, market, original_mode):
    """Fence the actual evidence read, not the potentially slow archive discovery.

    Keep the caller's journal guard alive. The new ACK is admitted only for the
    same engine, identical journals and identical economic after-book. Pending
    decisions and changes *during* the exact witness still fail closed.
    """
    from stockagent.live.tw_day_trade_service_sync import captured_paper_read_guard, captured_paper_object

    with captured_paper_read_guard(live, projection_names=("state.json", "status.json")) as current:
        state = captured_paper_object(live / "state.json")
        if (not current or not state or state.get("simulation_only") is not True
                or state.get("production_order_possible") is not False
                or current["engine_run_id"] != commit["engine_run_id"]
                or current["state_revision"] < commit["state_revision"]
                or current["journal_generations"] != commit["journal_generations"]
                or (current["state_revision"] == commit["state_revision"]
                    and current["durability_ack"] != commit["durability_ack"])
                or _restart_economics(state["modes"][market]) != _restart_economics(original_mode)):
            raise ValueError("quiet restart original economic scope changed while locating prior decision")
        return _quiet_restart_financial_witness(live, current, decision, market=market)


def _prior_financial_mark_anchor(live, market, previous, day, commit, *, current_mode=None):
    """Use an actual, published prior book, never create/backdate a position archive."""
    from stockagent.live import paper_mode_commit as decisions
    from stockagent.live.paper_mode_snapshot import _directory, _read_object, expand_paper_state
    from stockagent.private_json import loads

    start = datetime.combine(previous,time(13,30),repair.TAIPEI)
    end = datetime.combine(day,time(9),repair.TAIPEI)
    found, current_run = [], []
    for path in (live/"financial_commits").glob("*.json"):
        if path.is_symlink() or path.stat().st_size > 64 * 1024:
            raise ValueError("invalid native financial decision archive")
        raw = path.read_bytes()
        item = json.loads(raw)
        if item.get("status")=="published" and item.get("engine_run_id")==commit["engine_run_id"]:
            current_run.append((item["state_revision"],path,item))
        if item.get("market") != market or item.get("status") != "published":
            continue
        at = datetime.fromisoformat(item["published_at"])
        original = datetime.fromisoformat(item["original_decision_at"])
        if not start <= original <= at < end:
            continue
        if (item["contract"] != decisions.CONTRACT or not re.fullmatch("[0-9a-f]{32}",path.stem)
                or item["id"] != path.stem or item["broker_fill_claimed"] is not False
                or not item.get("engine_run_id") or not 0 < item["state_revision"] <= commit["state_revision"]):
            raise ValueError("financial anchor outside admitted native commit")
        found.append((item["state_revision"],path,item,raw))
    if not found:
        raise ValueError("neither an archived prior book nor a qualified native after-book exists")
    newest = max(row[0] for row in found)
    ((_, path, item, raw),) = [row for row in found if row[0] == newest]
    fd = _directory(live)
    try:
        data = loads(_read_object(fd, item["decision"], cache=False))
    finally:
        os.close(fd)
    if (data.get("financial_decision_committed") is not True or data.get("contract") != decisions.CONTRACT
            or data.get("id") != item["id"] or data.get("market") != market or data.get("recorded_at") != item["original_decision_at"]):
        raise ValueError("published financial decision differs from original paper transition")
    mode = expand_paper_state(data["after"],live,use_cache=False)["modes"][market]
    if mode.get("market") != market or mode.get("session_date") != str(previous):
        raise ValueError("decoded financial after-book has a different market/session")
    extra = {}
    if item["engine_run_id"] != commit["engine_run_id"]:
        if current_mode is None or _restart_economics(mode)!=_restart_economics(current_mode):
            raise ValueError("native post-restart economic account differs from the original after-book")
        continuity = {"scope":"valuation_only_not_execution", "previous_engine":item["engine_run_id"],
            "previous_revision":item["state_revision"], "economic_sha256":repair._digest(_restart_economics(mode))}
        if not current_run:
            if item["state_revision"] >= commit["state_revision"]:
                raise ValueError("quiet restart acknowledgment must follow the original financial decision")
            continuity.update(_recapture_quiet_witness(live, commit, data, market=market, original_mode=current_mode))
        else:
            rev,bridge_path,bridge = min(current_run,key=lambda x:x[0])
            if (sum(x[0]==rev for x in current_run)!=1 or not item["state_revision"]<rev<=commit["state_revision"]
                    or bridge["id"]!=bridge_path.stem or not re.fullmatch("[0-9a-f]{32}",bridge_path.stem)
                    or bridge["contract"]!=decisions.CONTRACT or bridge["broker_fill_claimed"] is not False
                    or datetime.fromisoformat(bridge["published_at"]) <= datetime.fromisoformat(item["published_at"])):
                raise ValueError("first native financial head does not follow the retained account decision")
            fd = _directory(live)
            try: bridge_decision=loads(_read_object(fd,bridge["decision"],cache=False))
            finally: os.close(fd)
            if (bridge_decision.get("financial_decision_committed") is not True or bridge_decision["contract"]!=decisions.CONTRACT
                    or bridge_decision["id"]!=bridge["id"] or bridge_decision["market"]!=bridge["market"]
                    or bridge_decision["recorded_at"]!=bridge["original_decision_at"]):
                raise ValueError("native restart decision payload/head differ")
            old_journals = _financial_journal_witness(live,data,market=market)
            new_journals = _financial_journal_witness(live,bridge_decision)
            if any(old_journals[n]["end"]>new_journals[n]["start"] for n in old_journals):
                raise ValueError("restart financial decision offsets do not follow the old decision")
            continuity.update(next_engine=bridge["engine_run_id"], next_original_decision=bridge["id"],
                              next_revision=rev, next_decision_sha256=bridge["decision"]["sha256"],
                              previous_journals=old_journals, next_journals=new_journals)
        extra["native_restart_continuity"] = continuity
    return (path, hashlib.sha256(raw).hexdigest(), {**mode, "positions": list(mode["positions"].values()),
        "simulation_only": True, "production_order_possible": False, "archived_at":item["published_at"]},
        {"financial_decision_id": item["id"], "financial_decision_sha256": item["decision"]["sha256"],**extra})


def prepare_retained_carry_curve(live: Path, market: str, day: date, root: Path, *, publish_chart=False,
                                 issuer_manifest: Path | None = None) -> dict:
    """Stage a marks-only candidate; no orders, fills, book or marker writes."""
    from scripts import rebuild_tw_day_trade_minute_curves as curve
    from stockagent.live import carried_valuation_view as chart
    from stockagent.live.shioaji_schedule import previous_tw_stock_session
    from stockagent.live.tw_day_trade_dashboard import _object, _rows_for_sessions
    from stockagent.live.tw_day_trade_service_sync import captured_paper_read_guard

    observed = datetime.now(repair.TAIPEI)
    day_key = str(day)
    previous = previous_tw_stock_session(datetime.combine(day, time(9), repair.TAIPEI),
                                         parquet_root=repair.ROOT / "data_tw_public")
    immediate_prior = previous
    native_names = ("orders.jsonl", "fills.jsonl", "events.jsonl", "marks.jsonl")
    with captured_paper_read_guard(live, projection_names=("state.json", "status.json"),
                                  journal_names=native_names) as commit:
        state = _object(live / "state.json")
        if (commit is None or state.get("simulation_only") is not True
                or state.get("production_order_possible") is not False):
            raise RuntimeError("retained carry requires a native committed paper snapshot")
        mode = state["modes"][market]
        previous = date.fromisoformat(mode["session_date"])
        chain = _accepted_carry_chain(previous, immediate_prior, market,
            preceding=lambda d: previous_tw_stock_session(datetime.combine(d,time(9),repair.TAIPEI),
                                                            parquet_root=repair.ROOT/"data_tw_public"),
            readback=lambda **q: chart.accepted(live, **q))
        days = [*(str(d) for d in chain), day_key]
        if (mode.get("session_date") != str(previous) or mode.get("ledger_state_divergence")
                or mode.get("entry_retry_pending_commit") or mode.get("research_terminal_pending_commit")):
            raise RuntimeError("retained carry does not have a stable preceding-session account")
        source_path = live / "position_history" / str(previous) / f"{market}.json"
        alternate = {}
        if source_path.is_file():
            archive_sha = repair._sha256(source_path)
            archive = _object(source_path, use_cache=False)
        else:
            source_path, archive_sha, archive, alternate = _prior_financial_mark_anchor(live, market, previous, day, commit,current_mode=mode)
        archived_at = datetime.fromisoformat(archive["archived_at"]).astimezone(repair.TAIPEI)
        book = _open_inventory_economics(mode["positions"].values())
        if alternate and any(mode.get(k) != archive.get(k) for k in (
                "initial_capital_twd","cumulative_realized_net_pnl_twd","cumulative_carry_cost_twd",
                "cumulative_corporate_action_net_twd")):
            raise ValueError("native prior close after-book does not match the committed cash anchor")
        if (not book or archive.get("market") != market or archive.get("session_date") != str(previous)
                or archive.get("simulation_only") is not True or archive.get("production_order_possible") is not False
                or not datetime.combine(previous, time(13, 30), repair.TAIPEI) <= archived_at
                       < datetime.combine(day, time(9), repair.TAIPEI)
                or _open_inventory_economics(archive["positions"]) != book
                or any(float(mode.get(key) or 0) != float(archive.get(key) or 0)
                       for key in ("cumulative_carry_cost_twd", "cumulative_corporate_action_net_twd"))):
            raise RuntimeError("current economics disagree with the retained preceding-session archive")
        if any(str(row.get(field) or "")[:10] > str(previous)
               for key, field in (("corporate_action_ledger", "ex_date"), ("share_replacement_ledger", "effective_date"),
                                  ("carry_cost_ledger", "date"))
               for row in mode.get(key, ())):
            raise RuntimeError("account adjustments require the carried accounting owner")

        activity = {}
        for filename in native_names:
            if not (live / filename).is_file():
                raise RuntimeError(f"cannot verify the absence of activity in {filename}")
            by_day = _rows_for_sessions(live / filename, days, None, recorded_at_fallback=filename == "events.jsonl")
            if filename in chart.ECONOMIC:
                activity[filename] = chart.digest([row for d in days for row in by_day.get(d, ())
                                                   if row.get("market") == market])
            if any(row.get("market") == market for d in days[1:] for row in by_day.get(d, ())):
                raise RuntimeError(f"{filename} already has rows for this session and mode")
            if filename != "marks.jsonl" and any(
                row.get("market") == market and any(
                    (clock := row.get(key)) and datetime.fromisoformat(clock).astimezone(repair.TAIPEI) > archived_at
                    for key in ("fill_at", "effective_at", "recorded_at"))
                for row in by_day.get(str(previous), ())
            ):
                raise RuntimeError(f"{filename} has late prior-session activity after the archive")

    actions, validate_actions, valuation_mode, cash_proof, suspensions = _retained_carry_action_fence(
        mode, previous, day, issuer_manifest=issuer_manifest)
    public_root = repair.ROOT / "data_tw_public"
    suspended_closes, halt_pins = _official_pre_halt_closes(public_root, day, immediate_prior, suspensions)
    required = {str(p["symbol"]): set(days) for p in mode["positions"].values() if p["signed_shares"]}
    store = curve.MinutePriceStore(curve.DEFAULT_LOCAL_MINUTE_ROOTS, curve.DEFAULT_LOCAL_MINUTE_CACHE_ROOTS,
                                   require_receipts=True, finmind_root=repair.ROOT / "data_finmind/complement")
    store.prepare(required)
    from stockagent.live.public_daily_quotes import OfficialDailyQuoteSource

    daily = OfficialDailyQuoteSource(public_root)
    daily_generation = daily.signature()
    missing_today = {symbol for symbol, session in store.missing_pairs(required) if session == day_key} - suspensions.keys()
    no_trade = daily.verified_nontrade(day_key, missing_today)
    oddlot, oddlot_pins = repair._official_twse_oddlot_only_symbols(
        repair.ROOT / "data_tw_public/raw", day, missing_today - no_trade.keys())
    prior_no_board = {}
    for d in chain[1:]:
        absent = {s for s, when in store.missing_pairs(required) if when == str(d)}
        zero = daily.verified_nontrade(str(d), absent)
        odd, pins = repair._official_twse_oddlot_only_symbols(repair.ROOT / "data_tw_public/raw",d,absent-zero.keys())
        prior_no_board[str(d)] = set(zero) | odd
        oddlot_pins.extend(pins)
    rows = curve.value_retained_carry_day(valuation_mode, day=day, preceding_session=immediate_prior,
                                         store=store, reconstructed_at=observed,
                                         prior_sessions=tuple(chain), prior_no_board=prior_no_board,
                                         official_nontrade_symbols=frozenset(no_trade),
                                         official_oddlot_only_symbols=frozenset(oddlot),
                                         official_suspension_closes=suspended_closes,
                                         suspension_last_trade_days={s:date.fromisoformat(p["last_old_share_trade_date"])
                                                                     for s,p in suspensions.items()})
    if cash_proof:
        for row in rows:
            row.update(corporate_action_cash_net_twd=cash_proof["cash_paid_twd"],
                       corporate_action_receivable_twd=cash_proof["receivable_twd"],
                       corporate_action_payable_twd=cash_proof["payable_twd"],
                       cash_entitlement_treatment="valuation_only_not_posted_to_account")
    grid = [datetime.combine(day, time(9, 1), repair.TAIPEI) + timedelta(minutes=i) for i in range(270)]
    if [datetime.fromisoformat(row["minute"]) for row in rows] != grid:
        raise RuntimeError("retained carry candidate does not cover the exact 09:01–13:30 grid")
    coverage = store.coverage(required)
    store.assert_sources_unchanged()
    if (daily.signature() != daily_generation
            or any(repair._sha256(Path(pin["path"])) != pin["sha256"] for pin in (*oddlot_pins, *halt_pins))):
        raise RuntimeError("official nontrade evidence changed during valuation")
    validate_actions()
    if repair._sha256(source_path) != archive_sha:
        raise RuntimeError("prior archive changed while preparing the valuation")
    root.mkdir(mode=0o700, parents=True, exist_ok=False)
    path = root / "marks.jsonl"
    _write_retained_delta(path, rows)
    manifest = root / "retained_carry_minute_curve.json"
    proof = {"status": "retained_carry_candidate_validated_not_applied", "contract": curve.RETAINED_CARRY_MARK,
             "session_date": day_key, "market": market, "constructed_at": observed.isoformat(),
             "archive_sha256": archive_sha, "previous_session": str(previous), "inventory_sha256": repair._digest(book),
             **alternate, **({"signed_cash_valuation":cash_proof} if cash_proof else {}),
             "activity_sessions":days, "prior_regular_board_nontrade":{d:sorted(s) for d,s in prior_no_board.items()},
             "commit_published_at": commit["published_at"], "source_generation": commit["journal_generations"],
             "action_source_generations": actions, "coverage": coverage, "positions": len(book),
             "official_nontrade_evidence": no_trade,
             **({"official_suspension_evidence":suspensions, "pre_halt_closes_twd":suspended_closes,
                 "pre_halt_daily_source_pins":halt_pins} if suspensions else {}),
             "official_oddlot_only_symbols": sorted(oddlot), "official_oddlot_source_pins": oddlot_pins,
             "minute_points": len(rows), "stale_minutes": sum(row["valuation_stale"] for row in rows),
             "marks_sha256": repair._sha256(path), "journal_modified": False, "orders": 0, "fills": 0,
             "simulation_only": True, "production_order_possible": False,
             "execution_evidence_complete": False, "candidate_manifest": str(manifest)}
    atomic_write_json(manifest, proof, durable=True)
    if issuer_manifest is not None:
        # Discovery only. Next use rechecks the issuer bytes, dates, official
        # exchange records and every intervening session, never the cache alone.
        pointer_root=repair.ROOT/"artifacts/operations/tw_day_trade_minute_curves/issuer_proofs"
        for symbol,item in suspensions.items():
            key=item["exchange_detail_sha256"]
            if not re.fullmatch(r"[a-f0-9]{64}",key):
                raise ValueError("invalid original exchange detail digest")
            atomic_write_json(pointer_root/(key+".json"),{"symbol":symbol,"exchange_detail_sha256":key,
                "issuer_manifest":item["issuer_manifest"],"issuer_manifest_sha256":item["issuer_manifest_sha256"]},durable=True)
    if publish_chart:
        # Quotes can take longer than one engine heartbeat to validate. Confirm
        # the held book, not the incidental heartbeat version, is still the same.
        with captured_paper_read_guard(live,projection_names=("state.json","status.json"),
                                      journal_names=native_names) as latest:
            latest_state=_object(live/"state.json")
            if (not latest or latest["engine_run_id"]!=commit["engine_run_id"]
                    or not _same_closed_day_valuation_book(mode, latest_state["modes"][market],
                                                            day=day,observed=datetime.now(repair.TAIPEI))):
                raise RuntimeError("economic account changed during retained valuation; retry with its new native book")
            validate_actions()
            if any(repair._sha256(Path(pin["path"])) != pin["sha256"] for pin in halt_pins):
                raise RuntimeError("pre-halt daily price proof changed before chart publication")
        proof["chart_view_sha256"] = chart.publish(live, proof, rows, activity)
        proof["chart_view_published"] = True
        # The candidate proof remains immutable and the published chart is
        # not an account/ledger promotion; its separate readback is auditable.
        atomic_write_json(root / "chart-publication.json", proof, durable=True)
    return proof


def _write_retained_delta(path: Path, rows: list[dict]) -> None:
    from stockagent.live.tw_day_trade_simulation import ledger_lines_bytes

    atomic_write_bytes(path, ledger_lines_bytes(rows), durable=True, mode=0o600)


def _pin_retained_curve(path: Path, live: Path, *, day: date, manifest: dict) -> dict:
    digest = repair._sha256(path)
    if (manifest.get("contract") != RETAINED_CURVE_CONTRACT or manifest.get("session_date") != str(day)
            or manifest.get("live_dir") != str(live) or manifest.get("simulation_only") is not True
            or manifest.get("production_order_possible") is not False
            or manifest.get("status") != "candidate_validated_not_applied"):
        raise RuntimeError("invalid scoped retained valuation candidate")
    from stockagent.live.tw_day_trade_simulation import ledger_lines_bytes
    import hashlib

    rows, proof, check_sources = _retained_curve_inputs(live, manifest["market"], day,
                                                           reconstructed_at=manifest["created_at"])
    mark_path = path.parent / "marks.jsonl"
    if (not rows or proof != manifest["proof"] or mark_path.is_symlink()
            or repair._sha256(mark_path) != manifest["marks_sha256"]
            or hashlib.sha256(ledger_lines_bytes(rows)).hexdigest() != manifest["marks_sha256"]
            or repair._sha256(path) != digest):
        raise RuntimeError("retained valuation changed during independent reconstruction")
    return {"kind": "retained_valuation", "manifest": manifest, "manifest_path": str(path),
            "manifest_sha256": digest, "candidate": path.parent, "expected_hashes": {"marks.jsonl": manifest["marks_sha256"]},
            "minute_source_coverage": proof["recovered_grid"], "fill_accounting": proof["retained_execution"],
            "source_revalidate": check_sources}


def _stage_retained_finmind_minutes(session: date, scope: Path) -> dict:
    """Use the original downloader's same-day receipt, never a new login/query."""
    from scripts import prepare_finmind_tw_day_trade_repair_source as source
    from stockagent.data_sync import workspace_volume

    finmind = source.ROOT / "data_finmind/complement"
    receipt = finmind / "receipts/TaiwanStockKBar/all" / f"{session}.json"
    if not receipt.is_file():
        return {"status": "waiting_canonical_finmind_receipt"}
    workspace = workspace_volume.configuration()
    workspace_volume.admit(required_bytes=128 * 1024**2, c=workspace)
    build = Path(workspace["mount_point"]) / "build"
    build.mkdir(mode=0o700, exist_ok=True)
    target = Path(tempfile.mkdtemp(dir=build, prefix=f"tw-paper-minutes-{session}-")) / "source"
    proof = source.build(day=str(session), finmind_root=finmind, public_root=source.ROOT / "data_tw_public",
        inventory_root=scope, output_root=target, inventory_missing_only=True, certify_board_lot_coverage=True)
    return {"status": proof["status"], "root": str(target), "summary": proof["summary"],
            "public_export_authorized": False}


def _refresh_official_oddlot_evidence(session: date, receipt_root: Path) -> dict:
    """Ask the native public downloader for only the two missing dated reports."""
    from downloader.download_tw_public_data import TWSE_ODDLOT_PROOF_SPECS

    if latest_postclose_recovery_session(datetime.now(repair.TAIPEI)) != session:
        raise RuntimeError("official odd-lot evidence acquisition yielded to the stock session")
    root = repair.ROOT / "data_tw_public"
    names = [name for name in TWSE_ODDLOT_PROOF_SPECS if not (root / "raw" / name / f"{session}.json").is_file()]
    if not names:
        return {"status": "already_available"}
    proc = subprocess.run([sys.executable, "-m", "downloader.download_tw_public_data",
        "--mode", "repair", "--datasets", *names, "--start-date", str(session), "--end-date", str(session),
        "--output-dir", str(root), "--run-metadata-dir", str(receipt_root), "--require-taiex-session-calendar",
        "--date-workers", "1", "--workers", "1", "--timeout", "10", "--retries", "1"],
        cwd=repair.ROOT, capture_output=True, text=True, timeout=60, check=False)
    available = all((root / "raw" / name / f"{session}.json").is_file() for name in names)
    return {"status": "raw_reports_available" if proc.returncode == 0 and available else "waiting_official_reports",
            "native_receipt": str(receipt_root), "exit_code": proc.returncode}


def _stage_finmind_price_limits(session: date, inventory: Path, symbols: frozenset[str]) -> dict:
    """Register one deterministic native request and only consume verified dated reads."""
    from downloader.provider_priority import CONTRACT, register
    from scripts import prepare_finmind_tw_day_trade_price_limits as source
    from stockagent.data_sync import workspace_volume

    observed = datetime.now(repair.TAIPEI)
    if latest_postclose_recovery_session(observed) != session:
        raise RuntimeError("price-limit request yielded to the stock session")
    finmind = source.ROOT / "data_finmind/complement"
    created = datetime.combine(session, time(14, 31), tzinfo=repair.TAIPEI).astimezone(UTC)
    status = register(finmind, {
        "contract": CONTRACT, "provider": "finmind", "reason": "paper_postclose_recovery_missing_price_limits",
        "created_at_utc": created.isoformat(), "expires_at_utc": (created + timedelta(days=5)).isoformat(),
        "items": [{"dataset": "TaiwanStockPriceLimit", "data_id": symbol, "partition": "history"}
                  for symbol in sorted(symbols)],
    }, now=observed.astimezone(UTC))
    result = {"status": "waiting_native_price_limits", "request_id": status["request_id"],
              "scoped_symbols": sorted(symbols), "items": [{"key": item["key"], "state": item["state"]}
                                                           for item in status["items"]]}
    if len(status["items"]) != len(symbols) or any(item["state"] != "complete" for item in status["items"]):
        return result
    workspace = workspace_volume.configuration()
    workspace_volume.admit(required_bytes=128 * 1024**2, c=workspace)
    build = Path(workspace["mount_point"]) / "build"
    build.mkdir(mode=0o700, exist_ok=True)
    target = Path(tempfile.mkdtemp(dir=build, prefix=f"tw-paper-price-limits-{session}-")) / "source"
    try:
        proof = source.build(day=str(session), finmind_root=finmind, baseline=source.ROOT / "artifacts/live/tw_price_limits" / f"{session}.parquet",
            inventory=inventory, request_id=status["request_id"], output_root=target, scoped_symbols=sorted(symbols))
    except (OSError, ValueError, RuntimeError, KeyError) as exc:
        return {**result, "status": "canonical_price_limit_projection_not_verified", "reason": str(exc)}
    return {**result, "status": "source_verified_not_ledger_applied", "root": proof["root"], "summary": proof["summary"]}


def prepare_batch(session: date, root: Path, markets_dir: Path, live_dir: Path,
                  expected_markets: set[str], *, now: datetime | None = None,
                  target_markets: set[str] | None = None, retained_finmind_fallback: bool = False,
                  scheduled_recovery: bool = False, repair_retained_curves: bool = False,
                  valuation_only: bool = False,
                  retry_replays: dict[str, tuple[Path, str]] | None = None) -> dict:
    local = (now or datetime.now(repair.TAIPEI)).astimezone(repair.TAIPEI)
    if scheduled_recovery:
        if latest_postclose_recovery_session(local) != session:
            raise ValueError("scheduled preparation requires the latest completed session outside live priority")
    elif session != local.date() or local.time() < time(13, 35):
        raise ValueError("batch preparation is for the requested completed local session after 13:35")
    selected = set(enabled_day_trade_markets(markets_dir))
    if selected != expected_markets:
        raise ValueError("current enabled modes differ from the pinned opening scope")
    if target_markets is not None and (not target_markets or not target_markets <= selected):
        raise ValueError("endpoint recovery scope does not match the audited mode roster")
    if root.exists():
        raise FileExistsError("use a new operations directory; keep previous candidate evidence")
    root.mkdir(parents=True, mode=0o700)
    report = {"session_date": str(session), "observed_at": local.isoformat(),
              "simulation_only": True, "broker_orders": 0, "ledger_modified": False, "modes": {}}
    # Never stop all repair work because one mode lacks a source. Each candidate
    # is independently verified by the same financial and minute-coverage oracle.
    checked_official_oddlot = False
    for market in sorted(selected):
        row = report["modes"][market] = {}
        try:
            if target_markets is not None and market not in target_markets:
                row["status"] = "not_missing_endpoints"
                continue
            if repair._has_live_fill(live_dir, market, str(session)):
                row["status"] = "existing_fills_preserved_curve_owner_only"
                try:
                    if repair_retained_curves:
                        retry = (retry_replays or {}).get(market) if scheduled_recovery else None
                        if retry and retry[0].name == "retained_minute_curve.json":
                            path, expected = retry
                            try:
                                manifest = repair._object(path)
                                pin = _pin_retained_curve(path, live_dir.resolve(strict=True), day=session, manifest=manifest)
                                if pin["manifest_sha256"] != expected or manifest["market"] != market:
                                    raise ValueError("retained retry market or digest changed")
                                pin["source_revalidate"]()
                                row.update(manifest["proof"])
                                row.update(status="retained_curve_candidate_validated_not_applied", candidate_manifest=str(path),
                                           reused_verified_candidate=True)
                                continue
                            except (KeyError, OSError, RuntimeError, TypeError, ValueError, StopIteration) as exc:
                                row["previous_candidate_invalidated"] = type(exc).__name__
                        row.update(prepare_retained_curve(live_dir, market, session, root / market / "valuation"))
                    else:
                        row["retained_execution"] = retained_account_proof(live_dir, market, session)
                except (KeyError, RuntimeError, ValueError, OSError) as exc:
                    row["retained_execution_unverified_reason"] = str(exc)
                continue
            if valuation_only:
                row["status"] = "waiting_verified_no_fill_account_valuation"
                def stage_curve():
                    return _stage_carry_with_prerequisite(live_dir, market, session, root / market,
                                                          scheduled=scheduled_recovery, row=row)
                try:
                    row.update(stage_curve())
                except SubscriptionElectionPending as exc:
                    row.update(status="waiting_subscription_election_evidence", reason=str(exc))
                except (KeyError, RuntimeError, ValueError, OSError) as exc:
                    row["reason"] = str(exc)
                    if scheduled_recovery:
                        request = _queue_carry_minute_evidence(exc, session=session, observed=datetime.now(repair.TAIPEI))
                        if request is not None:
                            row["native_minute_request"] = request
                    if (scheduled_recovery and not checked_official_oddlot and "prerequisite_day" not in row
                            and row["reason"].startswith("carry valuation minute evidence missing:")):
                        checked_official_oddlot = True
                        row["official_oddlot_refresh"] = _refresh_official_oddlot_evidence(session,root/"official_oddlot")
                        if row["official_oddlot_refresh"]["status"] == "raw_reports_available":
                            try:
                                row.update(stage_curve())
                                row.pop("reason",None)
                            except (KeyError,RuntimeError,ValueError,OSError) as retry_error:
                                row["reason"] = str(retry_error)
                continue
            # A downstream capacity/flatness failure is not a missing price.
            # Keep the original completed candidate and clocks. Validate it
            # against TODAY'S inputs as strictly as a new application. Other
            # modes, incomplete inputs and valuation-only work stay independent.
            if (scheduled_recovery and retry_replays and market in retry_replays
                    and retry_replays[market][0].name == "ledger_repair_manifest.json"):
                prior_path, digest = retry_replays[market]
                from scripts.prepare_tw_day_trade_scoped_repair_batch import _read_committed_state, pin_strict_candidate
                try:
                    pin = pin_strict_candidate(prior_path, live_dir.resolve(strict=True), markets_dir, day=session)
                    if pin["manifest_sha256"] != digest or pin["manifest"]["market"] != market:
                        raise ValueError("retry manifest no longer matches validated market or digest")
                    current = _read_committed_state(live_dir)["modes"][market]
                    if repair._anchor(current) != pin["manifest"]["anchor"]:
                        raise ValueError("retry candidate no longer matches this market's financial anchor")
                    row.update(status="candidate_validated_not_applied", candidate_manifest=str(prior_path),
                               minute_curves=pin["manifest"]["minute_curves"], reused_verified_candidate=True)
                    continue
                except (KeyError, OSError, RuntimeError, TypeError, ValueError, StopIteration) as exc:
                    row["previous_candidate_invalidated"] = type(exc).__name__
            existing = repair._object(live_dir / "state.json")["modes"][market]
            scope = root / market
            args = SimpleNamespace(
                market=market, markets_dir=markets_dir, live_dir=live_dir, session_date=str(session),
                operation_root=scope / "replay" if retained_finmind_fallback else scope,
                published_revisions=True, signal_summary=[],
                repair_current_session=existing.get("session_date") == str(session),
                scheduled_completed_session_recovery=scheduled_recovery,
            )
            source = repair.plan_published_revisions(args)
            if source["unverified_official_open_symbols"] and scheduled_recovery and not checked_official_oddlot:
                checked_official_oddlot = True
                row["official_oddlot_refresh"] = _refresh_official_oddlot_evidence(session, root / "official_oddlot")
                if row["official_oddlot_refresh"]["status"] == "raw_reports_available":
                    source = repair.plan_published_revisions(args)
            row["source"] = source
            if source["unverified_official_open_symbols"]:
                row["status"] = "waiting_canonical_download"
                continue
            if source["missing_minute_symbols"]:
                if not retained_finmind_fallback:
                    row["status"] = "waiting_canonical_download"
                    continue
                try:
                    retained = _stage_retained_finmind_minutes(session, scope)
                except (OSError, ValueError, RuntimeError, KeyError) as exc:
                    retained = {"status": "canonical_finmind_source_not_verified",
                                "error_type": type(exc).__name__, "reason": str(exc)}
                row["retained_finmind"] = retained
                if retained["status"] != "source_verified_not_ledger_applied":
                    row["status"] = "waiting_canonical_download"
                    continue
                # The projection is scoped to symbols absent in the canonical
                # primary inventory. Keep that inventory immutable so the
                # separate replay verifier can open the same source readset.
                args.finmind_replay_source_root = [Path(retained["root"])]
            try:
                result = repair.prepare(args)
            except repair.MissingReplayPriceLimits as exc:
                # The same native-owner fallback is available to an explicitly
                # source-enabled manual run.  The source helper retains its
                # own latest-session and live-priority gates in either case.
                if not (scheduled_recovery or retained_finmind_fallback):
                    raise
                row["price_limits"] = evidence = _stage_finmind_price_limits(
                    session, args.operation_root / "source_inventory.json", exc.symbols)
                if (evidence["status"] != "source_verified_not_ledger_applied"
                        or not exc.symbols <= set(evidence["summary"]["finite_bound_symbols"])):
                    row.update(status="waiting_canonical_download", reason=str(exc))
                    continue
                args.price_limit_dir = args.finmind_price_limit_source_root = Path(evidence["root"])
                result = repair.prepare(args)
            row.update(status=result["status"], minute_curves=result["minute_curves"],
                       candidate_manifest=str(args.operation_root / "ledger_repair_manifest.json"))
        except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as exc:
            row.update(status="blocked_or_unverified", error_type=type(exc).__name__, reason=str(exc))
        finally:
            atomic_write_json(root / "batch_receipt.json", report, durable=True)
    return report


def _financial_plan(live: Path) -> tuple[dict, dict]:
    from scripts.audit_tw_day_trade_restart import committed_financial_fence
    from scripts import reload_tw_day_trade_services_if_flat as reload

    if live != reload.STATE_PATH.parent.resolve():
        raise RuntimeError("application is limited to the canonical paper service")
    sync, bot, ack = reload.read_fresh_ack_pair(timeout_seconds=8.)
    state = reload.read_object(live / "state.json")
    fence = committed_financial_fence(live)
    if (ack.get("matched") is not True or state.get("state_revision") != sync.get("state_revision")
            or fence["state_revision"] != sync.get("state_revision")
            or state.get("engine_run_id") != fence["engine_run_id"]
            or fence["engine_run_id"] != sync.get("engine_run_id")):
        raise RuntimeError("paper service is not at an exactly acknowledged financial boundary")
    plan = reload.reload_plan(state, bot, sync, now=datetime.now(repair.TAIPEI), engine_only=True,
                              events_path=live / "events.jsonl")
    return state, plan


def _preservable_projection(state: dict) -> str:
    return repair._digest({k: state.get(k) for k in ("modes", "enabled_markets", "benchmarks",
        "minute_liquidity", "configuration_errors", "production_order_possible")})


def latest_postclose_recovery_session(observed: datetime) -> date | None:
    """Keep a completed session eligible until the next stock live-priority window."""
    from stockagent.live.shioaji_schedule import completed_tw_stock_recovery_session

    return completed_tw_stock_recovery_session(observed, parquet_root=repair.ROOT / "data_tw_public")


def _check_application_clock(day: date, *, automatic_postclose: bool = False) -> None:
    if latest_postclose_recovery_session(datetime.now(repair.TAIPEI)) != day:
        raise RuntimeError("repair requires the latest completed stock session outside live priority")


def _repair_capacity_key(day: date, live: Path, verified: dict) -> str:
    return repair._digest({"contract": "completed_paper_session_repair_capacity_v1", "date": str(day),
        "owner": str(live), "validated_candidates": {market: row["manifest_sha256"]
            for market, row in verified.items()}})


def _read_native_after_apply(live: Path, target_modes: dict, prior_plan: dict) -> dict:
    from scripts.audit_tw_day_trade_restart import committed_financial_fence
    from scripts import reload_tw_day_trade_services_if_flat as reload

    deadline = monotonic_clock.monotonic() + 75
    while True:
        try:
            sync, bot, ack = reload.read_fresh_ack_pair(timeout_seconds=1.)
            state = reload.read_object(live / "state.json")
            fence = committed_financial_fence(live)
            if (ack.get("matched") is True and bot.get("run_id") == prior_plan["previous_discord_run_id"]
                    and fence["state_revision"] == sync["state_revision"] == state["state_revision"]
                    and fence["engine_run_id"] == sync["engine_run_id"] == state["engine_run_id"]
                    and fence["engine_run_id"] != prior_plan["engine_run_id"]
                    and set(state["modes"]) == set(target_modes)
                    and all(bot["mode_signal_ids"].get(m) == state["modes"][m].get("signal_id")
                            for m in target_modes)
                    and {m: repair._outcome(v) for m, v in state["modes"].items()} == target_modes):
                return {"engine_run_id": fence["engine_run_id"], "state_revision": fence["state_revision"],
                        "native_financial_and_discord_ack_verified": True}
        except (OSError, ValueError, KeyError, RuntimeError):
            pass
        if monotonic_clock.monotonic() >= deadline:
            raise RuntimeError("new native owner has no exact paper and Discord ACK yet")
        monotonic_clock.sleep(.25)


def recovery_source_generation(day: date) -> str:
    """Reconsider immediately on publication, without reprocessing unchanged inputs."""
    root = repair.ROOT
    paths = [Path(__file__), Path(repair.__file__), root / "scripts/rebuild_tw_day_trade_minute_curves.py",
             root / "stockagent/live/carried_valuation_view.py",
             root / "data_tw_public/execution_actions/tw_share_replacement_reference.summary.json",
             root / "data_tw_public/execution_actions/tw_corporate_action_reference.summary.json",
             root / "scripts/prepare_finmind_tw_day_trade_repair_source.py",
             root / "scripts/replay_tw_day_trade_interrupted_session.py",
             root / "scripts/prepare_finmind_tw_day_trade_tick_repair_source.py",
             root / "scripts/rebuild_tw_day_trade_open_price_replay.py",
             root / "scripts/settle_tw_day_trade_official_close.py",
             root / "stockagent/live/tw_day_trade_simulation.py",
             root / "data_tw_public/twse_taiex_ohlc.summary.json",
             root / "data_tw_minute/shioaji_1m/download_summary.json",
             root / "data_tw_minute/shioaji_1m/symbols",
             root / "artifacts/live/tw_price_limits" / f"{day}.parquet"]
    paths.extend(root / "data_finmind/complement/receipts" / name / "all" / f"{day}.json"
                 for name in ("TaiwanStockKBar", "TaiwanStockPriceTick"))
    paths.extend(root / "data_tw_public/raw" / name / f"{day}.json" for name in (
        "twse_daily_ohlcv", "tpex_daily_ohlcv", "twse_intraday_oddlot", "twse_after_hours_oddlot",
        "twse_day_trade_eligibility", "tpex_day_trade_eligibility"))
    identities = []
    for path in paths:
        try:
            info = path.stat()
            identities.append((str(path), info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns))
        except FileNotFoundError:
            identities.append((str(path), None))
    return repair._digest(identities)


def recovery_financial_generation(live: Path, day: date) -> str:
    """Reconsider on monetary evidence or opening audit, not valuation heartbeat."""
    # The settled/order/signal journals are the financial history. Minute
    # marks and service_sync/status heartbeat timestamps are deliberately not
    # included; the separately measured minute census sets the target scope.
    paths = [live / name for name in ("signals.jsonl", "orders.jsonl", "fills.jsonl", "events.jsonl")]
    paths.append(live / "opening_audits" / str(day) / "latest.json")
    members = []
    for path in paths:
        try:
            info = path.stat()
            members.append((path.relative_to(live).as_posix(), info.st_dev, info.st_ino,
                            info.st_size, info.st_mtime_ns, info.st_ctime_ns))
        except FileNotFoundError:
            members.append((path.relative_to(live).as_posix(), None))
    return repair._digest(members)


def _matching_recovery_evidence(prior, source_generation, financial_generation, markets, valuation_only):
    return (prior.get("source_generation") == source_generation
            and prior.get("financial_generation") == financial_generation
            and prior.get("valuation_only") is valuation_only
            and prior.get("target_markets") == sorted(markets))


def _blocked_retry_replays(prior: dict, session_root: Path, markets: set[str], *,
                           valuation_only: bool = False) -> dict[str, tuple[Path, str]]:
    """Find previously pinned mode candidates; this never grants permission to publish."""
    if (prior.get("status") not in {"postclose_recovery_deferred", "waiting_opening_scope", "waiting_paper_service_control"}
            or prior.get("valuation_only") is not valuation_only
            or prior.get("simulation_only") is not True or prior.get("production_order_possible") is not False
            or prior.get("session_date") != session_root.name):
        return {}
    try:
        root = session_root.resolve(strict=True)
        attempt = Path(prior["attempt"])
        if attempt.resolve(strict=True) != attempt or attempt.parent != root or not re.fullmatch(r"attempt-[\w-]+", attempt.name):
            return {}
        prep, app = attempt / "candidate/batch_receipt.json", attempt / "application.json"
        if (any(p.resolve(strict=True) != p for p in (prep, app)) or str(app) != prior["application_receipt"]
                or str(prep) != prior["candidate_receipt"]):
            return {}
        raw = prep.read_bytes()
        if hashlib.sha256(raw).hexdigest() != prior.get("candidate_receipt_sha256"):
            return {}
        batch, result = json.loads(raw), repair._object(app)
        if (result.get("status") != "blocked_not_applied" or result.get("live_ledger_replaced") is not False
                or result.get("production_order_possible") is not False or batch.get("ledger_modified") is not False
                or any(v.get("simulation_only") is not True or type(v.get("broker_orders")) is not int or v["broker_orders"] != 0
                       or v.get("session_date") != root.name for v in (batch, result))):
            return {}
        paths = {}
        for market in sorted(markets):
            mode = batch["modes"].get(market, {})
            verified = result["verified"].get(market, {})
            digest = verified.get("manifest_sha256")
            if (mode.get("status") == "retained_curve_candidate_validated_not_applied"
                    and verified.get("kind") == "retained_valuation"):
                tail = ("valuation", "retained_minute_curve.json")
            elif (not valuation_only and mode.get("status") == "candidate_validated_not_applied"
                  and not verified.get("kind")):
                tail = ("replay", "ledger_repair_manifest.json")
            else:
                continue
            if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
                continue
            # A repeated retry may point to the first attempt, not the latest.
            try:
                p = Path(mode["candidate_manifest"])
                parts = p.relative_to(root).parts
                if (len(parts) == 5 and re.fullmatch(r"attempt-[\w-]+", parts[0])
                        and parts[1:] == ("candidate", market, *tail)
                        and p.resolve(strict=True) == p and repair._sha256(p) == digest):
                    paths[market] = (p, digest)
            except (FileNotFoundError, KeyError, OSError, TypeError, ValueError, RuntimeError):
                continue  # One retired candidate must not prevent other markets from proceeding.
        return paths
    except (AttributeError, KeyError, OSError, TypeError, ValueError, RuntimeError):
        return {}


def _retry_time(prior):
    value = prior.get("next_attempt_at")
    try:
        stamp = datetime.fromisoformat(value) if isinstance(value, str) else None
        return stamp if stamp is not None and stamp.utcoffset() is not None else None
    except (OverflowError, ValueError):
        return None


def apply_verified_batch(session: date, result_file: Path, *, manifests: list[Path],
                         live: Path, markets_dir: Path, expected_markets: set[str],
                         automatic_postclose: bool = False) -> dict:
    """Exchange a verified private successor; retain the original in a distinct directory."""
    from scripts.audit_tw_day_trade_restart import committed_financial_fence
    from scripts.prepare_tw_day_trade_scoped_repair_batch import (
        CHECK_INTERVAL, JOURNALS, _check_account_anchors, _inventory, _read_committed_state, _sealed_offset, compose,
        pin_strict_candidate,
    )
    from scripts.add_tw_day_trade_paper_account import _sync_tree
    from scripts import reload_tw_day_trade_services_if_flat as reload
    from scripts.promote_tw_day_trade_replay import _acquire_engine_lock, _exchange_directories
    from stockagent.data_sync.cache_capacity import _admit_backing_volume, _control_directory, load_capacity_policy
    from stockagent.data_sync.completed_forward_capacity import reserve_capacity
    from stockagent.live.day_trade_maintenance import control_lease
    from stockagent.live.tw_day_trade_simulation import minute_curve_write_lock

    if result_file.exists() or not manifests:
        raise ValueError("a new receipt and nonempty independent candidate set are required")
    _check_application_clock(session, automatic_postclose=automatic_postclose)
    live = live.resolve(strict=True)
    receipt = {"status": "validating_not_applied", "session_date": str(session), "simulation_only": True,
               "production_order_possible": False, "broker_orders": 0, "live_ledger_replaced": False,
               "verified": {}, "rejected": {}}

    def record(**values):
        receipt.update(values, recorded_at=datetime.now(repair.TAIPEI).isoformat())
        atomic_write_json(result_file, receipt, durable=True)

    record()
    try:
        if live != reload.STATE_PATH.parent.resolve() or set(enabled_day_trade_markets(markets_dir)) != expected_markets:
            raise RuntimeError("live paper deployment roster differs from the requested audit")
        items = []
        for path in manifests:
            try:
                path = path.resolve(strict=True)
                manifest = repair._object(path)
                valuation_only = manifest.get("contract") == RETAINED_CURVE_CONTRACT
                item = (_pin_retained_curve(path, live, day=session, manifest=manifest) if valuation_only
                        else pin_strict_candidate(path, live, markets_dir, day=session))
                market = item["manifest"]["market"]
                if market not in expected_markets or market in receipt["verified"]:
                    raise RuntimeError("unexpected or duplicate requested paper market")
                if not valuation_only and repair._has_live_fill(live, market, str(session)):
                    raise RuntimeError("account already has a recorded fill; original execution retained")
                items.append(item)
                receipt["verified"][market] = {k: item[k] for k in
                    ("manifest_sha256", "minute_source_coverage", "fill_accounting")}
                if valuation_only:
                    receipt["verified"][market]["kind"] = "retained_valuation"
            except (OSError, ValueError, RuntimeError, KeyError, StopIteration) as exc:
                receipt["rejected"][str(path)] = {"type": type(exc).__name__, "reason": str(exc)}
            record()
        if not items:
            record(status="no_verified_replays_not_applied")
            return receipt
        if automatic_postclose:
            # Avoid copying the entire before-image when another operation
            # already owns the cutover. The final control lease and generation
            # fences still decide whether an eventual exchange is safe.
            with control_lease() as admission:
                if admission["acquired"] is not True:
                    raise RuntimeError("paper service control busy; no successor was allocated")
        before, plan = _financial_plan(live)
        _check_account_anchors(before, items)
        before_projection = _preservable_projection(before)
        original_inventory = _inventory(live)
        policy = load_capacity_policy()
        controls = _control_directory(f"filesystem-{live.stat().st_dev}")
        if controls.stat().st_dev != live.stat().st_dev:
            raise RuntimeError("paper ledger capacity control is on a different filesystem")
        block = os.statvfs(live).f_frsize
        growth = 1024**3 + sum(
            ((size - (_sealed_offset(live / name, size) if name in JOURNALS else 0) + 2 * block - 1)
                // block) * block for name, (_, _, size, _, _) in original_inventory.items())
        # Raw append and worst-case compressed chunks, metadata, and temp state.
        growth += 3 * sum((item["candidate"] / name).stat().st_size + 2 * block
                          for item in items for name in item["expected_hashes"] if name in JOURNALS)
        _check_application_clock(session, automatic_postclose=automatic_postclose)
        with reserve_capacity(controls, key=_repair_capacity_key(session, live, receipt["verified"]), maximum_growth_bytes=growth,
                              capacity_bytes=2**63 - 1, minimum_free_bytes=policy["minimum_free_bytes"]) as lease:
            reserve = policy["minimum_free_bytes"] + lease["other_reserved_growth_bytes"] + lease["control_bytes"]
            _admit_backing_volume(live, growth + reserve)
            successor = Path(tempfile.mkdtemp(prefix=live.name + ".verified-repair-", dir=live.parent))
            written, checkpoint = 0, CHECK_INTERVAL

            def capacity_check(count):
                nonlocal written, checkpoint
                written += count
                if written > growth:
                    raise RuntimeError("paper successor exceeded admitted capacity")
                if written >= checkpoint:
                    _check_application_clock(session, automatic_postclose=automatic_postclose)
                    _admit_backing_volume(live, growth - written + reserve)
                    checkpoint = written + CHECK_INTERVAL
                    record(bytes_copied=written)

            record(status="composing_private_successor", successor=str(successor), reserved_growth_bytes=growth)
            composed = compose(live, successor, items, capacity_check)
            if composed["source_inventory"] != original_inventory:
                raise RuntimeError("live generation advanced before composition")
            candidate_state = _read_committed_state(successor)
            committed_financial_fence(successor)
            expected_modes = {m: repair._outcome(v) for m, v in candidate_state["modes"].items()}
            def check_prepared_sources():
                for item in items:
                    if repair._sha256(Path(item["manifest_path"])) != item["manifest_sha256"]:
                        raise RuntimeError("candidate manifest changed after composition")
                    if item.get("kind") == "retained_valuation":
                        item["source_revalidate"]()
                    else:
                        repair._assert_source_pins(item["manifest"]["source_pins"])

            check_prepared_sources()
            atomic_write_json(successor / "scoped_repair_batch_candidate_receipt.json", composed, durable=True)
            _sync_tree(successor)
            record(status="candidate_built_not_promoted", bytes_copied=written)
            with control_lease(owner=f"completed-session-repair:{session}", timeout_seconds=15.):
                _check_application_clock(session, automatic_postclose=automatic_postclose)
                check_prepared_sources()
                current, current_plan = _financial_plan(live)
                if (_preservable_projection(current) != before_projection or _inventory(live) != original_inventory
                        or current_plan["engine_run_id"] != plan["engine_run_id"]
                        or current_plan["previous_discord_run_id"] != plan["previous_discord_run_id"]):
                    raise RuntimeError("paper service advanced before the verified exchange")
                identities = {"before_directory_inode": live.stat().st_ino,
                              "successor_directory_inode": successor.stat().st_ino}
                record(status="exchange_intent_not_applied", **identities)
                stopped = exchanged = False
                try:
                    subprocess.run(["systemctl", "stop", repair.SERVICE], check=True, timeout=30.)
                    stopped = True
                    with ExitStack() as locks:
                        for root in (live, successor):
                            locks.enter_context(_acquire_engine_lock(root))
                            locks.enter_context(minute_curve_write_lock(root))
                        _check_application_clock(session, automatic_postclose=automatic_postclose)
                        if (reload.owner(repair.SERVICE).get("ActiveState") != "inactive"
                                or _inventory(live) != original_inventory
                                or _preservable_projection(_read_committed_state(live)) != before_projection):
                            raise RuntimeError("stopped ledger does not match verified source")
                        committed_financial_fence(live)
                        descriptor = os.open(live.parent, os.O_RDONLY | os.O_DIRECTORY)
                        try:
                            _exchange_directories(live, successor)
                            exchanged = True
                            os.fsync(descriptor)
                            committed_financial_fence(live)
                            if (_inventory(successor) != original_inventory
                                    or _preservable_projection(_read_committed_state(live))
                                    != _preservable_projection(candidate_state)):
                                raise RuntimeError("atomic exchange did not retain both verified ledgers")
                        except BaseException:
                            if exchanged:
                                _exchange_directories(live, successor)
                                exchanged = False
                                os.fsync(descriptor)
                            raise
                        finally:
                            os.close(descriptor)
                finally:
                    try:
                        if exchanged:
                            record(status="applied_native_readback_pending", live_ledger_replaced=True,
                                   rollback_directory=str(successor), original_executions_preserved=True)
                    finally:
                        if stopped:
                            subprocess.run(["systemctl", "start", repair.SERVICE], check=True, timeout=75.)
                record(status="applied_native_readback_verified",
                       **_read_native_after_apply(live, expected_modes, plan))
    except Exception as exc:
        record(status=("applied_native_readback_pending" if receipt["live_ledger_replaced"] else "blocked_not_applied"),
               reason=str(exc), error_type=type(exc).__name__)
        raise
    return receipt


def recovery_opening_scope_confirmed(live_dir: Path, expected_markets: set[str], observed: datetime,
                                     *, session: date | None = None) -> bool:
    """Prove the exact market session independently of whether any mode closed."""
    if observed.utcoffset() is None:
        raise ValueError("automatic recovery requires an aware local clock")
    local = observed.astimezone(repair.TAIPEI)
    day = session or local.date()
    try:
        audit = repair._object(live_dir / "opening_audits" / str(day) / "latest.json")
        calendars = audit.get("calendars")
        roster = audit.get("expected_markets")
        audit_time = datetime.fromisoformat(audit["observed_at"])
        return (audit.get("contract") == "daily_native_opening_latency_audit_v1"
            and audit.get("session_date") == str(day) and audit.get("simulation_only") is True
            and audit.get("ledger_modified") is False and audit.get("scope_matches_preopen") is True
            and audit_time.utcoffset() is not None and audit_time.astimezone(repair.TAIPEI).date() == day
            and audit_time <= local and isinstance(roster, list) and len(roster) == len(expected_markets)
            and set(roster) == expected_markets and isinstance(calendars, dict) and set(calendars) == expected_markets
            and all(isinstance(row, list) and len(row) == 2 and row[0] is True for row in calendars.values()))
    except (OSError, KeyError, ValueError, TypeError):
        return False


def run_automatic_postclose_recovery(*, live_dir: Path, markets_dir: Path, receipt_root: Path,
                                     expected_markets: set[str], target_markets: set[str],
                                     observed: datetime, valuation_only: bool = False) -> dict:
    """Resume the existing strict, same-session repair from a scheduled owner.

    This is not a second execution engine or provider client. It cannot use a
    previous day's opening decision, broaden the roster, or force publication
    without the same evidence, storage reservation and atomic-exchange checks.
    """
    if observed.utcoffset() is None:
        raise ValueError("automatic recovery requires an aware local clock")
    local = observed.astimezone(repair.TAIPEI)
    day = latest_postclose_recovery_session(local)
    if day is None:
        return {"status": "waiting_stock_live_priority_window"}
    if not target_markets:
        return {"status": "no_missing_current_session_endpoints"}
    if live_dir.resolve() != service_path("tw_day_trade_simulation").resolve():
        raise ValueError("automatic recovery is limited to the canonical paper ledger")
    if not target_markets <= expected_markets or set(enabled_day_trade_markets(markets_dir)) != expected_markets:
        raise ValueError("automatic replay target or enabled scope changed")
    latest = receipt_root / str(day) / "latest.json"
    generation = recovery_source_generation(day)
    financial_generation = recovery_financial_generation(live_dir, day)
    unchanged_rechecks = 0
    retry_replays = {}
    if latest.exists():
        previous = repair._object(latest)
        if _matching_recovery_evidence(previous, generation, financial_generation, target_markets, valuation_only):
            retry = _retry_time(previous)
            if retry is not None and retry > local:
                return {**previous, "retry_deferred": True}
            retry_replays = _blocked_retry_replays(previous, latest.parent, target_markets, valuation_only=valuation_only)
            if previous.get("status") in {"verified_chart_valuations_published_ledger_unchanged",
                    "retained_carry_valuations_ready_not_applied", "waiting_verified_candidates"}:
                count = previous.get("unchanged_rechecks")
                unchanged_rechecks = min(3, count+1) if type(count) is int and count >= 0 else 1
    # Proven stable, nonfinancial outcomes can back off, but still recheck
    # within an hour in case an external provider publishes out of band.
    # New sources or any paper fill/order/decision advances bypass the wait.
    retry_minutes = min(60, 14 * (2 ** unchanged_rechecks))

    outcome = {"schema_version": 1, "contract": "automatic_tw_paper_postclose_recovery_v1",
        "session_date": str(day), "observed_at": local.isoformat(), "target_markets": sorted(target_markets),
        "remaining_markets": sorted(target_markets), "published_markets": [], "source_generation": generation,
        "financial_generation": financial_generation, "unchanged_rechecks": unchanged_rechecks,
        "next_attempt_at": (local + timedelta(minutes=retry_minutes)).isoformat(), "simulation_only": True,
        "valuation_only": valuation_only,
        "production_order_possible": False, "broker_orders": 0, "status": "waiting_opening_scope"}
    if retry_replays:
        # Superseding an attempt does not supersede the immutable payload it
        # references. Even an intervening busy/opening-scope wait retains the pin.
        outcome["active_retry_replay_hashes"] = {m: r[1] for m, r in retry_replays.items()}
        for key in ("attempt", "application_receipt", "candidate_receipt", "candidate_receipt_sha256"):
            outcome[key] = previous[key]
    if not recovery_opening_scope_confirmed(live_dir, expected_markets, local, session=day):
        atomic_write_json(latest, outcome, durable=True)
        return outcome

    from stockagent.live.day_trade_maintenance import control_lease
    with control_lease() as admission:
        if admission["acquired"] is not True:
            outcome["status"] = "waiting_paper_service_control"
            atomic_write_json(latest, outcome, durable=True)
            return outcome

    latest.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    attempt = Path(tempfile.mkdtemp(prefix="attempt-", dir=latest.parent))
    outcome.pop("candidate_receipt_sha256", None)
    outcome.pop("application_receipt", None)
    outcome.update(status="preparing_verified_candidates", attempt=str(attempt),
                   candidate_receipt=str(attempt / "candidate/batch_receipt.json"))
    atomic_write_json(latest, outcome, durable=True)
    try:
        # The existing owner may compute private continuation evidence even in
        # valuation-only mode. It must never become an automatic financial
        # manifest, a published curve, or a reason to report an account flat.
        from scripts.replay_tw_day_trade_interrupted_session import stage_for_postclose_owner
        try:
            outcome["interrupted_minutes_not_applied"] = stage_for_postclose_owner(
                live_dir,receipt_root,target_markets,day,source_generation=generation)
        except (OSError,ValueError,KeyError,RuntimeError) as exc:
            outcome["interrupted_minute_census_error"] = str(exc)
        prepare_options = {"valuation_only": True} if valuation_only else {}
        if retry_replays:
            prepare_options["retry_replays"] = retry_replays
        batch = prepare_batch(day, attempt / "candidate", markets_dir, live_dir, expected_markets,
                              now=local, target_markets=target_markets, retained_finmind_fallback=True,
                              scheduled_recovery=True, repair_retained_curves=True, **prepare_options)
        outcome["modes"] = {market: row["status"] for market, row in batch["modes"].items()}
        if (any(r["status"] in {"candidate_validated_not_applied", "retained_curve_candidate_validated_not_applied"}
                for r in batch["modes"].values()) and Path(outcome["candidate_receipt"]).is_file()):
            outcome["candidate_receipt_sha256"] = repair._sha256(Path(outcome["candidate_receipt"]))
            outcome["reused_verified_candidates"] = sorted(m for m, r in batch["modes"].items()
                                                         if r.get("reused_verified_candidate") is True)
        retained_carry = {market: row["candidate_manifest"] for market, row in batch["modes"].items()
                          if row["status"] == "retained_carry_candidate_validated_not_applied"}
        if retained_carry:
            outcome["retained_carry_valuation_candidates"] = retained_carry
        outcome["published_chart_views"] = {market:row["chart_view_sha256"] for market,row in batch["modes"].items()
            if row.get("chart_view_published") is True and row.get("chart_view_sha256")}
        accepted_statuses = {"retained_curve_candidate_validated_not_applied"}
        if not valuation_only:
            accepted_statuses.add("candidate_validated_not_applied")
        manifests = [Path(row["candidate_manifest"]) for row in batch["modes"].values()
                     if row["status"] in accepted_statuses]
        if manifests:
            app_path = attempt / "application.json"
            outcome["application_receipt"] = str(app_path)
            atomic_write_json(latest, outcome, durable=True)
            result = apply_verified_batch(day, app_path, manifests=manifests, live=live_dir,
                                          markets_dir=markets_dir, expected_markets=expected_markets,
                                          automatic_postclose=True)
            published = set(result["verified"]) if result["status"] == "applied_native_readback_verified" else set()
            remaining = target_markets - published
            outcome.update(status="partially_recovered" if published and remaining else result["status"],
                application_status=result["status"], live_ledger_replaced=result["live_ledger_replaced"],
                published_markets=sorted(published), remaining_markets=sorted(remaining))
        else:
            outcome["status"] = ("verified_chart_valuations_published_ledger_unchanged" if outcome["published_chart_views"]
                                 else "retained_carry_valuations_ready_not_applied" if retained_carry
                                 else "waiting_verified_candidates")
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        # Keep the exact attempt and any exchange receipt. Don't turn a retry
        # or a still-unverified native reader into evidence of success.
        outcome.update(status="postclose_recovery_deferred", error_type=type(exc).__name__, reason=str(exc))
    atomic_write_json(latest, outcome, durable=True)
    return outcome


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session-date", required=True, type=date.fromisoformat)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--operation-root", type=Path)
    mode.add_argument("--apply-from", type=Path, help="append only strictly verified candidates from this batch receipt")
    parser.add_argument("--result", type=Path)
    parser.add_argument("--opening-audit", required=True, type=Path)
    args = parser.parse_args()
    audit = json.loads(args.opening_audit.read_bytes())
    if (audit["session_date"] != str(args.session_date) or audit.get("simulation_only") is not True
            or not audit.get("expected_markets")):
        raise ValueError("opening audit does not identify the requested simulation session")
    markets_dir, live = Path("services/discord_bot/markets"), service_path("tw_day_trade_simulation")
    expected = set(audit["expected_markets"])
    if args.apply_from is not None:
        if args.result is None:
            parser.error("--apply-from requires --result")
        if not recovery_opening_scope_confirmed(live, expected, datetime.now(repair.TAIPEI),
                                               session=args.session_date):
            raise ValueError("the native opening audit does not confirm this roster and completed session")
        batch = repair._object(args.apply_from)
        if (batch.get("session_date") != str(args.session_date) or batch.get("simulation_only") is not True
                or batch.get("ledger_modified") is not False or set(batch["modes"]) != expected):
            raise ValueError("prepare receipt has the wrong completed-session identity")
        paths = [Path(row["candidate_manifest"]) for row in batch["modes"].values()
                 if row.get("status") in {"candidate_validated_not_applied", "retained_curve_candidate_validated_not_applied"}]
        if not paths:
            if args.result.exists():
                raise FileExistsError("an application receipt already exists")
            atomic_write_json(args.result, {"status": "no_verified_replays_not_applied",
                "session_date": str(args.session_date), "prepare_receipt": str(args.apply_from.resolve()),
                "mode_statuses": {m: v["status"] for m, v in batch["modes"].items()},
                "live_ledger_replaced": False, "simulation_only": True,
                "production_order_possible": False, "broker_orders": 0}, durable=True)
            print("No independently validated replay; original ledger intentionally untouched.", flush=True)
            return 2
        result = apply_verified_batch(args.session_date, args.result, manifests=paths,
            live=live, markets_dir=markets_dir, expected_markets=expected, automatic_postclose=True)
        print(json.dumps({k: result[k] for k in ("status", "live_ledger_replaced", "rejected")},
                         ensure_ascii=False), flush=True)
        return 0 if result["status"] == "applied_native_readback_verified" else 2
    result = prepare_batch(args.session_date, args.operation_root, markets_dir, live, expected,
                           retained_finmind_fallback=True, repair_retained_curves=True)
    print(json.dumps({market: row["status"] for market, row in result["modes"].items()},
                     ensure_ascii=False), flush=True)
    return 2 if any(row["status"] in {"blocked_or_unverified", "waiting_canonical_download"}
                    for row in result["modes"].values()) else 0


if __name__ == "__main__":
    raise SystemExit(main())
