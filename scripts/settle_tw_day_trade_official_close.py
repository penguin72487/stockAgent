#!/usr/bin/env python3
"""Explicit, offline, user-authorized paper close reconciliation. Never broker orders.

Plan from retained official raw reports; apply only with both ledger writers
locked. Preserve the complete old ledger by atomic directory exchange. This is
not strategy promotion and does not rebuild or relabel historical signals.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack
from copy import deepcopy
from datetime import date, datetime, time, timedelta
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import stat
import sys
import tempfile
from time import monotonic

import numpy as np

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from scripts.promote_tw_day_trade_replay import _acquire_engine_lock, _atomic_json, _exchange_directories, _sha256
from scripts.add_tw_day_trade_paper_account import _prefix_hash, _sync_tree
from stockagent.data.tw_price_rules import price_on_tick_grid_numpy
from stockagent.live.tw_day_trade_simulation import TAIPEI, TwDayTradeSimulationEngine, minute_curve_write_lock

CONTRACT = "user_authorized_official_close_paper_settlement_v1"
LAST_PRICE_CONTRACT = "user_authorized_last_traded_price_paper_settlement_v1"
PRIOR_RESEARCH_CONTRACT = "retained_prior_session_research_paper_close_v1"
LEDGERS = ("signals.jsonl", "orders.jsonl", "fills.jsonl", "marks.jsonl", "events.jsonl", "latency.jsonl")
HOLDS_POLICY = REPO_ROOT / "configs/deployments/tw_day_trade_paper_recovery_holds.json"


def book_fingerprint(state):
    keys = ("signal_id", "session_date", "checkpoint_fingerprint", "config_fingerprint",
            "initial_capital_twd", "cumulative_realized_net_pnl_twd", "cumulative_carry_cost_twd",
            "cumulative_corporate_action_net_twd", "corporate_action_receivable_twd", "corporate_action_payable_twd",
            "manual_close_settlement")
    position_keys = ("symbol", "session_date", "signed_shares", "entry_price", "inventory_basis_price",
                     "remaining_entry_fee_twd", "realized_net_pnl_twd", "margin_cost_twd", "margin_carry_contract")
    book = {k: {**{field: m.get(field) for field in keys},
                "positions": {pid: {field: p.get(field) for field in position_keys}
                              for pid, p in m.get("positions", {}).items()}}
            for k, m in state["modes"].items()}
    return hashlib.sha256(json.dumps(book, sort_keys=True, allow_nan=False).encode()).hexdigest()


def same_research_costs(planned, observed):
    """An mtime-only republish is equivalent only after independently hashing the current file.

    Source clock, member order, price, size, SHA, symbols and every financial
    field remain exact. The immutable original plan is never normalized on disk.
    """
    if planned == observed:
        return True
    if not isinstance(planned, dict) or not isinstance(observed, dict) or planned.keys() != observed.keys():
        return False
    comparable = deepcopy(planned)
    for key in comparable:
        if comparable[key] == observed[key]:
            continue
        try:
            left = comparable[key]["expense"]["source_context"]["intraday_replay"]["source_files"]
            right = observed[key]["expense"]["source_context"]["intraday_replay"]["source_files"]
            for a,b in zip(left, right, strict=True):
                if a == b:
                    continue
                if (set(a) != set(b) or set(a) != {"path","size_bytes","mtime_ns","sha256","symbols","symbol_count"}
                        or any(a[k] != b[k] for k in a if k != "mtime_ns")
                        or type(a["mtime_ns"]) is not int or type(b["mtime_ns"]) is not int
                        or type(b["size_bytes"]) is not int or b["size_bytes"] <= 0
                        or not isinstance(b["sha256"], str) or len(b["sha256"]) != 64):
                    return False
                path = Path(b["path"])
                with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK), "rb") as stream:
                    before = os.fstat(stream.fileno())
                    if (not stat.S_ISREG(before.st_mode) or before.st_size != b["size_bytes"] or before.st_mtime_ns != b["mtime_ns"]
                            or hashlib.file_digest(stream, "sha256").hexdigest() != b["sha256"]):
                        return False
                    for after in (os.fstat(stream.fileno()), path.stat()):
                        if any(getattr(before, s) != getattr(after, s) for s in
                               ("st_dev","st_ino","st_size","st_mtime_ns","st_ctime_ns")):
                            return False
                a["mtime_ns"] = b["mtime_ns"]
        except (AttributeError, KeyError, OSError, TypeError, ValueError):
            return False
    return comparable == observed


def _same_official_plan(planned, verified):
    if planned == verified:
        return True
    if planned.get("contract") != PRIOR_RESEARCH_CONTRACT or verified.get("contract") != PRIOR_RESEARCH_CONTRACT:
        return False
    return ({k:v for k,v in planned.items() if k != "research_expenses"}
            == {k:v for k,v in verified.items() if k != "research_expenses"}
            and same_research_costs(planned.get("research_expenses"), verified.get("research_expenses")))


def official_closes(raw_root: Path, day: date, *, exchanges=("twse", "tpex"), pin_sources=False):
    prices, sources = {}, []
    for exchange in exchanges:
        path = raw_root / f"{exchange}_daily_ohlcv" / f"{day}.json"
        raw = path.read_bytes()
        payload = json.loads(raw)
        if (not isinstance(payload, dict)
                or str(payload.get("date")) != day.strftime("%Y%m%d")
                or str(payload.get("stat")).lower() != "ok"):
            raise ValueError(f"invalid official report date/status: {path}")
        digest = hashlib.sha256(raw).hexdigest()
        if pin_sources:
            # The collector's date-named file is a mutable latest pointer.
            # A fill must retain the exact wire bytes it actually consumed.
            # Reuse the canonical immutable writer; never overwrite a version.
            from downloader.download_tw_public_data import _write_immutable_raw, HistoricalResponseError
            try:
                path = _write_immutable_raw(raw, raw_root / ".close_evidence" / digest / f"{exchange}_daily_ohlcv",
                                            f"{exchange}_daily_ohlcv", ".json", stem=str(day))
            except HistoricalResponseError as exc:
                # Preserve the strict parser error boundary used by runtime
                # per-exchange isolation; corrupted evidence never becomes a fill.
                raise ValueError(str(exc)) from exc
        source = {"path": str(path.resolve()), "sha256": digest, "bytes": len(raw)}
        sources.append(source)
        tables = payload.get("tables")
        if not isinstance(tables, list) or not all(isinstance(t, dict) for t in tables):
            raise ValueError(f"invalid official report tables: {path}")
        for table in tables:
            if "fields" not in table:
                # TWSE appends a notes-only object to otherwise valid reports.
                # It is not a close table and supplies no pricing evidence.
                continue
            if not isinstance(table.get("fields"), list) or not all(isinstance(f, str) for f in table["fields"]):
                raise ValueError(f"invalid official report fields: {path}")
            fields = [f.strip() for f in table.get("fields", [])]
            code_key = next((k for k in ("證券代號", "代號") if k in fields), None)
            close_key = next((k for k in ("收盤價", "收盤") if k in fields), None)
            if code_key is None or close_key is None:
                continue
            if not isinstance(table.get("data"), list):
                raise ValueError(f"invalid official report data: {path}")
            for values in table["data"]:
                if not isinstance(values, list) or len(values) != len(fields):
                    raise ValueError(f"invalid official close row shape: {path}")
                row = dict(zip(fields, values))
                symbol = str(row[code_key]).strip()
                if symbol in prices:
                    raise ValueError(f"duplicate official symbol: {symbol}")
                try:
                    close = float(str(row[close_key]).replace(",", ""))
                    if not math.isfinite(close) or close <= 0:
                        close = None
                except (ValueError, TypeError):
                    close = None
                prices[symbol] = {"symbol": symbol, "price": close, "official_date": str(day),
                                  "price_date": str(day), "price_basis": "official_session_close",
                                  "source": f"{exchange}_official_daily_close", "source_sha256": source["sha256"],
                                  "source_path": source["path"],
                                  "raw_close": row[close_key], "official_row": row}
    return prices, sources


def last_traded_price(raw_root: Path, day: date, symbol: str, current):
    """Use a traded daily close, never a bid/ask or a carried zero-volume price.

    Every intervening weekday requires an official report. Missing reports
    (including holidays without a report) fail closed, not skip to an old price.
    This conservative offline fallback is only for explicitly selected symbols.
    """
    exchange = str(current.get("source", "")).split("_", 1)[0]
    if exchange not in ("twse", "tpex"):
        raise ValueError(f"missing official symbol/exchange: {symbol}")
    sources = []
    for age in range(366):
        observed_day = day - timedelta(days=age)
        path = raw_root / f"{exchange}_daily_ohlcv" / f"{observed_day}.json"
        if not path.exists() and observed_day.weekday() >= 5:
            continue
        if not path.exists():
            raise ValueError(f"cannot prove last trade across missing report: {path}")
        prices, proof = official_closes(raw_root, observed_day, exchanges=(exchange,), pin_sources=True)
        sources.extend(proof)
        row = prices.get(symbol)
        if row is None:
            raise ValueError(f"cannot prove last trade across missing symbol: {symbol} {observed_day}")
        try:
            volume = float(str(row["official_row"]["成交股數"]).replace(",", ""))
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"invalid official volume: {symbol} {observed_day}") from exc
        if not math.isfinite(volume) or volume < 0:
            raise ValueError(f"invalid official volume: {symbol} {observed_day}")
        if volume > 0:
            if row["price"] is None:
                raise ValueError(f"positive volume without close: {symbol} {observed_day}")
            return {**row, "price_basis": "last_available_trade", "price_age_calendar_days": age}, sources
    raise ValueError(f"no proven last trade within 366 days: {symbol}")


def _read_plan_state(root: Path, *, capture: bool):
    from stockagent.live.paper_mode_snapshot import read_paper_state

    if capture:
        from stockagent.live.tw_day_trade_service_sync import CapturedPaperUnsupported, capture_committed_paper_inputs
        try:
            # The native ACK protects this decoded book even while the writer
            # replaces the current path. Do not relax the locked apply reader.
            _, state, _ = capture_committed_paper_inputs(root)
            return state
        except CapturedPaperUnsupported:
            pass  # A legacy layout still requires the original strict reader.
    return read_paper_state(root / "state.json")


def make_plan(root: Path, raw_root: Path, day: date, *, last_traded_price_for=(), markets=(),
              abort_unwritten_for=(), research_residual_symbol=None, capture_planning_snapshot=False):
    state = _read_plan_state(root, capture=capture_planning_snapshot and not abort_unwritten_for)
    if state.get("simulation_only") is not True or state.get("production_order_possible") is not False:
        raise ValueError("not an exclusively paper ledger")
    prices, sources = official_closes(raw_root, day, pin_sources=True)
    allowed = set(last_traded_price_for)
    selected = set(markets) if markets else set(state["modes"])
    if not selected <= state["modes"].keys():
        raise ValueError("settlement scope includes unknown market")
    abort_scope = set(abort_unwritten_for)
    if not abort_scope <= selected:
        raise ValueError("unwritten recovery must stay within the authorized settlement scope")
    if research_residual_symbol is not None and (len(selected) != 1 or not markets or allowed or abort_scope):
        raise ValueError("prior research close requires one explicit market and symbol with no overrides")
    from stockagent.live.paper_signal_commit_recovery import build_unwritten_commit_proof
    aborts = [build_unwritten_commit_proof(root, market, str(day)) for market in sorted(abort_scope)]
    open_symbols = {p["symbol"] for k, m in state["modes"].items() if k in selected
                    for p in m.get("positions", {}).values() if p.get("signed_shares")}
    if allowed - open_symbols:
        raise ValueError("last-price scope includes symbols without residual positions")
    for symbol in sorted(allowed):
        if prices.get(symbol, {}).get("price") is not None:
            raise ValueError(f"last-price override unnecessary: today's close exists for {symbol}")
        prices[symbol], proofs = last_traded_price(raw_root, day, symbol, prices.get(symbol, {}))
        sources.extend(proofs)
    sources = list({s["path"]: s for s in sources}.values())
    entries, blocked = [], []
    for market, mode in state["modes"].items():
        if market not in selected:
            continue
        if mode.get("session_date") != str(day):
            raise ValueError(f"scope must match current ledger session: {market}")
        if mode.get("ledger_state_divergence") and market not in abort_scope:
            raise ValueError(f"ledger divergence: {market}")
        for pid, p in mode.get("positions", {}).items():
            if not int(p.get("signed_shares") or 0):
                continue
            source = prices.get(p["symbol"], {})
            price = source.get("price")
            row = {"market": market, "position_id": pid, "symbol": p["symbol"],
                   "signed_shares": p["signed_shares"], "entry_session_date": p["session_date"], **source}
            if price is None:
                blocked.append(row | {"reason": "official_session_has_no_close"})
                continue
            if not bool(price_on_tick_grid_numpy(np.array([price]), np.array([date.fromisoformat(source['price_date'])]),
                        security_types=p.get("security_type") or "stock")[0]):
                raise ValueError(f"off-grid official close: {p['symbol']} {price}")
            entries.append(row)
    key = hashlib.sha256(json.dumps(entries, sort_keys=True).encode()).hexdigest()[:16]
    plan = {"contract": LAST_PRICE_CONTRACT if allowed else CONTRACT,
            "markets": sorted(selected),
            "last_traded_price_for": sorted(allowed), "raw_root": str(raw_root.resolve()),
            "operation_id": f"{day}:{key}", "session_date": str(day),
            "simulation_only": True, "production_order_possible": False,
            "unwritten_commit_aborts": aborts,
            "book_fingerprint": book_fingerprint(state), "sources": sources,
            "entries": entries, "blocked": blocked, "settle_count": len(entries),
            "blocked_count": len(blocked), "liquidity_assumption": "user_requested_full_residual_not_exchange_fill"}
    if research_residual_symbol is not None:
        if blocked or not entries or {row["symbol"] for row in entries} != {research_residual_symbol}:
            raise ValueError("prior research close must match the entire named residual exactly")
        plan.update(contract=PRIOR_RESEARCH_CONTRACT, research_residual_symbol=research_residual_symbol)
        plan["research_expenses"] = _prior_research_expenses(state, plan)
    return plan


def _prior_research_expenses(state, plan):
    """Read only the selected original session; reuse the live expense oracle."""
    from scripts.run_tw_day_trade_simulation import _build_research_terminal_source_contexts
    from stockagent.live.minute_source_paths import DEFAULT_LOCAL_MINUTE_ROOTS
    from stockagent.live.quote_provider import _tw_price_limit_snapshot_path
    from stockagent.live.tw_day_trade_broker_first import LEDGER_FIELD
    from stockagent.live.tw_day_trade_simulation import TERMINAL_CLOSE_UNLIMITED_CONTRACT

    day = plan["session_date"]
    market, = plan["markets"]
    mode = state["modes"][market]
    if (mode.get("research_prior_session_reconciliation_required") != day
            or mode.get("session_date") != day
            or mode.get("terminal_close_contract") != TERMINAL_CLOSE_UNLIMITED_CONTRACT
            or not mode.get("research_short_limit_up_close_penalty_rate")
            or (mode.get(LEDGER_FIELD) or {}).get("intents")
            or any(mode.get(key) for key in (
                "ledger_state_divergence", "pending_entry_shares", "pending_reduction_shares",
                "entry_retry_pending_commit", "research_terminal_pending_commit"))
            or any(order.get("status") in {"working", "waiting_source"}
                   for kind in ("pending_entry_orders", "pending_reduction_orders")
                   for order in (mode.get(kind) or {}).values())):
        raise ValueError("original research ledger is not exclusively waiting for verified terminal evidence")
    effective = datetime.combine(date.fromisoformat(day), time(13, 30), TAIPEI)
    if effective.date() >= datetime.now(TAIPEI).date():
        raise ValueError("prior research close cannot target the live session")
    engine = TwDayTradeSimulationEngine.__new__(TwDayTradeSimulationEngine)
    shadow = deepcopy(mode)
    result = {}
    for entry in plan["entries"]:
        symbol, position_id = entry["symbol"], entry["position_id"]
        position = shadow["positions"][position_id]
        if (entry["entry_session_date"] != day or int(position["signed_shares"]) >= 0
                or position["signed_shares"] != entry["signed_shares"]
                or position.get("closing_auction_order_status") != "waiting_research_close_source"
                or position.get("margin_carry_contract") or position.get("share_replacement_halted_until")
                or position.get("pending_close_order")
                or str(position.get("security_type") or "stock") not in {"stock", "etf"}):
            raise ValueError("original research residual changed or has independent execution obligations")
        proof = {key: entry[key] for key in ("symbol", "price", "source", "source_path", "source_sha256", "price_basis")}
        proof["session_date"] = day
        quote = _build_research_terminal_source_contexts(observed=effective,
            targets={symbol: {"price": entry["price"], "upper_limit": position["upper_limit"],
                             "official_close_evidence": proof}},
            limit_path=_tw_price_limit_snapshot_path(day), minute_roots=DEFAULT_LOCAL_MINUTE_ROOTS)[symbol]
        expense = engine._research_terminal_expense(shadow, position, price=entry["price"],
            proof=proof, quote=quote, effective_at=effective)
        previous = float(shadow.get("cumulative_realized_net_pnl_twd") or 0.)
        preview = engine._research_terminal_preview(shadow, position, price=entry["price"],
            effective_at=effective, recorded_at=effective, expense=expense,
            receipt=_prior_research_receipt(plan, expense, effective, effective))
        engine._apply_research_terminal_preview(shadow, position, preview)
        result[position_id] = {"expense": expense,
            "net_pnl_twd": float(shadow["cumulative_realized_net_pnl_twd"]) - previous,
            "exit_fee_and_tax_twd": preview[3]["fee_and_tax_twd"]}
    return result


def _prior_research_receipt(plan, expense, effective, recorded):
    from stockagent.live.tw_day_trade_simulation import TERMINAL_CLOSE_UNLIMITED_CONTRACT

    return {"contract": TERMINAL_CLOSE_UNLIMITED_CONTRACT, "prior_reconciliation_contract": plan["contract"],
            "prior_reconciliation_id": plan["operation_id"],
            "source_evidence": expense["official_close_evidence"],
            "recorded_at": recorded.isoformat(), "effective_at": effective.isoformat(),
            "broker_fill": False, "exchange_fill": False, "full_quantity_is_user_assumption": True}


def _verified_zero_research_costs(engine, plan, report):
    """Never waive a research charge just because this is a manual correction.

    This manual ABI can carry an independently verified ZERO expense. A
    nonzero expense must use the existing research accounting ABI, not have
    its reason/fee contract silently changed to this ordinary manual ABI.
    """
    required = [entry for entry in plan["entries"]
                if engine.state["modes"][entry["market"]].get("research_short_limit_up_close_penalty_rate")]
    if not required:
        return {}
    if (not isinstance(report, dict) or report.get("operation_id") != plan["operation_id"]
            or report.get("status") != "source_verified_research_expense_not_applied"):
        raise ValueError("manual research settlement requires matching source-cost evidence")
    rows = report.get("rows")
    if not isinstance(rows, list) or len({row.get("position_id") for row in rows}) != len(rows):
        raise ValueError("invalid research source-cost evidence set")
    by_id, verified, shadow_modes = {row["position_id"]: row for row in rows}, {}, {}
    effective = datetime.combine(date.fromisoformat(plan["session_date"]), time(13, 30), TAIPEI)
    for entry in required:
        # Validate the WHOLE operation's source-capacity budget, not each
        # cohort against the same unconsumed capacity. These are private
        # previews only; source/account state is never mutated by a preflight.
        if entry["market"] not in shadow_modes:
            shadow_modes[entry["market"]] = deepcopy(engine.state["modes"][entry["market"]])
        mode = shadow_modes[entry["market"]]
        rate = mode["research_short_limit_up_close_penalty_rate"]
        if isinstance(rate, bool) or not isinstance(rate, (int, float)) or not math.isfinite(rate) or not 0 < rate <= 1:
            raise ValueError("invalid research cost rate during manual settlement")
        position = mode["positions"][entry["position_id"]]
        row = by_id.get(entry["position_id"]) or {}
        evidence = row.get("expense") or {}
        if row.get("symbol") != entry["symbol"] or row.get("quantity") != abs(entry["signed_shares"]):
            raise ValueError("research source-cost position/quantity differs")
        proof = {key: entry[key] for key in ("price", "source", "source_path", "source_sha256", "price_basis")}
        proof["session_date"] = plan["session_date"]
        observed = engine._research_terminal_expense(mode, position, price=entry["price"], proof=proof,
            quote={"research_terminal_source_context": evidence.get("source_context"),
                   "research_closing_minute_evidence": evidence.get("closing_capacity_evidence")}, effective_at=effective)
        if observed != evidence or observed["cost"]["amount_twd"] != 0:
            raise ValueError("manual research cost is changed/nonzero; use the research accounting ABI")
        verified[entry["position_id"]] = observed
        if observed.get("closing_capacity_evidence") is not None:
            key = f"{plan['session_date']}:{entry['symbol']}"
            used = mode.setdefault("research_terminal_source_capacity_used", {})
            previous = used.get(key) or {}
            used[key] = {**previous, "used_capacity_shares": int(previous.get("used_capacity_shares") or 0)
                         + int(observed["cost"]["source_covered_shares"])}
    return verified


def exclude_pending_rights(plan, retained):
    """Partition a verified dated plan by exact original account/lot, never just by ticker.

    The source plan and its pinned evidence are not changed.  A retained plan
    intentionally differs from make_plan and cannot pass the ordinary flat-book
    promotion contract.
    """
    if not retained:
        return plan
    if (plan.get("simulation_only") is not True or plan.get("production_order_possible") is not False
            or plan.get("contract") != CONTRACT or plan.get("blocked") or plan.get("blocked_count")
            or plan.get("unwritten_commit_aborts") or plan.get("retained_pending_rights")):
        raise ValueError("retention needs a complete ordinary official-close source plan")
    identity = ("market", "position_id", "symbol", "entry_session_date", "signed_shares")
    required = {*identity, "rights_session_date", "reason"}
    by_id = {}
    for ref in retained:
        if (not isinstance(ref, dict) or set(ref) != required
                or any(not isinstance(ref[k], str) or not ref[k] for k in required - {"signed_shares"})
                or type(ref["signed_shares"]) is not int or ref["signed_shares"] <= 0
                or ref["reason"] != "subscription_election_unresolved"
                or date.fromisoformat(ref["rights_session_date"]) <= date.fromisoformat(ref["entry_session_date"])
                or ref["entry_session_date"] != plan["session_date"]
                or ref["market"] not in plan["markets"]
                or (ref["market"], ref["position_id"]) in by_id):
            raise ValueError("invalid or duplicate exact pending-rights identity")
        by_id[(ref["market"], ref["position_id"])] = dict(ref)
    selected, kept = [], []
    for e in plan["entries"]:
        k = (e["market"], e["position_id"])
        if k not in by_id:
            selected.append(e)
            continue
        ref = by_id[k]
        if any(e.get(field) != ref[field] for field in identity) or ref in kept:
            raise ValueError("pending-rights source row changed or occurs twice")
        kept.append(ref)
    if (not selected or len(kept) != len(by_id)
            or len(selected) + len(kept) != plan["settle_count"]
            or set(plan["markets"]) != {e["market"] for e in selected}):
        raise ValueError("exact retention is not a disjoint nonempty settlement partition for each market")
    kept.sort(key=lambda x: (x["market"], x["position_id"]))
    payload = json.dumps([plan["operation_id"], kept], sort_keys=True, allow_nan=False).encode()
    return {**plan, "entries": selected, "settle_count": len(selected), "retained_pending_rights": kept,
            "source_operation_id": plan["operation_id"],
            "operation_id": plan["operation_id"] + ":retain:" + hashlib.sha256(payload).hexdigest()[:16]}


def require_enrolled_rights_retention(plans, protected, policy_path=HOLDS_POLICY):
    """Reject stale full-close requests for a dated, operator-held subscription lot."""
    from stockagent.data_sync.packed_member_stream import read_stable_bytes
    policy = json.loads(read_stable_bytes(policy_path, maximum=65536))
    if not isinstance(policy,dict) or policy.get("contract") != "dated_paper_recovery_rights_holds_v1" or not isinstance(policy.get("holds"),list):
        raise ValueError("invalid formal paper recovery holds policy")
    for ref in policy["holds"]:
        if (not isinstance(ref,dict) or set(ref) != {"market","symbol","entry_session_date","signed_shares","rights_session_date","reason"}
                or ref["reason"] != "subscription_election_unresolved" or type(ref["signed_shares"]) is not int
                or ref["signed_shares"] <= 0 or not all(isinstance(ref[k],str) and ref[k] for k in ref if k != "signed_shares")
                or date.fromisoformat(ref["rights_session_date"]) <= date.fromisoformat(ref["entry_session_date"])):
            raise ValueError("invalid formal paper recovery hold")
        for p in plans:
            if p["session_date"] != ref["entry_session_date"] or ref["market"] not in p["markets"]:
                continue
            matches = [row for row in [*p["entries"],*p.get("blocked",[])]
                       if row["market"] == ref["market"] and row["symbol"] == ref["symbol"]]
            if (len(matches) != 1 or matches[0]["signed_shares"] != ref["signed_shares"]
                    or not any(held == {**ref,"position_id":matches[0]["position_id"]} for held in protected)):
                raise ValueError("formal paper recovery contains a protected pending election; require exact retention, never a flat fallback")


def reconcile_candidate(root: Path, plan, *, recorded_at: datetime, research_cost_evidence=None):
    """Mutate only an isolated candidate. All original ledger prefixes survive."""
    day = date.fromisoformat(plan["session_date"])
    # The effective paper close remains on the selected completed session.
    # An audited reconciliation may be recorded after midnight; rejecting it
    # would force callers to backdate the actual recording time.
    if recorded_at.astimezone(TAIPEI) < datetime.combine(day, time(13, 35), TAIPEI):
        raise ValueError("offline reconciliation must run after today's closing auction")
    if root.resolve() == (REPO_ROOT / "artifacts/live/tw_day_trade_simulation").resolve():
        raise ValueError("direct settlement is allowed only in an isolated candidate, never on the live book")
    engine = TwDayTradeSimulationEngine(root)
    if book_fingerprint(engine.state) != plan["book_fingerprint"]:
        raise ValueError("ledger changed after plan; replan required")
    retained = {}
    if plan.get("retained_pending_rights"):
        requested = {(e["market"], e["position_id"]) for e in plan["entries"]}
        for ref in plan["retained_pending_rights"]:
            key = ref["market"], ref["position_id"]
            original = engine.state["modes"][key[0]]["positions"][key[1]]
            if (key in requested or key in retained or not original.get("signed_shares")
                    or (original["symbol"], original["signed_shares"], original["session_date"]) !=
                    (ref["symbol"], ref["signed_shares"], ref["entry_session_date"])):
                raise ValueError("protected position is absent, changed, duplicate or also scheduled to settle")
            retained[key] = deepcopy(original)
    prior_research = plan["contract"] == PRIOR_RESEARCH_CONTRACT
    research_costs = (_prior_research_expenses(engine.state, plan) if prior_research
                      else _verified_zero_research_costs(engine, plan, research_cost_evidence))
    if prior_research and not same_research_costs(plan.get("research_expenses"), research_costs):
        raise ValueError("prior research close source or accounting changed after plan")
    from stockagent.live.paper_signal_commit_recovery import abort_verified_unwritten
    for proof in plan.get("unwritten_commit_aborts", []):
        abort_verified_unwritten(engine, proof, recorded_at=recorded_at)
    # This root is an unselected private candidate, not a live fill boundary.
    # Reuse the historical session writer; publish neither completion nor ACK
    # until BOTH full order/fill batches have durably flushed.
    engine.begin_deferred_ledger_writes()
    effective_at = datetime.combine(day, time(13, 30), TAIPEI)
    rows, touched, reversal_total = [], set(), 0.
    for entry in plan["entries"]:
        mode = engine.state["modes"][entry["market"]]
        p = mode["positions"][entry["position_id"]]
        if p["signed_shares"] != entry["signed_shares"]:
            raise ValueError("quantity changed")
        if prior_research:
            proof = research_costs[entry["position_id"]]
            receipt = _prior_research_receipt(plan, proof["expense"], effective_at, recorded_at)
            before_realized = float(mode.get("cumulative_realized_net_pnl_twd") or 0.)
            original_auction = mode.get("closing_auction_settled_at")
            original_conversion = mode.get("residual_conversion_completed_at")
            engine._commit_research_terminal_close(mode, p, price=entry["price"],
                effective_at=effective_at, recorded_at=recorded_at, receipt=receipt, expense=proof["expense"])
            # Step completed now in the paper book, not in the original
            # auction. The manual receipt carries the actual adjustment time.
            mode["closing_auction_settled_at"] = original_auction
            mode["residual_conversion_completed_at"] = original_conversion
            if not math.isclose(float(mode["cumulative_realized_net_pnl_twd"]) - before_realized,
                                proof["net_pnl_twd"], rel_tol=0., abs_tol=1e-7):
                raise ValueError("prior research close monetary delta changed")
            rows.append({**entry, "net_pnl_twd": proof["net_pnl_twd"],
                         "exit_fee_and_tax_twd": proof["exit_fee_and_tax_twd"],
                         "research_expense_twd": proof["expense"]["cost"]["amount_twd"],
                         "conversion_cost_reversed_twd": 0.})
            touched.add(entry["market"])
            continue
        # Same-session conversions cannot coexist with a counterfactual
        # same-session roundtrip. Retain the original debit and append reversal.
        reversal = 0.
        if p.get("session_date") == str(day) and str(p.get("margin_converted_at") or "").startswith(str(day)):
            for cost in list(mode.get("carry_cost_ledger", [])):
                if cost.get("position_id") == p["position_id"] and cost.get("date") == str(day):
                    amount = float(cost["amount_twd"])
                    if amount < 0:
                        raise ValueError("unexpected prior conversion reversal")
                    mode["carry_cost_ledger"].append({**cost, "cost_id": cost["cost_id"] + ":official_close_reversal",
                        "kind": "manual_same_day_close_conversion_reversal", "amount_twd": -amount,
                        "reverses_cost_id": cost["cost_id"], "recorded_at": recorded_at.isoformat()})
                    reversal += amount
            p["reversed_margin_conversion"] = {"contract": p.pop("margin_carry_contract", None),
                "original_converted_at": p.get("margin_converted_at"), "amount_twd": reversal}
            p["margin_cost_twd"] = float(p.get("margin_cost_twd") or 0) - reversal
            mode["cumulative_carry_cost_twd"] = float(mode.get("cumulative_carry_cost_twd") or 0) - reversal
        contract = LAST_PRICE_CONTRACT if entry["price_basis"] == "last_available_trade" else CONTRACT
        reason = "manual_last_traded_price_settlement" if contract == LAST_PRICE_CONTRACT else "manual_official_close_settlement"
        receipt = {"contract": contract, "session_date": str(day), "recorded_at": recorded_at.isoformat(),
                   "effective_at": effective_at.isoformat(), "price": entry["price"], "source": entry["source"],
                   "price_date": entry["price_date"], "price_basis": entry["price_basis"],
                   "source_sha256": entry["source_sha256"], "broker_fill": False,
                   "full_quantity_is_user_assumption": True}
        if entry["position_id"] in research_costs:
            receipt["source_verified_zero_research_expense"] = research_costs[entry["position_id"]]
        orders, fills = [], []
        before_realized = float(mode.get("cumulative_realized_net_pnl_twd") or 0)
        q = {"fill_contract": contract, "depth_assumption": plan["liquidity_assumption"]}
        engine._book_position_close(p, mode, price=entry["price"], quote=q, now=effective_at,
            reason=reason, order_type="PAPER_CLOSE_SETTLEMENT",
            quantity=abs(int(entry["signed_shares"])), ledger_session_date=str(day),
            ledger_order_id=f"{plan['operation_id']}:{p['position_id']}", ledger_rows=(orders, fills))
        for order in orders:
            engine._order(order | {"recorded_at": recorded_at.isoformat(), "counterfactual_settlement": receipt})
        for fill in fills:
            engine._fill(fill | {"recorded_at": recorded_at.isoformat(), "counterfactual_settlement": receipt,
                                 "quote_at": None, "exchange_match_at": None})
        p.update(manual_close_settlement=receipt, closing_auction_order_status="manual_close_settled_not_exchange_fill",
                 mandatory_exit_pending=False, carry_type=f"closed_by_{reason}")
        row = {**entry, "net_pnl_twd": float(mode["cumulative_realized_net_pnl_twd"]) - before_realized,
               "conversion_cost_reversed_twd": reversal, "exit_fee_and_tax_twd": fills[0]["fee_and_tax_twd"]}
        rows.append(row)
        reversal_total += reversal
        touched.add(entry["market"])
    for market in touched:
        mode = engine.state["modes"][market]
        for order in (mode.get("pending_entry_orders") or {}).values():
            if order.get("status") == "working":
                order["status"] = "cancelled_manual_close_settlement"
        remaining = [p for p in mode["positions"].values() if p.get("signed_shares")]
        previous = mode.get("manual_close_settlement") or {}
        operations = list(previous.get("operations") or []) if previous.get("session_date") == str(day) else []
        if previous.get("session_date") == str(day) and not operations:
            operations.append(dict(previous))
        market_rows = [r for r in rows if r["market"] == market]
        operations.append({"operation_id": plan["operation_id"], "contract": plan["contract"],
            "recorded_at": recorded_at.isoformat(), "session_date": str(day), "settled_count": len(market_rows),
            "last_traded_prices": [{k: r[k] for k in ("symbol", "price", "price_date", "signed_shares")}
                                   for r in market_rows if r["price_basis"] == "last_available_trade"],
            "broker_fill": False})
        mode["manual_close_settlement"] = {"contract": plan["contract"], "recorded_at": recorded_at.isoformat(),
            "session_date": str(day), "settled_count": sum(op["settled_count"] for op in operations),
            "remaining_count": len(remaining), "broker_fill": False, "operations": operations,
            "last_traded_prices": [p for op in operations for p in op.get("last_traded_prices", [])]}
        mode["pending_entry_shares"] = 0
        mode["margin_carry_position_count"] = sum(bool(p.get("margin_carry_contract")) for p in remaining)
        if prior_research and not remaining:
            mode.pop("research_prior_session_reconciliation_required", None)
        # Keep the original force-exit failures and original closing receipt:
        # this adjustment does not retroactively make the original engine pass.
        engine._mark_mode(market, effective_at, {}, append_history=False)
        if any(m == market for m, _ in retained):
            # The aggregate recalculation must not replace a historical lot's
            # mark/clock with a synthetic stale revaluation on the old date.
            for (m, pid), snapshot in retained.items():
                if m == market:
                    mode["positions"][pid] = deepcopy(snapshot)
            mode["manual_close_settlement"].update(
                valuation_withheld=True, withheld_reason="subscription_election_unresolved",
                retained_pending_rights=[ref for ref in plan["retained_pending_rights"] if ref["market"] == market])
        if prior_research and not remaining:
            mode["engine_status"] = "session_complete"
        engine._archive_mode_positions(mode, archived_at=recorded_at)
    engine.flush_deferred_ledger_writes()
    engine._event("manual_paper_close_settlement_completed", recorded_at=recorded_at, contract=plan["contract"],
                  operation_id=plan["operation_id"], session_date=str(day), settled_count=len(rows),
                  remaining_count=len(plan["blocked"]) + len(retained), simulation_only=True, production_order_possible=False)
    endpoints = rewrite_endpoints(root, str(day), touched, state=engine.state)
    # The terminal marks are financial journal additions too. Publish the
    # final commit/ACK AFTER them, never invalidate an already-published ACK.
    engine._persist(recorded_at)
    return {"rows": rows, "conversion_cost_reversed_twd": reversal_total,
            "minute_endpoints": endpoints,
            "source_verified_research_cost_positions": len(research_costs),
            "remaining_count": sum(bool(p.get("signed_shares")) for k, m in engine.state["modes"].items()
                                   if k in plan.get("markets", engine.state["modes"]) for p in m["positions"].values()),
            "ending_equity_twd": {k: (None if any(market == k for market, _ in retained) else m["total_equity_twd"])
                                  for k,m in engine.state["modes"].items()}}


def _regular_mark_grid(day):
    first = datetime.combine(date.fromisoformat(day), time(9, 1), TAIPEI)
    return {(first + timedelta(minutes=i)).isoformat(timespec="minutes") for i in range(270)}


def observed_close_minutes(root: Path, scopes, *, retain_row=None):
    """Read the original marks once for all requested (day, market) scopes."""
    from stockagent.live.paper_journal import open_paper_journal

    counts = {day: {market: set() for market in markets} for day, markets in scopes.items()}
    path = root / "marks.jsonl"
    if counts and path.exists():
        with open_paper_journal(path, "r") as stream:
            for line in stream:
                if not any(day in line for day in counts):
                    continue
                row = json.loads(line)
                day, market = row.get("session_date"), row.get("market")
                if day in counts and market in counts[day]:
                    observed = datetime.fromisoformat(str(row.get("minute")))
                    if observed.tzinfo is None or observed.astimezone(TAIPEI).date().isoformat() != day:
                        raise ValueError("invalid source minute clock during close correction")
                    minute = observed.astimezone(TAIPEI).isoformat(timespec="minutes")
                    counts[day][market].add(minute)
                    if retain_row is not None:
                        retain_row(day, market, minute, row)
    return counts


def rewrite_endpoints(root: Path, day: str, markets: set[str], *, state=None):
    """Append audited closing revisions; never invent a missing interior mark."""
    from stockagent.live.paper_mode_snapshot import read_paper_state

    state = read_paper_state(root / "state.json") if state is None else state
    path = root / "marks.jsonl"
    count = observed_close_minutes(root, {day: markets})[day]
    rows, missing = [], []
    minute = datetime.combine(date.fromisoformat(day), time(13, 30), TAIPEI).isoformat(timespec="minutes")
    fields = ("initial_capital_twd", "cumulative_realized_net_pnl_twd", "cumulative_nontrade_settlement_net_pnl_twd",
              "open_net_liquidation_pnl_twd", "total_equity_twd", "cumulative_carry_cost_twd",
              "cumulative_corporate_action_net_twd", "corporate_action_cash_net_twd",
              "corporate_action_receivable_twd", "corporate_action_payable_twd",
              "open_position_count", "stale_position_count", "valuation_stale")
    for market in sorted(markets):
        mode = state["modes"][market]
        receipt = mode.get("manual_close_settlement") or {}
        if receipt.get("session_date") != day or receipt.get("remaining_count") != 0 or mode.get("open_position_count") != 0:
            missing.append(market)
            continue
        rows.append({**{key: mode.get(key) for key in fields}, "market": market, "session_date": day,
                     "minute": minute, "recorded_at": receipt["recorded_at"],
                     "manual_close_settlement": receipt, "valuation_source": receipt["contract"],
                     "valuation_executable": False, "accepted_endpoint_accounting_verified": True})
        count[market].add(minute)
    if rows:
        # Use the same journal transaction/append owner as the engine. A
        # managed marks journal retains immutable append ancestry as well.
        from stockagent.live.tw_day_trade_simulation import _append_jsonl_many
        _append_jsonl_many(path, rows)
    regular_grid = _regular_mark_grid(day)
    return {"updated": len(rows), "missing": missing, "append_only_revision": True,
            "unique_minute_points": {market: len(minutes) for market, minutes in count.items()},
            "regular_grid_minutes": {market: len(regular_grid & minutes) for market, minutes in count.items()},
            "interior_minutes_unchanged": True, "prior_dates_unchanged": True}


def _prepare_compact_recovery(stack, live, plan, observation, *, growth):
    """The registered E workspace is a backup workspace, never a live fallback."""
    from stockagent.data_sync import workspace_volume
    from stockagent.data_sync.completed_forward_capacity import reserve_capacity
    from stockagent.live.paper_recovery import prepare_archive
    config = workspace_volume.configuration()
    workspace_volume.check(c=config)
    workspace = Path(config["mount_point"])
    # The exact inventory has already charged every byte the packer writes,
    # plus worst-case overhead. The sealed zero blocks are not pack members;
    # their complete logical bytes are independently rehashed on readback.
    controls = workspace / "migration/provider-state-temporary-20261103/capacity-leases"
    key = hashlib.sha256((str(live) + plan["operation_id"] + ":rollback").encode()).hexdigest()
    lease = stack.enter_context(reserve_capacity(controls, key=key, maximum_growth_bytes=growth,
        capacity_bytes=2**63 - 1, minimum_free_bytes=config["minimum_free_bytes"]))
    backing = workspace_volume.admit(growth + lease["other_reserved_growth_bytes"] + lease["control_bytes"], c=config)
    parent = workspace_volume.path("migration", create=True) / "paper-ledger-recovery-v1"
    parent.mkdir(mode=0o700, exist_ok=True)
    destination = Path(tempfile.mkdtemp(prefix="close-", dir=parent)) / "before-image"
    last_progress = 0.0

    def progress(event):
        nonlocal last_progress
        now = monotonic()
        if now - last_progress >= 3:
            workspace_volume.check(c=config)
            _atomic_json(destination.parent / "progress.json", {
                "contract": "paper_ledger_recovery_progress_v1", "operation_id": plan["operation_id"],
                "state": "verifying_original_backup_not_applied", **event,
                "recorded_at": datetime.now(TAIPEI).isoformat()})
            last_progress = now
    # pack helper publishes no manifest until every decompressed original byte
    # has passed independent SHA-256 / member-set / CRC verification.
    manifest = prepare_archive(live, destination, progress=progress, expected_observation=observation)
    workspace_volume.check(c=config)
    _atomic_json(destination.parent / "progress.json", {
        "contract": "paper_ledger_recovery_progress_v1", "operation_id": plan["operation_id"],
        "state": "original_backup_full_readback_verified_not_applied",
        "logical_bytes": manifest["logical_bytes"], "archive_bytes": manifest["archive_bytes"],
        "recorded_at": datetime.now(TAIPEI).isoformat()})
    return {"path": str(destination), "manifest": manifest, "reservation": lease,
            "backing_volume": backing, "maximum_growth_bytes": growth}


def apply_plan(live: Path, plan, *, recorded_at: datetime, compact_recovery=False,
               research_cost_evidence=None, candidate_validator=None, recording_clock=None):
    return apply_plans(live, [plan], recorded_at=recorded_at, compact_recovery=compact_recovery,
                       research_cost_evidence=research_cost_evidence,
                       candidate_validator=candidate_validator, recording_clock=recording_clock)


def _verify_unrouted_batch(live, state, plans, *, canonical, recorded_at):
    """Fail closed if the original broker or local journal can own a residual."""
    import sqlite3

    from stockagent.live.tw_day_trade_broker_first import LEDGER_FIELD
    from stockagent.live.tw_day_trade_dashboard import _rows_for_sessions
    from stockagent.live.tw_stock_simulation_execution import BROKER_JOURNAL_NAME

    selected = {key for plan in plans for key in plan["markets"]}
    for market in selected:
        mode = state["modes"][market]
        if (mode.get(LEDGER_FIELD) or any(mode.get(key) for key in (
                "ledger_state_divergence", "pending_entry_shares", "pending_reduction_shares",
                "entry_retry_pending_commit", "research_terminal_pending_commit"))
                or any(order.get("status") in {"working", "waiting_source"}
                       for key in ("pending_entry_orders", "pending_reduction_orders")
                       for order in (mode.get(key) or {}).values())):
            raise ValueError("a requested close account still has an independent execution obligation")
    path = live / BROKER_JOURNAL_NAME
    if canonical or path.exists() or path.is_symlink():
        if path.is_symlink() or not path.is_file():
            raise ValueError("native simulation journal identity is missing")
        tables = ("intents", "fills", "events", "broker_first_routes", "broker_first_cancels")
        with sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2) as db:
            db.execute("BEGIN")
            keys = set(row[0] for row in db.execute("SELECT key FROM meta"))
            if not {"schema", "account", "journal_id"}.issubset(keys) or any(
                    db.execute(f"SELECT EXISTS (SELECT 1 FROM {table})").fetchone()[0] for table in tables):
                raise ValueError("batch fallback requires a verified empty native execution journal")
    watched = {(row["market"], row["position_id"]) for plan in plans for row in plan["entries"]}
    fills = live / "fills.jsonl"
    if not fills.is_file():
        raise ValueError("original local fills journal is missing")
    sig = fills.stat()
    generation = (sig.st_dev, sig.st_ino, sig.st_size, sig.st_mtime_ns, sig.st_ctime_ns)
    # Include later rows too: a retained settlement may have been recovered
    # after its session. A date match alone cannot prove a unique disposition.
    start = min(date.fromisoformat(plan["session_date"]) for plan in plans)
    end = recorded_at.astimezone(TAIPEI).date()
    if end < start:
        raise ValueError("recovery clock precedes the original sessions")
    days = tuple((start + timedelta(days=n)).isoformat() for n in range((end - start).days + 1))
    rows = _rows_for_sessions(fills, days, None)
    for records in rows.values():
        for record in records:
            if (record.get("market"), record.get("position_id")) not in watched:
                continue
            purpose = str(record.get("purpose") or "")
            if (record.get("broker_fill") is True or record.get("terminal_close_receipt") or record.get("counterfactual_settlement")
                    or purpose.endswith("paper_settlement") or purpose in {
                        "closing_auction", "terminal_close", "research_terminal_close",
                        "manual_official_close_settlement", "manual_last_traded_price_settlement"}):
                raise ValueError("a residual already has retained terminal or broker evidence")
    end = fills.stat()
    if (end.st_dev, end.st_ino, end.st_size, end.st_mtime_ns, end.st_ctime_ns) != generation:
        raise OSError("original fills journal changed during exact-date reconciliation")


def _untouched_accounts(before, after, selected):
    """Compare the entire non-target book; only the private clone location may differ."""
    from scripts.audit_tw_day_trade_restart import mode_values

    if before.keys() != after.keys() or not selected <= before.keys():
        raise ValueError("unrelated paper account roster changed")
    def unaffected(modes):
        return mode_values({"modes": {m: v for m, v in modes.items() if m not in selected}},
                           isolated_restore=True)
    if unaffected(before) != unaffected(after):
        raise ValueError("unrelated paper account changed during settlement")
    return {market: sum(bool(p["signed_shares"]) for p in mode["positions"].values())
            for market, mode in before.items() if market not in selected}


def verify_split_result(batch, preview):
    """The approved dry run and actual candidate must agree down to the lot and expense."""
    scope = preview["split"]
    selected = set(scope["selected"])
    expected = preview["accounting_preview"]["modes"]
    if (not selected or set(expected) != selected or not scope["excluded_accounts"]
            or not selected.isdisjoint(scope["excluded_accounts"])
            or batch["simulation_only"] is not True or batch["production_order_possible"] is not False
            or batch["markets"] != sorted(selected) or batch["remaining_count"] != 0
            or batch["untouched_position_counts"] != scope["excluded_accounts"]
            or batch["ledger_remaining_count"] != sum(scope["excluded_accounts"].values())
            or set(batch["ending_equity_twd"]) != selected):
        raise ValueError("split changed the approved residual scope")
    seen = set()
    for source, op in zip(scope["plans"], batch["operations"], strict=True):
        if (any(source[k] != op[k] for k in ("operation_id","session_date","markets","entries"))
                or op["minute_endpoints"]["regular_grid_minutes"] != dict.fromkeys(source["markets"], 270)):
            raise ValueError("split changed source identity or minute coverage")
        for item, actual in zip(source["entries"], op["rows"], strict=True):
            identity = item["market"], item["position_id"]
            if identity in seen or identity[0] not in selected or any(actual[k] != v for k,v in item.items()):
                raise ValueError("split changed or duplicated an approved position")
            seen.add(identity)
    if len(seen) != batch["settle_count"] or len(seen) != preview["exact_retention"]["candidate_paper_settlements"]:
        raise ValueError("split settlement count changed")
    for market, check in expected.items():
        rows = [r for op in batch["operations"] for r in op["rows"] if r["market"] == market]
        if (not rows or len(rows) != check["paper_settlements"] or check["regular_minutes"] != 270
                or check["remaining_positions"] or check["performance_withheld"]):
            raise ValueError("split per-account readback is incomplete")
        for key in ("net_pnl_twd", "exit_fee_and_tax_twd", "conversion_cost_reversed_twd", "research_expense_twd"):
            target = "closing_net_pnl_delta_twd" if key == "net_pnl_twd" else key
            if not math.isclose(math.fsum(r.get(key, 0.) for r in rows), check[target], rel_tol=0., abs_tol=1e-7):
                raise ValueError("split monetary delta changed: " + target)


def apply_plans(live: Path, plans, *, recorded_at: datetime, compact_recovery=False,
                research_cost_evidence=None, candidate_validator=None, recording_clock=None,
                independently_restored=None, retained_replays=(), prepare_with_retained_rights=(),
                split_preview=None):
    """Qualify disjoint dated closes and optional retained replays; exchange once."""
    from stockagent.live.paper_mode_snapshot import read_paper_state
    plans = tuple(plans)
    retained_replays = tuple(retained_replays)
    protected = tuple(prepare_with_retained_rights)
    if not plans:
        raise ValueError("at least one dated settlement plan is required")
    multiple = len(plans) > 1
    if independently_restored is not None and not (multiple and compact_recovery and candidate_validator):
        raise ValueError("a reused independent restore requires a verified, multi-account close and final acceptance")
    if retained_replays and independently_restored is None:
        raise ValueError("retained replays require an independently restored compact batch and final acceptance")
    if protected and (independently_restored is None or retained_replays):
        raise ValueError("protected-rights postimage preparation requires its own full independent before-image")
    if split_preview is not None and (
            independently_restored is None or protected or retained_replays
            or split_preview.get("live_financial_content_verified_against_D") is not True
            or split_preview.get("unrouted_batch_verified") is not True
            or split_preview.get("ledger_modified") is not False
            or split_preview.get("accounting_preview", {}).get("applied") is not False
            or tuple(split_preview["split"]["plans"]) != plans):
        raise ValueError("split requires a verified independent exact-scope paper preview")
    if any(plan.get("retained_pending_rights") for plan in plans):
        raise ValueError("plan price or scope must be the complete before-image; supply exact retention separately")
    op_ids = [p["operation_id"] for p in plans]
    primary = plans[0]
    if multiple:
        scopes = [k for p in plans for k in p["markets"]]
        if (not all(p["markets"] and p["entries"] and not p["blocked"] and
                    p["contract"] in (CONTRACT, PRIOR_RESEARCH_CONTRACT)
                    and not p.get("unwritten_commit_aborts") and not p["last_traded_price_for"] for p in plans)
                or len(scopes) != len(set(scopes)) or len(op_ids) != len(set(op_ids))
                or research_cost_evidence is not None or not compact_recovery):
            raise ValueError("a close batch needs distinct markets, exact closes and a compact verified before-image")
    elif not primary["entries"]:
        return {"status": "no_priced_residuals", "remaining_count": len(primary["blocked"])}
    canonical = live.resolve() == (REPO_ROOT / "artifacts/live/tw_day_trade_simulation").resolve()
    if canonical:
        require_enrolled_rights_retention(plans, protected)
    with ExitStack() as stack:
        stack.enter_context(_acquire_engine_lock(live))
        stack.enter_context(minute_curve_write_lock(live))
        current_state = read_paper_state(live / "state.json")
        original_commit = None
        if multiple and canonical:
            from stockagent.live.paper_mode_commit import pending
            from stockagent.live.tw_day_trade_service_sync import capture_committed_paper_inputs

            original_commit, committed, _ = capture_committed_paper_inputs(live)
            if committed != current_state or pending(live) is not None:
                raise ValueError("original native ACK or financial decision is not reconciled")
        initial_fingerprint = book_fingerprint(current_state)
        for plan in plans:
            if initial_fingerprint != plan["book_fingerprint"]:
                raise ValueError("live book changed; replan required")
            for source in plan["sources"]:
                if _sha256(Path(source["path"])) != source["sha256"]:
                    raise ValueError("official source changed")
            verified = make_plan(live, Path(plan["raw_root"]), date.fromisoformat(plan["session_date"]),
                                 last_traded_price_for=plan["last_traded_price_for"], markets=plan.get("markets", ()),
                                 abort_unwritten_for=[p["market"] for p in plan.get("unwritten_commit_aborts", [])],
                                 research_residual_symbol=plan.get("research_residual_symbol"))
            if not _same_official_plan(plan, verified):
                raise ValueError("plan price or scope differs from the official source and current book")
            if (plan["contract"] != PRIOR_RESEARCH_CONTRACT and research_cost_evidence is None
                    and any(current_state["modes"][entry["market"]]
                    .get("research_short_limit_up_close_penalty_rate") for entry in plan["entries"])):
                raise ValueError("research source-cost evidence is required before recovery allocation")
        selected = {market for plan in plans for market in plan.get("markets", current_state["modes"])}
        if multiple and canonical and not retained_replays:
            intact = _untouched_accounts(current_state["modes"], current_state["modes"], selected)
            if any(intact.values()) and split_preview is None:
                raise ValueError("nonflat unselected accounts require the exact split preview")
            if split_preview is not None and intact != split_preview["split"]["excluded_accounts"]:
                raise ValueError("split excluded account set changed")
        bound = {}
        if retained_replays:
            from scripts import apply_tw_day_trade_retained_replays as retained
            bound = retained.pin(live, current_state, retained_replays)
            if selected.intersection(bound):
                raise ValueError("original-day close and retained replay overlap an account")
            selected.update(bound)
        execution_plans = plans
        protected_markets = set()
        if protected:
            from scripts.check_tw_day_trade_recovery_scopes import partition_protected_closes, partition, _positions
            partition(_positions(current_state["modes"]), [[(e["entry_session_date"],e["market"],e["position_id"],
                e["symbol"],e["signed_shares"]) for e in p["entries"]] for p in plans])
            execution_plans = tuple(partition_protected_closes(plans, protected))
            protected_markets = {r["market"] for r in protected}
        identities = [*(p["operation_id"] for p in execution_plans), *(f"{market}:{p['session_date']}:{p['source_proof_sha256']}"
                                  for market, p in sorted(bound.items()))]
        batch_id = ("multi-close:" + hashlib.sha256("\n".join(identities).encode()).hexdigest()[:16]
                    if multiple else op_ids[0])
        if multiple:
            _verify_unrouted_batch(live, current_state, plans, canonical=canonical, recorded_at=recorded_at)
        from stockagent.live.paper_recovery import (
            inventory, clone_candidate, recovery_growth_bounds, validate_shared_observations,
        )
        from stockagent.live import paper_journal
        observation = inventory(live) if compact_recovery and independently_restored is None else None
        bounds = (recovery_growth_bounds(observation, allocation_unit=os.statvfs(live).f_frsize)
                  if observation is not None else None)
        capacity = {"state": "not-enrolled"}
        # CLI resolves state-dir, while the public compatibility path may be
        # a symlink into service_data. Both names refer to the protected book;
        # neither spelling may bypass physical backing/reservation admission.
        if canonical:
            # This repairs the protected service ledger, not a new acquisition
            # batch. Reuse the SAME filesystem leases/backing-volume proof and
            # configured 25-GiB service floor; acquisition's extra research
            # buffer is intentionally not borrowed as a ledger restriction.
            from stockagent.data_sync.cache_capacity import (
                _admit_backing_volume, _control_directory, load_capacity_policy,
            )
            from stockagent.data_sync.completed_forward_capacity import reserve_capacity
            policy = load_capacity_policy()
            # Corrections append a few marks; they no longer create a second
            # complete marks projection during endpoint replacement.
            if independently_restored is not None:
                # The full C candidate is already admitted and materialized.
                # This reservation is for private projections and 458
                # append-only adjustments, not for the discarded raw copy.
                growth = (1 << 30) + (live / "state.json").stat().st_size * (len(plans) + 2) * 4
            elif bounds is not None:
                growth = bounds["clone_bytes"]
            else:
                growth = 1024**3
                for member in live.rglob("*"):
                    if member.is_symlink():
                        raise ValueError("redirected ledger member cannot enter a recovery clone")
                    if member.is_file():
                        growth += member.stat().st_size
            controls = _control_directory(f"filesystem-{live.stat().st_dev}")
            if controls.stat().st_dev != live.stat().st_dev:
                raise ValueError("recovery capacity controls are on another filesystem")
            token = hashlib.sha256((str(live) + batch_id).encode()).hexdigest()
            guest_reserve = policy["minimum_free_bytes"]
            if multiple:
                volume = os.statvfs(live)
                guest_reserve = max(guest_reserve, (volume.f_blocks * volume.f_frsize + 19) // 20)
            reservation = stack.enter_context(reserve_capacity(controls, key=token,
                maximum_growth_bytes=growth, capacity_bytes=2**63 - 1,
                minimum_free_bytes=guest_reserve))
            backing = _admit_backing_volume(live, growth + reservation["other_reserved_growth_bytes"]
                + reservation["control_bytes"] + policy["minimum_free_bytes"])
            capacity = {"state": "admitted", "contract": "paper_ledger_recovery_capacity_v1",
                        "maximum_growth_bytes": growth, "reservation": reservation,
                        "backing_volume": backing, "guest_reserve_bytes": guest_reserve,
                        "data_paths_removed": 0}
        staging = Path(tempfile.mkdtemp(prefix="official-close-settlement-", dir=live.parent))
        if independently_restored is not None:
            recovery = independently_restored(live,current_state,batch_id)
            if split_preview is not None and recovery["D_ref"] != split_preview["D_restore"]:
                raise ValueError("split preview and independent recovery image differ")
            candidate = Path(recovery["candidate"])
            if (recovery["contract"] != "D_fixed_paper_restore_for_atomic_close_v1"
                    or recovery["independent_archive_readback"] is not True
                    or (canonical and not candidate.is_relative_to(REPO_ROOT/"artifacts/operations"))
                    or candidate.resolve(strict=True) != candidate or not candidate.is_dir()
                    or candidate.is_relative_to(live) or live.is_relative_to(candidate)
                    or candidate.stat().st_dev != live.stat().st_dev
                    or read_paper_state(candidate/"state.json") != current_state
                    or (candidate/"signals.jsonl").samefile(live/"signals.jsonl")):
                raise ValueError("supplied D restore is not the same committed book in a private C sibling")
            signal_binding = (paper_journal._pointer(candidate/"signals.jsonl"),
                              paper_journal._generation((candidate/"signals.jsonl").lstat()))
            signal_origin = paper_journal._pointer(live/"signals.jsonl")
            if (signal_binding[0]["head"]!=signal_origin["head"]
                    or signal_binding[0]["sealed_prefix_bytes"]!=signal_binding[1][2]
                    or signal_binding[0]["source_generation"]!=list(signal_binding[1])):
                raise ValueError("independent restore must retain the exact fully verified signal head")
            original_restored_files = inventory(candidate)["files"]
        else:
            recovery = (_prepare_compact_recovery(stack, live, {"operation_id": batch_id}, observation,
                                                  growth=bounds["archive_bytes"])
                        if bounds is not None else None)
            candidate = staging / "ledger"
        scanned = next(iter(primary.get("unwritten_commit_aborts", [])), {}).get("journals", {})
        archived_files = recovery["manifest"]["files"] if recovery else {}
        before = {name: {"size": (live/name).stat().st_size,
                         "sha256": (archived_files[name]["sha256"] if name in archived_files else
                                    scanned[name]["sha256"] if name in scanned else _sha256(live/name))}
                  for name in LEDGERS if (live/name).exists()}
        before_modes = current_state["modes"]
        clone_proof = None
        if independently_restored is not None:
            journal_clone = recovery["journal_rebind"]
            D_clone = recovery.get("compact_live_clone")
            if D_clone is not None:
                # The independent rollback is the retained D image. The new
                # C sibling may share verified immutable/observation files.
                if D_clone.get("signal_detached_from_verified_D") is not True:
                    raise ValueError("compact D adoption lacks its detached signal proof")
                clone_proof = D_clone
        elif recovery:
            clone_proof = clone_candidate(live, candidate, recovery["manifest"])
        else:
            shutil.copytree(live, candidate, ignore=lambda directory,names: {
                name for name in names if Path(directory) == live and (name.startswith(".") or name.startswith("state.json.tmp.") or name == "quote_broker")})
        # A raw copy has new inode generations. Enrolled journals must verify
        # every retained byte against immutable chunks before engine recovery.
        if independently_restored is None:
            journal_clone = paper_journal.rebind_cloned_journals(live, candidate)
        stack.enter_context(_acquire_engine_lock(candidate))
        # Large before-image work is not the time the financial correction is
        # recorded. Operational callers sample the real clock here; explicit
        # deterministic/offline callers retain their supplied clock.
        recorded_at = recording_clock() if recording_clock is not None else recorded_at
        operations = []
        current_candidate = current_state
        for plan in execution_plans:
            private_plan = plan
            if multiple:
                # The original plans were verified under the live lease. Only
                # the private whole-book fence changes after a disjoint batch.
                if any(book_fingerprint({"modes": {market: current_candidate["modes"][market]}})
                       != book_fingerprint({"modes": {market: before_modes[market]}})
                       for market in plan["markets"]):
                    raise ValueError("an earlier operation changed a later closing account")
                private_plan = {**plan, "book_fingerprint": book_fingerprint(current_candidate)}
            result = reconcile_candidate(candidate, private_plan, recorded_at=recorded_at,
                                         research_cost_evidence=research_cost_evidence)
            held = plan.get("retained_pending_rights", [])
            if result["remaining_count"] != len(plan["blocked"]) + len(held):
                raise ValueError("unexpected residual count")
            if multiple and (set(result["minute_endpoints"]["missing"]) != {r["market"] for r in held}
                    or result["minute_endpoints"]["regular_grid_minutes"] != dict.fromkeys(plan["markets"], 270)):
                raise ValueError("a dated batch member lacks its exact 270-point closing grid")
            for m in protected_markets:
                result["ending_equity_twd"][m] = None
            operations.append({**plan, **result})
            if multiple:
                current_candidate = read_paper_state(candidate / "state.json")
        continuations = retained.append(candidate, bound, recorded_at=recorded_at) if bound else {}
        if clone_proof:
            validate_shared_observations(live, candidate, clone_proof)
        for name, proof in before.items():
            if independently_restored is not None and name=="signals.jsonl":
                if signal_binding != (paper_journal._pointer(candidate/name),
                                      paper_journal._generation((candidate/name).lstat())):
                    raise ValueError("the independently decoded original signal stream changed")
                continue
            if clone_proof and name in clone_proof["shared_generations"]:
                # Exact source generations survived this known no-signal-write
                # operation, and the complete prefix was independently read
                # from the original archive. Do not re-read 134 GB a third time.
                continue
            if _prefix_hash(candidate/name, proof["size"]) != proof["sha256"]:
                raise ValueError(f"original ledger prefix changed: {name}")
        after = read_paper_state(candidate / "state.json")
        untouched = _untouched_accounts(before_modes, after["modes"], selected)
        for entry in (entry for plan in execution_plans for entry in plan["entries"]):
            p = after["modes"][entry["market"]]["positions"][entry["position_id"]]
            if p["signed_shares"] != 0 or p["exit_price"] != entry["price"]:
                raise ValueError("settlement quantity/price mismatch")
        if protected:
            before_lots = {(r["market"],r["position_id"]):before_modes[r["market"]]["positions"][r["position_id"]]
                           for r in protected}
            remaining_lots = {(m,k):p for m,mode in after["modes"].items() for k,p in mode["positions"].items()
                              if p.get("signed_shares")}
            if before_lots != remaining_lots or any(
                    not after["modes"][m]["manual_close_settlement"].get("valuation_withheld") for m in protected_markets):
                raise ValueError("full candidate changed a protected lot or exposed an unverified return")
        # A flat *batch* is not a flat *ledger*. Do not publish unrelated
        # valuations (in particular an account with a pending rights election).
        if multiple:
            for op in operations:
                for market in untouched:
                    op["ending_equity_twd"].pop(market, None)
        combined = ({"contract":("isolated_official_close_with_pending_rights_v1" if protected else
                                  "retained_replay_and_paper_close_atomic_batch_v1" if bound
                                else "user_authorized_official_close_paper_settlement_batch_v1"),
                     "operation_id":batch_id,"markets":sorted(selected),"operations":operations,
                     "simulation_only":True,"production_order_possible":False,
                     "settle_count":sum(op["settle_count"] for op in operations)
                                    + sum(p["positions"] for p in continuations.values()),"remaining_count":len(protected),
                     "untouched_position_counts":untouched,
                     "ledger_remaining_count":sum(untouched.values()) + len(protected),
                     "ending_equity_twd":{market:None if market in protected_markets else after["modes"][market]["total_equity_twd"]
                                          for market in sorted(selected)},
                     **({"retained_pending_rights":list(protected),
                         "performance_withheld_markets":sorted(protected_markets),"applied":False} if protected else {}),
                     **({"retained_replays": continuations} if continuations else {})}
                    if multiple else operations[0])
        audit = {**combined, "status": ("private_retained_rights_postimage_not_applied" if protected
                                        else "applied_with_missing_closes" if primary["blocked"] else "applied"),
                 "recorded_at": recorded_at.isoformat(), "rollback_directory": str(candidate),
                 "original_ledger_prefixes": before, "strategy_changed": False,
                 "capacity_admission": capacity}
        if recovery:
            audit["recovery_backup"] = {k: v for k, v in recovery.items()
                                       if k not in {"manifest", "compact_live_clone"}}
            # The full immutable inventory is in the verified backup manifest.
            # Do not repeat tens of thousands of CAS inode tuples in every
            # settlement receipt and projection.
            compact_clone_proof = {}
            if clone_proof:
                compact_clone_proof = {k: v for k, v in clone_proof.items() if k != "shared_generations"}
                compact_clone_proof.update(shared_file_count=len(clone_proof["shared_generations"]),
                    shared_generation_sha256=hashlib.sha256(json.dumps(clone_proof["shared_generations"],
                        sort_keys=True).encode()).hexdigest())
            audit["recovery_backup"].update(archive_sha256=recovery["manifest"]["archive_sha256"],
                independent_archive_readback=True, logical_bytes=recovery["manifest"]["logical_bytes"],
                archive_bytes=recovery["manifest"]["archive_bytes"], journal_clone_rebind=journal_clone, **compact_clone_proof)
            audit["rollback_directory_is_independent"] = independently_restored is not None and clone_proof is None
        receipts = candidate / "settlement_receipts"
        previous = candidate / "official_close_settlement_receipt.json"
        if previous.exists():
            prior = json.loads(previous.read_text())
            _atomic_json(receipts / f"{prior['operation_id'].replace(':', '-')}.json", prior)
        shared_receipt = {key:value for key,value in audit.items() if key in (
            "status", "recorded_at", "rollback_directory", "original_ledger_prefixes", "strategy_changed",
            "capacity_admission", "recovery_backup", "rollback_directory_is_independent")}
        for operation in operations:
            receipt = {**operation, **shared_receipt}
            _atomic_json(receipts / f"{operation['operation_id'].replace(':', '-')}.json", receipt)
            _atomic_json(candidate / "paper_close_settlement_receipt.json", receipt)
            if operation["contract"] == CONTRACT:
                _atomic_json(candidate / "official_close_settlement_receipt.json", receipt)
        if multiple:
            _atomic_json(receipts / f"{batch_id.replace(':', '-')}.json", audit)
        _atomic_json(staging / "receipt.json", audit)
        from stockagent.live.tw_day_trade_service_sync import (
            committed_paper_read_guard, load_service_sync, paper_journal_generations,
        )
        with committed_paper_read_guard(candidate):
            sync = load_service_sync(candidate)
            if (sync is None or sync.get("journal_generations") != paper_journal_generations(candidate)
                    or sync.get("ledger_integrity_ready") is not True):
                raise ValueError("close candidate lacks its exact durable financial ACK")
        if split_preview is not None:
            verify_split_result(audit, split_preview)
        if candidate_validator is not None:
            # Operational callers may require the exact pinned runtime's own
            # restart/readback acceptance too. Rejection retains BOTH roots
            # and the independent archive; it never exchanges the live book.
            candidate_validator(candidate, audit)
        if multiple:
            _verify_unrouted_batch(live, current_state, plans, canonical=canonical, recorded_at=recorded_at)
        if bound:
            retained.verify_pins(bound)
        if clone_proof:
            validate_shared_observations(live, candidate, clone_proof)
        # Both paths stay available after exchange; no original file is deleted.
        if independently_restored is not None:
            current_files = inventory(candidate)["files"]
            unchanged = frozenset(name for name,proof in original_restored_files.items()
                                  if current_files.get(name)==proof)
            _sync_tree(candidate,verified_unchanged_paths=unchanged)
        elif clone_proof:
            _sync_tree(candidate, verified_unchanged_paths=frozenset(clone_proof["shared_generations"]))
        else:
            _sync_tree(candidate)
        if clone_proof:
            validate_shared_observations(live, candidate, clone_proof)
        if original_commit is not None:
            # Disk sync and exact source checks can take time. Keep the final
            # exchange fenced on the same durable commit that admitted repair.
            if (load_service_sync(live) != original_commit or pending(live) is not None
                    or paper_journal_generations(live) != original_commit["journal_generations"]):
                raise ValueError("the original durable paper commit advanced before exchange")
        if protected:
            # The generic flat-book installer has no authority to consume this
            # postimage. Keep it private for independent native/UI readback;
            # merely loading it (or having an HTTP 200) never exchanges the ledger.
            return {**audit, "candidate": str(candidate), "published": False}
        exchange_path = candidate
        if independently_restored is not None:
            from scripts.prepare_tw_day_trade_d_adoption import atomic_candidate_path
            exchange_path = atomic_candidate_path(live, candidate, repo_root=REPO_ROOT)
        _exchange_directories(live, exchange_path)
        for parent in (live.parent, candidate.parent):
            descriptor = os.open(parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
        return audit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, default=Path("artifacts/live/tw_day_trade_simulation"))
    parser.add_argument("--raw-root", type=Path, default=Path("data_tw_public/raw"))
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--additional-plan", type=Path, action="append", default=[],
                        help="Apply disjoint dated plans with one compact rollback image and atomic exchange.")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--compact-recovery", action="store_true",
                        help="Verified lossless E rollback pack plus selective sibling copy; preserve all raw history")
    parser.add_argument("--research-cost-evidence", type=Path,
                        help="Pinned independent research-cost report; zero-cost proof only for this manual ABI")
    parser.add_argument("--only-market", action="append", default=[],
                        help="Settle only these named paper accounts; preserve retired accounts unchanged.")
    parser.add_argument("--research-residual-symbol",
                        help="Prepare a prior-session research settlement for this sole residual of --only-market.")
    parser.add_argument("--confirm-counterfactual-settlement", action="store_true")
    parser.add_argument("--last-traded-price-for", action="append", default=[], metavar="SYMBOL",
                        help="Explicit fallback only for this residual symbol when today's official close is absent")
    parser.add_argument("--abort-unwritten-for", action="append", default=[], metavar="MARKET",
                        help="Explicitly reconcile a wholly unwritten interrupted paper commit before closing this account")
    args = parser.parse_args()
    if args.additional_plan and (not args.apply or not args.compact_recovery):
        parser.error("additional plans require guarded --apply --compact-recovery")
    if args.apply:
        if not args.confirm_counterfactual_settlement:
            parser.error("explicit counterfactual settlement confirmation required")
        plan = json.loads(args.plan.read_text())
        if plan["contract"] not in (CONTRACT, LAST_PRICE_CONTRACT, PRIOR_RESEARCH_CONTRACT) or plan["session_date"] != str(args.date):
            raise ValueError("plan contract/date mismatch")
        plans = [plan, *(json.loads(path.read_bytes()) for path in args.additional_plan)]
        result = apply_plans(args.state_dir.resolve(), plans, recorded_at=datetime.now(TAIPEI),
                            compact_recovery=args.compact_recovery,
                            recording_clock=lambda: datetime.now(TAIPEI),
                            research_cost_evidence=(json.loads(args.research_cost_evidence.read_bytes())
                                if args.research_cost_evidence else None))
        print(json.dumps({k: result.get(k) for k in ("status", "settle_count", "remaining_count", "rollback_directory", "ending_equity_twd")}, ensure_ascii=False))
    else:
        plan = make_plan(args.state_dir.resolve(), args.raw_root, args.date,
                         last_traded_price_for=args.last_traded_price_for, markets=args.only_market,
                         abort_unwritten_for=args.abort_unwritten_for,
                         research_residual_symbol=args.research_residual_symbol,
                         capture_planning_snapshot=bool(args.research_residual_symbol))
        _atomic_json(args.plan, plan)
        print(json.dumps({"settle_count": plan["settle_count"], "blocked_count": plan["blocked_count"],
                          "blocked_symbols": sorted({e["symbol"] for e in plan["blocked"]}), "plan": str(args.plan)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
