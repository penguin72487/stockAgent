"""Bind and append completed, inventory-only TW paper replay suffixes.

Only the existing offline settlement transaction may publish the resulting
candidate. This module does not take a deployment lease or exchange a root.
"""
from collections import Counter
from copy import deepcopy
from datetime import date, datetime, time, timedelta
import math
from pathlib import Path

from scripts import prepare_finmind_tw_day_trade_repair_source as source
from scripts import repair_tw_day_trade_flat_opening as paper
from scripts.prepare_tw_day_trade_scoped_repair_batch import _append_pinned
from scripts.replay_tw_day_trade_interrupted_session import (
    INTERRUPTED_TARGETS_REPLAY_CONTRACT, execution_publications, journal, verify_day_grid,
)
from stockagent.live.paper_mode_snapshot import read_paper_state
from stockagent.live.tw_day_trade_broker_first import LEDGER_FIELD
from stockagent.live.tw_day_trade_dashboard import _rows_for_sessions

JOURNALS = ("orders.jsonl", "fills.jsonl", "events.jsonl", "marks.jsonl")
RETAINED = ("orders.jsonl", "fills.jsonl", "marks.jsonl")


def _read_pin(item):
    path = Path(item["path"])
    if source._pin(path) != item:
        raise ValueError(f"retained replay proof changed: {path}")
    return path


def _verified_exit_count(rows, before, day, cutoff, *, market, source_proof):
    """Disallow new entries, duplicate executions and any non-paper claim."""
    shares = {pid: abs(p["signed_shares"]) for pid, p in before["positions"].items() if p["signed_shares"]}
    keys, disposed = set(), Counter()
    close = datetime.combine(day, time(13, 30), tzinfo=paper.TAIPEI)
    for row in rows:
        pid = row["position_id"]
        size = row["quantity"]
        stamp = datetime.fromisoformat(row["fill_at"])
        recorded = datetime.fromisoformat(row["recorded_at"])
        key = pid, row["order_id"], stamp, size, row["price"], row["purpose"]
        if (row["market"] != market or row["session_date"] != str(day) or pid not in shares or key in keys
                or row["purpose"] in {"entry", "entry_rebalance", "entry_retry"}
                or "entry_fee_allocated_twd" not in row or "net_pnl_twd" not in row
                or type(size) is not int or size <= 0 or not math.isfinite(row["price"]) or row["price"] <= 0
                or (row.get("historical_execution_continuation") or {}).get("source_proof_sha256") != source_proof
                or row.get("simulation_replay") is not True or row.get("simulation_only") is not True
                or row.get("broker_fill") is not False or row.get("exchange_fill") is not False
                or row.get("exchange_match_at") is not None or not cutoff < stamp <= close
                or stamp.utcoffset() != timedelta(hours=8) or recorded <= close):
            raise ValueError("an inventory continuation row is not a uniquely proven paper exit")
        keys.add(key)
        disposed[pid] += size
    if disposed != shares:
        raise ValueError("retained replay does not dispose the original shares exactly once")
    return len(shares)


def pin(live, before, directories):
    """Prove exact sources, original financial snapshots and dated prefixes."""
    result = {}
    operations = (paper.ROOT / "artifacts/operations").resolve(strict=True)
    for root in directories:
        root = root.resolve(strict=True)
        if not root.is_relative_to(operations):
            raise ValueError("retained replay must come from private operations")
        receipt_pin = source._pin(root / "candidate.json")
        evidence_pin = source._pin(root / "sources.json")
        receipt, evidence = (source._json(Path(p["path"])) for p in (receipt_pin, evidence_pin))
        digest = paper._digest(evidence)
        if (receipt["contract"] != INTERRUPTED_TARGETS_REPLAY_CONTRACT or receipt["source_proof_sha256"] != digest
                or receipt["ledger_modified"] is not False or receipt["broker_orders"] != 0
                or receipt["original_fills_unchanged"] is not True or receipt["reconstructed_signal_versions"] != 0):
            raise ValueError("expected an independently verified retained-inventory replay")
        for item in (*evidence["source_pins"], evidence["original_snapshot"]):
            _read_pin(item)
        orig = source._json(_read_pin(evidence["original_snapshot"]))
        day = date.fromisoformat(receipt["session_date"])
        if orig["session_date"] != str(day) or orig["commit"] != evidence["commit"]:
            raise ValueError("original replay accounting and receipts are from different snapshots")
        dated = {name: _rows_for_sessions(live / name, [str(day)], None).get(str(day), ()) for name in RETAINED}
        for market, proof in receipt["modes"].items():
            old = before["modes"][market]
            old_projections = {name: [r for r in orig["journals"][name] if r.get("market") == market] for name in RETAINED}
            if (market in result or proof["status"] != "validated_private_candidate" or proof["remaining_shares"] != 0
                    or old.get(LEDGER_FIELD) or old.get("pending_reduction_shares") or old.get("ledger_state_divergence")
                    or old != orig["modes"][market] or paper._digest(old) != evidence["original_mode_sha256"][market]
                    or any([r for r in rows if r.get("market") == market] != old_projections[name] for name, rows in dated.items())
                    or execution_publications(old, day)[0] != orig["intraday_publications"][market]):
                raise ValueError("retained market, original decision, or dated journal prefix changed")
            members = {}
            account_dir = root / market / "candidate"
            for item in proof["candidate_files"]:
                path = _read_pin(item)
                if path.parent != account_dir or path.name in members:
                    raise ValueError("misdirected or repeated replay candidate member")
                members[path.name] = item
            if set(members) != {*JOURNALS, "state.json"}:
                raise ValueError("missing or excess replay candidate members")
            state = read_paper_state(account_dir / "state.json", use_cache=False)
            next_mode = deepcopy(state["modes"][market])
            context = next_mode["historical_execution_continuation"]
            cutoff = datetime.fromisoformat(context["completed_after"])
            marks = journal(account_dir / "marks.jsonl")
            grid = verify_day_grid(old_projections["marks.jsonl"], marks, market, day, cutoff)
            fills = journal(account_dir / "fills.jsonl")
            count = _verified_exit_count(fills, old, day, cutoff, market=market, source_proof=digest)
            economics = proof["independent_retained_inventory_check"]["markets"][market]
            if (grid != proof["day_grid"] or count != proof["original_open_positions"]
                    or count != economics["disposed_positions"] or len(fills) != proof["replay_fills"]
                    or next_mode["total_equity_twd"] != proof["ending_equity_twd"]
                    or next_mode["total_equity_twd"] != marks[-1]["total_equity_twd"]
                    or next_mode["signal_id"] != old["signal_id"] or next_mode["session_date"] != str(day)
                    or next_mode.get(LEDGER_FIELD) or next_mode.get("pending_entry_shares")
                    or next_mode.get("pending_reduction_shares") or any(p["signed_shares"] for p in next_mode["positions"].values())
                    or any(r.get("market") != market for name in ("orders.jsonl", "events.jsonl")
                           for r in journal(account_dir / name))
                    or any(next_mode.get(k) != old.get(k) for k in ("checkpoint_fingerprint", "config_fingerprint"))):
                raise ValueError("retained replay no longer matches the economic and minute oracle")
            # Replay rules are past-session evidence, not a change to the next
            # opening's order routing or model contract.
            for key in ("entry_fill_policy", "entry_fill_contract", "executed_positions_path"):
                if key in old:
                    next_mode[key] = old[key]
                else:
                    next_mode.pop(key, None)
            result[market] = {"original": old, "mode": next_mode, "members": members, "session_date": str(day),
                "positions": count, "paper_exit_rows": len(fills), "day_grid": grid, "source_proof_sha256": digest,
                "proof_pins": (receipt_pin, evidence_pin, evidence["original_snapshot"], *evidence["source_pins"])}
    if directories and not result:
        raise ValueError("retained replay has no markets")
    return result


def verify_pins(bound):
    files = {p["path"]: p for entry in bound.values() for p in (*entry["proof_pins"], *entry["members"].values())}
    for item in files.values():
        _read_pin(item)


def append(candidate, bound, *, recorded_at):
    """Append exact verified suffixes before the one final candidate ACK."""
    engine = paper.TwDayTradeSimulationEngine(candidate)
    if engine._broker_first_owner is not None:
        raise ValueError("offline replay may not attach a broker")
    for market, entry in bound.items():
        actual = dict(engine.state["modes"][market])
        original = entry["original"]
        # The native constructor rebinds precisely this projection path to
        # its isolated root; do not allow any other checkpoint differences.
        if actual.get("executed_positions_path") == str(candidate / "positions.json"):
            if "executed_positions_path" in original:
                actual["executed_positions_path"] = original["executed_positions_path"]
            else:
                actual.pop("executed_positions_path")
        if actual != original:
            raise ValueError("candidate retained account was changed before append")
    for market, entry in bound.items():
        for name in JOURNALS:
            pin = entry["members"][name]
            _append_pinned(Path(pin["path"]), candidate / name, pin["sha256"], lambda _: None)
        engine.state["modes"][market] = deepcopy(entry["mode"])
        engine._archive_mode_positions(engine.state["modes"][market], archived_at=recorded_at)
    engine._event("retained_inventory_paper_replays_committed", recorded_at=recorded_at,
                  sessions=sorted({p["session_date"] for p in bound.values()}), markets=sorted(bound),
                  simulation_only=True, production_order_possible=False)
    engine._persist(recorded_at)
    return {market: {k: entry[k] for k in ("session_date", "positions", "paper_exit_rows", "day_grid", "source_proof_sha256")}
            for market, entry in bound.items()}
