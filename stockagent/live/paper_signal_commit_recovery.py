"""Explicit offline recovery of a provably unwritten paper signal transaction.

An unmatched start is NOT automatically recoverable. The operator must hold the
paper writers, scan all three financial journals and reconcile FIFO cohorts.
The append-only abort event references that durable proof; startup only verifies
its small receipt, not another full historical scan on the opening hot path.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
from pathlib import Path
import base64
from datetime import datetime, time
from zoneinfo import ZoneInfo

CONTRACT = "verified_unwritten_paper_signal_abort_v1"
EVENT = "signal_commit_aborted_unwritten"
FINANCIAL_JOURNALS = ("signals.jsonl", "orders.jsonl", "fills.jsonl")
NO_EXECUTION_CONTRACT = "verified_unexecuted_paper_signal_reconciliation_v1"
NO_EXECUTION_EVENT = "signal_commit_reconciled_no_execution"
ARCHIVE_RECOVERY_CONTRACT = "source_verified_unexecuted_signal_archive_recovery_v1"
ARCHIVE_RECOVERY_REASON = "original_published_targets_recovered_unexecuted"


def economic_fingerprint(mode: dict) -> str:
    # Exclude liveness/quotes, never quantities, cash, targets or commit identity.
    fields = ("signal_id", "processed_signal_ids", "entry_completed_at", "session_date",
              "initial_capital_twd", "cumulative_realized_net_pnl_twd", "cumulative_carry_cost_twd",
              "cumulative_corporate_action_net_twd", "corporate_action_receivable_twd",
              "corporate_action_payable_twd", "positions", "pending_entry_orders")
    book = {k: mode.get(k) for k in fields}
    book["ledger_state_divergence"] = {
        k: (mode.get("ledger_state_divergence") or {}).get(k)
        for k in ("kind", "signal_id", "session_date")}
    return hashlib.sha256(json.dumps(book, sort_keys=True,
                                    allow_nan=False).encode()).hexdigest()


def _identity(stat):
    return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)


def _close(a, b, label):
    if not (math.isfinite(float(a)) and math.isfinite(float(b))
            and math.isclose(float(a), float(b), rel_tol=1e-10, abs_tol=1e-6)):
        raise ValueError(f"unwritten recovery accounting mismatch: {label}")


def build_no_execution_commit_proofs(root: Path, markets: list[str], day: str) -> list[dict]:
    """Offline read-only reconciliation, including managed execution journals.

    Unlike an *unwritten* abort, signal proposals and cancellation-only orders
    may exist. NO execution referencing the interrupted ID is permitted. Every
    current cohort and account realized PnL is independently matched to durable
    fills (and separately journalled nontrade book settlements). This does not
    repair, validate or discard malformed signal-archive observations.
    """
    from stockagent.live.paper_journal import layout_generations, open_paper_journal
    from stockagent.live.paper_mode_snapshot import read_paper_state
    from stockagent.live.tw_day_trade_simulation import _event_temporal_key

    root = root.resolve(strict=True)
    state = read_paper_state(root / "state.json")
    if state.get("simulation_only") is not True or state.get("production_order_possible") is not False:
        raise ValueError("recovery requires an exclusively paper ledger")
    if not markets or len(set(markets)) != len(markets) or not set(markets) <= state["modes"].keys():
        raise ValueError("invalid recovery market scope")
    selected = {key: state["modes"][key] for key in markets}
    orphans = {}
    for key, mode in selected.items():
        divergence = mode.get("ledger_state_divergence") or {}
        orphan = divergence.get("signal_id")
        if (divergence.get("kind") not in {"signal_commit_started_without_registration", "registered_ledger_missing_from_state"}
                or divergence.get("session_date") != day or mode.get("session_date") != day
                or not orphan or not mode.get("signal_id") or orphan == mode["signal_id"]
                or not mode.get("entry_completed_at") or mode.get("entry_retry_pending_commit")
                or mode.get("research_terminal_pending_commit")):
            raise ValueError("unsupported interrupted commit or pending financial operation")
        orphans[key] = str(orphan)
    layout = layout_generations(root)
    paths = [root / name for name in ("events.jsonl", "orders.jsonl", "fills.jsonl")]
    identities = {path.name: _identity(path.stat()) for path in paths}
    starts, registrations, nontrade = {}, {}, {key: [] for key in selected}
    journals = {}
    with open_paper_journal(paths[0], "rb") as stream:
        digest = hashlib.sha256()
        for sequence, line in enumerate(stream):
            digest.update(line)
            if not line.endswith(b"\n"):
                raise ValueError("partial recovery event tail")
            row = json.loads(line)
            market = row.get("market")
            if market not in selected:
                continue
            ordered = (_event_temporal_key(row, sequence=sequence), row)
            target = starts if row.get("event") == "signal_commit_started" else registrations if row.get("event") == "signal_registered" else None
            if target is not None and (market not in target or ordered[0] > target[market][0]):
                target[market] = ordered
            if row.get("event") == "nontrade_last_observed_accounting_settlement":
                if row.get("session_date") == day:
                    raise ValueError("current-session nontrade inventory requires its separate recovery owner")
                if row.get("broker_fill") is not False or row.get("simulated_fill") is not False:
                    raise ValueError("invalid nontrade settlement identity")
                nontrade[market].append(float(row["net_pnl_twd"]))
        journals["events.jsonl"] = {"size": identities["events.jsonl"][2], "sha256": digest.hexdigest()}
    for key, mode in selected.items():
        if (key not in starts or key not in registrations or starts[key][1].get("signal_id") != orphans[key]
                or registrations[key][1].get("signal_id") not in {orphans[key], mode["signal_id"]}):
            raise ValueError("latest durable commit identity differs from recovery scope")
        registered = registrations[key][1].get("signal_id") == orphans[key]
        if registered != (mode["ledger_state_divergence"]["kind"] == "registered_ledger_missing_from_state"):
            raise ValueError("durable registration differs from divergence classification")
    flows = {key: {} for key in selected}
    realized = {key: [] for key in selected}
    cancellations = {key: 0 for key in selected}
    needles = {key: value.encode() for key, value in orphans.items()}
    for name in ("orders.jsonl", "fills.jsonl"):
        digest = hashlib.sha256()
        with open_paper_journal(root / name, "rb") as stream:
            for line in stream:
                digest.update(line)
                if not line.endswith(b"\n"):
                    raise ValueError(f"partial execution journal tail: {name}")
                row = json.loads(line)
                market = row.get("market")
                # Search the complete serialized row: a reduction may retain
                # its acquisition signal_id and reference the new ID in order_id.
                for key, needle in needles.items():
                    if needle not in line:
                        continue
                    if (name == "fills.jsonl" or market != key or row.get("simulation_only") is not True
                            or row.get("status") != "cancelled_signal_revision"
                            or row.get("purpose") not in {"superseded_signal_revision", "superseded_reduction_revision"}):
                        raise ValueError(f"interrupted signal has durable execution or non-cancellation orders: {name} {key} {row.get('purpose')} {row.get('status')} {row.get('order_id')}")
                    cancellations[key] += 1
                if name != "fills.jsonl" or market not in selected:
                    continue
                if "net_pnl_twd" in row:
                    realized[market].append(float(row["net_pnl_twd"]))
                if row.get("session_date") != day:
                    continue
                pid = row.get("position_id")
                if pid not in selected[market].get("positions", {}):
                    raise ValueError("current-session durable fill has no state cohort")
                if row.get("simulation_only") is not True or type(row.get("quantity")) is not int or row["quantity"] <= 0:
                    raise ValueError("invalid durable paper fill")
                flow = flows[market].setdefault(pid, {"entry": [], "exit": []})
                if row.get("purpose") == "entry":
                    flow["entry"].append(row)
                elif "net_pnl_twd" in row and "entry_fee_allocated_twd" in row:
                    flow["exit"].append(row)
                else:
                    raise ValueError("unknown durable fill accounting contract")
        journals[name] = {"size": identities[name][2], "sha256": digest.hexdigest()}
    results = []
    for key, mode in selected.items():
        _close(math.fsum(nontrade[key]), mode.get("cumulative_nontrade_settlement_net_pnl_twd") or 0,
               "separately journalled nontrade PnL")
        _close(math.fsum((*realized[key], *nontrade[key])), mode.get("cumulative_realized_net_pnl_twd") or 0,
               "account cumulative realized PnL")
        reconciled = []
        for pid, p in mode.get("positions", {}).items():
            if p.get("session_date") != day or pid not in flows[key]:
                raise ValueError("recovery requires current-session source-backed cohorts")
            entries, exits = flows[key][pid]["entry"], flows[key][pid]["exit"]
            acquired, disposed = sum(r["quantity"] for r in entries), sum(r["quantity"] for r in exits)
            direction = 1 if p.get("side") == "long" else -1 if p.get("side") == "short" else 0
            if not acquired or not direction or acquired - disposed != direction * int(p.get("signed_shares") or 0):
                raise ValueError("recovery inventory differs from durable fills")
            _close(math.fsum(r["price"] * r["quantity"] for r in entries) / acquired, p["entry_price"], "entry price")
            _close(math.fsum(r["fee_and_tax_twd"] for r in entries) - math.fsum(r["entry_fee_allocated_twd"] for r in exits),
                   p.get("remaining_entry_fee_twd") or 0, "remaining entry fees")
            _close(math.fsum(r["net_pnl_twd"] for r in exits), p.get("realized_net_pnl_twd") or 0, "cohort realized PnL")
            for r in exits:
                _close(direction * r["quantity"] * (r["price"] - float(p.get("inventory_basis_price", p["entry_price"]))),
                       r["gross_pnl_twd"], "exit gross PnL")
                _close(r["gross_pnl_twd"] - r["entry_fee_allocated_twd"] - r["fee_and_tax_twd"], r["net_pnl_twd"], "exit net PnL")
            reconciled.append({"position_id": pid, "entry_quantity": acquired, "exit_quantity": disposed,
                               "signed_shares": p["signed_shares"], "fees_and_pnl_verified": True})
        results.append({"contract": NO_EXECUTION_CONTRACT, "source_root": str(root), "market": key,
            "session_date": day, "signal_id": orphans[key], "previous_signal_id": mode["signal_id"],
            "registered_signal_id": registrations[key][1]["signal_id"], "book_fingerprint": economic_fingerprint(mode),
            "execution_journals": journals, "positions": reconciled, "cancelled_order_rows": cancellations[key],
            "executed_interrupted_rows": 0, "inventory_fees_realized_verified": True,
            "signal_archive_integrity_asserted": False, "simulation_only": True, "broker_orders": False})
    if (layout_generations(root) != layout or any(_identity(path.stat()) != identities[path.name] for path in paths)
            or any(economic_fingerprint(read_paper_state(root / "state.json")["modes"][key])
                   != economic_fingerprint(mode) for key, mode in selected.items())):
        raise ValueError("paper book changed during recovery scan")
    return results


def accepted_no_execution(root: Path, event: dict, *, signal_id: str, previous_signal_id: str,
                          registered_signal_id: str, market: str, session_date: str) -> bool:
    """Read back a committed offline proof; never infer an abort on startup."""
    try:
        relative = Path(event["receipt_path"])
        if relative.parent != Path("signal_commit_recovery_receipts") or relative.suffix != ".json":
            return False
        raw = (root / relative).read_bytes()
        if hashlib.sha256(raw).hexdigest() != event["receipt_sha256"]:
            return False
        proof = json.loads(raw)
        expected = {"contract": NO_EXECUTION_CONTRACT, "market": market, "session_date": session_date,
                    "signal_id": signal_id, "previous_signal_id": previous_signal_id,
                    "registered_signal_id": registered_signal_id, "simulation_only": True, "broker_orders": False,
                    "inventory_fees_realized_verified": True, "executed_interrupted_rows": 0,
                    "signal_archive_integrity_asserted": False}
        if any(proof.get(k) != v for k, v in expected.items()):
            return False
        return (isinstance(proof.get("positions"), list)
                and all(p.get("fees_and_pnl_verified") is True for p in proof["positions"])
                and all(type(proof["execution_journals"][name]["size"]) is int
                        and proof["execution_journals"][name]["size"] > 0
                        and len(proof["execution_journals"][name]["sha256"]) == 64
                        for name in ("orders.jsonl", "fills.jsonl", "events.jsonl")))
    except (KeyError, TypeError, ValueError, OSError):
        return False


def reconcile_verified_no_execution(engine, proof: dict, *, recorded_at) -> dict:
    """Apply a no-execution proof to an ISOLATED candidate only."""
    from downloader.artifact_io import atomic_write_json
    if engine.state_dir.resolve() == Path(proof["source_root"]).resolve():
        raise ValueError("no-execution recovery must first be verified in an isolated candidate")
    mode = engine.state["modes"][proof["market"]]
    if economic_fingerprint(mode) != proof["book_fingerprint"]:
        raise ValueError("recovery book changed after proof")
    payload = {**proof, "recorded_at": recorded_at.isoformat(),
               "original_divergence": dict(mode["ledger_state_divergence"])}
    token = hashlib.sha256(json.dumps(payload, sort_keys=True, allow_nan=False).encode()).hexdigest()
    relative = Path("signal_commit_recovery_receipts") / f"{token}.json"
    path = engine.state_dir / relative
    atomic_write_json(path, payload, durable=True)
    event = {key: proof[key] for key in ("contract", "market", "session_date", "signal_id", "previous_signal_id", "registered_signal_id")}
    event.update(receipt_path=str(relative), receipt_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                 simulation_only=True, broker_orders=False)
    if not accepted_no_execution(engine.state_dir, event, **{key: proof[key] for key in (
            "signal_id", "previous_signal_id", "registered_signal_id", "market", "session_date")}):
        raise ValueError("no-execution receipt failed independent readback")
    engine._event(NO_EXECUTION_EVENT, recorded_at=recorded_at, **event)
    mode.setdefault("signal_commit_recoveries", []).append(event | {"recorded_at": recorded_at.isoformat()})
    mode.pop("ledger_state_divergence")
    mode.pop("readiness_error", None)
    mode["engine_status"] = "offline_reconciled_prior_inventory"
    return event


def build_unwritten_commit_proof(root: Path, market: str, day: str) -> dict:
    """Read-only, full evidence scan. Caller must recheck under both writer locks."""
    from stockagent.live.paper_mode_snapshot import read_paper_state
    from stockagent.live.paper_journal import managed
    from stockagent.live.tw_day_trade_simulation import _event_temporal_key

    state = read_paper_state(root / "state.json")
    if state.get("simulation_only") is not True or state.get("production_order_possible") is not False:
        raise ValueError("unwritten recovery requires an exclusively paper ledger")
    mode = state["modes"][market]
    divergence = mode.get("ledger_state_divergence") or {}
    orphan = divergence.get("signal_id")
    previous = mode.get("signal_id")
    if (divergence.get("kind") != "signal_commit_started_without_registration"
            or not orphan or not previous or orphan == previous
            or divergence.get("session_date") != day or mode.get("session_date") != day
            or not mode.get("entry_completed_at")):
        raise ValueError("only an unmatched start with a prior accepted state is recoverable")
    events_path = root / "events.jsonl"
    event_stat = events_path.stat()
    starts, registrations = [], []
    for sequence, line in enumerate(events_path.read_text().splitlines()):
        row = json.loads(line)
        if row.get("market") != market:
            continue
        ordered = (_event_temporal_key(row, sequence=sequence), row.get("signal_id"), row)
        if row.get("event") == "signal_commit_started":
            starts.append(ordered)
        elif row.get("event") == "signal_registered":
            registrations.append(ordered)
        if row.get("signal_id") == orphan and row.get("event") != "signal_commit_started":
            raise ValueError("orphan already has durable completion or recovery evidence")
    if (not starts or not registrations or max(starts, key=lambda r: r[0])[1] != orphan
            or max(registrations, key=lambda r: r[0])[1] != previous):
        raise ValueError("unmatched start or prior accepted registration changed")
    positions = mode.get("positions") or {}
    flows = {pid: {"entry": [], "exit": []} for pid in positions}
    proofs = {}
    snapshots = {}
    realized_rows = []
    needle = orphan.encode()
    previous_seen = False
    for name in FINANCIAL_JOURNALS:
        path = root / name
        # Immutable journal segments have a separate transaction/recovery owner.
        if managed(path):
            raise ValueError("segmented journal requires its own recovery protocol")
        before = path.stat()
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            if name == "fills.jsonl":
                for line in stream:
                    digest.update(line)
                    if needle in line:
                        raise ValueError(f"orphan has durable financial rows: {name}")
                    if market.encode() not in line:
                        continue
                    row = json.loads(line)
                    if row.get("market") != market:
                        continue
                    if "net_pnl_twd" in row:
                        realized_rows.append(row["net_pnl_twd"])
                    if row.get("session_date") != day:
                        continue
                    pid = row.get("position_id")
                    if pid not in flows:
                        raise ValueError("current-session fill has no corresponding state cohort")
                    quantity = row.get("quantity")
                    if not isinstance(quantity, int) or isinstance(quantity, bool) or quantity <= 0:
                        raise ValueError("invalid durable fill quantity")
                    if row.get("purpose") == "entry":
                        flows[pid]["entry"].append(row)
                    elif "net_pnl_twd" in row and "entry_fee_allocated_twd" in row:
                        flows[pid]["exit"].append(row)
                    else:
                        raise ValueError("unknown fill accounting contract")
            else:
                tail = b""
                while chunk := stream.read(8 * 1024 * 1024):
                    digest.update(chunk)
                    combined = tail + chunk
                    if needle in combined:
                        raise ValueError(f"orphan has durable financial rows: {name}")
                    if name == "signals.jsonl" and previous.encode() in combined:
                        previous_seen = True
                    tail = combined[-max(len(needle), len(previous.encode())):]
            after = os.fstat(stream.fileno())
            if after.st_size:
                stream.seek(-1, os.SEEK_END)
                if stream.read(1) != b"\n":
                    raise ValueError(f"partial financial journal tail: {name}")
        if _identity(before) != _identity(after) or _identity(after) != _identity(path.stat()):
            raise ValueError("financial journal changed during recovery scan")
        snapshots[path] = after
        proofs[name] = {"size": after.st_size, "sha256": digest.hexdigest(), "orphan_rows": 0}
    if not previous_seen:
        raise ValueError("previous accepted signal is absent from the signal journal")
    journal_realized = math.fsum(realized_rows)
    _close(journal_realized, mode.get("cumulative_realized_net_pnl_twd") or 0,
           "account cumulative realized PnL")
    reconciled = []
    for pid, p in positions.items():
        if p.get("session_date") != day:
            raise ValueError("unwritten recovery cannot infer historical/corporate-action inventory")
        entries, exits = flows[pid]["entry"], flows[pid]["exit"]
        if not entries:
            raise ValueError("state cohort has no durable entry fill")
        acquired = sum(r["quantity"] for r in entries)
        disposed = sum(r["quantity"] for r in exits)
        direction = 1 if p.get("side") == "long" else -1 if p.get("side") == "short" else 0
        if not direction or acquired - disposed != direction * int(p.get("signed_shares") or 0):
            raise ValueError("unwritten recovery inventory differs from durable fills")
        _close(math.fsum(r["price"] * r["quantity"] for r in entries) / acquired,
               p["entry_price"], f"{pid}: entry price")
        _close(math.fsum(r["fee_and_tax_twd"] for r in entries)
               - math.fsum(r["entry_fee_allocated_twd"] for r in exits),
               p.get("remaining_entry_fee_twd") or 0, f"{pid}: remaining entry fees")
        _close(math.fsum(r["net_pnl_twd"] for r in exits),
               p.get("realized_net_pnl_twd") or 0, f"{pid}: realized PnL")
        for row in exits:
            _close(direction * row["quantity"] * (row["price"] - float(
                p.get("inventory_basis_price", p["entry_price"]))),
                row["gross_pnl_twd"], f"{pid}: exit price to gross PnL")
            _close(row["gross_pnl_twd"] - row["entry_fee_allocated_twd"] - row["fee_and_tax_twd"],
                   row["net_pnl_twd"], f"{pid}: exit accounting")
        reconciled.append({"position_id": pid, "entry_quantity": acquired, "exit_quantity": disposed,
                           "signed_shares": p["signed_shares"], "fees_and_pnl_verified": True})
    if (_identity(event_stat) != _identity(events_path.stat())
            or any(_identity(stat) != _identity(path.stat()) for path, stat in snapshots.items())
            or economic_fingerprint(read_paper_state(root / "state.json")["modes"][market])
            != economic_fingerprint(mode)):
        raise ValueError("paper book changed during recovery scan")
    return {"contract": CONTRACT, "market": market, "session_date": day,
            "signal_id": orphan, "previous_signal_id": previous,
            "book_fingerprint": economic_fingerprint(mode), "journals": proofs,
            "positions": reconciled, "cumulative_realized_net_pnl_twd": journal_realized,
            "simulation_only": True, "broker_orders": False}


def abort_verified_unwritten(engine, proof: dict, *, recorded_at) -> dict:
    """Apply ONLY inside a verified isolated clone, never clear a live marker."""
    from downloader.artifact_io import atomic_write_json

    mode = engine.state["modes"][proof["market"]]
    if economic_fingerprint(mode) != proof["book_fingerprint"]:
        raise ValueError("unwritten recovery book changed after proof")
    payload = {**proof, "recorded_at": recorded_at.isoformat(),
               "original_divergence": dict(mode["ledger_state_divergence"])}
    key = hashlib.sha256(json.dumps(payload, sort_keys=True, allow_nan=False).encode()).hexdigest()
    relative = Path("signal_commit_recovery_receipts") / f"{key}.json"
    path = engine.state_dir / relative
    atomic_write_json(path, payload, durable=True)
    event = {"market": proof["market"], "signal_id": proof["signal_id"],
             "session_date": proof["session_date"], "previous_signal_id": proof["previous_signal_id"],
             "receipt_path": str(relative), "receipt_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
             "contract": CONTRACT, "broker_orders": False, "simulation_only": True}
    if not accepted_abort(engine.state_dir, event, signal_id=proof["signal_id"],
                          previous_signal_id=proof["previous_signal_id"], market=proof["market"],
                          session_date=proof["session_date"]):
        raise ValueError("unwritten recovery receipt failed independent readback")
    engine._event(EVENT, recorded_at=recorded_at, **event)
    mode.setdefault("signal_commit_recoveries", []).append(event | {"recorded_at": recorded_at.isoformat()})
    mode.pop("ledger_state_divergence")
    mode.pop("readiness_error", None)
    mode["engine_status"] = "offline_reconciled_prior_signal"
    return event


def accepted_abort(root: Path, event: dict, *, signal_id: str, previous_signal_id: str,
                   market: str, session_date: str) -> bool:
    """Validate the explicit operator's compact proof without replaying history."""
    try:
        relative = Path(event["receipt_path"])
        if (relative.parent != Path("signal_commit_recovery_receipts")
                or relative.suffix != ".json"):
            return False
        raw = (root / relative).read_bytes()
        if hashlib.sha256(raw).hexdigest() != event["receipt_sha256"]:
            return False
        proof = json.loads(raw)
        expected = {"contract": CONTRACT, "market": market, "session_date": session_date,
                    "signal_id": signal_id, "previous_signal_id": previous_signal_id,
                    "simulation_only": True, "broker_orders": False}
        if any(proof.get(k) != v for k, v in expected.items()):
            return False
        # This is the compact, explicitly committed recovery authority, just
        # like signal_registered. Full prefix verification belongs to the
        # offline repair/restart audit, not a repeated multi-GB startup scan.
        return all(proof["journals"][name]["orphan_rows"] == 0
                   and len(proof["journals"][name]["sha256"]) == 64
                   and type(proof["journals"][name]["size"]) is int
                   and proof["journals"][name]["size"] > 0
                   for name in FINANCIAL_JOURNALS)
    except (KeyError, TypeError, ValueError, OSError):
        return False


def export_abort_receipts(root: Path, destination: Path) -> None:
    """Carry exact referenced recovery evidence into a standalone restart audit."""
    from downloader.artifact_io import atomic_write_bytes
    from stockagent.live.paper_journal import open_paper_journal

    events = root / "events.jsonl"
    if not events.exists():
        return
    with open_paper_journal(events, "r") as stream:
        for line in stream:
            event = json.loads(line)
            if event.get("event") not in {EVENT, NO_EXECUTION_EVENT}:
                continue
            relative = Path(event["receipt_path"])
            if relative.parent != Path("signal_commit_recovery_receipts") or relative.suffix != ".json":
                raise ValueError("invalid recovery evidence path")
            raw = (root / relative).read_bytes()
            if hashlib.sha256(raw).hexdigest() != event.get("receipt_sha256"):
                raise ValueError("changed recovery evidence")
            atomic_write_bytes(destination / relative, raw, durable=True)


def _archive_source_pin(path: Path, maximum_bytes: int = 32 * 1024**2) -> dict:
    import stat
    before = path.lstat()
    if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or before.st_size > maximum_bytes:
        raise ValueError("archive recovery source must be a bounded regular unlinked file")
    raw = path.read_bytes()
    if _identity(path.lstat()) != _identity(before):
        raise OSError("archive recovery source changed")
    return {"path": str(path), "generation": list(_identity(before)), "sha256": hashlib.sha256(raw).hexdigest()}


def plan_source_archive_recovery(root: Path, inventory: dict, *, recorded_at: datetime) -> dict:
    """Recover actual published targets, never reconstruct missing order facts.

    The caller supplies a stable, complete session inventory. Application
    independently reconstitutes its entire original byte window and verifies
    every recovered target before exposing the result. No execution is replayed.
    """
    from stockagent.live.paper_journal import managed, open_paper_journal
    from stockagent.live.paper_mode_snapshot import read_paper_state
    from stockagent.live.signal_artifacts import read_execution_weight_rows

    root = Path(root).resolve(strict=True)
    path = root / "signals.jsonl"
    day, sid = inventory["session_date"], inventory["signal_id"]
    local = recorded_at.astimezone(ZoneInfo("Asia/Taipei")) if recorded_at.tzinfo else None
    if local is None or local < datetime.combine(datetime.fromisoformat(day).date(), time(13, 40), ZoneInfo("Asia/Taipei")):
        raise ValueError("archive recovery requires a completed session and an actual aware record clock")
    if (inventory.get("contract") != "source_verified_original_signal_archive_recovery_inventory_v1"
            or Path(inventory["source"]).resolve() != path or managed(path)
            or list(_identity(path.lstat())) != inventory["source_generation"]):
        raise ValueError("archive source/layout differs from the verified inventory")
    state = read_paper_state(root / "state.json")
    if state.get("simulation_only") is not True or state.get("production_order_possible") is not False:
        raise ValueError("archive recovery is paper-only")
    if any(p.get("signed_shares") for m in state["modes"].values() for p in m.get("positions", {}).values()):
        raise ValueError("archive maintenance requires all paper inventory flat")
    errors = inventory["malformed_rows"]
    if len(errors) != 1:
        raise ValueError("this repair requires one explicitly identified joined/truncated record")
    error = errors[0]
    if not any(lo <= error["offset"] and error["offset"]+error["length"] <= hi for lo, hi in inventory["spans"]):
        raise ValueError("damaged record is outside the verified session window")
    with path.open("rb") as handle:
        handle.seek(error["offset"]); original = handle.readline(1024**2)
    if len(original) != error["length"] or hashlib.sha256(original).hexdigest() != error["sha256"] or not original.endswith(b"\n"):
        raise ValueError("damaged source bytes differ from the inventory")
    try:
        json.loads(original)
    except json.JSONDecodeError as exc:
        split = exc.pos
    else:
        raise ValueError("source record is no longer damaged")
    # json error positions count characters, while journal offsets count bytes.
    split = len(original.decode("utf-8")[:split].encode("utf-8"))
    suffix = original[split:]
    recovered_row = json.loads(suffix)
    if (not 0 < split < len(original)-1 or not isinstance(recovered_row, dict)
            or recovered_row.get("session_date") != day or not recovered_row.get("signal_id")
            or recovered_row["signal_id"] == sid):
        raise ValueError("damaged record has no unambiguous complete foreign-signal suffix")
    pins = {name: _archive_source_pin(Path(pin["path"])) for name, pin in inventory["source_pins"].items()}
    if pins != inventory["source_pins"]:
        raise ValueError("original publication changed after inventory")
    summary = json.loads(Path(pins["summary.json"]["path"]).read_bytes())
    market = summary["market"]
    if (summary.get("signal_id") != sid or str(summary.get("asof_date", ""))[:10] != day
            or ('"market":"'+market+'"').encode() not in original[:split]):
        raise ValueError("damaged prefix does not bind the original published source")
    ready = datetime.fromisoformat(summary["signal_ready_at"])
    if ready.tzinfo is None or ready.astimezone(ZoneInfo("Asia/Taipei")).date().isoformat() != day or ready > recorded_at:
        raise ValueError("original publication clock is not verifiable for this session")
    weights = read_execution_weight_rows(Path(pins["execution_weights.json"]["path"]), market=market, signal_id=sid)
    by_symbol = {row["symbol"]: row for row in weights}
    retained = inventory["retained_rows"]
    if len(retained) != inventory["retained_target_count"] or len(weights) != inventory["original_source_target_count"]:
        raise ValueError("source target inventory cardinality differs")
    for symbol, row in retained.items():
        if symbol not in by_symbol or any(row[key] != by_symbol[symbol].get(key) for key in ("action", "target_weight", "raw_score", "score")):
            raise ValueError("retained proposal differs from its original publication")
    clocks = {row["signal_at"] for row in retained.values()}
    source_clocks = {row["source_signal_at"] for row in retained.values()}
    if len(clocks) != 1 or len(source_clocks) != 1:
        raise ValueError("original signal clocks are ambiguous")
    event = None
    with open_paper_journal(root / "events.jsonl", "r") as handle:
        for line in handle:
            candidate = json.loads(line)
            if candidate.get("event") == NO_EXECUTION_EVENT and candidate.get("signal_id") == sid:
                event = candidate
    if event is None or not accepted_no_execution(root, event, **{key: event[key] for key in (
            "signal_id", "previous_signal_id", "registered_signal_id", "market", "session_date")}):
        raise ValueError("published target recovery lacks a valid no-execution reconciliation")
    execution_pins = {}
    needle = sid.encode()
    for name in ("fills.jsonl", "orders.jsonl"):
        source = root/name; before = _identity(source.lstat()); digest = hashlib.sha256()
        with open_paper_journal(source, "rb") as handle:
            for line in handle:
                digest.update(line)
                if needle in line:
                    row = json.loads(line)
                    if name == "fills.jsonl" or row.get("status") != "cancelled_signal_revision" or row.get("purpose") not in {
                            "superseded_signal_revision", "superseded_reduction_revision"}:
                        raise ValueError("recovered publication references execution or an unresolved order")
        if before != _identity(source.lstat()):
            raise OSError("financial journal changed while proving no execution")
        execution_pins[name] = {"generation": list(before), "sha256": digest.hexdigest()}
    records = []
    for row in weights:
        if row["symbol"] in retained:
            continue
        weight = row["target_weight"]
        records.append({**{key: row.get(key) for key in ("symbol", "name", "action", "score", "raw_score", "target_weight")},
            "market": market, "session_date": day, "signal_id": sid,
            "signal_at": next(iter(clocks)), "source_signal_at": next(iter(source_clocks)),
            "signal_source_path": pins["summary.json"]["path"], "recorded_at": recorded_at.isoformat(),
            "recorded_at_basis": ARCHIVE_RECOVERY_CONTRACT,
            "side": "long" if weight > 0 else "short" if weight < 0 else "flat",
            "sizing_open_price": row.get("open_price"), "requested_shares": None,
            "filled_shares": 0, "filled_weight": 0.0, "execution_price": None,
            "status": "recovered_unexecuted", "reason": ARCHIVE_RECOVERY_REASON,
            "simulation_only": True, "production_order_possible": False,
            "broker_fill": False, "exchange_fill": False, "simulation_replay": False,
            "signal_archive_recovery": {"contract": ARCHIVE_RECOVERY_CONTRACT,
                "source_target_verified": True, "original_execution_fields_available": False,
                "execution_not_replayed": True, "source_publication_ready_at": summary["signal_ready_at"]}})
    if len(records) != inventory["missing_target_count"]:
        raise ValueError("source missing-target count differs")
    return {"contract": ARCHIVE_RECOVERY_CONTRACT, "root": str(root), "session_date": day,
        "market": market, "signal_id": sid, "recorded_at": recorded_at.isoformat(),
        "source_generation": inventory["source_generation"], "source_pins": pins,
        "execution_pins": execution_pins, "original_session_sha256": inventory["session_source_sha256"],
        "session_spans": inventory["spans"], "original_target_count": len(weights),
        "financial_books": {market:economic_fingerprint(mode) for market,mode in state["modes"].items()},
        "retained_target_count": len(retained), "records": records,
        "offset": error["offset"], "prefix_size": split,
        "original_line_base64": base64.b64encode(original).decode(), "suffix_signal_id": recovered_row["signal_id"],
        "original_execution_fields_complete": False, "broker_orders": False}


def verify_source_archive_recovery(root: Path, plan: dict, *, append_body: bytes) -> dict:
    """Verify exact original window bytes and every original model target."""
    from stockagent.live.signal_artifacts import read_execution_weight_rows
    try:
        from msgspec.json import decode as fast_decode
    except ImportError:
        fast_decode = json.loads
    path = Path(root)/"signals.jsonl"
    original = base64.b64decode(plan["original_line_base64"], validate=True)
    expected_line = b" "*plan["prefix_size"]+original[plan["prefix_size"]:]
    old_size = plan["source_generation"][2]
    if path.stat().st_size != old_size+len(append_body):
        raise ValueError("archive repair has an unexpected source extent")
    before = _identity(path.stat()); restored = {}; digest = hashlib.sha256(); records = 0
    with path.open("rb", buffering=16*1024**2) as handle:
        for lo, hi in plan["session_spans"]:
            handle.seek(lo)
            while handle.tell()<hi:
                offset=handle.tell();raw=handle.readline()
                if not raw.endswith(b"\n") or handle.tell()>hi:
                    raise ValueError("archive repair crossed an original record boundary")
                if offset==plan["offset"]:
                    if raw!=expected_line:raise ValueError("recovered foreign proposal changed")
                    digest.update(original)
                else:digest.update(raw)
                try:row=fast_decode(raw)
                except ValueError:row=json.loads(raw)
                records+=1
                if row.get("signal_id")==plan["signal_id"]:
                    if row["symbol"] in restored:raise ValueError("duplicate recovered target")
                    restored[row["symbol"]]=row
        handle.seek(old_size)
        if handle.read()!=append_body:raise ValueError("archive append differs from the approved exact bytes")
    if digest.hexdigest()!=plan["original_session_sha256"]:
        raise ValueError("archive repair changed another original session byte")
    for line in append_body.splitlines():
        row=json.loads(line)
        if row["symbol"] in restored:raise ValueError("archive recovery duplicates an existing target")
        if row.get("filled_shares")!=0 or row.get("requested_shares") is not None or row.get("execution_price") is not None:
            raise ValueError("archive recovery invented execution fields")
        restored[row["symbol"]]=row
    weights=read_execution_weight_rows(Path(plan["source_pins"]["execution_weights.json"]["path"]),
        market=plan["market"],signal_id=plan["signal_id"])
    if set(restored)!={row["symbol"] for row in weights}:raise ValueError("restored original source targets are incomplete")
    for source in weights:
        if any(restored[source["symbol"]].get(key)!=source.get(key) for key in ("target_weight","action","score","raw_score")):
            raise ValueError("restored target differs from original source")
    if before!=_identity(path.stat()):raise OSError("archive changed during independent readback")
    return {"contract":ARCHIVE_RECOVERY_CONTRACT,"source_target_count":len(restored),
        "recovered_target_count":len(plan["records"]),"original_session_records_after_suffix_recovery":records,
        "original_window_bytes_verified_except_preserved_fragment":True,"source_targets_complete":True,
        "archive_session_jsonl_valid":True,"original_execution_fields_complete":False,"broker_orders":False}


def apply_source_archive_recovery(root: Path, plan: dict) -> dict:
    """Explicit quiesced-source maintenance, with a durable exact undo intent.

    Caller holds the canonical engine/control leases and stops all readers.
    This touches only the damaged proposal prefix and the new, labelled target
    records. It never writes state, events, orders, fills, or minute curves.
    """
    from downloader.artifact_io import atomic_write_bytes, atomic_write_json
    from stockagent.live.paper_journal import _write_lock, _append_bytes
    from stockagent.private_json import ledger_lines_bytes
    from stockagent.live.paper_mode_snapshot import read_paper_state
    root=Path(root).resolve(strict=True);path=root/"signals.jsonl"
    if str(root)!=plan.get("root") or plan.get("contract")!=ARCHIVE_RECOVERY_CONTRACT:
        raise ValueError("archive recovery plan identity differs")
    state=read_paper_state(root/"state.json")
    if ({market:economic_fingerprint(mode) for market,mode in state["modes"].items()}!=plan["financial_books"]
            or any(p.get("signed_shares") for mode in state["modes"].values() for p in mode.get("positions",{}).values())):
        raise ValueError("financial book changed since archive planning")
    body=ledger_lines_bytes(plan["records"])
    token=hashlib.sha256(json.dumps(plan,sort_keys=True,allow_nan=False).encode()).hexdigest()
    directory=root/"signal_archive_recovery"/token
    active=root/"signal_archive_recovery/active.json"
    if active.exists():
        prior=json.loads(active.read_bytes())
        if prior.get("status")!="rolled_back":raise ValueError("archive recovery already exists; observe or explicitly resume it")
    for pin in plan["source_pins"].values():
        if _archive_source_pin(Path(pin["path"]))!=pin:raise ValueError("published source pin changed")
    old_size=plan["source_generation"][2]
    original=base64.b64decode(plan["original_line_base64"],validate=True)
    prefix_size=plan["prefix_size"]
    directory.mkdir(parents=True,exist_ok=False)
    atomic_write_json(directory/"plan.json",plan,durable=True)
    atomic_write_bytes(directory/"original-fragment.jsonl.bin",original,durable=True)
    atomic_write_bytes(directory/"expected-append.jsonl",body,durable=True)
    record={"contract":ARCHIVE_RECOVERY_CONTRACT,"plan_sha256":token,"directory":str(directory),
        "status":"prepared","recorded_at":datetime.now(ZoneInfo("Asia/Taipei")).isoformat(),
        "state_and_execution_journals_written":False,"broker_orders":False}
    with _write_lock(path):
        if list(_identity(path.lstat()))!=plan["source_generation"]:
            raise OSError("archive source changed before approved repair")
        for name,pin in plan["execution_pins"].items():
            if list(_identity((root/name).lstat()))!=pin["generation"]:
                raise OSError("financial source changed after no-execution verification")
        with path.open("rb") as handle:
            handle.seek(plan["offset"])
            if handle.read(len(original))!=original:raise ValueError("original corrupt fragment changed")
        protected={name:hashlib.sha256((root/name).read_bytes()).hexdigest()
            for name in ("state.json","service_sync.json","promotion_receipt.json") if (root/name).exists()}
        atomic_write_json(active,record,durable=True)
        fd=os.open(path,os.O_RDWR|os.O_NOFOLLOW|os.O_NONBLOCK)
        try:
            view=memoryview(b" "*prefix_size);offset=plan["offset"]
            while view:
                written=os.pwrite(fd,view,offset)
                if written<=0:raise OSError("short archive prefix write")
                view=view[written:];offset+=written
            os.fsync(fd)
            _append_bytes(path,body,expected_generation=_identity(os.fstat(fd)))
            verified=verify_source_archive_recovery(root,plan,append_body=body)
            if any(hashlib.sha256((root/name).read_bytes()).hexdigest()!=digest for name,digest in protected.items()):
                raise OSError("financial state changed during source-only repair")
            record.update(status="applied",verification=verified,source_generation=list(_identity(path.stat())),
                completed_at=datetime.now(ZoneInfo("Asia/Taipei")).isoformat())
            atomic_write_json(directory/"receipt.json",record,durable=True)
            atomic_write_json(active,record,durable=True)
        except Exception:
            # No reader or writer may observe this intermediate archive. Only
            # our own exact prefix/tail is eligible for an automatic undo.
            current_size=os.fstat(fd).st_size
            tail=os.pread(fd,max(0,current_size-old_size),old_size)
            current_prefix=os.pread(fd,prefix_size,plan["offset"])
            if (old_size<=current_size<=old_size+len(body) and body.startswith(tail)
                    and all(new==old or new==32 for new,old in zip(current_prefix,original[:prefix_size]))):
                view=memoryview(original[:prefix_size]);offset=plan["offset"]
                while view:
                    written=os.pwrite(fd,view,offset)
                    if written<=0:raise OSError("short archive undo write")
                    view=view[written:];offset+=written
                os.ftruncate(fd,old_size);os.fsync(fd)
                record.update(status="rolled_back",source_generation=list(_identity(path.stat())))
                atomic_write_json(active,record,durable=True)
            raise
        finally:os.close(fd)
    return record


def require_completed_source_archive_recovery(root: Path) -> None:
    """An interrupted explicit source repair is never silently ACKed ready."""
    active=Path(root)/"signal_archive_recovery/active.json"
    if active.exists():
        value=json.loads(active.read_bytes())
        if value.get("contract")!=ARCHIVE_RECOVERY_CONTRACT or value.get("status") not in {"applied","rolled_back"}:
            raise OSError("source archive repair interrupted; explicit recovery/readback required before startup")


def resume_source_archive_recovery(root: Path) -> dict:
    """Explicit offline retry after a process crash, using only approved bytes.

    Revert only the owned prefix/append, then run the same independent source
    verification again. Foreign bytes, moved sources, or new inventory block
    recovery instead of truncating someone else's work.
    """
    from downloader.artifact_io import atomic_write_json
    from stockagent.live.paper_journal import _write_lock
    from stockagent.private_json import ledger_lines_bytes
    from stockagent.live.paper_mode_snapshot import read_paper_state
    root=Path(root).resolve(strict=True);active=root/"signal_archive_recovery/active.json"
    record=json.loads(active.read_bytes());token=record.get("plan_sha256", "")
    if (record.get("contract")!=ARCHIVE_RECOVERY_CONTRACT or record.get("status")!="prepared"
            or len(token)!=64 or any(c not in "0123456789abcdef" for c in token)):
        raise ValueError("no interrupted approved archive recovery")
    directory=root/"signal_archive_recovery"/token
    if Path(record["directory"])!=directory or directory.is_symlink():
        raise ValueError("archive recovery directory redirected")
    plan=json.loads((directory/"plan.json").read_bytes())
    if hashlib.sha256(json.dumps(plan,sort_keys=True,allow_nan=False).encode()).hexdigest()!=token or plan.get("root")!=str(root):
        raise ValueError("approved archive recovery plan changed")
    body=ledger_lines_bytes(plan["records"])
    if (directory/"expected-append.jsonl").read_bytes()!=body:
        raise ValueError("approved archive append changed")
    for pin in plan["source_pins"].values():
        if _archive_source_pin(Path(pin["path"]))!=pin:raise ValueError("original publication changed before archive retry")
    state=read_paper_state(root/"state.json")
    if (state.get("simulation_only") is not True or state.get("production_order_possible") is not False
            or any(p.get("signed_shares") for m in state["modes"].values() for p in m.get("positions",{}).values())):
        raise ValueError("archive retry requires quiesced flat paper accounts")
    path=root/"signals.jsonl";old_size=plan["source_generation"][2]
    original=base64.b64decode(plan["original_line_base64"],validate=True);count=plan["prefix_size"]
    with _write_lock(path):
        current=_identity(path.lstat())
        if list(current[:2])!=plan["source_generation"][:2] or not old_size<=current[2]<=old_size+len(body):
            raise OSError("archive retry source identity/extent differs")
        for name,pin in plan["execution_pins"].items():
            if list(_identity((root/name).lstat()))!=pin["generation"]:
                raise OSError("execution journal changed before archive retry")
        fd=os.open(path,os.O_RDWR|os.O_NOFOLLOW|os.O_NONBLOCK)
        try:
            prefix=os.pread(fd,count,plan["offset"])
            suffix=os.pread(fd,len(original)-count,plan["offset"]+count)
            tail=os.pread(fd,current[2]-old_size,old_size)
            if (suffix!=original[count:] or not body.startswith(tail)
                    or len(prefix)!=count or not all(a==b or a==32 for a,b in zip(prefix,original[:count]))):
                raise ValueError("foreign archive bytes cannot be undone by recovery")
            view=memoryview(original[:count]);offset=plan["offset"]
            while view:
                written=os.pwrite(fd,view,offset)
                if written<=0:raise OSError("short archive retry undo")
                view=view[written:];offset+=written
            os.ftruncate(fd,old_size);os.fsync(fd)
        finally:os.close(fd)
        record.update(status="rolled_back",source_generation=list(_identity(path.stat())))
        atomic_write_json(active,record,durable=True)
    retry={**plan,"source_generation":record["source_generation"],
           "recorded_at":datetime.now(ZoneInfo("Asia/Taipei")).isoformat()}
    retry["records"]=[{**row,"recorded_at":retry["recorded_at"]} for row in plan["records"]]
    return apply_source_archive_recovery(root,retry)
