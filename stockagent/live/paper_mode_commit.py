"""Write-ahead decisions for one canonical paper mode's financial transition.

This is not a second executor. The engine computes its unchanged accounting on
private copies. The durable decision precedes the order/fill projections and
checkpoint. Recovery materializes that exact recorded paper decision, never
reruns a model, fetches a price or claims a broker execution. Raw JSONL history
and the ordinary journal append/rewrite checks remain intact.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import uuid

from downloader.artifact_io import atomic_write_json
from stockagent.private_json import ledger_bytes, ledger_lines_bytes, loads
from stockagent.live.paper_mode_snapshot import (
    ModeSnapshotWriter, expand_paper_state, _directory, _put_object, _read_object, _generation,
    MAX_OBJECT_BYTES,
)
from stockagent.live.paper_journal import (
    managed, _pointer, JournalSnapshot, open_paper_journal_range, append_paper_journal,
)

CONTRACT = "paper_mode_financial_decision_v1"
POINTER = "financial_mode_commit.json"
JOURNALS = ("orders.jsonl", "fills.jsonl", "events.jsonl")
RECOGNIZED = "recognized_terminal_commits.json"


def _prefix_digest(path, size):
    digest = hashlib.sha256()
    if size:
        with path.open("rb") as handle:
            remaining = size
            while remaining:
                chunk = handle.read(min(1024 * 1024, remaining))
                if not chunk:
                    raise OSError("financial journal prefix was truncated")
                digest.update(chunk)
                remaining -= len(chunk)
    return digest.hexdigest()


def _parent(path):
    if managed(path):
        pointer = _pointer(path)
        if tuple(pointer["source_generation"]) != _generation(path.lstat()):
            raise OSError("financial journal has an unsealed projection")
        # An accepted compare-and-set parent, NOT a full-history verification.
        # The unchanged append owner still validates its complete lineage.
        return {"managed": True, "head": pointer["head"], "size": pointer["source_generation"][2]}
    generation = list(_generation(path.stat())) if path.exists() else None
    size = generation[2] if generation else 0
    return {"managed": False, "generation": generation, "size": size,
            "prefix_sha256": _prefix_digest(path, size)}


def _delta(path, parent, encoded):
    size = parent["size"]
    if parent["managed"]:
        # Include the accepted parent node, but never walk unrelated history.
        snapshot = JournalSnapshot(path, minimum_offset=max(0, size - 1))
        if not snapshot.extends(parent["head"]["sha256"], size):
            raise OSError("financial journal no longer extends its decided parent")
        actual_size = snapshot.size
    else:
        actual_size = path.stat().st_size if path.exists() else 0
        if actual_size < size or _prefix_digest(path, size) != parent["prefix_sha256"]:
            raise OSError("financial journal accepted prefix changed")
    if actual_size == size:
        return "absent"
    if actual_size != size + len(encoded):
        raise OSError("financial journal has a partial or unexpected decided extension")
    with open_paper_journal_range(path, minimum_offset=size) as handle:
        if handle.read() != encoded:
            raise OSError("financial journal bytes differ from its durable decision")
    return "complete"


def pending(root):
    path = Path(root) / POINTER
    if not path.exists():
        return None
    if path.is_symlink() or path.stat().st_size > 64 * 1024:
        raise ValueError("invalid financial decision pointer")
    pointer = json.loads(path.read_bytes())
    if (pointer.get("contract") != CONTRACT or pointer.get("status") not in {"decided", "published"}
            or not isinstance(pointer.get("decision"), dict)):
        raise ValueError("invalid financial decision pointer contract")
    if pointer["status"] == "published":
        return None
    fd = _directory(Path(root))
    try:
        decision = loads(_read_object(fd, pointer["decision"], cache=False))
    finally:
        os.close(fd)
    if (decision.get("contract") != CONTRACT or decision.get("financial_decision_committed") is not True
            or not re.fullmatch(r"[0-9a-f]{32}", str(decision.get("id") or ""))
            or not isinstance(decision.get("market"), str) or not decision["market"]
            or not isinstance(decision.get("rows"), dict)
            or not (decision["rows"].get("fills.jsonl") or decision.get("observed")
                    or decision.get("broker_first_execution") is True or decision.get("broker_first_booking") is True)
            or not set(decision["rows"]) <= set(JOURNALS)
            or not isinstance(decision.get("parents"), dict)
            or set(decision["parents"]) != set(decision["rows"])):
        raise ValueError("invalid recorded paper financial decision")
    decision["reference"] = pointer["decision"]
    decision["before_mode"] = expand_paper_state(decision["before"], Path(root), use_cache=False)["modes"][decision["market"]]
    decision["after_mode"] = expand_paper_state(decision["after"], Path(root), use_cache=False)["modes"][decision["market"]]
    _verify_broker_first_execution(decision)
    _verify_broker_first_booking(decision)
    return decision


def decide(root, *, market, before, after, rows, recorded_at, observed=None, sources=(),
           broker_first_execution=False, broker_first_booking=False):
    """Durably commit an already-computed paper decision, before projections."""
    root = Path(root)
    if pending(root) is not None:
        raise ValueError("a paper financial decision is still awaiting materialization")
    selected = {name: list(rows[name]) for name in JOURNALS if rows.get(name)}
    if not (selected.get("fills.jsonl") or observed or broker_first_execution is True or broker_first_booking is True) or any(
            row.get("market") != market or row.get("simulation_only") is not True
            for name in ("orders.jsonl", "fills.jsonl") for row in selected.get(name, ())):
        raise ValueError("a financial decision requires exact paper-only mode rows")
    writer = ModeSnapshotWriter(root)
    payload = {"contract": CONTRACT, "financial_decision_committed": True,
               "id": uuid.uuid4().hex, "market": market, "recorded_at": recorded_at,
               "before": writer.prepare({"modes": {market: before}}),
               "after": writer.prepare({"modes": {market: after}}), "rows": selected,
               "parents": {name: _parent(root / name) for name in selected}}
    if observed:
        if set(selected) != {"events.jsonl"}:
            raise ValueError("retained-row recognition must not append an order or fill")
        payload.update(observed=observed, sources=list(sources))
        _verify_observed(root, payload)
    if broker_first_execution:
        payload["broker_first_execution"] = True
        _verify_broker_first_execution(payload | {"before_mode": before, "after_mode": after})
    if broker_first_booking:
        payload["broker_first_booking"] = True
        _verify_broker_first_booking(payload | {"before_mode": before, "after_mode": after})
    encoded = ledger_bytes(payload) + b"\n"
    if len(encoded) > MAX_OBJECT_BYTES:
        raise ValueError("paper financial decision exceeds its bounded write budget")
    fd = _directory(root)
    try:
        reference, _ = _put_object(fd, encoded)
        os.fsync(fd)
    finally:
        os.close(fd)
    atomic_write_json(root / POINTER, {"contract": CONTRACT, "status": "decided",
                                      "decision": reference}, durable=True)
    payload.update(reference=reference, before_mode=before, after_mode=after)
    return payload


def materialize(root, decision, *, progress=None):
    """Idempotently project only exact durable decisions; unknown tails block."""
    root = Path(root)
    if decision.get("observed"):
        _verify_observed(root, decision)
    _verify_broker_first_execution(decision)
    _verify_broker_first_booking(decision)
    states = {}
    encoded = {name: ledger_lines_bytes(rows) for name, rows in decision["rows"].items()}
    # Check ALL journals before appending any missing projection.
    for name in decision["rows"]:
        states[name] = _delta(root / name, decision["parents"][name], encoded[name])
    for name in JOURNALS:
        if name not in encoded:
            continue
        if states[name] == "absent":
            parent = decision["parents"][name]
            expected = {"head": parent["head"], "size": parent["size"]} if parent["managed"] else None
            append_paper_journal(root / name, encoded[name], expected_parent=expected,
                                 require_line_boundary=True)
        if _delta(root / name, decision["parents"][name], encoded[name]) != "complete":
            raise OSError("paper financial projection was not durably completed")
        if progress:
            progress(name)
    if decision.get("observed"):
        _publish_recognition(root, decision)
    return states


def finish(root, decision, *, state_revision, engine_run_id, published_at):
    root = Path(root)
    receipt = {"contract": CONTRACT, "status": "published", "decision": decision["reference"],
               "id": decision["id"], "market": decision["market"],
               "state_revision": state_revision, "engine_run_id": engine_run_id,
               "published_at": published_at, "original_decision_at": decision["recorded_at"],
               "broker_fill_claimed": False}
    if decision.get("broker_first_execution"):
        receipt["broker_first_evidence_committed"] = True
    if decision.get("broker_first_booking"):
        receipt["broker_first_allocation_committed"] = True
    atomic_write_json(root / "financial_commits" / (decision["id"] + ".json"), receipt, durable=True)
    if decision.get("observed"):
        _publish_recognition(root, decision)
    atomic_write_json(root / POINTER, receipt, durable=True)
    return receipt


def _verify_broker_first_execution(decision):
    if "broker_first_execution" not in decision:
        return
    if (decision["broker_first_execution"] is not True or decision.get("observed")
            or set(decision["rows"]) != {"events.jsonl"}):
        raise ValueError("broker-first evidence must not append, replace or recognize a fill row")
    from stockagent.live.tw_day_trade_broker_first import validate_execution_book_transition

    validate_execution_book_transition(decision["market"], decision["before_mode"], decision["after_mode"],
                                      decision["rows"]["events.jsonl"])


def _verify_broker_first_booking(decision):
    if "broker_first_booking" not in decision:
        return
    if decision["broker_first_booking"] is not True or decision.get("observed") or decision.get("broker_first_execution"):
        raise ValueError("a broker-first financial allocation requires its own scoped commit")
    from stockagent.live.tw_day_trade_hybrid_accounting import validate_booking_commit

    validate_booking_commit(decision)


def _publish_recognition(root, decision):
    index = root / RECOGNIZED
    values = json.loads(index.read_bytes()) if index.exists() else {"contract": CONTRACT, "decisions": []}
    if values.get("contract") != CONTRACT or not isinstance(values.get("decisions"), list):
        raise ValueError("invalid retained financial recognition index")
    operation = decision["after_mode"]["retained_terminal_reconciliations"][-1]["operation_id"]
    reference = {"id": decision["id"], "decision": decision["reference"], "operation_id": operation}
    existing = [value for value in values["decisions"] if value.get("id") == decision["id"]]
    if existing and existing != [reference]:
        raise ValueError("retained financial recognition identity changed")
    if not existing:
        values["decisions"].append(reference)
        atomic_write_json(index, values, durable=True)


def _verify_observed(root, decision):
    """Only an explicit reconciliation can recognize already retained rows."""
    observed = decision.get("observed")
    if not isinstance(observed, dict) or set(observed) != {"orders.jsonl", "fills.jsonl"}:
        raise ValueError("retained settlement requires exact order/fill evidence")
    for name, proof in observed.items():
        start, size = proof.get("start"), proof.get("size_bytes")
        if (type(start) is not int or type(size) is not int or start < 0 or size <= 0
                or start + size != proof["parent"]["size"] or not proof.get("selected")
                or size > 32 * 1024**2):
            raise ValueError("invalid bounded retained settlement suffix")
        _delta(root / name, proof["parent"], b"")
        with open_paper_journal_range(root / name, minimum_offset=start) as handle:
            body = handle.read(size + 1)
        if len(body) != size or hashlib.sha256(body).hexdigest() != proof.get("sha256"):
            raise OSError("retained financial settlement bytes changed")
        retained = [loads(line) for line in body.splitlines()]
        for row in proof["selected"]:
            if (row.get("market") != decision["market"] or row.get("simulation_only") is not True
                    or row not in retained):
                raise ValueError("recognized paper settlement is not retained in its exact suffix")
    for source in decision.get("sources", ()):
        if hashlib.sha256(Path(source["path"]).read_bytes()).hexdigest() != source["sha256"]:
            raise OSError("retained paper settlement source changed")


def committed_recognition_decisions(root, *, state=None):
    """Read immutable recognition decisions selected by the accepted state."""
    if state is None:
        from stockagent.live.paper_mode_snapshot import read_paper_state
        state_path = Path(root) / "state.json"
        state = read_paper_state(state_path) if state_path.exists() else {}
    expected = {row["operation_id"] for mode in (state.get("modes") or {}).values()
                for row in mode.get("retained_terminal_reconciliations", ())}
    if not expected:
        return []
    path = Path(root) / RECOGNIZED
    if not path.exists():
        raise OSError("committed retained financial recognition index is missing")
    if path.is_symlink() or path.stat().st_size > 1024 * 1024:
        raise ValueError("invalid retained financial recognition index")
    index = loads(path.read_bytes())
    if index.get("contract") != CONTRACT or not isinstance(index.get("decisions"), list):
        raise ValueError("invalid retained financial recognition index")
    result = []
    found = set()
    fd = _directory(Path(root))
    try:
        for reference in index["decisions"]:
            if reference.get("operation_id") not in expected:
                continue  # An unpublished WAL's read model is not committed state.
            if reference["operation_id"] in found:
                raise ValueError("duplicate committed retained recognition decision")
            found.add(reference["operation_id"])
            decision = loads(_read_object(fd, reference["decision"], cache=True))
            if decision.get("id") != reference["id"] or decision.get("contract") != CONTRACT:
                raise ValueError("retained recognition decision identity mismatch")
            result.append((reference, decision))
    finally:
        os.close(fd)
    if found != expected:
        raise ValueError("committed retained financial recognition scope is incomplete")
    return result


def recognition_rows_from_decisions(decisions):
    result = {}
    for _reference, decision in decisions:
        for name, proof in decision["observed"].items():
            selected = result.setdefault(name, {})
            for row in proof["selected"]:
                key = row["order_id"]
                if key in selected:
                    raise ValueError("one retained settlement was recognized more than once")
                selected[key] = {**row, "_duplicate_clocks": proof["duplicate_clocks"].get(key, [])}
    return result


def recognized_rows(root, *, state=None):
    """Logical financial projection scope; raw journal readers stay unchanged."""
    return recognition_rows_from_decisions(committed_recognition_decisions(root, state=state))


def recognized_event(selected, row):
    """Reject only approved duplicate clocks, not ordinary partial fills."""
    canonical = selected.get(row.get("order_id"))
    if canonical is None or row.get("recorded_at") not in canonical["_duplicate_clocks"]:
        return True
    if not all(row.get(key) == canonical.get(key) for key in
               ("fill_at", "market", "symbol", "purpose", "quantity", "price")):
        raise ValueError("approved duplicate settlement has conflicting financial values")
    return False
