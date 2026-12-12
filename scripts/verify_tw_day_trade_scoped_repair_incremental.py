#!/usr/bin/env python3
"""Bounded live-projection audit of a scoped paper-ledger append.

This does not claim cold reconstruction or the public history API. The prior
full immutable-prefix hash is retained; managed journals additionally prove
the original head is an ancestor, the raw original prefix still hashes to the
same value, and every newly appended raw byte equals its immutable chunk.
The existing independent financial/accounting oracle remains authoritative.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import stat
from typing import Iterator

from scripts import verify_tw_day_trade_scoped_repair as canonical
from scripts import repair_tw_day_trade_flat_opening as repair
from stockagent.live.paper_journal import JournalSnapshot, managed, open_paper_journal_range


def _generation(info: os.stat_result) -> tuple[int, int, int, int, int]:
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _head_recovery(root: Path, baseline: dict,
                   parent_acceptance: Path | None = None) -> tuple[dict[str, dict], dict]:
    if parent_acceptance is not None:
        parent_acceptance = Path(parent_acceptance).resolve(strict=True)
        prior = repair._object(parent_acceptance)
        prior_manifest = repair._object(parent_acceptance.parent / "ledger_repair_manifest.json")
        archived = (parent_acceptance.parent / "accepted_code_snapshots_20261117"
                    / "verify_tw_day_trade_scoped_repair_incremental.py")
        if (prior.get("status") != "live_projection_verified_history_api_pending"
                or prior_manifest.get("status") != "applied"
                or Path(prior_manifest["live_dir"]).resolve() != root.resolve()
                or datetime.fromisoformat(prior["recorded_at"]) >= datetime.fromisoformat(baseline["recorded_at"])
                or not archived.is_file() or repair._sha256(archived) != prior.get("verifier_sha256")):
            raise RuntimeError("prior live-projection attestation is not pinned or precedes no baseline")
        rows = {}
        for name in ("fills.jsonl", "orders.jsonl"):
            item = (prior.get("incremental_journal_proof") or {}).get(name) or {}
            if (item.get("original_raw_prefix_sha256_verified") is not True
                    or item.get("new_raw_equals_immutable") is not True
                    or int(item.get("original_prefix_bytes") or 0) + int(item.get("append_bytes") or 0)
                    != baseline["journals"][name]["prefix_bytes"]
                    or not isinstance(item.get("current_head_sha256"), str)
                    or len(item["current_head_sha256"]) != 64):
                raise RuntimeError(f"prior live-projection head does not match baseline: {name}")
            rows[name] = {"verified_bytes": baseline["journals"][name]["prefix_bytes"],
                          "head_sha256": item["current_head_sha256"]}
        return rows, {"path": str(parent_acceptance), "sha256": repair._sha256(parent_acceptance),
                      "contract": "verified_live_projection_parent_v1"}
    path = root / "journal_recovery.json"
    receipt = repair._object(path)
    if receipt.get("contract") != "native_engine_expected_append_head_recovery_v1":
        raise RuntimeError("no native immutable-head recovery receipt")
    if datetime.fromisoformat(receipt["recorded_at"]) >= datetime.fromisoformat(baseline["recorded_at"]):
        raise RuntimeError("immutable-head recovery is not earlier than the full baseline")
    rows = {row["journal"]: row for row in receipt.get("recovered") or []}
    for name in ("fills.jsonl", "orders.jsonl"):
        proof = baseline["journals"][name]
        row = rows.get(name)
        if (row is None or row.get("contract") != "paper_journal_verified_device_rebind_v1"
                or row.get("verified_bytes") != proof["prefix_bytes"]
                or not isinstance(row.get("head_sha256"), str)
                or len(row["head_sha256"]) != 64):
            raise RuntimeError(f"no original immutable head for {name}")
    return rows, {"path": str(path.resolve()), "sha256": repair._sha256(path)}


def verified_managed_prefix(path: Path, proof: dict, original_head: str) -> tuple[str, dict]:
    """Compare original raw bytes and all appended raw/immutable bytes."""
    path = Path(path)
    length = int(proof["prefix_bytes"])
    if not managed(path) or length <= 0:
        raise RuntimeError("managed prefix verification requires an enrolled nonempty journal")
    snapshot = JournalSnapshot(path, minimum_offset=length - 1)
    if not snapshot.extends(original_head, length):
        raise RuntimeError("immutable journal does not extend the original accepted head")
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    try:
        before = os.fstat(fd)
        if (not stat.S_ISREG(before.st_mode)
                or (before.st_dev, before.st_ino) != (proof["device"], proof["inode"])
                or before.st_size != snapshot.size or before.st_size < length
                or _generation(before) != snapshot.generation):
            raise RuntimeError("managed journal raw projection identity changed")
        digest = hashlib.sha256()
        remaining = length
        while remaining:
            block = os.read(fd, min(8 * 1024 * 1024, remaining))
            if not block:
                raise RuntimeError("managed journal original prefix was truncated")
            digest.update(block)
            remaining -= len(block)
        if digest.hexdigest() != proof["sha256"]:
            raise RuntimeError("managed journal original raw prefix differs from full baseline")
        appended = 0
        for index, start in enumerate(snapshot.starts):
            if start < length:
                continue
            chunk = snapshot.read_chunk(index)
            if os.pread(fd, len(chunk), start) != chunk:
                raise RuntimeError("new raw journal bytes differ from immutable append")
            appended += len(chunk)
        if appended != snapshot.size - length:
            raise RuntimeError("new immutable journal bytes are incomplete")
        after = os.fstat(fd)
        if (_generation(before) != _generation(after)
                or _generation(path.lstat()) != _generation(after)
                or snapshot.pointer != JournalSnapshot(path, minimum_offset=length - 1).pointer):
            raise RuntimeError("managed journal changed during verification")
    finally:
        os.close(fd)
    return digest.hexdigest(), {"journal": path.name, "original_prefix_bytes": length,
        "append_bytes": appended, "original_head_sha256": original_head,
        "current_head_sha256": snapshot.head["sha256"],
        "ancestor_nodes_verified": len(snapshot.ancestors),
        "original_raw_prefix_sha256_verified": True,
        "new_raw_equals_immutable": True}


def bounded_suffix_rows(path: Path, offset: int) -> Iterator[dict]:
    if not managed(path):
        with Path(path).open("rb") as handle:
            handle.seek(offset)
            for line in handle:
                if line.endswith(b"\n"):
                    yield json.loads(line)
        return
    with open_paper_journal_range(path, minimum_offset=offset) as handle:
        for line in handle:
            if line.endswith(b"\n"):
                yield json.loads(line)


@contextmanager
def _bounded_audit_readers(root: Path, *, parent_acceptance: Path | None = None):
    """Change only this process's read helpers; retain the canonical oracle."""
    manifest = repair._object(root / "ledger_repair_manifest.json")
    baseline = repair._object(root / "journal_prefix_baseline.json")
    live = Path(manifest["live_dir"]).resolve()
    heads, head_receipt = _head_recovery(live, baseline, parent_acceptance)
    prior_prefix = canonical.prefix_sha256
    prior_suffix = canonical.suffix_rows
    prior_atomic = repair._atomic_json
    digest_cache: dict[tuple, str] = {}
    details: dict[str, dict] = {}
    captured: list[dict] = []
    acceptance = (root / "acceptance.json").resolve()

    def prefix(path: Path, length: int) -> str:
        source = Path(path).resolve()
        if source.parent != live or source.name not in baseline["journals"]:
            return prior_prefix(path, length)
        proof = baseline["journals"][source.name]
        if length != proof["prefix_bytes"]:
            raise RuntimeError("scoped verifier requested a different original prefix")
        info = source.stat()
        head_path = source.parent / "journal_heads" / f"{source.name}.json"
        head_generation = _generation(head_path.stat()) if managed(source) else None
        key = (str(source), length, *_generation(info), head_generation)
        if key in digest_cache:
            return digest_cache[key]
        if managed(source):
            head = heads[source.name]["head_sha256"]
            result, item = verified_managed_prefix(source, proof, head)
            details[source.name] = item
        else:
            result = prior_prefix(source, length)
            after = source.stat()
            if _generation(info) != _generation(after):
                raise RuntimeError("legacy journal changed during prefix hash")
            details[source.name] = {"journal": source.name,
                "original_prefix_bytes": length, "original_raw_prefix_sha256_verified": result == proof["sha256"],
                "managed": False}
        digest_cache[key] = result
        return result

    def capture_acceptance(path: Path, payload: dict) -> None:
        if Path(path).resolve() == acceptance:
            captured.append(payload)
            return
        prior_atomic(path, payload)

    canonical.prefix_sha256 = prefix
    canonical.suffix_rows = bounded_suffix_rows
    repair._atomic_json = capture_acceptance
    try:
        yield details, head_receipt, captured, prior_atomic
    finally:
        canonical.prefix_sha256 = prior_prefix
        canonical.suffix_rows = prior_suffix
        repair._atomic_json = prior_atomic


def verify_live_projection(root: Path, *, api_base: str | None = None,
                           parent_acceptance: Path | None = None) -> dict:
    root = Path(root).resolve()
    if (root / "acceptance.json").exists():
        raise RuntimeError("canonical full acceptance already exists")
    with _bounded_audit_readers(root, parent_acceptance=parent_acceptance) as (details, head_receipt, captured, write):
        result = canonical.verify(root, [])
    if len(captured) != 1 or captured[0] != result:
        raise RuntimeError("canonical oracle acceptance interception failed")
    manifest = repair._object(root / "ledger_repair_manifest.json")
    mode = repair._object(Path(manifest["live_dir"]) / "state.json")["modes"][manifest["market"]]
    position_evidence = []
    if api_base:
        for item in manifest["applied_sessions"]:
            day = item["session_date"]
            expected = [row for row in mode["positions"].values() if row.get("session_date") == day]
            rows, offset = [], 0
            while True:
                response = canonical._api(api_base, "positions", {"mode": manifest["market"],
                    "date": day, "limit": 200, "offset": offset})
                page = response["rows"]
                rows.extend(page)
                if not response.get("has_more"):
                    break
                if not page or len(rows) > len(expected):
                    raise RuntimeError("position API pagination did not advance")
                offset += len(page)
            ids = {row["signal_id"] for row in expected}
            position_evidence.append({"session_date": day,
                **canonical.verify_api_positions(rows, expected, ids)})
    result.update({"status": "live_projection_verified_history_api_pending",
        "canonical_financial_oracle_status": result["status"],
        "cold_reconstruction_of_older_immutable_objects_verified": False,
        "public_history_api_verified": False,
        "position_api_evidence": position_evidence,
        "incremental_journal_proof": details,
        "original_head_recovery_receipt": head_receipt,
        "verifier_path": str(Path(__file__).resolve()),
        "verifier_sha256": repair._sha256(Path(__file__)),
    })
    write(root / "live_projection_acceptance.json", result)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--operation-root", type=Path, required=True)
    parser.add_argument("--api-base")
    parser.add_argument("--parent-acceptance", type=Path,
                        help="Earlier fully hashed live-projection receipt whose head is this baseline")
    args = parser.parse_args()
    result = verify_live_projection(args.operation_root, api_base=args.api_base,
                                    parent_acceptance=args.parent_acceptance)
    print(json.dumps({"status": result["status"], "market": result["market"],
        "sessions": [{key: row[key] for key in ("session_date", "entry_shares", "exit_shares", "minute_points",
            "unsourced_held_price_minutes")} for row in result["sessions"]],
        "position_api_evidence": result["position_api_evidence"],
        "cold_reconstruction_of_older_immutable_objects_verified": False,
        "public_history_api_verified": False}, ensure_ascii=False))


if __name__ == "__main__":
    main()
