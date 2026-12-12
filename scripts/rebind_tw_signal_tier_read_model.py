#!/usr/bin/env python3
"""Reuse the exact existing date index after a qualified signal-only exchange.

An inode change alone normally invalidates derived reads. Only this operation's
independent full-stream SHA and stopped-writer exchange justify keeping spans.
This does not modify the signal journal, any business record or a backup.
"""
from __future__ import annotations

import argparse
from dataclasses import replace
from datetime import datetime
import hashlib
import json
from pathlib import Path
import subprocess
from zoneinfo import ZoneInfo

from downloader.artifact_io import atomic_write_json
from stockagent.live import paper_journal as journal, paper_signal_tiering as tier
from stockagent.live import tw_day_trade_dashboard as dashboard
from stockagent.live.day_trade_maintenance import control_lease

PUBLIC = "stockagent-public-dashboards.service"


def verified_shard(index, raw_generation, day, receipt, body_path):
    if not isinstance(receipt, dict) or not body_path.is_file() or body_path.is_symlink():
        return None
    old_size = receipt.get("source_observed_size")
    if (receipt.get("schema_version") != dashboard._DETAIL_SESSION_PROJECTION_VERSION
            or receipt.get("source_identity") != list(raw_generation[:2])
            or receipt.get("source_lineage") != index.lineage
            or receipt.get("spans") != [list(span) for span in index.spans[day]]
            or type(old_size) is not int or old_size > index.observed_size
            or old_size < max(end for _, end in index.spans[day])
            or (old_size == index.observed_size and (receipt.get("source_modified_ns"),
                receipt.get("source_changed_ns")) != (index.modified_ns, index.changed_ns))
            or type(receipt.get("rows")) is not int or receipt["rows"] <= 0):
        return None
    signature = tier._member(body_path)
    if (0 < signature[2] <= dashboard._DETAIL_SESSION_PROJECTION_MAX_BYTES
            and dashboard._session_projection_sha256(body_path, signature) == receipt.get("parquet_sha256")
            and tier._member(body_path) == signature):
        return signature
    return None


def reconcile(work: Path, *, apply: bool) -> dict:
    _, plan, source, original = tier._plan(work)
    tier._check_backup(plan)
    if plan.get("state") != "installed_waiting_native_acceptance":
        raise ValueError("a proven installed representation is required")
    installed = tuple(plan["installed_generation"])
    prior = tuple(plan["retained_generation"])
    head = plan["head"]["sha256"]
    size = plan["sealed_prefix_bytes"]

    def assert_generations():
        if (tier._member(original) != prior or tier._member(source) != installed
                or prior[2] != size or installed[2] != size
                or journal.head_for_source_generation(source, installed) != head
                or journal.sealed_projection_bytes(source) != size):
            raise OSError("representation advanced or exact original/closed head is unavailable")

    assert_generations()
    index_path = dashboard._persistent_ledger_index_path(source, recorded_at_fallback=False)
    projection_root = dashboard._detail_session_projection_root(source, dashboard._SIGNAL_PAGE_COLUMN_TYPES)
    if index_path is None or not index_path.is_file() or index_path.is_symlink() or projection_root is None:
        raise OSError("canonical persisted date index is unavailable")
    index_generation = tier._member(index_path)
    index = dashboard._load_persistent_ledger_index(source, recorded_at_fallback=False, stat=original.stat())
    if (index is None or (index.device, index.inode, index.observed_size, index.modified_ns) != prior[:4]
            or index.scanned_offset != size or index.prefix_sha256 != plan["logical_sha256"]
            or index.journal_head is not None or tier._member(index_path) != index_generation):
        raise OSError("previous date index lacks the exact independent full-stream SHA")
    all_spans = sorted(span for ranges in index.spans.values() for span in ranges)
    if not all_spans or any(a[1] > b[0] for a, b in zip(all_spans, all_spans[1:])):
        raise ValueError("overlapping or absent date-index spans")
    updated = replace(index, device=installed[0], inode=installed[1], modified_ns=installed[3],
                      changed_ns=installed[4], journal_head=head, prefix_sha256=None)
    transfers = []
    for day, spans in index.spans.items():
        receipt_path, body = projection_root / f"{day}.json", projection_root / f"{day}.parquet"
        if not spans or not receipt_path.is_file() or receipt_path.is_symlink():
            continue
        generation = tier._member(receipt_path)
        try:
            receipt = json.loads(receipt_path.read_bytes())
            if not isinstance(receipt, dict) or receipt.get("source") != str(source.resolve()):
                continue
            body_signature = verified_shard(index, prior, day, receipt, body)
            if body_signature is not None and tier._member(receipt_path) == generation:
                transfers.append((day, receipt_path, generation, receipt, body_signature))
        except (OSError, TypeError, ValueError, KeyError):
            continue  # unmatched or damaged replaceable shard keeps the normal reader fallback
    result = {"contract": "exact_signal_rebind_read_model_v1", "state": "eligible", "indexed_dates": len(index.spans),
              "indexed_spans": len(all_spans), "logical_size": size, "logical_sha256": plan["logical_sha256"],
              "journal_head": head, "canonical_index": str(index_path),
              "reusable_session_projections": len(transfers), "body_bytes_verified": sum(item[-1][2] for item in transfers),
              "latest_indexed_date": max(index.spans), "reused_latest_projection": any(item[0] == max(index.spans) for item in transfers),
              "ledger_records_changed": 0, "historical_jsonl_bytes_reindexed": 0}
    assert_generations()
    if not apply:
        return result
    out = work / "read-model-rebind.json"
    if out.exists() or tier._member(index_path) != index_generation:
        raise OSError("read-model handoff already performed or index changed")
    evidence = work / "read-model-rebind-before.json"
    atomic_write_json(evidence, {"index": json.loads(index_path.read_bytes()),
                                "shards": {day: receipt for day, _, _, receipt, _ in transfers}}, durable=True)
    for day, path, pinned, receipt, body_signature in transfers:
        if (tier._member(path) != pinned or tier._member(path.with_suffix(".parquet")) != body_signature):
            raise OSError("a reader cache changed during owner handoff")
        new_receipt = {**receipt, "source_identity": list(installed[:2]), "source_observed_size": size,
                       "source_modified_ns": installed[3], "source_changed_ns": installed[4]}
        dashboard._atomic_private_bytes(path, json.dumps(new_receipt, separators=(",", ":")).encode())
    assert_generations()
    dashboard._persist_ledger_index(source, recorded_at_fallback=False, index=updated)
    actual = dashboard._load_persistent_ledger_index(source, recorded_at_fallback=False, stat=source.stat())
    if actual != updated:
        raise OSError("rebound index failed the normal reader")
    for day, _, _, _, _ in transfers:
        if not dashboard._validated_projected_ledger_session_file(source, index=actual, session_date=day,
                projected_schema=dashboard._SIGNAL_PAGE_COLUMN_TYPES, load_body=False):
            raise OSError("rebound session shard failed the normal reader: " + day)
    assert_generations()
    result.update(state="rebound_verified", updated_at=datetime.now(ZoneInfo("Asia/Taipei")).isoformat())
    atomic_write_json(out, result, durable=True)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    work = args.work.resolve(strict=True)
    native = json.loads((work / "activation.json").read_bytes())
    if native.get("state") != "native_accepted_pending_public_and_natural_append":
        raise ValueError("qualified native cutover must be complete before reusing its cache")
    if args.apply:
        with control_lease(owner="closed-signal-public-read-model", timeout_seconds=15.):
            admission = reconcile(work, apply=False)
            if not admission["reused_latest_projection"]:
                raise OSError("latest session has no matching existing shard; leave original public owner alone")
            try:
                subprocess.run(["systemctl", "stop", PUBLIC], timeout=45, check=True)
                result = reconcile(work, apply=True)
            finally:
                subprocess.run(["systemctl", "start", PUBLIC], timeout=180, check=True)
    else:
        result = reconcile(work, apply=False)
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
