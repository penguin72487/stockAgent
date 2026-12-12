#!/usr/bin/env python3
"""Bind complete TW corporate-action summaries to their selected working bytes.

This is a bounded transition repair for summaries emitted while a preserved
legacy Parquet and a newer working generation coexisted. It never changes data
rows or turns an incomplete source attempt into a complete one.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timezone
import fcntl
import hashlib
import json
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from downloader.artifact_io import atomic_write_bytes, atomic_write_json, sha256_file
from stockagent.data.partitioned_parquet import ParquetSource, resolve_source
from stockagent.data.working_parquet import byte_object_receipt


def _summary(path: Path) -> tuple[bytes, dict]:
    original = path.read_bytes()
    value = json.loads(original)
    if (not isinstance(value, dict) or value.get("baseline_established") is not True
            or value.get("coverage_complete") is not True
            or int(value.get("failure_count", -1)) != 0):
        raise ValueError(f"incomplete corporate-action summary: {path}")
    return original, value


def _previous_receipt(path: Path, receipt: dict, selected: dict) -> str:
    if not isinstance(receipt, dict):
        raise ValueError("missing prior output receipt")
    recorded_path = Path(str(receipt.get("path", ""))).resolve(strict=False)
    if (int(receipt.get("size", -1)) == selected["size"]
            and receipt.get("sha256") == selected["sha256"]
            and recorded_path == Path(selected["path"]).resolve(strict=True)
            and receipt.get("source_byte_lineage") == selected.get("source_byte_lineage")):
        return "selected"
    if (not path.is_file() or recorded_path != path.resolve(strict=True)
            or int(receipt.get("size", -1)) != path.stat().st_size
            or receipt.get("sha256") != sha256_file(path)
            or receipt.get("source_byte_lineage") is not None):
        raise ValueError(f"prior receipt matches neither selected nor preserved bytes: {path}")
    return "preserved_legacy"


def _keys(path: Path, *, expected_rows: int, required: set[str]) -> set[tuple[date, str]]:
    with ParquetSource(resolve_source(path)) as source:
        if not required <= set(source.schema.names) or source.rows != expected_rows:
            raise ValueError(f"selected corporate-action schema/row count differs: {path}")
        rows = source.read(columns=["date", "symbol"]).to_pylist()
    keys = {(row["date"], str(row["symbol"]).strip()) for row in rows}
    if (len(keys) != expected_rows
            or any(not isinstance(day, date) or not symbol for day, symbol in keys)):
        raise ValueError(f"selected corporate-action event keys are invalid: {path}")
    return keys


def reconcile(live_root: Path, *, apply: bool, evidence_root: Path) -> dict:
    live_root = live_root.resolve(strict=True)
    reference = live_root / "tw_corporate_action_reference.parquet"
    entitlement = live_root / "tw_corporate_action_entitlements.parquet"
    reference_summary = reference.with_suffix(".summary.json")
    entitlement_summary = entitlement.with_suffix(".summary.json")
    reference_before, ref = _summary(reference_summary)
    entitlement_before, ent = _summary(entitlement_summary)
    ref_bytes = byte_object_receipt(reference)
    ent_bytes = byte_object_receipt(entitlement)
    ref_prior = _previous_receipt(reference, ref.get("output_receipt"), ref_bytes)
    ent_prior = _previous_receipt(entitlement, ent.get("output_receipt"), ent_bytes)
    ref_keys = _keys(reference, expected_rows=int(ref["rows"]),
                     required={"date", "symbol", "reference_price", "event_type"})
    ent_keys = _keys(entitlement, expected_rows=int(ent["rows"]),
                     required={"date", "symbol", "handling", "cash_payment_date"})
    if max(day for day, _ in ref_keys) > date.fromisoformat(str(ref["end_date"])[:10]):
        raise ValueError("reference data extends past its declared end")
    start = date.fromisoformat(str(ent["coverage_start"])[:10])
    end = date.fromisoformat(str(ent["coverage_end"])[:10])
    if (ent_keys != {(day, symbol) for day, symbol in ref_keys if start <= day <= end}
            or int(ent.get("reference_rows", -1)) != len(ent_keys)):
        raise ValueError("entitlement event keys do not exactly classify the reference interval")
    prior_reference_claim = ent.get("reference_receipt")
    if (not isinstance(prior_reference_claim, dict)
            or prior_reference_claim.get("sha256") != ref.get("output_receipt", {}).get("sha256")
            or prior_reference_claim.get("summary_sha256") != hashlib.sha256(reference_before).hexdigest()):
        raise ValueError("entitlement source reference does not match prior reference summary")
    raw = ent.get("raw_receipt_manifest")
    if not isinstance(raw, dict):
        raise ValueError("entitlement raw receipt manifest missing")
    raw_path = (live_root / str(raw.get("relative_path", ""))).resolve(strict=True)
    if (not raw_path.is_relative_to(live_root) or raw_path.stat().st_size != raw.get("size")
            or sha256_file(raw_path) != raw.get("sha256")):
        raise ValueError("entitlement raw receipt manifest differs")

    ref["output_receipt"] = ref_bytes
    new_reference_bytes = (json.dumps(ref, ensure_ascii=True, sort_keys=True, indent=2) + "\n").encode()
    ent["output_receipt"] = ent_bytes
    ent["reference_receipt"] = {
        **ref_bytes, "summary_path": str(reference_summary),
        "summary_sha256": hashlib.sha256(new_reference_bytes).hexdigest(),
        "rows": len(ref_keys),
    }
    report = {
        "contract": "tw_corporate_selected_working_receipt_reconciliation_v1",
        "status": "applied" if apply else "verified_candidate",
        "reference_prior_basis": ref_prior, "entitlement_prior_basis": ent_prior,
        "reference_rows": len(ref_keys), "entitlement_rows": len(ent_keys),
        "reference_source": ref_bytes, "entitlement_source": ent_bytes,
        "broker_orders": 0, "data_rows_changed": 0,
        "observed_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    if apply and ref_prior == ent_prior == "selected":
        report["status"] = "already_current"
        return report
    if apply:
        evidence_root.mkdir(parents=True, exist_ok=True)
        for path, original in ((reference_summary, reference_before),
                               (entitlement_summary, entitlement_before)):
            backup = evidence_root / (path.name + "." + hashlib.sha256(original).hexdigest() + ".before")
            if backup.exists():
                if backup.read_bytes() != original:
                    raise ValueError("prior summary backup collision")
            else:
                atomic_write_bytes(backup, original, durable=True)
        if reference_summary.read_bytes() != reference_before or entitlement_summary.read_bytes() != entitlement_before:
            raise ValueError("corporate-action summary changed before publication")
        atomic_write_json(reference_summary, ref, durable=True, ensure_ascii=True, sort_keys=True)
        atomic_write_json(entitlement_summary, ent, durable=True, ensure_ascii=True, sort_keys=True)
        report["reference_summary_sha256"] = sha256_file(reference_summary)
        report["entitlement_summary_sha256"] = sha256_file(entitlement_summary)
        atomic_write_json(evidence_root / "latest.json", report, durable=True)
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live-root", type=Path, default=Path("/srv/stockagent-live/data_tw_public"))
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--wait-seconds", type=float, default=0.0,
                        help="Wait at most this long for the original TW public source lease")
    parser.add_argument("--evidence-root", type=Path,
                        default=ROOT / "artifacts/operations/tw-corporate-working-receipts-20261117")
    args = parser.parse_args()
    if not 0.0 <= args.wait_seconds <= 60.0:
        parser.error("--wait-seconds must be between 0 and 60")
    lock = args.live_root.resolve(strict=True).parent / ".locks/tw-public-refresh.lock"
    with lock.open("a+b") as handle:
        deadline = time.monotonic() + args.wait_seconds
        while True:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    print("corporate-action source owner is active; retry after its natural exit", file=sys.stderr)
                    return 75
                time.sleep(min(0.1, max(0.0, deadline - time.monotonic())))
        try:
            result = reconcile(args.live_root, apply=args.apply, evidence_root=args.evidence_root)
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
