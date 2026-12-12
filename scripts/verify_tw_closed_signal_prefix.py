#!/usr/bin/env python3
"""Verify or recover an exact historical signal prefix from the fixed D archive.

This reads no live or rollback journal and never changes either of them. A
verification-only run does not expand the decoded prefix into a raw file.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
import time

from downloader.artifact_io import atomic_write_json
from scripts import publish_tw_closed_signal_history as cold
from stockagent.live import paper_journal, paper_recovery, paper_signal_tiering as tier


class PrefixProof:
    def __init__(self, size: int, digest: str, *, output=None, progress=None):
        if type(size) is not int or not 0 < size <= paper_journal.MAX_SOURCE_BYTES or not cold.sha(digest):
            raise ValueError("invalid historical signal prefix identity")
        self.size, self.digest, self.output = size, digest, output
        self.progress = progress
        self.hash = hashlib.sha256()
        self.read = 0
        self.last = b""
        self.started = self.reported = time.monotonic()

    def __call__(self, block: bytes):
        if self.read == self.size:
            return
        selected = memoryview(block)[:self.size - self.read]
        self.hash.update(selected)
        self.read += len(selected)
        self.last = bytes(selected[-1:])
        if self.output is not None and self.output.write(selected) != len(selected):
            raise OSError("short historical signal restore write")
        if self.progress is not None:
            self.progress(self.read, self.size)
            return
        now = time.monotonic()
        if now - self.reported >= 30:
            print(json.dumps({"phase": "verify_logical_signal_prefix", "verified_through_bytes": self.read,
                              "requested_bytes": self.size, "elapsed_s": round(now-self.started, 2)}), flush=True)
            self.reported = now

    def finish(self):
        if self.read != self.size or self.last != b"\n" or self.hash.hexdigest() != self.digest:
            raise ValueError("D does not independently reconstruct the exact complete-record signal prefix")


def _decode_base(store, fixed, scratch, proof, *, expected_base=None):
    target = cold.packed.fetch_packed_snapshot(store, scratch / "fixed", fixed,
                                              d_primary_native_blob_reads=True)
    candidates = [path for path in target.iterdir()
                  if re.fullmatch(r"signal-closed-\d{8}-[a-f0-9]{12}", path.name)]
    if len(candidates) != 1:
        raise ValueError("fixed D signal archive must contain one enrolled base")
    base, = candidates
    manifest, base_manifest, _ = cold.control(base / "manifest.json")
    signal = manifest["files"][paper_recovery.SIGNALS]
    if (manifest.get("contract") != paper_recovery.SPARSE_CONTRACT
            or manifest.get("independent_archive_readback") is not True
            or signal["size"] != signal["stored_offset"] or not proof.size <= signal["size"]
            or expected_base is not None and expected_base != (base.name, signal["size"], signal["sha256"])):
        raise ValueError("fixed D carrier does not cover the exact committed base")
    paper_recovery.restore_archive(base, scratch / "decoded", observe_signal=proof)
    proof.finish()
    return {"base_member":base.name, "base_manifest_sha256":base_manifest,
            "closed_base_bytes":signal["size"], "closed_base_sha256":signal["sha256"]}


def reconstruct_fixed(size: int, digest: str, *, fixed_version, output=None, progress=None):
    """Read a fixed D prefix without relying on a live ledger or an E precursor."""
    store, fixed = cold._fixed_release(*fixed_version)
    budget = int(fixed.manifest["source"]["logical_bytes"]) * 2 + (512 << 20)
    proof = PrefixProof(size, digest, output=output, progress=progress)
    with cold._restore_space(fixed.manifest_sha256, budget) as restore_root:
        with tempfile.TemporaryDirectory(prefix="tw-fixed-signal-prefix-", dir=restore_root) as tmp:
            base = _decode_base(store, fixed, Path(tmp), proof)
    return {"state":"verified_exact_D_signal_prefix", "scope":cold.DATASET, **base,
            "snapshot_id":fixed_version[0], "manifest_sha256":fixed_version[1],
            "logical_prefix_bytes":size, "logical_prefix_sha256":digest,
            "independent_D_to_E_decode":True, "live_and_old_signal_files_used":False,
            "raw_materialized":output is not None, "observed_at_epoch":time.time()}


def reconstruct(work: Path, size: int, digest: str, *, fixed_version=None, materialize=False):
    _, plan, source, _ = tier._plan(work)
    if source != cold.ROOT / "service_data/live/tw_day_trade_simulation/signals.jsonl":
        raise ValueError("prefix restore requires the enrolled TW signal archive")
    if size > plan["sealed_prefix_bytes"]:
        raise ValueError("requested range is not within the sealed base")
    if fixed_version is None:
        accepted = cold._prior(work / cold.D_ACCEPTED)
        if accepted is None:
            raise ValueError("no independently accepted D signal recovery version")
        fixed_version = (accepted["snapshot_id"], accepted["manifest_sha256"])
    store, fixed = cold._fixed_release(*fixed_version)
    basename = Path(plan["archive"]).parent.name
    # Two carrier-sized areas for the D view and for the decoded sparse
    # representation, rounded for small-file allocation, plus any raw output.
    carrier_bytes = int(fixed.manifest["source"]["logical_bytes"])
    budget = carrier_bytes * 2 + (512 << 20) + (size if materialize else 0)
    destination = None
    with cold._restore_space(fixed.manifest_sha256, budget) as restore_root:
        with tempfile.TemporaryDirectory(prefix="tw-fixed-signal-prefix-", dir=restore_root) as tmp:
            scratch = Path(tmp)
            expected = basename, plan["sealed_prefix_bytes"], plan["logical_sha256"]
            raw = scratch / paper_recovery.SIGNALS
            if materialize:
                with raw.open("xb") as output:
                    os.fchmod(output.fileno(), 0o600)
                    proof = PrefixProof(size, digest, output=output)
                    base = _decode_base(store, fixed, scratch, proof, expected_base=expected)
                    output.flush()
                    os.fsync(output.fileno())
            else:
                proof = PrefixProof(size, digest)
                base = _decode_base(store, fixed, scratch, proof, expected_base=expected)
            receipt = {"state": "verified_exact_D_signal_prefix", "scope": cold.DATASET,
                       "snapshot_id": fixed_version[0], "manifest_sha256": fixed_version[1],
                       **base,
                       "logical_prefix_bytes": size, "logical_prefix_sha256": digest,
                       "independent_D_to_E_decode": True, "live_and_old_signal_files_used": False,
                       "raw_materialized": materialize, "observed_at_epoch": time.time()}
            if materialize:
                final = Path(tempfile.mkdtemp(prefix="tw-restored-signal-prefix-", dir=restore_root))
                destination = final / raw.name
                os.link(raw, destination, follow_symlinks=False)
                atomic_write_json(final / "receipt.json", {**receipt, "target": str(destination)}, durable=True)
    return {**receipt, "target": str(destination) if destination else None}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--prefix-bytes", type=int, required=True)
    parser.add_argument("--expected-sha256", required=True)
    parser.add_argument("--fixed", nargs=2, metavar=("SNAPSHOT_ID", "MANIFEST_SHA256"))
    parser.add_argument("--materialize", action="store_true", help="write a new, independently verified raw copy to E")
    args = parser.parse_args()
    result = reconstruct(args.work.resolve(strict=True), args.prefix_bytes, args.expected_sha256,
                         fixed_version=args.fixed, materialize=args.materialize)
    print(json.dumps(result, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
