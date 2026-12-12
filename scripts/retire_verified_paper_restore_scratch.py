#!/usr/bin/env python3
"""Retire the exact disposable 12/03 C restoration, keeping its pinned D source.

Only the original independently restored scratch is eligible. This cannot
retire a ledger writer, the archive, an original source, or another recovery.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import stat
import time

from downloader.artifact_io import atomic_write_json
from scripts import audit_tw_day_trade_fixed_restore as fixed
from scripts import run_offline_replay_pair_migration as offline
from scripts import verify_tw_day_trade_d_restore as restore
from scripts.retire_local_offline_artifacts import COMMON_OWNER
from scripts.retire_tw_signal_tier_original import windows_c_available_bytes
from stockagent.data_sync import artifact_discard, packed_snapshots, paper_candidate_stream, windows_cold_io
from stockagent.data_sync.packed_member_stream import read_stable_bytes
from stockagent.data_sync.remote_legacy_return import unlink_preserved_file_names
from stockagent.live import paper_recovery

ROOT = restore.ROOT
OLDER = ROOT / "artifacts/operations/tw-prior-close-D-recovery-20261203.JxibcE99"
SOURCE = OLDER / "restored-ledger"
LEGACY_DATASET = "tw-paper-settlement-before-692874"
CONTRACT = "verified_disposable_paper_restore_retirement_v1"


def _json(path, limit=1 << 20):
    return json.loads(read_stable_bytes(path, maximum=limit))


def _inventory(source, accepted):
    cohort = paper_recovery.inventory(source)
    # This exact older capture predates excluding the derived SQLite WAL index.
    shm = source / paper_recovery.BROKER_WAL_INDEX
    info = shm.lstat()
    if not stat.S_ISREG(info.st_mode):
        raise ValueError("legacy restored WAL index is not a regular file")
    cohort["files"][shm.name] = {"size": info.st_size, "mode": stat.S_IMODE(info.st_mode),
                                "mtime_ns": info.st_mtime_ns, "generation": list(paper_recovery._source_stat(info))}
    identity = hashlib.sha256(json.dumps(
        {"files": cohort["files"], "directories": sorted(cohort["directories"])},
        sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()
    observed = artifact_discard._observed(source, "directory")
    members = {row["path"]: row for row in observed["rows"]}
    if (identity != accepted["restored_inode_inventory_sha256"]
            or set(members) != cohort["files"].keys() | cohort["directories"].keys()
            or observed["files"] != accepted["recovered"]["verified_files"]
            or observed["allocated_unique_file_bytes"] != observed["reclaimable_allocated_file_bytes"]
            or any(row["cross_filesystem"] for row in observed["rows"])
            or any(row["kind"] != "file" or row["signature"][:5] != value["generation"]
                   for name, value in cohort["files"].items() for row in (members[name],))):
        raise ValueError("old C scratch no longer matches the independently restored inode inventory")
    return observed


def _archive(store, accepted):
    if (accepted["state"] != "independent_D_restore_verified" or accepted["dataset"] != LEGACY_DATASET
            or accepted["capture_revision"] != 692874 or accepted["paper_only"] is not True
            or accepted["original_modified"] is not False or accepted["recovered"]["target"] != str(SOURCE)
            or accepted["runtime"]["inventory_restored_exactly"] is not True
            or accepted["runtime"]["complete_mode_values_verified"] is not True):
        raise ValueError("scratch does not have its original independent paper restore acceptance")
    snap = paper_candidate_stream.physical_generation(store, LEGACY_DATASET, accepted["snapshot_id"], accepted["manifest_sha256"])
    pack, size, sha = paper_candidate_stream.packed_file(store, snap, "original.zip")
    if (str(pack), size, sha) != (accepted["cold_object"], accepted["archive_bytes"], accepted["archive_sha256"]):
        raise ValueError("legacy recovery carrier changed")
    return snap, pack


def _backup_bytes(store, snap, pack, accepted):
    manifest = json.loads(paper_candidate_stream.read_blob(store, snap, "manifest.json", 96 << 20))
    capture = json.loads(paper_candidate_stream.read_blob(store, snap, "capture.json", 8 << 20))
    fixed.verify_manifest_binding(manifest, capture, Path(capture["staged"]))
    if capture["fence"]["state_revision"] != 692874 or manifest["archive_sha256"] != accepted["archive_sha256"]:
        raise ValueError("old D carrier, capture and content manifest disagree")
    sha, size = hashlib.sha256(), 0
    with windows_cold_io.binary_reader(pack, expected_bytes=accepted["archive_bytes"], read_idle_timeout=120) as handle:
        while block := handle.read(paper_recovery.BLOCK):
            sha.update(block)
            size += len(block)
    if (size, sha.hexdigest()) != (accepted["archive_bytes"], accepted["archive_sha256"]):
        raise ValueError("fresh D archive readback differs")


def _reference_gate(source, observed):
    if blockers := artifact_discard._gates(source, observed, ROOT,
            Path("/srv/stockagent-packed-materialized"), restore.D, allow_opaque_symlinks=True):
        raise BlockingIOError("scratch has active or protected references: " + ", ".join(blockers))


def retire(work, accounting, *, apply=False):
    if (SOURCE.resolve(strict=True) != SOURCE or SOURCE.stat().st_dev != ROOT.stat().st_dev
            or any(Path(line.split()[4]).is_relative_to(SOURCE)
                   for line in Path("/proc/self/mountinfo").read_text().splitlines())):
        raise ValueError("require the old unmounted C scratch on the original filesystem")
    operations = ROOT / "artifacts/operations"
    if (work.resolve(strict=True) != work or not work.is_relative_to(operations)
            or work.stat().st_uid != os.geteuid() or work.stat().st_mode & 0o077
            or work == OLDER or work.is_relative_to(OLDER) or accounting.parent != work):
        raise ValueError("require private operation receipts separate from the retired scratch")
    checked = _json(accounting)
    if (checked.get("positions") != 458 or checked.get("live_financial_content_verified_against_D") is not True
            or checked.get("unrouted_batch_verified") is not True or checked.get("ledger_modified") is not False
            or len(checked.get("accounting_preview", {}).get("modes", {})) != 6):
        raise ValueError("paired current D restore and full accounting preview required first")
    old = _json(OLDER / "D-restore-verified.json")
    store = restore._private_store()
    snap, pack = _archive(store, old)
    allocation = _inventory(SOURCE, old)
    _reference_gate(SOURCE, allocation)
    proof = {"contract": CONTRACT, "source": str(SOURCE),
             "source_fingerprint": allocation["fingerprint"], "archive_generation": list(paper_recovery._source_stat(pack.lstat())),
             "D_snapshot": old["snapshot_id"], "D_manifest_sha256": old["manifest_sha256"],
             "D_archive_sha256": old["archive_sha256"], "files": allocation["files"],
             "candidate_allocated_bytes": allocation["reclaimable_allocated_file_bytes"]}
    plan = work / "legacy-C-retirement-plan.json"
    result = work / "legacy-C-retirement-result.json"
    if result.exists():
        raise FileExistsError("retain the completed or interrupted retirement journal")
    if not apply:
        if plan.exists():
            raise FileExistsError("retain the original plan; no replacing previously qualified proof")
        _backup_bytes(store, snap, pack, old)
        covered = _inventory(SOURCE, old)
        if (covered["fingerprint"] != proof["source_fingerprint"] or
                list(paper_recovery._source_stat(pack.lstat())) != proof["archive_generation"]):
            raise OSError("C scratch or D backup changed during fresh verification")
        _reference_gate(SOURCE, covered)
        payload = {**proof, "state": "eligible", "verified_at_epoch": time.time(),
                   "independent_D_archive_bytes": old["archive_bytes"], "reclaimed_allocated_bytes": 0}
        atomic_write_json(plan, payload, durable=True)
        return payload

    admission = _json(plan)
    if (admission.get("state") != "eligible" or any(admission.get(k) != v for k, v in proof.items())
            or not 0 <= time.time() - admission["verified_at_epoch"] <= 900):
        raise ValueError("no fresh matching no-mutation D/C plan")
    pin = paper_candidate_stream.retain(store, LEGACY_DATASET, old["snapshot_id"], old["manifest_sha256"], SOURCE)
    with ExitStack() as locks:
        offline._owner(locks, COMMON_OWNER)
        for name in ("publish-retention-global.lock", f"publish-{LEGACY_DATASET}.lock"):
            locks.enter_context(packed_snapshots._try_publication_lock(store / ".local-state/locks" / name, shared=True))
        paper_candidate_stream.restore_pin(store, LEGACY_DATASET, old["snapshot_id"], old["manifest_sha256"])
        _archive(restore._private_store(), old)
        current = _inventory(SOURCE, old)
        _reference_gate(SOURCE, current)
        if (current["fingerprint"] != proof["source_fingerprint"]
                or list(paper_recovery._source_stat(pack.lstat())) != proof["archive_generation"]):
            raise OSError("scratch or retained backup changed before quarantine")
        quarantine = SOURCE.with_name("." + SOURCE.name + ".D-verified-retirement")
        if quarantine.exists() or quarantine.is_symlink():
            raise FileExistsError("exact quarantine already exists")
        service_before = offline_service_identity()
        payload = {**admission, "quarantine": str(quarantine), "retained_D_pin": pin["pin_path"]}
        atomic_write_json(result, {**payload, "state": "quarantine_pending"}, durable=True)
        SOURCE.rename(quarantine)
        try:
            after_rename = _inventory(quarantine, old)
            if (after_rename["rows"] != current["rows"] or
                    not artifact_discard._same_root_before_after_rename(current["root_signature"],
                                                                       after_rename["root_signature"], "directory")):
                raise OSError("quarantine changed before unlink")
            _reference_gate(quarantine, after_rename)
            if service_before != offline_service_identity():
                raise OSError("protected service changed before unlink")
        except (OSError, ValueError, RuntimeError):
            quarantine.rename(SOURCE)
            atomic_write_json(result, {**payload, "state": "quarantine_reverted"}, durable=True)
            raise
        before = os.statvfs(OLDER)
        host_before = windows_c_available_bytes()
        atomic_write_json(result, {**payload, "state": "exact_unlink_started"}, durable=True)
        reclaimed = unlink_preserved_file_names(quarantine, after_rename["rows"])
        directories = (row["path"] for row in after_rename["rows"] if row["kind"] == "directory")
        for name in sorted(directories, key=lambda name: name.count("/"), reverse=True):
            (quarantine / name).rmdir()
        quarantine.rmdir()
        fd = os.open(OLDER, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        after = os.statvfs(OLDER)
        host_after = windows_c_available_bytes()
        payload.update(state="retired_exact_C_scratch", reclaimed_allocated_bytes=reclaimed,
                       guest_observed_available_delta_bytes=after.f_frsize * after.f_bavail - before.f_frsize * before.f_bavail,
                       windows_observed_available_delta_bytes=None if None in (host_before, host_after) else host_after - host_before,
                       protected_services_unchanged=service_before == offline_service_identity(),
                       original_ledger_modified=False, backup_deleted=False)
        atomic_write_json(result, payload, durable=True)
        return payload


def offline_service_identity():
    from scripts.retire_tw_old_signal_aliases import _service_snapshot
    return _service_snapshot()


if __name__ == "__main__":
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--work", type=Path, required=True)
    args.add_argument("--accounting", type=Path, required=True)
    args.add_argument("--apply", action="store_true")
    parsed = args.parse_args()
    print(json.dumps(retire(parsed.work, parsed.accounting, apply=parsed.apply), ensure_ascii=False), flush=True)
