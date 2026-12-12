#!/usr/bin/env python3
"""Independently restore one durable paper commit, without holding the engine.

Only the three projections and the two commit markers are captured during the
short fenced read; large journals must match that generation and remain stable.
The detached archive may store the complete logical signal journal through its
original immutable head instead of duplicating the raw tail. Neither the live
head, allocation, order state nor storage policy is changed.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from downloader.artifact_io import atomic_write_json
from scripts.audit_tw_day_trade_restart import audit, committed_financial_fence
from stockagent.data_sync.cache_capacity import _admit_backing_volume, _control_directory, load_capacity_policy
from stockagent.data_sync.completed_forward_capacity import reserve_capacity
from stockagent.data_sync.packed_snapshots import _SourceEntry, _open_source_entry, _source_stat
from stockagent.live import paper_journal, paper_recovery
from stockagent.live.tw_day_trade_service_sync import committed_paper_read_guard, load_service_sync, require_paper_commit_identity


PROJECTIONS = ("state.json", "positions.json", "status.json")
MARKERS = ("service_sync.json", "service_sync_durable_ack.json")
FIXED = PROJECTIONS + MARKERS
BROKER_DB = paper_recovery.BROKER_WAL_INDEX.removesuffix("-shm")
BROKER_MEMBERS = (BROKER_DB, BROKER_DB + "-wal")
BROKER_CAPTURE_CONTRACT = "fixed_paper_broker_sqlite_commit_capture_v1"
BROKER_CAPTURE_LIMIT = 16 << 20


def _broker_snapshot(root):
    facts = {}
    for name in BROKER_MEMBERS:
        try:
            info = (root / name).lstat()
        except FileNotFoundError:
            continue
        if not stat.S_ISREG(info.st_mode):
            raise ValueError(f"broker snapshot requires a regular file: {name}")
        facts[name] = info
    if BROKER_DB not in facts:
        raise ValueError("fixed cohort requires the native broker database")
    if sum(info.st_size for info in facts.values()) > BROKER_CAPTURE_LIMIT:
        raise ValueError("native broker database/WAL exceed the short capture read-set")
    documents = {}
    for name, info in facts.items():
        entry = _SourceEntry(path=name, kind="file", mode=info.st_mode & 0o777,
                             size=info.st_size, source_stat=_source_stat(info))
        with _open_source_entry(root, entry) as stream:
            body = stream.read(entry.size + 1)
        if len(body) != entry.size:
            raise OSError(f"broker snapshot changed while reading: {name}")
        documents[name] = (entry, info.st_mtime_ns, body)
    return documents


def _capture_once(root, *, freeze_broker=False):
    with committed_paper_read_guard(root):
        receipt = load_service_sync(root)
        if not receipt or not receipt.get("durability_ack") or receipt.get("state_storage_contract") is not None:
            raise ValueError("an inline durable commit with a valid ACK is required")
        proof = committed_financial_fence(root)
        projections = receipt["projection_generations"]
        if (proof["state_revision"], proof["engine_run_id"], proof["journals"], proof["projections"]) != (
            receipt["state_revision"], receipt["engine_run_id"], receipt["journal_generations"], projections
        ):
            raise OSError("paper commit changed before capture")
        documents = {}
        for name in FIXED:
            info = (root / name).lstat()
            generation = list(_source_stat(info))
            if name in PROJECTIONS and generation != projections[name]:
                raise OSError("captured projection generation differs")
            maximum = (128 if name in PROJECTIONS else 2) * 1024**2
            if info.st_size > maximum:
                raise ValueError("oversized commit projection")
            entry = _SourceEntry(path=name, kind="file", mode=info.st_mode & 0o777,
                                 size=info.st_size, source_stat=tuple(generation))
            with _open_source_entry(root, entry) as stream:
                body = stream.read(maximum + 1)
            if len(body) != entry.size:
                raise OSError("short commit projection")
            documents[name] = (entry, info.st_mtime_ns, body)
        broker = _broker_snapshot(root) if freeze_broker else {}
        values = {name: json.loads(documents[name][2]) for name in FIXED if name != "positions.json"}
        require_paper_commit_identity(values["state.json"], values["status.json"], receipt)
        if (values[MARKERS[0]] != receipt
                or values[MARKERS[1]].get("marker_generation") != list(documents[MARKERS[0]][0].source_stat)
                or values[MARKERS[1]].get("durability_ack") != receipt["durability_ack"]
                or load_service_sync(root) != receipt
                or committed_financial_fence(root) != proof):
            raise OSError("paper commit changed during capture")
        if freeze_broker:
            members = {name: {"generation": list(entry.source_stat), "size": entry.size,
                              "sha256": hashlib.sha256(body).hexdigest()}
                       for name, (entry, _, body) in broker.items()}
            # Bracket the JSONL commit and both SQLite files together. SQLite
            # can checkpoint or replace the WAL without changing a ledger ACK.
            _check_broker_members(root, members)
            proof["broker_sqlite"] = {"contract": BROKER_CAPTURE_CONTRACT,
                "state_revision": proof["state_revision"], "engine_run_id": proof["engine_run_id"],
                "commit_id": receipt["durability_ack"]["commit_id"], "members": members}
            documents.update(broker)
    return proof, documents, receipt


def capture(root, attempts=24, *, freeze_broker=False):
    for attempt in range(attempts):
        try:
            return _capture_once(root, freeze_broker=freeze_broker)
        except (OSError, RuntimeError):
            if attempt + 1 == attempts:
                raise
            time.sleep(.13)


def _stable_members(observation, excluded=FIXED):
    excluded = set(excluded)
    return {key: item for key, item in observation["files"].items() if key not in excluded}


def _check_broker_members(root, members):
    """Fast rejection for an advancing SQLite DB/WAL, not a backup proof."""
    for name in BROKER_MEMBERS:
        try:
            current = tuple(_source_stat((root / name).lstat()))
        except FileNotFoundError:
            current = None
        expected = tuple(members[name]["generation"]) if name in members else None
        if current != expected:
            raise OSError(f"paper broker SQLite changed during fixed read: {name}")


def stage(root, target, bound, inventory, *, progress=None, prior_signal_capture=None):
    """Materialize the captured read-set; a racing bulk source fails closed."""
    proof, documents, _ = bound
    broker = proof.get("broker_sqlite")
    excluded = FIXED + BROKER_MEMBERS if broker else FIXED
    members = _stable_members(inventory, excluded)
    if broker:
        planned = {name: inventory["files"][name]["generation"]
                   for name in BROKER_MEMBERS if name in inventory["files"]}
        if planned != {name: row["generation"] for name, row in broker["members"].items()}:
            raise OSError("broker snapshot does not match the original capacity census")
    for key, expected in proof["journals"].items():
        if members.get(key, {}).get("generation") != expected:
            raise OSError(f"journal no longer matches captured commit: {key}")
    signal_name = paper_recovery.SIGNALS
    signal = members[signal_name]
    if not signal.get("stored_offset"):
        raise ValueError("expected an already bound sparse signal projection")
    pointer = paper_journal._pointer(root / signal_name)
    verified_bytes = 0
    next_broker_check = 0.0

    def check_broker(*, force=False):
        nonlocal next_broker_check
        if broker:
            return  # Use the immutable paired image; never substitute a later live WAL.
        now = time.monotonic()
        if force or now >= next_broker_check:
            _check_broker_members(root, members)
            next_broker_check = now + 1.0

    check_broker(force=True)

    def signal_progress(block):
        nonlocal verified_bytes
        check_broker()
        verified_bytes += len(block)
        if progress is not None:
            progress({"phase": "verify_fixed_live_signal", "bytes": verified_bytes,
                      "total_bytes": signal["size"]})

    prior = prior_signal_capture or {}
    previous = prior.get("signal_logical_sha256")
    reuse = (prior.get("contract") == "fixed_committed_paper_restore_v1"
             and prior.get("source") == str(root)
             and prior.get("exact_complete_original_commit_captured") is True
             and prior.get("original_live_ledger_modified") is False
             and prior.get("source_pointers", {}).get(signal_name) == pointer
             and prior.get("fence", {}).get("journals", {}).get(signal_name) == signal["generation"]
             and isinstance(previous, str) and re.fullmatch(r"[0-9a-f]{64}", previous) is not None)
    if reuse:
        logical_sha = previous
        if progress is not None:
            progress({"phase":"reuse_verified_signal_digest", "same_source_bytes":signal["size"],
                      "prior_revision":prior["fence"]["state_revision"]})
    else:
        logical_sha = paper_recovery._logical_signal_hash(
            root / signal_name, expected_size=signal["size"], sealed=signal["stored_offset"], require_bound=True,
            observe=signal_progress,
        )
    check_broker(force=True)
    target.mkdir(mode=0o700)
    for name in sorted(inventory["directories"], key=lambda name: (name.count("/"), name)):
        check_broker()
        (target / name).mkdir(mode=0o700)
    for name, (entry, mtime, body) in documents.items():
        with (target / name).open("xb") as output:
            output.write(body)
        os.chmod(target / name, entry.mode)
        os.utime(target / name, ns=(mtime, mtime))
    copied_bytes = 0
    for i, (name, item) in enumerate(sorted(members.items()), 1):
        check_broker()
        path = target / name
        with path.open("xb") as output:
            if name == signal_name:
                output.truncate(item["size"])
            else:
                entry = _SourceEntry(path=name, kind="file", mode=item["mode"], size=item["size"],
                                     source_stat=tuple(item["generation"]))
                with _open_source_entry(root, entry) as original:
                    if item["size"] >= 64 << 20:
                        copied = 0
                        while block := original.read(paper_recovery.BLOCK):
                            check_broker()
                            output.write(block)
                            copied += len(block)
                            if progress is not None:
                                progress({"phase":"copy_captured_member", "path":name,
                                          "bytes":copied, "total_bytes":item["size"]})
                    else:
                        shutil.copyfileobj(original, output, length=paper_recovery.BLOCK)
                copied_bytes += item["size"]
        os.chmod(path, item["mode"])
        os.utime(path, ns=(item["mtime_ns"], item["mtime_ns"]))
        if progress is not None and i % 8192 == 0:
            progress({"phase": "copy_captured_members", "files": i, "bytes": copied_bytes})
    check_broker(force=True)
    after = paper_recovery.inventory(root)
    observed = _stable_members(after, excluded)
    if (observed != members or after["directories"].keys() != inventory["directories"].keys()
            or paper_journal._pointer(root / signal_name) != pointer):
        changed = sorted(key for key in members.keys() | observed.keys() if members.get(key) != observed.get(key))
        dirs = sorted(after["directories"].keys() ^ inventory["directories"].keys())
        raise OSError(f"non-projection source changed during fixed capture: {len(changed)} files, "
                      f"{len(dirs)} directories; first differences: {(changed+dirs)[:8]}")
    source_pointers = {}
    for name in paper_journal.FILENAMES:
        path = target / name
        if not paper_journal.managed(path):
            continue
        detached = paper_journal._pointer(path)
        if name == signal_name and detached != pointer:
            raise ValueError("signal head is different from its captured authority")
        source_pointers[name] = detached
        rebound = {**detached, "source_generation": list(_source_stat(path.stat()))}
        if name == signal_name:
            # Backup representation only. This is not admitting a closed
            # trading session or sealing the live file.
            rebound["sealed_prefix_bytes"] = signal["size"]
        paper_journal._write_projection_head(path, rebound)
    for name, observed in reversed(tuple(inventory["directories"].items())):
        os.chmod(target / name, observed["mode"])
        os.utime(target / name, ns=(observed["mtime_ns"], observed["mtime_ns"]))
    return {"signal_logical_sha256": logical_sha, "source_pointers": source_pointers,
            "reused_signal_sha_from_exact_unchanged_generation": reuse,
            "captured_members": len(members) + len(documents),
            "commit_document_sha256": {key: hashlib.sha256(value[2]).hexdigest()
                                       for key, value in documents.items()}}


@contextmanager
def c_capacity(path, growth, *, key):
    config = load_capacity_policy()
    minimum = config["minimum_free_bytes"]
    controls = _control_directory(f"filesystem-{path.stat().st_dev}")
    if controls.stat().st_dev != path.stat().st_dev:
        raise ValueError("recovery reservation is not on the output filesystem")
    with reserve_capacity(controls, key=hashlib.sha256(key.encode()).hexdigest(), maximum_growth_bytes=growth,
                          capacity_bytes=2**63 - 1, minimum_free_bytes=minimum) as lease:
        required = growth + minimum + lease["other_reserved_growth_bytes"] + lease["control_bytes"]
        yield _admit_backing_volume(path, required)


def fixed_restore_budget(inventory):
    """Price the representation stage() *actually verifies*, not the live mirror.

    This is a preflight, not proof that detachment has succeeded. stage()
    still compares every raw-tail byte with its immutable chunks, and the D
    restore must decode and verify the whole logical signal independently.
    """
    signal = inventory["files"][paper_recovery.SIGNALS]
    size, sealed = signal["size"], signal.get("stored_offset")
    if type(size) is not int or type(sealed) is not int or not 0 < sealed <= size:
        raise ValueError("fixed sparse capture requires a bound signal head")
    total = sum(item["size"] for name,item in inventory["files"].items() if name != paper_recovery.SIGNALS)
    live = total + size - sealed
    if live != inventory["stored_bytes"]:
        raise ValueError("stored inventory differs from its native signal extent")
    files,dirs = len(inventory["files"]), len(inventory["directories"])
    metadata = (files+dirs)*16384
    return {"contract":"fixed_sparse_restore_capacity_v1","files":files,"directories":dirs,
        "logical_signal_bytes":size,"live_sealed_prefix_bytes":sealed,"live_signal_tail_bytes":size-sealed,
        "live_stored_bytes":live,"fixed_stored_estimate_bytes":total,
        "entry_reserve_bytes":metadata,"restore_overhead_bytes":512<<20,
        "capture_growth_bytes":total+metadata+(256<<20),
        "independent_restore_growth_bytes":total+metadata+(512<<20),
        "archive_and_runtime_verified":False}


def _stage_limit(scratch, inventory):
    growth = fixed_restore_budget(inventory)["capture_growth_bytes"]
    available = shutil.disk_usage(scratch).free
    if available < growth:
        raise OSError(f"independent capture capacity insufficient: available={available}, required={growth}")
    if str(scratch).startswith("/dev/shm/"):
        mem = int(next(line for line in Path("/proc/meminfo").read_text().splitlines()
                       if line.startswith("MemAvailable:")).split()[1]) * 1024
        if mem < growth + 16 * 1024**3:
            raise OSError("volatile capture would consume the live system memory reserve")
    return growth


def independent_readback(staged, archive, restored, *, resume_unpack=False, workers=1, progress=None):
    restored_report = paper_recovery.restore_archive(archive, restored, resume_unpack=resume_unpack,
                                                      workers=workers, progress=progress)
    # restore_archive independently reads/binds the sparse signal projection.
    # The all-journal clone verifier expects the pre-rebind pointer set. Check
    # the already verified binding, then restore that metadata only in this
    # new private scratch tree for its full-validation pass.
    signal = paper_recovery.SIGNALS
    source_head = paper_journal._pointer(staged / signal)
    actual_head = paper_journal._pointer(restored / signal)
    if actual_head != {**source_head, "source_generation": list(_source_stat((restored / signal).stat()))}:
        raise ValueError("independent signal restore did not preserve its lineage")
    paper_journal._write_projection_head(restored / signal, source_head)
    return restored_report, paper_journal.rebind_cloned_journals(staged, restored)


def verify_resumable_capture(root, staged, proof, *, progress=None):
    """Re-qualify the closed first stage after a deferred archive admission."""
    if proof.get("contract") != "fixed_committed_paper_restore_v1" or proof.get("source") != str(root):
        raise ValueError("resume receipt does not bind the live source")
    if committed_financial_fence(root)["journals"] != proof["fence"]["journals"]:
        raise OSError("live journals no longer match the interrupted capture")
    original, copied = paper_recovery.inventory(root), paper_recovery.inventory(staged)
    if (original["files"].keys() != copied["files"].keys() or len(copied["files"]) != proof["captured_members"]
            or original["directories"].keys() != copied["directories"].keys()):
        raise ValueError("interrupted full capture membership changed")
    immutable = proof["source_pointers"]
    pointers = {str(paper_journal._head_path(root / name).relative_to(root)): name for name in immutable}
    for i, (name, item) in enumerate(sorted(copied["files"].items()), 1):
        current = original["files"][name]
        if name in FIXED:
            if paper_recovery._hash(staged / name) != proof["commit_document_sha256"][name]:
                raise ValueError("interrupted commit document changed")
        elif name in pointers:
            journal = pointers[name]
            source = paper_journal._pointer(root / journal)
            expected = {**source, "source_generation": list(_source_stat((staged / journal).stat()))}
            if journal == paper_recovery.SIGNALS:
                expected["sealed_prefix_bytes"] = (staged / journal).stat().st_size
            if source != immutable[journal] or paper_journal._pointer(staged / journal) != expected:
                raise OSError("interrupted capture journal head differs")
        elif name == paper_recovery.SIGNALS:
            if item.get("stored_offset") != current["size"] or item["size"] != current["size"]:
                raise ValueError("interrupted signal projection differs")
        else:
            if (item["size"], item["mode"], item["mtime_ns"]) != (current["size"], current["mode"], current["mtime_ns"]):
                raise ValueError(f"interrupted capture member metadata differs: {name}")
            entry = _SourceEntry(path=name, kind="file", mode=current["mode"],
                                 size=current["size"], source_stat=tuple(current["generation"]))
            with _open_source_entry(root, entry) as incoming, (staged / name).open("rb") as outgoing:
                while source_bytes := incoming.read(paper_recovery.BLOCK):
                    if source_bytes != outgoing.read(len(source_bytes)):
                        raise ValueError(f"interrupted capture member bytes differ: {name}")
                if outgoing.read(1):
                    raise ValueError(f"interrupted capture member length differs: {name}")
        if progress is not None and i % 8192 == 0:
            progress({"phase": "resume_qualify_captured_members", "files": i, "total_files": proof["captured_members"]})
    # Full decoded signal SHA is revalidated against the independently captured
    # digest by prepare_archive, while the source generation remains the same.
    return copied


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True, help="existing empty private operation directory")
    parser.add_argument("--scratch", type=Path, required=True, help="existing private tmpfs capture directory below /dev/shm")
    resume = parser.add_mutually_exclusive_group()
    resume.add_argument("--resume-staged", action="store_true", help="recheck a capture before retrying archive admission")
    resume.add_argument("--resume-unpack", action="store_true", help="read back the same archive and resume a partial raw unpack")
    parser.add_argument("--workers", type=int, choices=range(1, 9), default=1,
                        help="maximum simultaneous private member verification and sync work")
    args = parser.parse_args()
    root, out, scratch = args.state_dir.resolve(strict=True), args.output.resolve(strict=True), args.scratch.resolve(strict=True)
    if out == root or scratch == root or root in out.parents or root in scratch.parents:
        raise ValueError("restore outputs may not be inside the live paper state")
    for path in (out, scratch):
        if (not (args.resume_staged or args.resume_unpack) and any(path.iterdir())
                or path.stat().st_uid != os.geteuid() or path.stat().st_mode & 0o077):
            raise ValueError("capture and restore require new, empty, private output directories")
    tmpfs = Path("/dev/shm").resolve(strict=True)
    if (out.stat().st_dev != root.stat().st_dev or scratch == tmpfs or not scratch.is_relative_to(tmpfs)
            or scratch.stat().st_dev != tmpfs.stat().st_dev or out.stat().st_dev == scratch.stat().st_dev):
        raise ValueError("archive/restore must be on the guarded live filesystem and capture on private tmpfs")
    fd = os.open(out / ".fixed-restore.lock", os.O_CREAT | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_RDWR, 0o600)
    with os.fdopen(fd, "rb+") as owner:
        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run_restore(args, root, out, scratch)


def verify_manifest_binding(manifest, captured, staged):
    if (manifest["source"] != str(staged) or manifest["independent_archive_readback"] is not True
            or manifest["files"]["signals.jsonl"]["sha256"] != captured["signal_logical_sha256"]
            or len(manifest["files"]) != captured["captured_members"]
            or any(manifest["files"][name]["sha256"] != expected
                   for name, expected in captured["commit_document_sha256"].items())):
        raise ValueError("durable archive does not reproduce the captured commit")
    fence = captured.get("fence", {})
    broker = fence.get("broker_sqlite")
    if broker is not None:
        files = manifest["files"]
        members = broker.get("members", {})
        if (broker.get("contract") != BROKER_CAPTURE_CONTRACT
                or broker.get("state_revision") != fence.get("state_revision")
                or broker.get("engine_run_id") != fence.get("engine_run_id")
                or broker.get("commit_id") != captured.get("durability_ack", {}).get("commit_id")
                or BROKER_DB not in members or paper_recovery.BROKER_WAL_INDEX in files
                or set(members) != (set(BROKER_MEMBERS) & files.keys())
                or any((row["sha256"], row["size"]) != (files[name]["sha256"], files[name]["size"])
                       for name, row in members.items())):
            raise ValueError("archive SQLite cohort does not match its paper commit")


def run_restore(args, root, out, scratch):
    started = time.monotonic()
    last = 0.

    def progress(event, *, force=False):
        nonlocal last
        now = time.monotonic()
        if force or now - last >= 3.:
            last = now
            event = {**event, "elapsed_seconds": round(now - started, 3)}
            atomic_write_json(out / "progress.json", event)
            print(json.dumps(event), flush=True)

    staged = scratch / "captured"
    archive_capacity = None
    if args.resume_unpack:
        if any((out / name).exists() for name in ("isolated_engine.json", "complete.json")):
            raise ValueError("raw unpack resume cannot adopt a completed/rebound run")
        proof_file = json.loads((out / "capture.json").read_bytes())
        if proof_file.get("contract") != "fixed_committed_paper_restore_v1" or proof_file.get("source") != str(root):
            raise ValueError("archive resume receipt does not bind the selected live state path")
        proof = proof_file["fence"]
        manifest = json.loads((out / "archive/manifest.json").read_bytes())
        paper_recovery._validated_manifest(manifest)
        verify_manifest_binding(manifest, proof_file, staged)
        growth = manifest["stored_bytes"] + (len(manifest["files"]) + len(manifest["directories"])) * 16384 + 256 * 1024**2
        progress({"phase": "resume_checking_same_archive", "revision": proof["state_revision"]}, force=True)
    elif args.resume_staged:
        if any((out / name).exists() for name in ("archive", "restore", "complete.json")):
            raise ValueError("archive/restore stage already exists; retain its separate evidence")
        proof_file = json.loads((out / "capture.json").read_bytes())
        proof = proof_file["fence"]
        progress({"phase": "resume_checking_capture", "revision": proof["state_revision"]}, force=True)
        inventory = verify_resumable_capture(root, staged, proof_file, progress=progress)
        growth = sum(item["size"] for name, item in inventory["files"].items() if name != paper_recovery.SIGNALS)
        growth += (len(inventory["files"]) + len(inventory["directories"])) * 16384 + 256 * 1024**2
    else:
        inventory = paper_recovery.inventory(root)
        growth = _stage_limit(scratch, inventory)
        bound = capture(root)
        proof, _, receipt = bound
        progress({"phase": "captured_commit", "revision": proof["state_revision"], "growth_bound": growth}, force=True)
        captured = stage(root, staged, bound, inventory, progress=progress)
        proof_file = {"contract": "fixed_committed_paper_restore_v1", "source": str(root),
                      "fence": proof, "durability_ack": receipt["durability_ack"], **captured}
        atomic_write_json(out / "capture.json", proof_file, durable=True)
    key = "paper-fixed-recovery:" + proof_file["durability_ack"]["commit_id"]
    captured = proof_file
    if not args.resume_unpack:
        with c_capacity(out, growth + growth // 20, key=key + ":archive") as archive_capacity:
            manifest = paper_recovery.prepare_archive(staged, out / "archive", progress=progress)
        verify_manifest_binding(manifest, captured, staged)
        progress({"phase": "archive_verified", "archive_bytes": manifest["archive_bytes"]}, force=True)
    restored = out / "restore"
    with c_capacity(out, growth, key=key + ":restore") as restore_capacity:
        restored_report, layouts = independent_readback(staged, out / "archive", restored,
                                                        resume_unpack=args.resume_unpack,
                                                        workers=args.workers, progress=progress)
        if any(result["head_sha256"] != captured["source_pointers"][name]["head"]["sha256"]
               for name, result in layouts.items()) or layouts.keys() != captured["source_pointers"].keys():
            raise ValueError("restored journal lineage differs")
        progress({"phase": "isolated_engine_audit", "revision": proof["state_revision"]}, force=True)
        runtime = audit(restored, out / "isolated_engine.json", require_full_modes=True)
    result = {**proof_file, "state": "independent_fixed_commit_restored", "restored": restored_report,
              "runtime": runtime, "archive_sha256": manifest["archive_sha256"], "archive_bytes": manifest["archive_bytes"],
              "archive_capacity": archive_capacity, "restore_capacity": restore_capacity,
              "rebound_journals": layouts, "live_modified": False, "orders_sent": False}
    atomic_write_json(out / "complete.json", result, durable=True)
    progress({"phase": "complete", "revision": proof["state_revision"],
              "restored_bytes": restored_report["verified_bytes"]}, force=True)


if __name__ == "__main__":
    main()
