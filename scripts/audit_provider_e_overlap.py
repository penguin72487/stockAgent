#!/usr/bin/env python3
"""Measure actual E reuse of the original C provider-copy cohort.

Compare bytes at each enrolled path without writing either tree. A copy receipt
never substitutes for today's E read. A changed or absent member stays in the
worklist; an unindexed C member is outside this cohort, not safe to retire.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import ExitStack, closing, contextmanager
import errno
import fcntl
import hashlib
from itertools import groupby
import json
import os
from pathlib import Path
import sqlite3
import stat
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from downloader.artifact_io import atomic_write_json
from stockagent.data_sync import provider_workspace as placement, workspace_relocation as relocation

DIR = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
FILE = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
SOURCE_LOST = (errno.ENOENT, errno.ENOTDIR, errno.ELOOP, errno.ESTALE)
SCOPE = "provider-c-e-overlap-20261120-v1"


@contextmanager
def directory(root, path, device):
    fd = os.dup(root)
    try:
        if path:
            for part in path.split("/"):
                if part in ("", ".", ".."):
                    raise ValueError("provider inventory contains an unsafe path")
                next_fd = os.open(part, DIR, dir_fd=fd)
                os.close(fd)
                fd = next_fd
                if os.fstat(fd).st_dev != device:
                    raise OSError(errno.ESTALE, "provider member crosses the enrolled device")
        yield fd
    finally:
        os.close(fd)


@contextmanager
def optional_parent(root, path, device):
    with ExitStack() as stack:
        try:
            fd = stack.enter_context(directory(root, path, device))
        except OSError as exc:
            if exc.errno not in SOURCE_LOST:
                raise
            fd = None
        # Do not turn I/O errors inside the caller into a missing parent.
        yield fd


def member(parent, name):
    if parent is None:
        return None
    try:
        return relocation.signature_from_stat(os.stat(name, dir_fd=parent, follow_symlinks=False))
    except OSError as exc:
        if exc.errno not in SOURCE_LOST:
            raise
        return None


def digest_member(parent, name, expected):
    """Hash a pinned regular file and require its generation through EOF."""
    h = hashlib.sha256()
    count = 0
    with os.fdopen(os.open(name, FILE, dir_fd=parent), "rb") as stream:
        if relocation.signature_from_stat(os.fstat(stream.fileno())) != expected:
            raise OSError(errno.ESTALE, "provider file was replaced before read")
        chunk = max(1, min(expected[3], 8 * 1024**2))
        for part in iter(lambda: stream.read(chunk), b""):
            h.update(part)
            count += len(part)
        if count != expected[3] or relocation.signature_from_stat(os.fstat(stream.fileno())) != expected:
            raise OSError(errno.ESTALE, "provider file changed during read")
    if member(parent, name) != expected:
        raise OSError(errno.ESTALE, "provider member changed at readback")
    return h.hexdigest()


def classify(c_parent, e_parent, name, old_signature, old_hash, c_device, e_device):
    if name in ("", ".", "..") or "/" in name:
        raise ValueError("provider inventory contains an unsafe member")
    c = member(c_parent, name)
    if c is None:
        return "c_missing_or_parent_changed", None, None
    if not stat.S_ISREG(c[2]) or c[0] != c_device:
        return "c_member_type_or_device_changed", c, None
    c_hash = old_hash if c[1:] == old_signature[1:] else None
    e = member(e_parent, name)
    if e is None:
        return "requires_e_copy_missing_or_parent_changed", c, c_hash
    if e[0] != e_device or not stat.S_ISREG(e[2]):
        return "requires_e_copy_type_conflict", c, c_hash
    if c[3] != e[3]:
        return "requires_e_copy_size_conflict", c, c_hash
    try:
        e_hash = digest_member(e_parent, name, e)
        if c_hash is None:
            c_hash = digest_member(c_parent, name, c)
    except OSError as exc:
        if exc.errno not in SOURCE_LOST:
            raise
        return "unstable_during_read", c, None
    if member(c_parent, name) != c or member(e_parent, name) != e:
        return "unstable_during_read", c, None
    if c_hash != e_hash:
        return "requires_e_copy_hash_conflict", c, c_hash
    # Metadata differences must be restorable separately even if the bytes
    # could share storage. This does not make the mutable E path immutable.
    equal_metadata = (stat.S_IMODE(c[2]), c[4], c[6:8]) == (stat.S_IMODE(e[2]), e[4], e[6:8])
    return ("reusable_bytes" if equal_metadata else "reusable_bytes_metadata_diff"), c, c_hash


def stable_index(index):
    if index.resolve(strict=True) != index or not index.is_file():
        raise ValueError("original provider index is redirected")
    journal = index.with_name(index.name + "-journal")
    wal = index.with_name(index.name + "-wal")
    if journal.exists() or journal.is_symlink() or wal.is_symlink() or (wal.exists() and wal.stat().st_size):
        raise ValueError("original provider index is not a sealed SQLite generation")
    return relocation.signature(index)


def review(name, entry, out):
    placement.check_entry(name, entry)
    c_root, e_root, evidence = (Path(entry[k]) for k in ("backup", "destination", "evidence"))
    recorded = entry["source_identity"]
    observed = relocation.signature(c_root)
    # The C device number can change after WSL reboot. Require the canonical
    # root device and original enrolled root inode, ownership and type instead.
    if (c_root.resolve(strict=True) != c_root or observed[0] != ROOT.stat().st_dev
            or any(recorded[i] != observed[i] for i in (1, 2, 6, 7))):
        raise ValueError("retained C provider identity differs")
    index = evidence / "files.sqlite"
    pinned_index = stable_index(index)
    original = json.loads((evidence / "copy-result.json").read_bytes())
    excluded = sorted(child["relative"] for child in entry.get("external_subtrees", ()))
    if (original.get("state") != "exact_destination_readback_verified"
            or original.get("source_namespace_unchanged") is not True
            or original.get("selected_source_sha256_and_destination_readback_verified") is not True
            or original.get("excluded_subtrees", []) != excluded):
        raise ValueError("original provider cohort does not have exact selected readback")
    result_path = out / (name + ".json")
    worklist_path = out / (name + "-nonidentical.jsonl")
    scratch = out / (name + "-nonidentical.in-progress.jsonl")
    counts, sizes = Counter(), Counter()
    bound = settled = 0
    next_update = time.monotonic()
    progress = out / (name + "-progress.json")
    digest = hashlib.sha256()
    atomic_write_json(progress, {"provider": name, "state": "observing", "processed": 0,
                                "original_index_files": original["files"]})
    with closing(sqlite3.connect(index.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        c_fd = os.open(c_root, DIR)
        try:
            e_fd = os.open(e_root, DIR)
            try:
                c_device, e_device = os.fstat(c_fd).st_dev, os.fstat(e_fd).st_dev
                if c_device == e_device or relocation.signature_from_stat(os.fstat(c_fd)) != observed:
                    raise ValueError("provider audit requires independent enrolled C and E roots")
                rows = db.execute("SELECT path,sig,sha,bytes FROM files WHERE kind='file' AND state='verified'")
                with scratch.open("xb") as worklist:
                    for parent, group in groupby(rows, key=lambda row: row[0].rpartition("/")[0]):
                        # Old rows arrive in source traversal order, so peers
                        # share an open, no-follow parent rather than N path walks.
                        with (optional_parent(c_fd, parent, c_device) as c_parent,
                              optional_parent(e_fd, parent, e_device) as e_parent):
                            for path, raw_sig, sha, old_bytes in group:
                                signature = json.loads(raw_sig)
                                if (len(signature) != 9 or signature[0] != recorded[0]
                                        or signature[3] != old_bytes or len(sha or "") != 64):
                                    raise ValueError("original provider index row is not a verified file")
                                kind, c, c_sha = classify(c_parent, e_parent, path.rpartition("/")[2],
                                                           signature, sha, c_device, e_device)
                                settled += 1
                                counts[kind] += 1
                                sizes[kind] += c[3] if c is not None else old_bytes
                                if not kind.startswith("reusable_") or kind.endswith("_diff"):
                                    row = json.dumps({"path": path, "finding": kind,
                                                      "c_signature": c, "c_sha256_if_verified": c_sha},
                                                     separators=(",", ":")).encode() + b"\n"
                                    worklist.write(row)
                                    digest.update(row)
                                if kind.startswith("requires_e_copy_") or kind == "unstable_during_read":
                                    bound += ((c[3] + 4095)//4096)*4096 + 2048
                        if time.monotonic() >= next_update:
                            atomic_write_json(progress, {"provider": name, "state": "observing",
                                "processed": settled, "original_index_files": original["files"],
                                "counts": dict(counts), "bytes_by_finding": dict(sizes)})
                            next_update = time.monotonic() + 5
                    worklist.flush()
                    os.fsync(worklist.fileno())
            finally:
                os.close(e_fd)
        finally:
            os.close(c_fd)
    placement.check_entry(name, entry)
    if (settled != original["files"] or stable_index(index) != pinned_index
            or relocation.signature(c_root) != observed or result_path.exists() or worklist_path.exists()):
        raise ValueError("provider audit evidence or source root changed; retain both copies")
    result = {"contract": SCOPE, "provider": name, "state": "original_cohort_compared",
              "original_copy_receipt_sha256": entry["copy_result_sha256"], "files": settled,
              "counts": dict(counts), "bytes_by_finding": dict(sizes),
              "visible_conflict_allocation_estimate_bytes": bound,
              "includes_unindexed_c_or_excluded_subtrees": False,
              "excluded_subtrees": excluded,
              "point_in_time_payload_observations_not_live_generation": True,
              "nonidentical_worklist_sha256": digest.hexdigest(), "e_files_written": 0,
              "c_files_deleted": 0, "retirement_authorized": False, "observed_at_epoch": time.time()}
    # Do not replace an older audit/worklist. A never-completed .in-progress
    # stays explicit and cannot be read as a valid merge plan.
    os.link(scratch, worklist_path, follow_symlinks=False)
    scratch.unlink()
    atomic_write_json(result_path, result, durable=True)
    atomic_write_json(progress, result, durable=True)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--provider", choices=placement.PROVIDERS, action="append")
    args = parser.parse_args()
    out = args.output.absolute()
    if not out.is_relative_to(ROOT / "artifacts/operations") or out.resolve() != out:
        raise ValueError("provider audit output must use the private operations root")
    out.mkdir(mode=0o700)
    with (out / "owner.lock").open("xb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        providers = placement.load()["providers"]
        for name in dict.fromkeys(args.provider or ("finmind", "finlab", "tej")):
            print(json.dumps(review(name, providers[name], out)), flush=True)


if __name__ == "__main__":
    main()
