#!/usr/bin/env python3
"""Manage the original E staging of FinMind's three frozen US minute subtrees.

The three independent checkpoints do not repopulate C or block FinMind's
canonical E collectors. Binding the new verified roots is a separate step.
"""
from __future__ import annotations

from contextlib import closing
import argparse
import fcntl
from functools import partial
import hashlib
from itertools import islice
import json
import os
from pathlib import Path
import sqlite3
import sys
from threading import Lock
import time

from downloader.artifact_io import atomic_write_json
from stockagent.data_sync import provider_workspace as placement
from stockagent.data_sync import workspace_relocation as relocation, workspace_volume as volume
from stockagent.data_sync.completed_forward_capacity import reserve_capacity
from stockagent.data_sync.desync_snapshots import SnapshotError

SCOPE = "finmind-c-readonly-us-minute-e-20261120-v1"
SUBTREES = ("receipt_history", "receipts", "parquet")
GIB = 1024**3


def validate_child(entry, role):
    if role not in SUBTREES:
        raise ValueError("US minute role was not enrolled")
    relative = f"complement/{role}/USStockPriceMinute"
    expected = Path(entry["backup"]) / relative
    children = [x for x in entry["external_subtrees"] if x["relative"] == relative]
    if len(children) != 1 or children[0]["readonly"] is not True or children[0]["source"] != str(expected):
        raise ValueError("FinMind original read-only child layout differs")
    if (expected.resolve(strict=True) != expected or not expected.is_dir()
            or expected.stat().st_dev != Path("/").stat().st_dev):
        raise ValueError("FinMind original US minute tree is not on C")
    return relative, expected


def stage_child(entry, role, workspace, evidence):
    relative, source = validate_child(entry, role)
    dest = workspace / "downloads" / SCOPE / relative
    journal = evidence / role
    receipt = evidence / (role + ".json")
    if any(path.resolve() != path for path in (dest, journal, receipt)):
        raise ValueError("FinMind US minute staging namespace redirected")
    if receipt.exists():
        result = json.loads(receipt.read_bytes())
        if (result["source"] != str(source) or result["destination"] != str(dest)
                or result["copy_sha256"] != relocation.digest(journal / "copy-result.json")):
            raise ValueError("previous FinMind US minute receipt identity differs")
        return result
    options = {"key": hashlib.sha256((SCOPE + "/" + role).encode()).hexdigest(),
               "capacity_bytes": 2**63-1, "minimum_free_bytes": volume.configuration()["minimum_free_bytes"]}
    leases = workspace / "migration" / placement.GENERATION / "capacity-leases"
    with reserve_capacity(leases, maximum_growth_bytes=4*GIB, **options) as lease:
        volume.admit_relocation(4*GIB + lease["other_reserved_growth_bytes"])
        with closing(relocation.index(source, dest, journal)):
            pass
    bound = relocation.remaining_copy_growth(journal / "files.sqlite")
    growth = bound["maximum_growth_bytes"] + GIB
    with reserve_capacity(leases, maximum_growth_bytes=growth, **options) as lease:
        admitted = volume.admit_relocation(growth + lease["other_reserved_growth_bytes"])
        atomic_write_json(journal / "capacity-admission.json", {**admitted, **bound}, durable=True)
        next_check = time.monotonic()+30
        check_lock = Lock()

        def guard(*_args):
            nonlocal next_check
            if time.monotonic() >= next_check and check_lock.acquire(blocking=False):
                try:
                    if time.monotonic() >= next_check:
                        volume.admit_relocation()
                        next_check = time.monotonic()+30
                finally:
                    check_lock.release()

        copied = relocation.copy(source, dest, journal, workers=4, verify_workers=4,
                                 sync_batch_files=512, progress=guard)
    if not copied["all_source_sha256_and_destination_readback_verified"]:
        raise ValueError("FinMind US minute E files did not independently read back")
    placement.check_entry("finmind", entry)
    result = {"state": "verified_e_staging", "role": role, "relative": relative, "source": str(source),
              "destination": str(dest), "copy_sha256": relocation.digest(journal / "copy-result.json"),
              "files": copied["files"], "logical_bytes": copied["logical_bytes"],
              "alias_changed": False, "source_files_deleted": 0, "observed_at_epoch": time.time()}
    atomic_write_json(receipt, result, durable=True)
    return result


def _matching_stage_names(index, destination, prefix, shard):
    """Return exact staged copies of fixed originals, retaining any unknowns."""
    root = destination/shard
    original = prefix+'/'+shard
    rows = []
    unknown = 0
    with closing(sqlite3.connect(index.as_uri()+'?mode=ro&immutable=1', uri=True)) as db:
        indexed = dict(db.execute(
            'SELECT path,body FROM entries WHERE path>=? AND path<? LIMIT 8193', (original+'/', original+'0')))
        point_lookup = len(indexed) > 8192
        if point_lookup:
            indexed.clear()
        if not root.is_dir() or root.is_symlink() or root.is_mount():
            return rows, 1
        try:
            observed = relocation.walk(root, preserve_symlinks=True)
            for name, kind, generation in observed:
                target = root/name
                if kind != 'file':
                    unknown += kind == 'symlink'
                    continue
                key = original+'/'+name
                if point_lookup:
                    match = db.execute('SELECT body FROM entries WHERE path=?',(key,)).fetchone()
                    stored = match[0] if match is not None else None
                else:
                    stored = indexed.get(key)
                if stored is None:
                    unknown += 1
                    continue
                row = json.loads(stored)
                if (row['kind'] != 'file' or row['size'] != generation[3] or generation[8] != 1
                        or target.parent.resolve(strict=True) != target.parent):
                    unknown += 1
                    continue
                info = target.lstat()
                if (generation != relocation.signature_from_stat(info)
                        or relocation.digest(target, no_follow=True) != row['sha256']
                        or relocation.signature(target) != generation):
                    unknown += 1
                    continue
                rows.append((str(target), generation, info.st_blocks * 512))
                if len(rows) > 8192:
                    raise SnapshotError('FinMind staging shard exceeds the bounded retirement plan')
        except (OSError, ValueError):
            # A local race or special file holds this shard for review.
            return [], unknown + 1
    return rows, unknown


def retire_staged_duplicates(entry, workspace, evidence, *, apply):
    """Retire this owner's abandoned E copies, matched against the pinned D cut."""
    from scripts.prepare_finmind_cold_history import _fixed_handoff_already_prepared, prepare_reader_handoff
    from stockagent.data_sync import finmind_history_reader as history, packed_snapshots as packed
    from stockagent.data_sync.materialized_cache import process_references_many
    from stockagent.data_sync.packed_member_stream import read_stable_bytes
    from scripts.audit_wsl_storage_usage import _mount_targets

    state = workspace/'migration'/history.STATE
    private = Path(volume.configuration()['cold_root'])/'.local-state/private-history'
    report = json.loads(read_stable_bytes(state/'progress.json', maximum=64*1024))
    if not _fixed_handoff_already_prepared(private, state, report):
        raise SnapshotError('abandoned E copy cleanup awaits exact D and C reconstruction')
    accepted = prepare_reader_handoff(private, state, report, entry)
    fixed = packed.resolve_packed_pin(private, history.reader_pin(), expected_dataset=history.DATASET)
    if accepted['manifest_sha256'] != fixed.manifest_sha256:
        raise SnapshotError('FinMind staged copies have a different cold readback binding')
    document = state/(fixed.manifest_sha256+'.json')
    proof_paths = (history.reader_pin(), document, document.with_suffix('.sqlite'))
    proof_generations = tuple(relocation.signature(path) for path in proof_paths)
    progress_path = evidence/'redundant-E-retirement.json'
    if progress_path.is_file():
        prior = json.loads(read_stable_bytes(progress_path, maximum=64*1024))
        if prior.get('manifest_sha256') != fixed.manifest_sha256:
            raise SnapshotError('prior E retirement used a different fixed version')
        if prior.get('state') in {'completed', 'completed_with_retained'}:
            return prior
    else:
        prior = {}
    status = {'contract': 'stockagent.finmind_redundant_workspace_retirement.v1',
              'state': 'running', 'manifest_sha256': fixed.manifest_sha256,
              'snapshot_id': fixed.manifest['snapshot_id'],
              'started_at_epoch': prior.get('started_at_epoch', time.time()),
              'reclaimed_files': prior.get('reclaimed_files', 0),
              'reclaimed_allocated_bytes': prior.get('reclaimed_allocated_bytes', 0),
              'source_files_deleted': 0, 'unmatched': 0, 'scopes': {}}
    def save():
        status['observed_at_epoch'] = time.time()
        if apply:
            atomic_write_json(progress_path, status, durable=True)

    def remove_verified(batches, destination):
        rows = [row for batch, _ in batches for row in batch]
        if not rows:
            return
        inodes = frozenset((stamps[0], stamps[1]) for _, stamps, _ in rows)
        shards = {destination/Path(name).relative_to(destination).parts[0] for name, _, _ in rows}
        if process_references_many(shards, inode_keys=inodes):
            raise BlockingIOError('FinMind staged copy acquired a read reference')
        if tuple(relocation.signature(path) for path in proof_paths) != proof_generations:
            raise SnapshotError('FinMind fixed workspace proof changed')
        parents = {Path(name).parent for name, _, _ in rows}
        if any(parent.resolve(strict=True) != parent for parent in parents):
            raise SnapshotError('FinMind stage parent changed after SHA validation')
        changed = set()
        try:
            for name, generation, allocated in rows:
                candidate = Path(name)
                if relocation.signature(candidate) != generation:
                    raise SnapshotError('FinMind stage member changed after SHA validation')
                candidate.unlink()
                changed.add(candidate.parent)
                status['reclaimed_files'] += 1
                status['reclaimed_allocated_bytes'] += allocated
        finally:
            for directory in changed:
                packed._fsync_directory(directory)
            if changed:
                save()

    def retire_scopes():
        for role in SUBTREES:
            relative, source = validate_child(entry, role)
            destination = workspace/'downloads'/SCOPE/relative
            if not destination.exists():
                continue
            intent = json.loads(read_stable_bytes(evidence/role/'intent.json', maximum=64*1024))
            if (intent.get('state') != 'indexed' or intent.get('source') != str(source)
                    or intent.get('destination') != str(destination)
                    or destination.resolve(strict=True) != destination or not destination.is_dir()
                    or destination.stat().st_dev != workspace.stat().st_dev
                    or any(target.is_relative_to(destination) for target in _mount_targets())):
                raise SnapshotError('FinMind stage cleanup target differs from its original copy intent')
            if process_references_many([destination], include_current_process=False):
                raise BlockingIOError('FinMind stage still has readers')
            existing = sorted(os.listdir(destination))
            counts = {'shards_total': len(existing), 'shards_checked': 0, 'files_verified': 0}
            status['scopes'][role] = counts
            status['scope'] = role
            save()
            worker = partial(_matching_stage_names, document.with_suffix('.sqlite'), destination, relative)
            last = time.monotonic()
            results = relocation._bounded_as_ready(existing, worker, workers=4, processes=True)
            while batches := list(islice(results, 24)):
                counts['shards_checked'] += len(batches)
                counts['files_verified'] += sum(len(rows) for rows, _ in batches)
                status['unmatched'] += sum(unknown for _, unknown in batches)
                if apply:
                    remove_verified(batches, destination)
                if time.monotonic() - last >= 5:
                    save()
                    last = time.monotonic()
            save()
    try:
        with history.open_index(private, fixed, document):
            retire_scopes()
    except (OSError, SnapshotError):
        status['state'] = 'blocked'
        save()
        raise
    status['state'] = ('completed_with_retained' if status['unmatched'] else 'completed') if apply else 'dry_run'
    save()
    return status


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--retire-redundant', action='store_true', help='use the pinned D history to check this superseded E stage')
    parser.add_argument('--apply', action='store_true', help='unlink the exact verified copies')
    args = parser.parse_args()
    if args.apply and not args.retire_redundant:
        parser.error('--apply requires --retire-redundant')
    entry = placement.load()["providers"]["finmind"]
    placement.check_entry("finmind", entry)
    workspace = Path(volume.configuration()["mount_point"])
    evidence = volume.path("migration") / SCOPE
    if evidence.resolve() != evidence:
        raise ValueError("FinMind staging journal is redirected")
    evidence.mkdir(mode=0o700, exist_ok=True)
    with (evidence / "owner.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args.retire_redundant or (evidence/'redundant-E-retirement.json').is_file():
            print(json.dumps(retire_staged_duplicates(entry, workspace, evidence, apply=args.apply or not args.retire_redundant)),
                  flush=True)
            return
        for role in SUBTREES:
            print(json.dumps(stage_child(entry, role, workspace, evidence)), flush=True)


if __name__ == "__main__":
    try:
        main()
    except (BlockingIOError, SnapshotError) as exc:
        print(json.dumps({"state": "deferred", "reason": str(exc), "source_files_deleted": 0}),
              file=sys.stderr, flush=True)
        raise SystemExit(75) from None
