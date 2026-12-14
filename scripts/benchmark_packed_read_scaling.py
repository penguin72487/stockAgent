"""Synthetic packed reads on Linux. Run in a private, unenrolled scratch namespace.

A uses the default reader, B requests single_scan=True. One real publication
per invocation. Each timed read runs in a fresh interpreter, not a cold page
cache. Timings include instrumentation but exclude publish, resolve and output
comparison. SQLite counts logical changes, not physical disk writes. Peak RSS
is the exec image's Linux VmHWM, not a memory delta. Shared durations run
from the return of flock to the return of close (excluding lock wait).
"""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from stockagent.data_sync import packed_metadata as metadata
from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync import workspace_volume
from stockagent.data_sync.packed_batch_reader import read_packed_batches

ORDERS = ("A", "B", "AB", "ABBA", "BAAB")


def _name(batch, index):
    return f"block-{batch:03}-{index:05}.bin"


def _payload(name, size):
    return hashlib.shake_256(name.encode()).digest(size)


def _measure(mode, work, snapshot, pin, limits, batches, members, size):
    work = Path(work)
    root = work / "cold"
    resolved = packed.resolve_packed_snapshot_id(root, "fixture", snapshot)
    if resolved.manifest_sha256 != pin:
        raise ValueError("manifest drift")
    names = [_name(b, i) for b in range(batches) for i in range(members)]
    objects = {
        root / item["relpath"]: item for item in resolved.manifest["archive"]["objects"]
    }
    owner = (root / ".local-state/locks/publish-retention-global.lock").stat()
    held, durations, hashed = {}, [], []
    counters = dict(
        inventory_scans=0, inventory_rows=0, sqlite_spills=0, sqlite_changes=0
    )
    walk, sha = packed._iter_inventory, packed.sha256_file
    rows = metadata.MetadataRows
    finish, lock, close = rows.close, fcntl.flock, os.close

    def inventory(*args, **kwargs):
        counters["inventory_scans"] += 1
        count = 0
        for count, row in enumerate(walk(*args, **kwargs), 1):
            yield row
        counters["inventory_rows"] += count

    def checksum(path, *args, **kwargs):
        digest = sha(path, *args, **kwargs)
        if path in objects:
            if objects[path]["sha256"] != digest:
                raise ValueError("object digest drift")
            hashed.append(path)
        return digest

    def finish_index(index):
        if index._db is not None:
            counters["sqlite_spills"] += 1
            counters["sqlite_changes"] += index._db.total_changes
        finish(index)

    # The existing owner releases LOCK_SH by closing its fd, including on error.
    def acquire(fd, operation):
        lock(fd, operation)
        acquired = time.perf_counter_ns()
        if operation == fcntl.LOCK_SH and os.path.samestat(owner, os.fstat(fd)):
            held[fd] = acquired

    def release(fd):
        close(fd)
        if fd in held:
            durations.append(time.perf_counter_ns() - held.pop(fd))

    options = {"single_scan": True} if mode == "B" else {}
    with (
        patch.object(metadata, "METADATA_SCRATCH_ROOT", work),
        patch.object(packed, "_iter_inventory", inventory),
        patch.object(packed, "sha256_file", checksum),
        patch.object(rows, "close", finish_index),
        patch.object(fcntl, "flock", acquire),
        patch.object(os, "close", release),
    ):
        start = time.perf_counter_ns()
        cpu = time.process_time_ns()
        result = read_packed_batches(
            root, resolved, names=reversed(names), **limits, **options
        )
        counters["cpu_ns"] = time.process_time_ns() - cpu
        counters["wall_ns"] = time.perf_counter_ns() - start
    # ru_maxrss may include the publisher's inherited pre-exec footprint.
    with open("/proc/self/status", encoding="ascii") as status:
        counters["peak_rss_kib"] = next(
            int(line.split()[1]) for line in status if line.startswith("VmHWM:")
        )
    if (
        held
        or not durations
        or set(hashed) != objects.keys()
        or set(names) != result.keys()
    ):
        raise ValueError("incomplete lock, checksum or result coverage")
    digest = hashlib.sha256()
    for name in names:
        # Fixed-width names and fixed-length values make the framing unambiguous.
        data = result[name]
        if type(data) is not bytes or data != _payload(name, size):
            raise ValueError("original bytes differ")
        digest.update(name.encode())
        digest.update(data)
    return dict(
        mode=mode,
        result_sha256=digest.hexdigest(),
        **counters,
        object_hashes=len(hashed),
        object_hash_bytes=sum(objects[p]["bytes"] for p in hashed),
        shared_count=len(durations),
        shared_max_ns=max(durations),
        shared_total_ns=sum(durations),
    )


def _trial(mode, *args):
    worker = (
        "import sys,json;sys.path.insert(0,sys.argv[1]);"
        "from benchmark_packed_read_scaling import _measure;"
        "print(json.dumps(_measure(sys.argv[2],*json.load(sys.stdin))))"
    )
    command = [
        sys.executable,
        "-BIS",
        "-c",
        worker,
        str(Path(__file__).resolve().parent),
        mode,
    ]
    proc = subprocess.run(
        command, input=json.dumps(args), capture_output=True, text=True
    )
    if proc.returncode:
        raise RuntimeError(
            f"isolated reader {mode} failed (return code {proc.returncode})"
        )
    return json.loads(proc.stdout)


def benchmark(
    scratch_root: Path,
    *,
    files=64,
    batches=4,
    members_per_batch=1,
    payload_bytes=32,
    order="ABBA",
):
    members, size = members_per_batch, payload_bytes
    if (
        any(type(v) is not int or v < 1 for v in (files, batches, members, size))
        or order not in ORDERS
        or batches > 256
        or files > min(131072, batches * packed.MAX_PACK_MEMBERS)
        or batches * members > min(files, 4096)
        or size > 4 * 1024**2
        or batches * members * size > 64 * 1024**2
    ):
        raise ValueError("outside synthetic fixture limits")
    if files > metadata.DEFAULT_METADATA_MEMORY_ROWS and (
        workspace_volume.ENROLLMENT.exists() or workspace_volume.ENROLLMENT.is_symlink()
    ):
        raise ValueError("large fixtures require isolated, unenrolled scratch")
    with tempfile.TemporaryDirectory(dir=scratch_root.resolve(strict=True)) as temp:
        work = Path(temp)
        src = work / "source"
        src.mkdir()
        start = time.perf_counter_ns()
        q, r = divmod(files, batches)
        for b in range(batches):
            # Empty rows grow the inventory without moving the publisher's byte boundary.
            for i in range(q + (b < r)):
                name = _name(b, i)
                (src / name).write_bytes(_payload(name, size) if i < members else b"")
        built = time.perf_counter_ns()
        with patch.object(metadata, "METADATA_SCRATCH_ROOT", work):
            snap = packed.publish_packed_snapshot(
                work / "cold",
                "fixture",
                src,
                node_id="bench",
                pack_layout="source-dataset-v1",
                pack_buckets=1,
                pack_target_bytes=members * size,
            )
        published = time.perf_counter_ns()
        archive = snap.manifest["archive"]
        objects = archive["objects"]
        sizes = [item["bytes"] for item in objects]
        if (
            len(objects) != batches
            or any(i["kind"] != "pack" for i in objects)
            or snap.manifest["source"]["files"] != files
            or (batches > 1 and sum(sorted(sizes)[:2]) <= max(sizes))
        ):
            raise ValueError("publisher did not produce one object per batch")
        limits = dict(
            maximum_bytes=batches * members * size,
            maximum_object_bytes=sum(sizes),
            batch_object_bytes=max(sizes),
        )
        trials = [
            _trial(
                mode,
                temp,
                snap.manifest["snapshot_id"],
                snap.manifest_sha256,
                limits,
                batches,
                members,
                size,
            )
            for mode in order
        ]
        if (
            len({row["result_sha256"] for row in trials}) != 1
            or packed.sha256_file(snap.manifest_path) != snap.manifest_sha256
        ):
            raise ValueError("result or manifest drift")
        delta = {}
        if {"A", "B"} == set(order):
            for key, value in trials[0].items():
                if type(value) is int:
                    a, b = (
                        statistics.median(t[key] for t in trials if t["mode"] == m)
                        for m in "AB"
                    )
                    delta[key] = b - a
        return dict(
            files=files,
            batches=batches,
            members_per_batch=members,
            payload_bytes=size,
            fixture_ns=built - start,
            publish_ns=published - built,
            limits=limits,
            manifest_sha256=snap.manifest_sha256,
            inventory_sha256=archive["inventory"]["sha256"],
            inventory_bytes=archive["inventory"]["bytes"],
            objects_sha256=hashlib.sha256(
                "".join(sorted(obj["sha256"] for obj in objects)).encode()
            ).hexdigest(),
            trials=trials,
            median_B_minus_A=delta,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scratch-root", required=True, type=Path)
    parser.add_argument("--files", type=int, default=64)
    parser.add_argument("--batches", type=int, default=4)
    parser.add_argument("--members-per-batch", type=int, default=1)
    parser.add_argument("--payload-bytes", type=int, default=32)
    parser.add_argument("--order", choices=ORDERS, default="ABBA")
    print(json.dumps(benchmark(**vars(parser.parse_args())), sort_keys=True))
