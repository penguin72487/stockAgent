"""Isolated full-object read and incremental publication trials for monthly Parquet.

Only the verified fixture bytes are staged. All publications, pointers and
materializations are private disposable fixtures on /dev/shm.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import shutil
import statistics
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from stockagent.data_sync import packed_snapshots as p
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_member_stream import read_stable_bytes
from stockagent.data_sync.packed_read_plan import plan_packed_reads

MIB = 1024**2
LIMIT = 8 * MIB
READER_MAX = 4096 * MIB
DATASET = "layout-pilot"
PROFILES = ("unsplit", "monthly", "budget")


def require(ok, message):
    if not ok:
        raise SnapshotError(message)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def load(receipt, digest):
    raw = read_stable_bytes(receipt, maximum=MIB)
    require(sha(raw) == digest, "wrong input receipt")
    doc = json.loads(raw)
    names = [f"partitions/spot/BTCUSDT/2026-{i:02}.parquet" for i in range(1, 12)]
    require(
        [r["original"] for r in doc["members"]] == names
        and doc["group"]["original_member_sha256_verified"] is True
        and doc["group"]["files"] == len(names),
        "requires pinned eleven-member observation",
    )
    files = {}
    for r in doc["members"]:
        name = r["original"]
        buf = read_stable_bytes(ROOT / "data_binance_archive" / name, maximum=4 * MIB)
        require(sha(buf) == r["sha256"], "source differs from fixed observation")
        files[name] = buf
    require(
        sum(map(len, files.values())) == doc["group"]["logical_bytes"] <= 32 * MIB,
        "fixture differs",
    )
    return doc["manifest_sha256"], files


def stamp(folder, files):
    for name, data in files.items():
        dest = folder / name
        dest.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with dest.open("xb") as stream:
            stream.write(data)


def options(profile):
    # Each input is one nonempty monthly file. A target of 1 isolates
    # these members; it is not a maximum encoded size.
    target = {"unsplit": 0, "monthly": 1, "budget": LIMIT}[profile]
    return dict(
        node_id="fixture",
        pack_buckets=32,
        pack_layout="source-dataset-v1",
        loose_file_threshold_bytes=8 * MIB,
        file_chunk_bytes=8 * MIB,
        pack_target_bytes=target,
        staging_pack_budget=(lambda: LIMIT) if profile == "budget" else None,
    )


def usage(folder):
    return sum(item.stat().st_blocks * 512 for item in (folder, *folder.rglob("*")))


def timed(fn, *args, **kwargs):
    start = time.perf_counter_ns()
    value = fn(*args, **kwargs)
    return value, (time.perf_counter_ns() - start) / 1e6


def publish(root, source, profile, base=None):
    kwargs = options(profile)
    if base is not None:
        kwargs.update(
            require_previous_files_present=True,
            expected_incremental_base=(
                base.manifest["snapshot_id"],
                base.manifest_sha256,
            ),
        )
    result, ms = timed(p.publish_packed_snapshot, root, DATASET, source, **kwargs)
    archive = result.manifest["archive"]
    sizes = [obj["bytes"] for obj in archive["objects"]]
    require(
        all(x["kind"] == "pack" for x in archive["objects"]),
        "fixture unexpectedly contains non-pack data",
    )
    require(
        profile != "monthly" or len(sizes) == result.manifest["source"]["files"],
        "monthly boundary differs",
    )
    if profile == "budget":
        require(max(sizes) <= LIMIT, "actual encoded object exceeds trial budget")
    if profile == "unsplit":
        require(
            len(sizes) == (1 if base is None else 2), "unexpected reference grouping"
        )
    return result, dict(
        build_ms=ms,
        objects=len(sizes),
        max_object_bytes=max(sizes),
        object_bytes=sum(sizes),
        changed=archive["changed_files"],
        reused=archive["reused_files"],
        new_stored_bytes=archive["new_stored_bytes"],
        cold_allocated=usage(root),
        manifest_sha256=result.manifest_sha256,
    )


def restore(root, snap, files, parent):
    # Compare the complete inventory and reconstruct every original through
    # the canonical verifier AND restore into an independent directory.
    proof, verify = timed(p.verify_packed_snapshot, root, snap, reconstruct_all=True)
    require(
        proof["independently_reconstructed_files"] == len(files),
        "incomplete verification",
    )
    with tempfile.TemporaryDirectory(dir=parent) as restore_root:
        path, elapsed = timed(p.fetch_packed_snapshot, root, Path(restore_root), snap)
        require(
            {
                item.relative_to(path).as_posix()
                for item in path.rglob("*")
                if item.is_file()
            }
            == set(files),
            "unexpected restore membership",
        )
        for name, expected in files.items():
            require(
                read_stable_bytes(path / name, maximum=4 * MIB) == expected,
                "restore mismatch",
            )
        peak = usage(parent)
    return dict(
        verified_files=len(files),
        verify_ms=verify,
        restore_ms=elapsed,
        observed_tree_bytes=peak,
    )


def compare_reads(root, snap, files, repeat):
    expected = {n: sha(data) for n, data in files.items()}

    def read(names, cap):
        result = p.read_packed_files(
            root, snap, names=names, maximum_bytes=64 * MIB, maximum_object_bytes=cap
        )
        require(
            set(result) == set(names)
            and all(sha(body) == expected[n] for n, body in result.items()),
            "reader output differs",
        )

    def grouped(cap):
        start = time.perf_counter_ns()
        plan = plan_packed_reads(
            root, snap, names=files, maximum_bytes=64 * MIB, maximum_object_bytes=cap
        )
        require(plan.manifest_sha256 == snap.manifest_sha256, "wrong generation")
        flattened = [name for batch in plan.batches for name in batch.names]
        require(
            len(flattened) == len(files)
            and set(flattened) == set(files)
            and all(
                batch.output_bytes == sum(len(files[n]) for n in batch.names)
                for batch in plan.batches
            ),
            "planned member coverage differs",
        )
        for batch in plan.batches:
            read(batch.names, cap)
        return dict(
            total_ms=(time.perf_counter_ns() - start) / 1e6,
            batches=[asdict(batch) for batch in plan.batches],
        )

    full = grouped(READER_MAX)
    require(len(full["batches"]) == 1, "fixture exceeds full reader limit")

    def expect_reader_refusal(names):
        try:
            read(names, LIMIT)
        except SnapshotError as exc:
            require(
                "selected encoded objects exceed" in str(exc),
                "unexpected reader failure",
            )
        else:
            raise SnapshotError("oversized request passed the actual reader")

    if sum(o["bytes"] for o in snap.manifest["archive"]["objects"]) > LIMIT:
        expect_reader_refusal(list(files))
    if any(o["bytes"] > LIMIT for o in snap.manifest["archive"]["objects"]):
        # In the reference fixture only the final month may be appended separately.
        expect_reader_refusal([min(files)])
        try:
            grouped(LIMIT)
        except SnapshotError as exc:
            require(
                "single member exceeds encoded byte bound" in str(exc),
                "unexpected rejection",
            )
            limited = {"refused": True, "oversized_member_rejected_by_reader": True}
        else:
            raise SnapshotError("oversized fixture admitted")
    else:
        limited = grouped(LIMIT)
    single = []
    combined = []
    for i in range(repeat):
        names = list(files) if i % 2 == 0 else list(reversed(files))
        for name in names:
            single.append(timed(read, [name], READER_MAX)[1])
        combined.append(timed(read, names, READER_MAX)[1])
    return dict(
        full=full,
        limited=limited,
        single_ms=single,
        combined_ms=combined,
        single_call_exceeds_trial_cap=full["batches"][0]["encoded_bytes"] > LIMIT,
    )


def run_trial(parent, profile, files, repeat, incremental):
    with tempfile.TemporaryDirectory(dir=parent, prefix="packed-plan-") as directory:
        folder = Path(directory)
        cold = folder / "cold"
        source = folder / "source"
        old = None
        prior = None
        if incremental:
            *first, last = sorted(files)
            earlier = {n: files[n] for n in first}
            stamp(source, earlier)
            old, prior = publish(cold, source, profile)
            stamp(source, {last: files[last]})
        else:
            stamp(source, files)
        snap, metrics = publish(cold, source, profile, old)
        metrics.update(restore(cold, snap, files, folder))
        require(
            metrics["changed"] == (1 if incremental else len(files)),
            "unexpected changed count",
        )
        if incremental:
            require(metrics["reused"] == len(earlier), "expected reused inputs")
            metrics["prior"] = prior
            metrics["prior_restore"] = restore(cold, old, earlier, folder)
            metrics["added_bytes"] = len(files[last])
            metrics["increment_ratio"] = metrics["new_stored_bytes"] / len(files[last])
        replay, elapsed = timed(
            p.publish_packed_snapshot, cold, DATASET, source, **options(profile)
        )
        require(
            replay.manifest_sha256 == snap.manifest_sha256,
            "unchanged replay changed release",
        )
        metrics["replay_ms"] = elapsed
        metrics["replay_same_manifest"] = True
        metrics["reads"] = compare_reads(cold, snap, files, repeat)
        return metrics


def times(values):
    return dict(
        n=len(values),
        median_ms=statistics.median(values),
        p95_ms=sorted(values)[math.ceil(len(values) * 0.95) - 1],
    )


def summary(trials):
    return {
        k: times([t for row in trials for t in row["reads"][k]])
        for k in ("single_ms", "combined_ms")
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--receipt", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--repeat", type=int, default=10, choices=range(1, 21))
    args = parser.parse_args()
    os.umask(0o077)
    root = Path("/dev/shm")
    require(
        root.is_mount() and root.resolve(strict=True) == root,
        "private RAM scratch unavailable",
    )
    pin, files = load(args.receipt.absolute(), args.sha256)
    report = {}
    for mode in ("full", "append"):
        trials = {k: [] for k in PROFILES}
        for profile in (*PROFILES, *reversed(PROFILES)):
            require(
                shutil.disk_usage(root).free >= 1024 * MIB,
                "insufficient private scratch",
            )
            trials[profile].append(
                run_trial(root, profile, files, args.repeat, mode == "append")
            )
        report[mode] = {
            profile: dict(metrics=summary(rows), trials=rows)
            for profile, rows in trials.items()
        }
    require(
        load(args.receipt.absolute(), args.sha256) == (pin, files),
        "original changed during trial",
    )
    print(
        json.dumps(
            dict(
                measured_utc=datetime.now(timezone.utc).isoformat(),
                input_manifest=pin,
                receipt_sha256=args.sha256,
                member_count=len(files),
                logical_bytes=sum(map(len, files.values())),
                smaller_encoded_test_cap=LIMIT,
                max_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                scope="tmpfs only. Observed directory allocation at restore, not peak transient usage. No production release.",
                results=report,
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
