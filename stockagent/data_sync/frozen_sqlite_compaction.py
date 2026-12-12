"""Fixed old/new reconstruction evidence for the local SQLite compaction owner."""

from __future__ import annotations

import json
from contextlib import contextmanager
import os
import time
from pathlib import Path

from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json

ROOT = Path(__file__).resolve().parents[2]
COHORT = ROOT / "configs/data_sync/frozen_sqlite_compaction_20261118.json"
STATE = Path("/var/lib/stockagent/packed-object-placement/frozen-sqlite")
CONTRACT = "stockagent.frozen_sqlite_compaction_cohort.v1"


def require_delta_readers():
    from stockagent.data_sync import packed_object_placement as placement

    ready = placement.require_reader_rollout(placement.STATE)
    tests = ready.get("validation", {}).get("test_source_sha256", {})
    if "test/test_packed_sqlite_delta.py" not in tests:
        raise SnapshotError("SQLite block decoder awaits original reader acceptance")


def members(path=None):
    value = json.loads((path or COHORT).read_bytes())
    if value.get("contract") != CONTRACT:
        raise SnapshotError("unknown frozen SQLite cohort")
    result = {}
    for item in value["members"]:
        name = packed.validate_slug(item["dataset"], "dataset")
        packed.validate_slug(item["snapshot_id"], "snapshot")
        for key in ("manifest_sha256", "sparse_pack_sha256"):
            packed._validate_hash(item[key], key)
        if (
            name in result
            or type(item["sparse_pack_bytes"]) is not int
            or item["sparse_pack_bytes"] <= 0
        ):
            raise SnapshotError("invalid frozen SQLite cohort member")
        result[name] = item
    return result


def prioritized(rows, states):
    """Only alter the requested fixed generation. Leave other generations and live retries alone."""
    fixed = members()
    available = {
        (x.get("dataset"), x.get("expected_manifest_sha256"))
        for x in states
        if x.get("state") == "waiting"
    }
    jobs = [
        r
        for r in rows
        if r.get("dataset") in fixed
        and (r["dataset"], r.get("expected_manifest_sha256")) in available
        and fixed[r["dataset"]]["manifest_sha256"] == r["expected_manifest_sha256"]
    ]
    if jobs:
        from stockagent.data_sync import packed_sqlite_delta as delta

        try:
            require_delta_readers()
        except (OSError, ValueError, SnapshotError):
            ready = [r for r in jobs if r["dataset"] not in delta.MEASURED]
            if ready:
                jobs = ready
    return (
        min(
            jobs,
            key=lambda r: (
                r["dataset"] != "finmind-free-state-c368b1aca9d7",
                fixed[r["dataset"]]["sparse_pack_bytes"],
            ),
        )
        if jobs
        else None
    )


def pending_selections(workspace):
    """Retain fixed jobs across a successful head commit followed by a worker crash."""
    if workspace != Path("/srv/stockagent-workspace"):
        return []
    rows = []
    for name, item in members().items():
        sha = item["manifest_sha256"]
        registered = STATE / (sha + ".handoff.json")
        published = (
            workspace
            / "migration/source-local-exact-repack"
            / name
            / ("compact-" + sha + ".json")
        )
        if registered.exists() and published.exists():
            continue
        original = STATE / (sha + ".verified.json")
        proof = json.loads(original.read_bytes()) if original.is_file() else {}
        rows.append(
            {
                "dataset": name,
                "expected_manifest_sha256": sha,
                "origin": "private_cold",
                "source": str(
                    workspace / "migration/stream-source-repack-v1" / name / sha
                ),
                "logical_bytes": proof.get("logical_bytes", 0),
                "files": proof.get("files", 0),
            }
        )
    return rows


def measured_install_reserve(workspace):
    """Keep room for the measured, exact FinMind change set only while its old readback has passed."""
    name = "finmind-free-state-c368b1aca9d7"
    item = members()[name]
    key = item["manifest_sha256"]
    if not (STATE / (key + ".verified.json")).is_file():
        return 0
    receipt = (
        workspace
        / "migration/source-local-exact-repack"
        / name
        / ("compact-" + key + ".json")
    )
    if receipt.is_file():
        return 0
    # Complete fixed source-pair simulation, including all changed or appended frames.
    # Add room for the inventory, control frames and one small metadata commit.
    return item["measured_delta_bytes"] + 1024**2


def _process_identity(pid):
    from stockagent.data_sync.dataset_migration import migration_process_identity

    return migration_process_identity(pid)


def turn_requested(root, *, now):
    if root != Path("/srv/stockagent-workspace/migration/source-local-exact-repack"):
        return False
    try:
        value = json.loads((STATE / "turn.json").read_bytes())
        item = members()[value["dataset"]]
        return (
            value["manifest_sha256"] == item["manifest_sha256"]
            and 0 <= now - value["at"] <= 15
            and value["process"] == _process_identity(value["pid"])
        )
    except (OSError, ValueError, KeyError, TypeError, SnapshotError):
        return False


@contextmanager
def install_turn(workspace, member, *, guard):
    from stockagent.data_sync import retirement_turn

    turn = workspace / "migration/source-local-exact-repack"
    if member is None:
        with retirement_turn.turn(turn, retirement=False):
            yield
        return
    state = STATE
    state.mkdir(mode=0o700, parents=True, exist_ok=True)
    marker = state / "turn.json"
    with packed._try_publication_lock(state / "turn-request.lock"):
        pid = os.getpid()
        identity = _process_identity(pid)
        until = time.monotonic() + 90
        try:
            # Advertise only a funded candidate. Never make GC yield for a write that cannot fit.
            from stockagent.data_sync import (
                packed_object_placement as placement,
                packed_archive_headroom as reclaim,
            )
            import shutil

            while True:
                guard()
                cost = member.get("measured_delta_bytes", 0) + 1024**2
                if (
                    reclaim.D_return_budget(shutil.disk_usage(placement.AUTHORITY).free)
                    < cost
                ):
                    raise SnapshotError(
                        "D capacity reserve prevents frozen SQLite handoff"
                    )
                atomic_write_json(
                    marker,
                    {
                        "dataset": member["dataset"],
                        "manifest_sha256": member["manifest_sha256"],
                        "at": time.time(),
                        "pid": pid,
                        "process": identity,
                    },
                )
                lease = retirement_turn.turn(turn, retirement=False)
                try:
                    lease.__enter__()
                    break
                except packed.PackedPublicationBusy:
                    if time.monotonic() >= until:
                        raise
                    time.sleep(2)
            marker.unlink(missing_ok=True)
            try:
                yield
            finally:
                lease.__exit__(None, None, None)
        finally:
            marker.unlink(missing_ok=True)


def progress_writer(member):
    path = STATE / (member["manifest_sha256"] + ".work.json")
    pid = os.getpid()
    identity = _process_identity(pid)
    last, previous_phase, started = 0, None, time.time()

    def emit(phase, done=None, total=None):
        nonlocal last, previous_phase, started
        now = time.time()
        if previous_phase != phase:
            started = now
        elif now - last < 5 and done != total:
            return
        atomic_write_json(
            path,
            {
                "contract": CONTRACT + ".work",
                "dataset": member["dataset"],
                "manifest_sha256": member["manifest_sha256"],
                "phase": phase,
                "pid": pid,
                "process": identity,
                "observed_at_epoch": now,
                "started_at_epoch": started,
                "processed_bytes": done,
                "total_bytes": total,
            },
        )
        last, previous_phase = now, phase

    return emit


def _generations(cold, release):
    archive = release.manifest["archive"]
    paths = [release.manifest_path] + [
        packed._read_object_path(cold, o["relpath"])
        for o in [archive["inventory"], *archive["objects"]]
    ]
    return [
        [s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns]
        for s in (path.lstat() for path in paths)
    ]


def reconstruct(cold, release, *, state=None, guard=lambda: None):
    """Read all originals into the checksum consumer, without a second expanded tree."""
    state = state or STATE
    state.mkdir(mode=0o700, parents=True, exist_ok=True)
    if state.resolve() != state:
        raise SnapshotError("frozen verification state is redirected")
    name = packed.validate_slug(release.manifest["dataset"], "dataset")
    digest = packed._validate_hash(release.manifest_sha256, "manifest")
    receipt = state / (digest + ".verified.json")
    with (
        packed._try_publication_lock(state / (digest + ".lock")),
        packed._try_publication_lock(
            cold / ".local-state/locks/publish-retention-global.lock", shared=True
        ),
        packed._try_publication_lock(
            cold / ".local-state/locks" / ("publish-" + name + ".lock"), shared=True
        ),
    ):
        guard()
        generations = _generations(cold, release)
        files = release.manifest["source"]["files"]
        count = release.manifest["source"]["logical_bytes"]
        if receipt.exists() and not receipt.is_symlink():
            previous = json.loads(receipt.read_bytes())
            if (
                previous.get("contract") == CONTRACT + ".verified"
                and previous.get("dataset") == name
                and previous.get("manifest_sha256") == digest
                and previous.get("snapshot_id") == release.manifest["snapshot_id"]
                and previous.get("generations") == generations
                and previous.get("logical_bytes") == count
                and previous.get("files") == files
            ):
                return previous
        activity = state / (digest + ".activity.json")
        started = time.time()
        atomic_write_json(
            activity,
            {
                "contract": CONTRACT + ".activity",
                "dataset": name,
                "manifest_sha256": digest,
                "state": "reconstructing",
                "started_at_epoch": started,
                "pid": os.getpid(),
            },
        )
        try:
            proof = packed.verify_packed_snapshot(
                cold,
                release,
                reconstruct_all=True,
                adaptive_inventory_memory=True,
                progress=lambda _: guard(),
            )
            if (
                proof.get("independently_reconstructed_files") != files
                or proof.get("independently_reconstructed_bytes") != count
                or _generations(cold, release) != generations
            ):
                raise SnapshotError(
                    "full frozen SQLite reconstruction differs from the fixed manifest"
                )
            result = {
                "contract": CONTRACT + ".verified",
                "dataset": name,
                "manifest_sha256": digest,
                "snapshot_id": release.manifest["snapshot_id"],
                "files": files,
                "logical_bytes": count,
                "verified_encoded_bytes": proof["verified_object_bytes"],
                "generations": generations,
                "started_at_epoch": started,
                "verified_at_epoch": time.time(),
            }
            atomic_write_json(receipt, result, durable=True)
            return result
        finally:
            activity.unlink(missing_ok=True)
