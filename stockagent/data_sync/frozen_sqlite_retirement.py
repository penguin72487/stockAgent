"""Reachability of the nine fixed old packs and measured local D retirement events."""

from contextlib import closing
import hashlib
import json
import sqlite3
import time

from stockagent.data_sync import (
    frozen_sqlite_compaction as cohort,
    packed_snapshots as packed,
)
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json


def reconcile(cold, *, state=None, roster=None):
    """A surviving fixed manifest is sufficient proof that its named pack must stay."""
    state = state or cohort.STATE
    members = cohort.members() if roster is None else roster
    output = state / "cohort-retirement.json"
    if output.is_file() and not output.is_symlink():
        result = json.loads(output.read_bytes())
        if result.get("contract") == cohort.CONTRACT + ".reachability" and result.get(
            "source_manifests"
        ) == sorted(m["manifest_sha256"] for m in members.values()):
            return result
    if not all(
        (state / (m["manifest_sha256"] + ".handoff.json")).is_file()
        for m in members.values()
    ):
        return None
    entries = []
    with packed._try_publication_lock(
        cold / ".local-state/locks/publish-retention-global.lock", shared=True
    ):
        for name, m in members.items():
            old = packed.resolve_packed_snapshot_id(
                cold, name, m["snapshot_id"], require_objects=False
            )
            h = json.loads(
                (state / (m["manifest_sha256"] + ".handoff.json")).read_bytes()
            )
            new = packed.resolve_packed_snapshot_id(
                cold, name, h["snapshot_id"], require_objects=False
            )
            if (
                old.manifest_sha256 != m["manifest_sha256"]
                or h.get("old_reconstructed_sha256") != old.manifest_sha256
                or h.get("new_reconstructed_sha256") != new.manifest_sha256
                or h.get("dataset") != name
            ):
                raise SnapshotError(
                    "SQLite retention handoff does not cover both fixed releases"
                )
            for release in (old, new):
                v = json.loads(
                    (state / (release.manifest_sha256 + ".verified.json")).read_bytes()
                )
                if (
                    v.get("dataset") != name
                    or v.get("manifest_sha256") != release.manifest_sha256
                    or v.get("files") != release.manifest["source"]["files"]
                    or v.get("logical_bytes")
                    != release.manifest["source"]["logical_bytes"]
                ):
                    raise SnapshotError(
                        "SQLite retention lacks original reconstruction evidence"
                    )
            obj = next(
                (
                    o
                    for o in old.manifest["archive"]["objects"]
                    if o["sha256"] == m["sparse_pack_sha256"]
                ),
                None,
            )
            if not obj or obj["bytes"] != m["sparse_pack_bytes"]:
                raise SnapshotError(
                    "old SQLite pack identity changed; retain for original reference census"
                )
            entries.append(
                {
                    "dataset": name,
                    "old_manifest": old.manifest_sha256,
                    "new_manifest": new.manifest_sha256,
                    "object_sha256": obj["sha256"],
                    "encoded_bytes": obj["bytes"],
                    "current_version_uses_pack": any(
                        o["sha256"] == obj["sha256"]
                        for o in new.manifest["archive"]["objects"]
                    ),
                    "decision": "retained_fixed_version_reference",
                    "reclaimed_D_allocated_bytes": 0,
                }
            )
    result = {
        "contract": cohort.CONTRACT + ".reachability",
        "observed_at_epoch": time.time(),
        "entries": entries,
        "source_manifests": sorted(m["manifest_sha256"] for m in members.values()),
    }
    atomic_write_json(output, result, durable=True)
    return result


def record_batch(plan_sha, domain, rows, *, state=None):
    """Only report successful, fsynced removals. Redelivered batch events are idempotent."""
    state = state or cohort.STATE
    path = state / "D-unlink-meter.sqlite"
    if not state.is_dir() or path.resolve() != path:
        return
    with closing(sqlite3.connect(path, timeout=2)) as db, db:
        db.execute(
            "CREATE TABLE IF NOT EXISTS events (id TEXT PRIMARY KEY, bytes INTEGER, observed REAL NOT NULL) WITHOUT ROWID"
        )
        now = time.time()
        db.executemany(
            "INSERT OR IGNORE INTO events VALUES (?,?,?)",
            (
                (
                    hashlib.sha256(
                        f"{domain}/{plan_sha}/{relative}".encode()
                    ).hexdigest(),
                    size,
                    now,
                )
                for relative, size in rows
            ),
        )


def measured_totals(state):
    path = state / "D-unlink-meter.sqlite"
    if not path.is_file() or path.resolve() != path:
        return None
    try:
        with closing(
            sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=1)
        ) as db:
            amount, unknown, started = db.execute(
                "SELECT coalesce(sum(bytes),0),count(*)-count(bytes),min(observed) FROM events"
            ).fetchone()
        return {"bytes": amount, "unmeasured": unknown, "first_at": started}
    except sqlite3.Error:
        return None
