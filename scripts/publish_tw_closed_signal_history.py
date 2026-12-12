#!/usr/bin/env python3
"""Mirror accepted signal recovery carriers through the existing private D CAS.

Used after the existing close job, never by public readers or the engine.
Keep the E recovery chain and all C originals; this is not a retirement tool.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
import time
import zipfile
from datetime import datetime, time as wall_time
from zoneinfo import ZoneInfo

from downloader.artifact_io import atomic_write_json
from stockagent.data_sync import packed_snapshots as packed, workspace_volume
from stockagent.data_sync.cold_primary import _check_d_primary_mount
from stockagent.data_sync.completed_forward_capacity import reserve_capacity
from stockagent.data_sync.dataset_migration import _source_cold_minimum, private_history_root
from stockagent.data_sync.dataset_version_layout import version_policy
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_member_stream import read_stable_bytes, stream_members
from stockagent.live import paper_journal as journal, paper_signal_daily_archive as archive, paper_signal_tiering as tier

ROOT = Path(__file__).resolve().parents[1]
D_ROOT = Path("/srv/stockagent-packed")
DATASET = "tw-paper-closed-signal-recovery"
CONTRACT = "closed_paper_signal_private_d_v1"
E_ROLE = "paper-ledger-recovery-v1"
C_ACCEPTED = "daily-signal-archive-accepted.json"
D_ACCEPTED = "closed-signal-D-accepted.json"
D_STATUS = "closed-signal-D-status.json"
MAX_MANIFEST = 32 << 20
MAX_CARRIER = 4 << 30
TAIPEI = ZoneInfo("Asia/Taipei")


def sha(value):
    return isinstance(value, str) and re.fullmatch("[a-f0-9]{64}", value) is not None


def control(path, *, maximum=MAX_MANIFEST):
    raw = read_stable_bytes(path, maximum=maximum)
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError("closed signal control must be an object")
    return value, hashlib.sha256(raw).hexdigest(), len(raw)


def anchor(value):
    result = {key: value[key] for key in ("bytes", "head", "epoch", "manifest_sha256")}
    if (not journal._reference(result["head"]) or not sha(result["manifest_sha256"])
            or type(result["bytes"]) is not int or not 0 < result["bytes"] <= journal.MAX_SOURCE_BYTES
            or not isinstance(result["epoch"], str) or not result["epoch"]):
        raise ValueError("invalid closed signal anchor")
    return result


def _carrier(directory, name, manifest, manifest_sha, manifest_size):
    pack = directory / name
    length, digest = manifest["archive_bytes"], manifest["archive_sha256"]
    if not sha(digest) or type(length) is not int or not 0 < length <= MAX_CARRIER:
        raise ValueError("closed carrier exceeds its verified private archive scope")
    result = {}
    for path, size, sha256 in ((pack, length, digest), (directory/"manifest.json", manifest_size, manifest_sha)):
        generation = archive.generation(path)
        if path.resolve(strict=True) != path or generation[2] != size:
            raise ValueError("closed carrier path or length differs")
        result[f"{directory.name}/{path.name}"] = (path, generation, sha256)
    return result


def _bootstrap(plan, home):
    tier._check_backup(plan)
    directory = Path(plan["archive"]).parent
    if (directory.parent != home or Path(plan["manifest"]) != directory/"manifest.json"
            or Path(plan["archive"]) != directory/"original.zip"
            or not re.fullmatch(r"signal-closed-\d{8}-[a-f0-9]{12}", directory.name)):
        raise ValueError("initial signal archive is outside the enrolled E recovery root")
    manifest, digest, size = control(directory/"manifest.json")
    row = manifest["files"][journal.SPARSE_JOURNAL]
    length, head = plan["sealed_prefix_bytes"], plan["head"]
    if (manifest.get("contract") != "paper_ledger_sealed_prefix_recovery_pack_v2"
            or manifest.get("independent_archive_readback") is not True
            or row["size"] != length or row["stored_offset"] != length
            or row["sha256"] != plan["logical_sha256"] or not journal._reference(head)):
        raise ValueError("initial D archive lacks the exact independently restored signal baseline")
    objects = _carrier(directory, "original.zip", manifest, digest, size)
    # The bootstrap archive already passed full E logical SHA. Only read the
    # small lineage node here to bind E's epoch to the exact cold range.
    node_name = f"{journal.DIRECTORY}/{head['sha256']}.json"
    with zipfile.ZipFile(directory/"original.zip") as pack:
        body = _base_node(pack, node_name, head)
    node = json.loads(body)
    if node.get("contract") != journal.CONTRACT or node["size_bytes"] != length:
        raise ValueError("baseline lineage node does not cover the approved prefix")
    return anchor({"bytes": length, "head": head, "epoch": node["epoch"], "manifest_sha256": digest}), objects


def _base_node(pack, name, expected):
    if pack.getinfo(name).file_size != expected["size_bytes"]:
        raise ValueError("closed baseline lineage size changed")
    raw = pack.read(name)
    if hashlib.sha256(raw).hexdigest() != expected["sha256"]:
        raise ValueError("closed baseline lineage SHA changed")
    return raw


def new_members(plan, home, accepted, prior):
    """Walk only the gap from the durable D anchor to the native E acceptance."""
    if prior is None:
        base, members = _bootstrap(plan, home)
    else:
        base, members = anchor(prior["anchor"]), {}
    if accepted is None:
        if base["head"] != plan["head"]:
            raise ValueError("latest E acceptance disappeared behind the D head")
        return base, members
    if (accepted.get("contract") != "daily_closed_paper_signal_archive_v1"
            or accepted.get("state") != "accepted" or accepted.get("simulation_only") is not True):
        raise ValueError("an unaccepted tail cannot enter D")
    proof = accepted["backup_delta"]
    current = top = anchor(proof)
    if current == base:
        return top, members
    if proof.get("readback_without_live_source") is not True:
        raise ValueError("latest signal range has no independent E readback")
    top_path = home/f"signals-delta-{top['head']['sha256']}"
    if (Path(proof["archive"]) != top_path/"objects.zip" or Path(proof["manifest"]) != top_path/"manifest.json"
            or archive.generation(top_path/"objects.zip") != proof["archive_generation"]
            or archive.generation(top_path/"manifest.json") != proof["manifest_generation"]):
        raise ValueError("latest E acceptance is no longer its verified generation")
    while current != base:
        if current["bytes"] <= base["bytes"] or current["epoch"] != base["epoch"] or len(members) > 4094:
            raise ValueError("closed D chain must append to its original epoch")
        directory = home/f"signals-delta-{current['head']['sha256']}"
        manifest, digest, size = control(directory/"manifest.json")
        if (manifest.get("contract") != archive.CONTRACT or digest != current["manifest_sha256"]
                or manifest["bytes"] != current["bytes"] or manifest["head"] != current["head"]):
            raise ValueError("closed appended manifest differs from its accepted anchor")
        previous = anchor(manifest["parent"])
        if previous["bytes"] >= current["bytes"] or previous["epoch"] != current["epoch"]:
            raise ValueError("closed signal history is not an exact increasing prefix")
        members.update(_carrier(directory, "objects.zip", manifest, digest, size))
        current = previous
    return top, members


def _selected_inventory(cold, resolved, expected, selected):
    with packed._open_inventory(cold, resolved.manifest) as entries:
        packed._validate_inventory(resolved.manifest, entries, retain_object_members=False)
        seen, required = {}, set()
        for row in entries:
            if row["kind"] == "directory":
                continue
            if row["kind"] != "file":
                raise ValueError("closed D release must contain only archive carriers and manifests")
            seen[row["path"]] = [row["size"], row["sha256"]]
            if row["path"] in selected:
                required.update(sha for sha, _ in packed._storage_extents(row["storage"], row["size"]))
    if seen != expected:
        raise ValueError("D logical member set or the original SHA differs")
    for item in resolved.manifest["archive"]["objects"]:
        if item["sha256"] in required:
            path = cold/item["relpath"]
            if (path.resolve(strict=True) != path or path.stat().st_dev != cold.stat().st_dev
                    or packed._read_object_path(cold, item["relpath"], "closed D object") != path):
                raise ValueError("accepted recovery must read the physical D object, not an E fallback")


def verify_new(cold, resolved, expected, names):
    """Read the newly published physical D bytes independently, with no E inputs."""
    names = set(names)
    _selected_inventory(cold, resolved, expected, names)
    if not names:
        return {"files": 0, "logical_bytes": 0}

    def prove(name, chunks):
        # The inventory already binds this name to the E SHA. The canonical
        # stream hashes the complete original and rejects before it returns;
        # don't apply a second SHA pass to these very same blocks.
        if sum(map(len, chunks)) != expected[name][0]:
            raise ValueError("D readback length differs from the accepted E carrier")

    result = stream_members(cold, resolved, names=names, consume=prove, consume_blocks=True,
        maximum_file_bytes=MAX_CARRIER, maximum_total_bytes=sum(expected[name][0] for name in names))
    _selected_inventory(cold, resolved, expected, names)
    return result


def publish_range(cold, scratch, top, members, prior, guard, *, verify_repacked_parent=None):
    """Reuse the canonical publisher, with a zero-payload E namespace view."""
    metadata = {"contract": CONTRACT, "closed_signal_head": top["head"]["sha256"],
                "closed_signal_bytes": str(top["bytes"]), "closed_signal_manifest": top["manifest_sha256"]}
    prior_fixed = (prior["snapshot_id"], prior["manifest_sha256"]) if prior else None
    old_members = prior["members"] if prior else {}
    if set(old_members).intersection(members):
        raise ValueError("an immutable closed range cannot replace an earlier carrier")
    expected = {**old_members, **{key: [record[1][2], record[2]] for key, record in members.items()}}
    head_dir = cold/"heads"/DATASET
    latest = packed.resolve_latest_packed(cold, DATASET, require_objects=False) if (
        head_dir.is_dir() and any(head_dir.glob("*.json"))) else None
    repacked_parent = None
    if latest is not None and all(latest.manifest.get("metadata", {}).get(key) == value for key, value in metadata.items()):
        # The previous run may have committed on D before its local receipt.
        result, already = latest, True
    else:
        before = (latest.manifest["snapshot_id"], latest.manifest_sha256) if latest else None
        if before != prior_fixed:
            old = anchor(prior["anchor"]) if prior else None
            required = {"contract": CONTRACT, "closed_signal_head": old["head"]["sha256"],
                        "closed_signal_bytes": str(old["bytes"]),
                        "closed_signal_manifest": old["manifest_sha256"]} if old else {}
            if (latest is None or old is None or verify_repacked_parent is None
                    or any(latest.manifest.get("metadata", {}).get(key) != value for key, value in required.items())
                    or not verify_repacked_parent(prior, latest)):
                raise ValueError("private D head changed outside the retained close chain")
            # The ordinary D repacker may change the encoding of an already
            # accepted inventory; use the new physical parent only if the
            # canonical repack journal and exact original member set agree.
            _selected_inventory(cold, latest, old_members, old_members)
            repacked_parent, prior_fixed = latest.manifest_sha256, before
        # Validate the expected SHA before the canonical publisher can advance
        # its head. Read only today's (or previously undelivered) carriers.
        for path, generation, expected_sha in members.values():
            if archive._digest(path) != expected_sha or archive.generation(path) != generation:
                raise ValueError("unpublished E carrier differs from its accepted recovery proof")
        guard()
        view = scratch/"paper-signal-archive-v1"
        view.mkdir(mode=0o700)
        for name in members:
            target = view/name
            target.parent.mkdir(mode=0o700, exist_ok=True)
            target.touch(mode=0o600, exist_ok=False)
        result = packed.publish_packed_snapshot(cold, DATASET, view, metadata=metadata,
            file_overrides={name: record[0] for name, record in members.items()},
            private_observation_cohort=True, require_previous_files_present=True,
            merge_previous_missing_files=True, expected_incremental_base=prior_fixed,
            # These files are already compressed immutable close packs, not a
            # growing uncompressed file. One native copy per new carrier
            # retains exact full-SHA sharing across names and releases. The
            # generic many-small-chunk route launched Windows once per block.
            loose_file_threshold_bytes=1, large_file_layout=packed.WHOLE_LARGE_FILE_LAYOUT,
            publication_lock_nonblocking=True, batch_directory_fsync=True, source_guard=guard)
        already = False
    guard()
    proof = verify_new(cold, result, expected, members)
    return {"state": "accepted", "contract": CONTRACT, "anchor": top, "members": expected,
            "snapshot_id": result.manifest["snapshot_id"], "manifest_sha256": result.manifest_sha256,
            "scope": DATASET, "readback_physical_D_without_E_or_live_source": True,
            "new_carriers_read": proof["files"], "new_carrier_bytes_read": proof["logical_bytes"],
            "resumed_published_head": already, "repacked_parent_manifest_sha256": repacked_parent,
            "retired_local_bytes": 0, "observed_at_epoch": time.time()}


def _prior(path):
    if not path.exists():
        return None
    value = control(path)[0]
    if (value.get("contract") != CONTRACT or value.get("scope") != DATASET or value.get("state") != "accepted"
            or value.get("readback_physical_D_without_E_or_live_source") is not True or not sha(value["manifest_sha256"])):
        raise ValueError("previous D readback receipt is not accepted")
    return value


def publish(work, *, apply):
    _, plan, source, _ = tier._plan(work)
    if (source != ROOT/"service_data/live/tw_day_trade_simulation/signals.jsonl"
            or control(work/"activation.json")[0].get("state") != "native_accepted_pending_public_and_natural_append"):
        raise ValueError("D mirror only covers the enrolled live signal layout")
    old = _prior(work/D_ACCEPTED)
    accepted = control(work/C_ACCEPTED)[0] if (work/C_ACCEPTED).exists() else None
    # An unchanged guard makes an ordinary retry independent of both disks.
    if old and ((accepted is not None and accepted.get("state") == "accepted"
                 and anchor(accepted["backup_delta"]) == anchor(old["anchor"]))
                or (accepted is None and plan["head"] == old["anchor"]["head"])):
        return {"state": "no_new_closed_range", "last_accepted_snapshot": old["snapshot_id"],
                "new_carrier_bytes_read": 0, "D_readback_refreshed": False}
    if apply and not (wall_time(13, 40) <= datetime.now(TAIPEI).time() < wall_time(23, 40)):
        return {"state": "outside_off_session_window", "D_readback_refreshed": False}
    home = workspace_volume.path("migration")/E_ROLE
    if home.resolve(strict=True) != home:
        raise ValueError("native recovery workspace is redirected")
    top, members = new_members(plan, home, accepted, old)
    added = sum(record[1][2] for record in members.values())
    _check_d_primary_mount(D_ROOT)
    floor = _source_cold_minimum(D_ROOT)
    required = floor + 2*added + (64 << 20)

    def require_space(amount):
        free = os.statvfs(D_ROOT)
        if free.f_bavail*free.f_frsize < amount:
            raise OSError("D lacks admitted headroom for the new closed signal carriers")

    require_space(required)
    if not apply:
        return {"state": "eligible", "added_carrier_bytes": added, "added_carriers": len(members),
                "required_D_free_bytes": required, "head": top}
    cold = private_history_root(D_ROOT, version_policy(ROOT), initialize=False)

    def guard():
        workspace_volume.check()
        _check_d_primary_mount(D_ROOT)
        require_space(_source_cold_minimum(D_ROOT))
        if any(archive.generation(path) != generation for path, generation, _sha in members.values()):
            raise OSError("accepted E carrier changed during D publication")

    def verify_repacked_parent(prior, latest):
        from stockagent.data_sync.repack_generation_evidence import chain

        return chain(cold, home.parent.parent, DATASET, prior, private=True, current=latest)

    # Use the existing D installation turn as other E -> D publishers do. No
    # acquisition, engine or dashboard lock is held while waiting for D.
    with packed._try_publication_lock(home.parent/"cold-install-write-owner.lock"):
        if _prior(work/D_ACCEPTED) != old:
            raise BlockingIOError("closed D receipt advanced before this installation turn")
        require_space(_source_cold_minimum(D_ROOT) + 2*added + (64 << 20))
        # Only empty placeholders are created in this private E scratch directory.
        with tempfile.TemporaryDirectory(prefix="pending-signal-D-", dir=home) as scratch:
            result = publish_range(cold, Path(scratch), top, members, old, guard,
                                   verify_repacked_parent=verify_repacked_parent)
        atomic_write_json(work/D_ACCEPTED, result, durable=True)
    return result


def _fixed_release(snapshot_id, manifest_sha256):
    _check_d_primary_mount(D_ROOT)
    cold = private_history_root(D_ROOT, version_policy(ROOT), initialize=False)
    fixed = packed.resolve_packed_snapshot_id(cold, DATASET, snapshot_id)
    if (fixed.manifest_sha256 != manifest_sha256
            or fixed.manifest.get("metadata", {}).get("contract") != CONTRACT):
        raise ValueError("fixed recovery release identity differs")
    return cold, fixed


@contextmanager
def _restore_space(manifest_sha256, raw_bytes):
    if type(raw_bytes) is not int or raw_bytes < 0:
        raise ValueError("invalid closed-signal restore capacity")
    space = raw_bytes+(64 << 20)
    work = workspace_volume.path("restore", create=True)
    leases = workspace_volume.path("migration")/"provider-state-temporary-20261103/capacity-leases"
    with reserve_capacity(leases, key=manifest_sha256, maximum_growth_bytes=space, capacity_bytes=2**63-1,
            minimum_free_bytes=workspace_volume.configuration()["minimum_free_bytes"]) as lease:
        workspace_volume.admit_relocation(space+lease["other_reserved_growth_bytes"])
        yield work


def restore(snapshot_id, manifest_sha256, *, verify_only=False):
    """Fetch only an explicit private fixed D archive into a fresh E restore root."""
    cold, fixed = _fixed_release(snapshot_id, manifest_sha256)
    carrier_bytes = int(fixed.manifest["source"]["logical_bytes"])
    with _restore_space(manifest_sha256, carrier_bytes) as work:
        if verify_only:
            # A test materialization never becomes a READY/default source.
            # Dispose solely of the private directory this invocation made.
            with tempfile.TemporaryDirectory(prefix="closed-signal-verify-", dir=work) as scratch:
                packed.fetch_packed_snapshot(cold, Path(scratch), fixed,
                    d_primary_native_blob_reads=True, verification_only=True)
            target = None
        else:
            destination = Path(tempfile.mkdtemp(prefix="closed-signal-restore-", dir=work))
            target = packed.fetch_packed_snapshot(cold, destination, fixed, d_primary_native_blob_reads=True)
    return {"state": "verified_fixed_carriers_restored_to_E", "target": str(target) if target else None,
            "snapshot_id": snapshot_id, "manifest_sha256": manifest_sha256, "carrier_bytes": carrier_bytes,
            "test_scratch_removed": verify_only, "live_ledger_rebound": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    op = parser.add_mutually_exclusive_group(required=True)
    op.add_argument("--work", type=Path)
    op.add_argument("--restore-fixed", nargs=2, metavar=("SNAPSHOT_ID", "MANIFEST_SHA256"))
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--verify-only", action="store_true", help="restore to disposable E scratch, not a retained view")
    args = parser.parse_args()
    if args.verify_only and not args.restore_fixed:
        parser.error("--verify-only applies only to a fixed restore")
    work = args.work.resolve(strict=True) if args.work else None
    try:
        result = publish(work, apply=args.apply) if work else restore(*args.restore_fixed, verify_only=args.verify_only)
    except (OSError, ValueError, TypeError, KeyError, SnapshotError, zipfile.BadZipFile) as error:
        result = {"state": "deferred", "reason": str(error)}
    if work and args.apply:
        atomic_write_json(work/D_STATUS, {**result, "observed_at_epoch": time.time()}, durable=True)
    print(json.dumps(result, ensure_ascii=False), flush=True)
    return 75 if result["state"] == "deferred" else 0


if __name__ == "__main__":
    raise SystemExit(main())
