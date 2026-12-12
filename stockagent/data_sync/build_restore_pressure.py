"""Reclaim an expired E build materialization through its existing cache and fixed D release."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import time
import uuid
import zipfile

from downloader.artifact_io import atomic_write_json
from stockagent.data_sync import materialized_cache as cache, packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError, _fsync_directory
from stockagent.data_sync.packed_object_placement import regular_document, signature

CONTRACT = "stockagent.expired_build_restore.v1"
RETENTION = Path("/var/lib/stockagent-packed-retention")


def check_scope(cold, root, request):
    from stockagent.data_sync import local_migration_window, workspace_volume
    from stockagent.data_sync.cold_primary import _check_d_primary_mount

    config = workspace_volume.configuration()
    workspace = Path(workspace_volume.check(c=config)["mount_point"])
    primary = Path(config["cold_root"])
    if (
        not isinstance(request, str)
        or not re.fullmatch("[a-f0-9]{64}", request)
        or local_migration_window.restore_waiver() != request
        or root.resolve(strict=True) != root
        or root.parent.parent != workspace / "build"
        or root.name != "materialized"
        or cold not in (primary, primary / ".local-state/private-history")
        or root.stat().st_dev != workspace.stat().st_dev
    ):
        raise SnapshotError("build restore is outside the active local migration")
    for directory in (root.parent.parent, root.parent, root, root / ".cache-state"):
        info = directory.lstat()
        if (
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.geteuid()
            or info.st_mode & 0o022
        ):
            raise SnapshotError("untrusted build cache directory")
    _check_d_primary_mount(primary)


def _control(root, dataset, snapshot):
    path = root / ".cache-state/build-retirements" / dataset / (snapshot + ".json")
    if path.resolve() != path:
        raise SnapshotError("redirected build retirement journal")
    return path


def _save(path, record):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    atomic_write_json(path, record, mode=0o600)


def is_retiring(root, lease):
    dataset, snapshot, _, _ = cache._validated_lease_identity(root, lease)
    path = _control(root, dataset, snapshot)
    return path.exists() and regular_document(path).get("state") == "retiring"


def has_checked_handoff(root, lease, request):
    dataset, snapshot, _, _ = cache._validated_lease_identity(root, lease)
    path = _control(root, dataset, snapshot)
    record = regular_document(path) if path.exists() else {}
    binding = record.get("binding")
    return (
        record.get("state") in ("checked", "retiring")
        and record.get("encoded_and_E_SHA_checked") is True
        and isinstance(binding, dict)
        and binding.get("request_sha256") == request
        and binding.get("manifest_sha256") == lease.get("manifest_sha256")
    )


def _D_generation(cold, release):
    archive = release.manifest["archive"]
    result = hashlib.sha256()
    for obj in [archive["inventory"], *archive["objects"]]:
        path = cold / obj["relpath"]
        if (
            path.resolve(strict=True) != path
            or packed._read_object_path(cold, obj["relpath"]) != path
        ):
            raise SnapshotError("build restore requires a locally resident D object")
        info = signature(path)
        if info[2] != obj["bytes"]:
            raise SnapshotError("build restore D object length differs")
        result.update(
            json.dumps([obj["sha256"], info], separators=(",", ":")).encode() + b"\n"
        )
    return result.hexdigest()


def _pin(cold, release):
    from stockagent.data_sync.packed_retention import (
        RESEARCH_PIN_CONTRACT,
        RESEARCH_PIN_MARKER,
    )

    if regular_document(RETENTION / RESEARCH_PIN_MARKER) != {
        "contract": RESEARCH_PIN_CONTRACT,
        "schema_version": 1,
    }:
        raise SnapshotError("research pin registry differs")
    path = (
        RETENTION
        / "research-pins"
        / ("build-restore-" + release.manifest_sha256)
        / "source.pin.json"
    )
    if path.resolve() != path:
        raise SnapshotError("redirected build restore pin")
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    if not path.exists():
        packed.write_packed_pin(path, release, exclusive=True)
    if (
        packed.resolve_packed_pin(
            cold,
            path,
            expected_dataset=release.manifest["dataset"],
            require_objects=False,
        ).manifest_sha256
        != release.manifest_sha256
    ):
        raise SnapshotError("build restore fixed research pin differs")


def _verify_release(cold, release, target=None, *, native=False, progress=None):
    """Read each encoded object once. On ZIP datasets inspect the directory without inflating members."""
    manifest = release.manifest
    if manifest["schema_version"] not in (
        packed.PACKED_SNAPSHOT_SCHEMA_VERSION,
        packed.CHUNKED_SNAPSHOT_SCHEMA_VERSION,
    ):
        # Alias and database inventories retain their own decoder and validation rules.
        return packed.verify_packed_snapshot(
            cold,
            release,
            materialized_path=target,
            d_primary_native_blob_reads=native,
            d_primary_native_pack_reads=native,
            progress=progress,
        )
    if packed.sha256_file(release.manifest_path) != release.manifest_sha256:
        raise SnapshotError("build release manifest changed")
    objects = manifest["archive"]["objects"]
    total = sum(item["bytes"] for item in objects)
    completed = 0
    with packed._open_inventory(
        cold, manifest, validate=True, progress=progress
    ) as entries:
        for index, item in enumerate(objects):
            path = cold / item["relpath"]
            before = signature(path)
            digest = hashlib.sha256()
            size = 0
            next_update = 0.0
            reader = (
                packed._immutable_pack_stream(path, item["bytes"])
                if native and item["kind"] == "pack"
                else os.fdopen(
                    os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC), "rb"
                )
            )
            with reader as stream:
                while block := stream.read(8 * 1024**2):
                    size += len(block)
                    if size > item["bytes"]:
                        raise SnapshotError("build D object grew during verification")
                    digest.update(block)
                    now = time.monotonic()
                    if progress and now >= next_update:
                        progress(
                            {
                                "stage": "verify-cold-objects",
                                "completed_items": index,
                                "total_items": len(objects),
                                "completed_bytes": completed + size,
                                "total_bytes": total,
                            }
                        )
                        next_update = now + 10
            if size != item["bytes"] or digest.hexdigest() != item["sha256"]:
                raise SnapshotError("build D object checksum differs")
            if item["kind"] == "pack":
                try:
                    with zipfile.ZipFile(path) as archive:
                        names = archive.namelist()
                except zipfile.BadZipFile as error:
                    raise SnapshotError("invalid build ZIP directory") from error
                expected = list(entries.object_paths(item["sha256"]))
                matches = (
                    packed._is_ordered_subset(expected, names)
                    if item.get("member_selection") == "subset"
                    else names == expected
                )
                if not matches:
                    raise SnapshotError(
                        "build ZIP members differ from the fixed inventory"
                    )
            if signature(path) != before:
                raise SnapshotError("build D object changed during verification")
            completed += size
            if progress:
                progress(
                    {
                        "stage": "verify-cold-objects",
                        "completed_items": index + 1,
                        "total_items": len(objects),
                        "completed_bytes": completed,
                        "total_bytes": total,
                    }
                )
        if target is not None:
            packed._verify_materialized(target, manifest, entries, progress=progress)
    return {
        "manifest_sha256": release.manifest_sha256,
        "verified_object_bytes": completed,
        "materialized_verified": target is not None,
    }


def verify(
    cold, root, release, target, tree_signature, request, *, native, progress=None
):
    """Bind full encoded and materialized checks once to the exact local file generations."""
    manifest = release.manifest
    path = _control(root, manifest["dataset"], manifest["snapshot_id"])
    st = target.stat()
    binding = {
        "contract": CONTRACT,
        "request_sha256": request,
        "dataset": manifest["dataset"],
        "snapshot_id": manifest["snapshot_id"],
        "manifest_sha256": release.manifest_sha256,
        "D_generation": _D_generation(cold, release),
        "tree_signature": tree_signature,
        "directory_inode": [st.st_dev, st.st_ino],
    }
    previous = regular_document(path) if path.exists() else {}
    if (
        previous.get("state") == "checked"
        and previous.get("binding") == binding
        and previous.get("encoded_and_E_SHA_checked") is True
    ):
        return previous
    proof = _verify_release(cold, release, target, native=native, progress=progress)
    if (
        not proof.get("materialized_verified")
        or proof["verified_object_bytes"]
        != sum(o["bytes"] for o in manifest["archive"]["objects"])
        or proof["manifest_sha256"] != release.manifest_sha256
        or _D_generation(cold, release) != binding["D_generation"]
    ):
        raise SnapshotError("build restore verification differs from its fixed release")
    result = {
        "state": "checked",
        "binding": binding,
        "encoded_and_E_SHA_checked": True,
        "full_D_decode": False,
        "verified_object_bytes": proof["verified_object_bytes"],
        "observed_at_epoch": time.time(),
    }
    _save(path, result)
    return result


def _payload_allocation(target):
    # Count only singly linked payloads. External and shared hardlinks earn no space credit.
    device = target.stat().st_dev
    allocated = 0

    def raise_walk_error(error):
        raise error

    for directory, dirs, files in os.walk(
        target, followlinks=False, onerror=raise_walk_error
    ):
        for name in dirs + files:
            info = (Path(directory) / name).lstat()
            if info.st_dev != device:
                raise SnapshotError("build materialization contains another filesystem")
            if stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                allocated += info.st_blocks * 512
    return allocated


def _check_mounts(target):
    from stockagent.data_sync.transport_namespace_handoff import mounts

    if any(
        Path(item["target"]).is_relative_to(target)
        for item in mounts(Path("/proc/self/mountinfo").read_text())
    ):
        raise SnapshotError("build retirement contains a mounted working set")


def retire(cold, root, release, lease_path, lease, proof, request):
    dataset, snapshot, target, ready = cache._validated_lease_identity(root, lease)
    path = _control(root, dataset, snapshot)
    check_scope(cold, root, request)
    if any(
        Path(link).parent.resolve() != Path(link).parent
        or not Path(link).is_relative_to(root / "current")
        for link in lease.get("link_paths", [])
    ):
        raise SnapshotError("build materialization has an external alias")
    _check_mounts(target)
    _pin(cold, release)
    st = target.lstat()
    if (
        proof["binding"]["directory_inode"] != [st.st_dev, st.st_ino]
        or _D_generation(cold, release) != proof["binding"]["D_generation"]
    ):
        raise SnapshotError("build restore generation changed before handoff")
    token = uuid.uuid4().hex
    tomb = target.parent / (".retiring-" + token)
    if os.path.lexists(tomb):
        raise SnapshotError("build retirement name already exists")
    record = {
        **proof,
        "state": "retiring",
        "token": token,
        "allocated_single_link_bytes": _payload_allocation(target),
    }
    if (
        cache.process_references(root.parent)
        or snapshot in cache._pinned_snapshot_ids(root)
        or cache.scan_tree(target)["stability_fingerprint_sha256"]
        != proof["binding"]["tree_signature"]
    ):
        raise BlockingIOError("build workspace changed or is in use before handoff")
    _save(path, record)
    os.rename(target, tomb)
    _fsync_directory(target.parent)
    return resume(cold, root, release, lease_path, lease, request)


def resume(cold, root, release, lease_path, lease, request):
    """Finish a confirmed namespace switch, including after a partial physical cleanup."""
    dataset, snapshot, target, ready = cache._validated_lease_identity(root, lease)
    path = _control(root, dataset, snapshot)
    if not path.exists():
        return None
    record = regular_document(path)
    if record.get("state") != "retiring":
        return None
    binding = record.get("binding") or {}
    token = record.get("token")
    if (
        not isinstance(token, str)
        or not re.fullmatch("[a-f0-9]{32}", token)
        or binding.get("contract") != CONTRACT
        or binding.get("request_sha256") != request
        or binding.get("dataset") != dataset
        or binding.get("snapshot_id") != snapshot
        or binding.get("manifest_sha256") != release.manifest_sha256
        or not record.get("encoded_and_E_SHA_checked")
    ):
        raise SnapshotError("build retirement intent identity differs")
    tomb = target.parent / (".retiring-" + token)
    if (
        not record.get("detached")
        and not os.path.lexists(tomb)
        and target.exists()
        and lease.get("build_retirement_token") != token
    ):
        return None  # No switch yet, validate the live tree and lease again.
    check_scope(cold, root, request)
    _pin(cold, release)
    current_D = _D_generation(cold, release)
    if current_D != binding.get("D_generation"):
        proof = _verify_release(cold, release)
        if (
            proof["manifest_sha256"] != binding["manifest_sha256"]
            or _D_generation(cold, release) != current_D
        ):
            raise SnapshotError(
                "retired build D objects changed during encoded verification"
            )
        record["binding"] = {**binding, "D_generation": current_D}
        _save(path, record)
    exists = os.path.lexists(tomb)
    if exists:
        st = tomb.lstat()
        if not stat.S_ISDIR(st.st_mode) or [st.st_dev, st.st_ino] != binding.get(
            "directory_inode"
        ):
            raise SnapshotError("retired build directory was replaced")
        _check_mounts(tomb)
        if snapshot in cache._pinned_snapshot_ids(root) or cache.process_references(
            tomb
        ):
            raise BlockingIOError("retired build is still referenced")
    elif not record.get("detached") and lease.get("build_retirement_token") != token:
        raise SnapshotError("build retirement lacks its original directory and handoff")
    if not os.path.lexists(target) and lease.get("build_retirement_token") != token:
        if (
            lease.get("manifest_sha256") != release.manifest_sha256
            or lease.get("state") != "hot"
        ):
            raise SnapshotError("retired build cache lease changed")
        links = cache._unlink_registered_links(lease, target)
        ready.unlink(missing_ok=True)
        _fsync_directory(ready.parent)
        lease.update(
            state="cold-only",
            evicted_ns=time.time_ns(),
            eviction_reason="expired-build-migration",
            removed_links=links,
            build_retirement_token=token,
        )
        lease["evicted_at"] = cache._utc_iso_from_ns(lease["evicted_ns"])
        cache.atomic_write_json(lease_path, lease)
    if not record.get("detached"):
        record["detached"] = True
        _save(path, record)
    if exists:
        shutil.rmtree(tomb)
        _fsync_directory(tomb.parent)
    completed = time.time()
    _save(path, {**record, "state": "retired", "observed_at_epoch": completed})
    return {
        "dataset": dataset,
        "snapshot_id": snapshot,
        "action": "evicted",
        "reason": "expired-build-migration",
        "verified_object_bytes": record["verified_object_bytes"],
        "full_D_decode": False,
        "reclaimed_single_link_bytes": record["allocated_single_link_bytes"],
    }


def _retirement_evidence(record, lease):
    binding = record.get("binding", {})
    if (
        record.get("state") != "retired"
        or record.get("detached") is not True
        or record.get("encoded_and_E_SHA_checked") is not True
        or record.get("full_D_decode") is not False
        or not isinstance(binding, dict)
        or binding.get("contract") != CONTRACT
        or not re.fullmatch("[a-f0-9]{64}", str(binding.get("manifest_sha256")))
        or any(
            binding.get(k) != lease.get(k)
            for k in ("manifest_sha256", "dataset", "snapshot_id")
        )
        or type(record.get("allocated_single_link_bytes")) is not int
        or record["allocated_single_link_bytes"] < 0
        or type(record.get("observed_at_epoch")) not in (int, float)
    ):
        return None
    return {
        "manifest_sha256": binding["manifest_sha256"],
        "observed_at_epoch": record["observed_at_epoch"],
        "reclaimed_single_link_bytes": record["allocated_single_link_bytes"],
        "encoded_and_E_SHA_checked": True,
        "full_D_decode": False,
    }


def reclaim(*, apply, guard, progress=None):
    """One pressure-owner admission; active restore leases and live build directories stay in place."""
    from stockagent.data_sync import (
        local_migration_window,
        packed_archive_headroom,
        packed_object_placement,
        workspace_volume,
    )

    request = local_migration_window.restore_waiver()
    placement = packed_object_placement.load_policy()
    demand = packed_archive_headroom.workspace_request(placement) if placement else None
    if not request or not demand:
        return {"state": "not_enrolled"}
    config = workspace_volume.configuration()
    workspace = Path(workspace_volume.check(c=config)["mount_point"])
    cold = Path(config["cold_root"])
    if workspace != Path(placement["workspace_root"]):
        raise SnapshotError("build pressure references another workspace")
    target = demand["available_bytes"]
    if workspace == Path("/srv/stockagent-workspace"):
        target = workspace_volume.catalog_reclaim_target(target)
    candidates = []
    last_retirement = None
    errors = []
    for job in (workspace / "build").iterdir():
        root = job / "materialized"
        if job.is_symlink() or not root.is_dir() or root.resolve() != root:
            continue
        for path, lease in cache._load_leases(root):
            try:
                dataset, snapshot, _, _ = cache._validated_lease_identity(root, lease)
                authority = Path(str(lease.get("sync_root", "")))
                if authority not in (
                    cold,
                    cold / ".local-state/private-history",
                ) or path != cache._lease_path(root, dataset, snapshot):
                    continue
                check_scope(authority, root, request)
                journal = _control(root, dataset, snapshot)
                record = regular_document(journal) if journal.exists() else {}
                evidence = _retirement_evidence(record, lease)
                if evidence and (
                    last_retirement is None
                    or evidence["observed_at_epoch"]
                    > last_retirement["observed_at_epoch"]
                ):
                    last_retirement = evidence
                interrupted = record.get("state") == "retiring"
                if not interrupted and (
                    lease.get("state") != "hot"
                    or type(lease.get("expires_ns")) is not int
                    or lease["expires_ns"] > time.time_ns()
                ):
                    continue
                size = lease.get("source_logical_bytes")
                if type(size) is not int or size < 0:
                    raise SnapshotError("invalid build lease size")
                candidates.append(
                    (not interrupted, -size, root, dataset, snapshot, authority)
                )
            except (OSError, ValueError, KeyError, SnapshotError) as error:
                errors.append(type(error).__name__)
                continue
    result = {
        "state": "headroom_met",
        "eligible_leases": len(candidates),
        "target_bytes": target,
        "available_bytes": shutil.disk_usage(workspace).free,
        "reclaimed_single_link_bytes": 0,
        "deferred": errors,
        "last_retirement": last_retirement,
    }
    for ordinary, _, root, dataset, snapshot, authority in sorted(candidates):
        if ordinary and result["available_bytes"] >= target:
            break
        guard()
        try:
            if ordinary and cache.process_references(root.parent):
                raise BlockingIOError("build workspace is in use")
            options = {
                "dataset": dataset,
                "snapshot_id": snapshot,
                "build_migration_waiver": request,
            }
            if progress:
                current = {
                    **result,
                    "state": "checking_expired_build",
                    "dataset": dataset,
                    "snapshot_id": snapshot,
                }
                progress(current)
                last_stage = None
                next_update = 0

                def report(event):
                    nonlocal last_stage, next_update
                    now = time.monotonic()
                    stage = event.get("stage")
                    if (
                        stage != last_stage
                        or now >= next_update
                        or (
                            event.get("total_items") is not None
                            and event["total_items"] == event.get("completed_items")
                        )
                    ):
                        progress(
                            {
                                **current,
                                "progress": {
                                    k: event[k]
                                    for k in (
                                        "stage",
                                        "completed_items",
                                        "total_items",
                                        "completed_bytes",
                                        "total_bytes",
                                    )
                                    if k in event
                                },
                            }
                        )
                        last_stage = stage
                        next_update = now + 10

                options["build_progress"] = report
            if not ordinary and not apply:
                result["state"] = "interrupted_handoff"
                continue
            outcome = cache.evict_materialized_snapshots(
                authority, root, **options, dry_run=not apply
            )
            released = sum(
                v.get("reclaimed_single_link_bytes", 0) for v in outcome["results"]
            )
            result.update(
                state="retired"
                if outcome["evicted"]
                else "dry_run"
                if outcome["would_evict"]
                else "deferred",
                dataset=dataset,
                available_bytes=shutil.disk_usage(workspace).free,
                reclaimed_single_link_bytes=released,
            )
            if outcome["evicted"]:
                journal = regular_document(_control(root, dataset, snapshot))
                lease = regular_document(cache._lease_path(root, dataset, snapshot))
                result["last_retirement"] = _retirement_evidence(journal, lease)
                break  # Remeasure all consumers on the next original pressure turn.
            result["deferred"].extend(
                v.get("reason") for v in outcome["results"] if v.get("action") == "keep"
            )
        except (OSError, ValueError, SnapshotError) as error:
            result["state"] = "deferred"
            result["deferred"].append(type(error).__name__)
    if not candidates and result["available_bytes"] < target:
        result["state"] = "deferred" if errors else "no_expired_build_leases"
    return result
