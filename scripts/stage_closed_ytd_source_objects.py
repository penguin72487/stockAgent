#!/usr/bin/env python3
"""Stage the three duplicate Parquet inputs of the sealed Oct 18 YTD replay.

The E object store never hard-links C. The manifest keeps per-path mode,
clocks and xattrs, including when identical input bytes had different times.
No original path, live ledger, model or service is modified.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import stat
import time

from downloader.artifact_io import atomic_write_json
from stockagent.data_sync import workspace_relocation as relocation, workspace_volume as volume
from stockagent.data_sync.artifact_dedup import link_immutable_source
from stockagent.data_sync.completed_forward_capacity import reserve_capacity
from stockagent.data_sync.materialized_cache import process_references_many

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "service_data/operations/tw_ytd_history_20261018"
CANONICAL_ALIAS = ROOT / "artifacts/operations/tw_ytd_history_20261018"
SCOPE = "tw-ytd-20261018-closed-source-objects-v1"
PREFIXES = {"features", "twse", "tpex"}


def archive_namespace():
    workspace = Path(volume.configuration()["mount_point"])
    volume.check()
    dest = volume.path("migration") / SCOPE
    if dest.resolve() != dest:
        raise ValueError("closed source object namespace was redirected")
    return workspace, dest


def verify():
    _, dest = archive_namespace()
    manifest_path = dest / "manifest.json"
    if manifest_path.resolve(strict=True) != manifest_path:
        raise ValueError("closed source manifest is redirected")
    raw = manifest_path.read_bytes()
    manifest = json.loads(raw)
    if (manifest["contract"] != SCOPE or {row["prefix"] for row in manifest["objects"]} != PREFIXES
            or len(manifest["objects"]) != 3):
        raise ValueError("closed source manifest identity invalid")
    paths = set()
    for row in manifest["objects"]:
        digest = row["sha256"]
        if len(digest) != 64 or any(ch not in "0123456789abcdef" for ch in digest):
            raise ValueError("closed source content key invalid")
        obj = dest / "objects" / digest[:2] / digest
        if (obj.resolve(strict=True) != obj or obj.stat().st_size != row["bytes"]
                or relocation.digest(obj, no_follow=True) != digest):
            raise ValueError("closed source E readback does not match manifest")
        for member in row["members"]:
            path = Path(member["path"])
            if (len(path.parts) != 3 or path.parts[0] != "sources" or ".." in path.parts
                    or path.name != f'{row["prefix"]}-{digest}.parquet' or str(path) in paths):
                raise ValueError("closed source manifest member invalid")
            paths.add(str(path))
    result = {"state": "independent_e_payload_readback", "manifest_sha256": hashlib.sha256(raw).hexdigest(),
              "members": len(paths), "unique_objects": len(manifest["objects"]),
              "unique_payload_bytes": sum(row["bytes"] for row in manifest["objects"]),
              "logical_payload_bytes": sum(row["bytes"]*len(row["members"]) for row in manifest["objects"]),
              "c_deleted_bytes": 0, "observed_at_epoch": time.time()}
    atomic_write_json(dest / "readback.json", result, durable=True)
    return result


def stage(audit_path):
    workspace, dest = archive_namespace()
    if (SOURCE.resolve(strict=True) != SOURCE or SOURCE.stat().st_dev != Path("/").stat().st_dev
            or not SOURCE.samefile(CANONICAL_ALIAS)):
        raise ValueError("closed C source or its original operations alias changed")
    audit_raw = audit_path.read_bytes()
    audit = json.loads(audit_raw)
    if audit["root"] != str(SOURCE) or audit["mode"] != "audit" or audit["counters"]["changed_while_hashing"]:
        raise ValueError("closed source audit is outside the fixed cohort")
    reviewed = []
    for group in audit["groups"]:
        members = [group["canonical"], *group["duplicates"]]
        path = Path(members[0])
        if len(path.parts) != 3 or path.parts[0] != "sources" or path.suffix != ".parquet":
            continue
        prefix = path.name.partition("-")[0]
        digest = group["sha256"]
        if (prefix not in PREFIXES or len(digest) != 64
                or str(path.name) != f"{prefix}-{digest}.parquet" or len(members) != 5
                or not all(len(Path(m).parts) == 3 and Path(m).parts[0] == "sources"
                           and ".." not in Path(m).parts and Path(m).name == path.name for m in members)):
            raise ValueError("unexpected input shape for the fixed YTD replay")
        reviewed.append((prefix, digest, group["size"], members))
    if len(reviewed) != 3 or {row[0] for row in reviewed} != PREFIXES:
        raise ValueError("closed replay did not have the expected three duplicate groups")
    growth = sum(row[2] for row in reviewed) + 64 * 1024**2
    leases = workspace / "migration/provider-state-temporary-20261103/capacity-leases"
    with reserve_capacity(leases, key=hashlib.sha256(SCOPE.encode()).hexdigest(), maximum_growth_bytes=growth,
                          capacity_bytes=2**63-1, minimum_free_bytes=volume.configuration()["minimum_free_bytes"]) as lease:
        volume.admit_relocation(growth + lease["other_reserved_growth_bytes"])
        if process_references_many([SOURCE/"sources", CANONICAL_ALIAS/"sources"], limit=25):
            raise BlockingIOError("closed YTD source has a process reference; retain original")
        dest.mkdir(mode=0o700)
        result = []
        for prefix, digest, size, members in reviewed:
            old = []
            for name in members:
                member = SOURCE / name
                first = member.lstat()
                if (member.resolve(strict=True) != member or not stat.S_ISREG(first.st_mode)
                        or first.st_dev != SOURCE.stat().st_dev or first.st_size != size
                        or relocation.digest(member, no_follow=True) != digest):
                    raise ValueError("fixed C replay input differs from dry run")
                attributes = {key: base64.b64encode(os.getxattr(member, key, follow_symlinks=False)).decode()
                              for key in sorted(os.listxattr(member, follow_symlinks=False))}
                if relocation.signature_from_stat(first) != relocation.signature(member):
                    raise ValueError("fixed C replay input changed during staging")
                old.append({"path": name, "mode": stat.S_IMODE(first.st_mode), "uid": first.st_uid,
                            "gid": first.st_gid, "atime_ns": first.st_atime_ns,
                            "mtime_ns": first.st_mtime_ns, "ctime_ns": first.st_ctime_ns, "xattrs_base64": attributes})
            link_immutable_source(SOURCE/members[0], dest/"sealed"/digest, dest/"objects", digest)
            result.append({"prefix": prefix, "sha256": digest, "bytes": size, "members": old})
        atomic_write_json(dest/"manifest.json", {"contract": SCOPE, "source": str(SOURCE), "objects": result,
                          "dry_run_sha256": hashlib.sha256(audit_raw).hexdigest(),
                          "source_files_deleted": 0}, durable=True)
    return {"state": "e_manifest_committed", "path": str(dest/"manifest.json"), "source_files_deleted": 0}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    options = parser.add_mutually_exclusive_group(required=True)
    options.add_argument("--stage-audit", type=Path)
    options.add_argument("--verify", action="store_true")
    args = parser.parse_args()
    print(json.dumps(verify() if args.verify else stage(args.stage_audit)), flush=True)
