"""Reconcile five exact retired original manifests with private Drive archive proofs.

This adds only historical references. It never writes D, creates current heads,
promotes a download by name, changes training pins, or claims a payload restore.
The caller owns the existing authorized Drive daily-index lock and cloud listing.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re

from stockagent.data_sync import drive_daily_index as daily, drive_migration_spool as spool
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_member_stream import read_stable_bytes
from stockagent.data_sync.repack_retirement import _require_not_current_head

CONTRACT = "stockagent.reference_archive_evidence.v1"
ROOT = Path(__file__).resolve().parents[2]
ANCHOR = ROOT / ("artifacts/operations/architecture-migration-20261212/"
                 "one-cut/single-ops-147/retired-public.json")
ANCHOR_SHA = "ce924437fb1ed3fb9920ae5109855c17bcd6d838747e2ff7ac9d4a2a8ce2b731"
JOURNALS = Path("/mnt/wsl/stockagent-workspace/migration/stream-source-repack-v1")
DATASETS = frozenset(("taifex-public-history", "training-dataset-recipes",
                      "tw-minute-source-cold", "tw-minute-train", "tw-public"))
HEX = re.compile(r"[0-9a-f]{64}")


def require(check):
    if not check:
        raise SnapshotError("retired archive evidence changed or is incomplete")


def sha(value):
    require(isinstance(value, str) and HEX.fullmatch(value) is not None)
    return value


def read(path, limit=1024**2):
    def unique(pairs):
        result = dict(pairs)
        require(len(pairs) == len(result))
        return result

    require(path.resolve(strict=True) == path)
    raw = read_stable_bytes(path, maximum=limit)
    value = json.loads(raw, object_pairs_hook=unique)
    require(isinstance(value, dict))
    return value, hashlib.sha256(raw).hexdigest()


def original(anchor, dataset, cold, *, journals=JOURNALS):
    selected = anchor[dataset]
    proof = selected["plan"]
    h = sha(selected["prior"])
    require(proof["original_manifest_sha256"] == proof["retired_manifest_sha256"] == h
            and proof["historical_recovery_claimed"] is False
            and proof["original_snapshot_id"] == proof["retired_snapshot_id"])
    snapshot = spool.validate_slug(proof["original_snapshot_id"], "retired source snapshot")
    _require_not_current_head(cold, dataset, h, snapshot)
    root = sha(proof["retirement_plan_sha256"])
    journal = Path(proof["retirement_journal"])
    sha(journal.parent.name)
    require(journal.parent.parent == journals / dataset
            and journal.name == f"history-retirement-{root}.json")
    record, journal_sha = read(journal)
    require(record["contract"] == "stockagent.superseded_repack_history.v1"
            and record["dataset"] == dataset and record["state"] == "completed"
            and record["plan_sha256"] == root
            and record["plan_ref"] == f"retirement-plan-{root}.json")
    native, _ = read(journal.parent / record["plan_ref"], 32*1024**2)
    require(spool.identity(native) == root and len(native["items"]) == record["removed_count"]
            and len(native["versions"]) == record["versions_removed"])
    rel = f"manifests/{dataset}/{snapshot}.json"
    match = [v for v in native["versions"] if (v["relative"], v["sha256"], v["snapshot_id"]) == (rel, h, snapshot)]
    require(len(match) == 1)
    v = match[0]
    stamps = {item["relative"]: item for item in native["items"]}
    require(len(stamps) == len(native["items"]) and stamps[rel]["kind"] == "manifest"
            and stamps[rel]["bytes"] == v["signature"][3])
    expected = {rel: (h, stamps[rel]["bytes"])}
    inv = []
    for ref in v["refs"]:
        key = sha(ref["sha256"])
        n, name = ref["bytes"], ref["relative"]
        require(name not in expected and name in native["old_refs"])
        if name == f"objects/inventories/{key[:2]}/{key}.jsonl.gz":
            inv.append(key)
        else:
            require(name in (f"objects/packs/{key[:2]}/{key}.zip", f"objects/blobs/{key[:2]}/{key}.blob"))
        expected[name] = (key, n)
    require(len(inv) == 1 and inv[0] == sha(selected.get("inventory_sha256", inv[0]))
            and 1 < len(expected) <= 128 and len({k for k,n in expected.values()}) == len(expected)
            and all(type(n) is int and n > 0 for _, n in expected.values()))
    return h, snapshot, expected, journal_sha


def collect(cold, base, drive, listing, public, old, *, control=ANCHOR):
    pinned, digest = read(control, 16384)
    require(digest == ANCHOR_SHA and set(pinned["items"]) == DATASETS and DATASETS <= public)
    approved, objects, report = {}, {}, {}
    for ds in sorted(DATASETS):
        row = report[ds] = {"state": "waiting_evidence", "remote_readback": False}
        try:
            h, snapshot, expected, journal_sha = original(pinned["items"], ds, cold)
            row.update(expected=len(expected), manifest_sha256=h)
            plan, plan_sha = read(base / "plans" / (h + ".json"))
            require(plan["contract"] == daily.direct.CONTRACT and plan["dataset"] == ds
                    and plan["snapshot_id"] == snapshot and plan["manifest_sha256"] == h
                    and len(plan["members"]) == len(expected)
                    and {x["relative"]: (x["sha256"], x["bytes"]) for x in plan["members"]} == expected)
            sizes = {k: n for k,n in expected.values()}
            record, verified, carriers = daily.version(base, drive, listing, h, plan, sizes)
            require(verified == sizes and (h not in old["versions"] or old["versions"][h] == record)
                    and h not in old["heads"].values())
            approved[h] = record
            objects.update(verified)
            row.update(state="archive_verified", members=len(verified), archive_index_sha256=record["index_sha256"],
                       original_journal_sha256=journal_sha, original_plan_sha256=plan_sha,
                       remote_identity_checks=len(carriers)+1)
        except (OSError, SnapshotError, KeyError, TypeError, AttributeError, ValueError, OverflowError):
            continue
    return approved, objects, report


def receipt(state, report, fresh):
    payload = dict(contract=CONTRACT, observed_at_utc=spool_time(), rows=report,
                   archives_verified=sum(v["state"] == "archive_verified" for v in report.values()),
                   expected=len(DATASETS), heads_changed_by_this_scope=False, raw_d_gaps_changed=False,
                   restore_performed=False, retirement_authority=False)
    require(all(v["manifest_sha256"] in fresh["versions"]
                and v["manifest_sha256"] not in fresh["heads"].values()
                for v in report.values() if v["state"] == "archive_verified"))
    daily.write_private(state / "retired-reference-evidence.json", payload)
    return payload


def spool_time():
    from datetime import UTC, datetime
    return datetime.now(UTC).isoformat()


def checked_public(state, *, now=None, control=ANCHOR):
    """Retired archive evidence for monitors; no provider IO, leases or mutations."""
    import os
    import stat
    from datetime import UTC, datetime

    now = datetime.now(UTC) if now is None else now
    state = Path(state)
    receipt_path = state / "retired-reference-evidence.json"
    current_path = state / "current.json"

    def signature(path):
        st = path.lstat()
        require(stat.S_ISREG(st.st_mode) and st.st_uid == 0 and st.st_nlink == 1
                and not st.st_mode & 0o077 and path.resolve(strict=True) == path)
        return st.st_dev, st.st_ino, st.st_ctime_ns, st.st_mtime_ns, st.st_size

    before = signature(receipt_path), signature(current_path)
    observed, _ = read(receipt_path, 16384)
    native, _ = read(current_path, 16*1024**2)
    proof, digest = read(control, 16384)
    canonical = native.pop("sha256")
    stamp = datetime.fromisoformat(observed["observed_at_utc"])
    require(stamp.tzinfo is not None and -10 <= (now - stamp).total_seconds() <= 7*3600
            and observed["contract"] == CONTRACT and observed["expected"] == len(DATASETS)
            and set(observed["rows"]) == DATASETS and set(proof["items"]) == DATASETS
            and observed["heads_changed_by_this_scope"] is False and observed["raw_d_gaps_changed"] is False
            and observed["restore_performed"] is False and observed["retirement_authority"] is False
            and digest == ANCHOR_SHA and native["contract"] == daily.CONTRACT
            and native["destination_sha256"] == daily.ROOT_SHA256 and spool.identity(native) == canonical)
    answer = {}
    for ds in sorted(DATASETS):
        row = observed["rows"][ds]
        require(row["remote_readback"] is False)
        h = proof["items"][ds]["prior"]
        version = native["versions"].get(h, {})
        admitted = (row["state"] == "archive_verified" and type(row.get("members")) is int
                    and 1 < row["members"] <= 128 and row["members"] == row.get("expected")
                    and row.get("manifest_sha256") == h and h not in native["heads"].values()
                    and version.get("dataset") == ds and HEX.fullmatch(str(row.get("archive_index_sha256"))) is not None
                    and row.get("archive_index_sha256") == version.get("index_sha256"))
        answer[ds] = "archive_verified" if admitted else "waiting_evidence"
    require(before == (signature(receipt_path), signature(current_path)))
    return dict(observed_at_utc=stamp.astimezone(UTC).isoformat(), rows=answer,
                archives_verified=sum(s == "archive_verified" for s in answer.values()),
                restore_performed=False, raw_d_gaps_changed=False)
