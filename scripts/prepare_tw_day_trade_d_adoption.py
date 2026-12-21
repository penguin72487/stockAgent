"""Prepare a compact C candidate from a separately verified D rollback image.

Call only inside the existing paper settlement's engine/curve leases. This
module has no broker access, service restart or live directory exchange.
"""
from __future__ import annotations

from datetime import date
import hashlib
import json
import os
from pathlib import Path

from scripts import audit_tw_day_trade_fixed_restore as fixed
from scripts import verify_tw_day_trade_d_restore as independent
from stockagent.data_sync.packed_member_stream import read_stable_bytes
from stockagent.live import paper_journal, paper_recovery
from stockagent.live.paper_mode_snapshot import MANIFEST_KEY, MAX_SNAPSHOT_BYTES
from stockagent.live.paper_signal_tiering import _mount_id
from stockagent.private_json import loads as private_json_loads


READINESS_FIELDS = frozenset({"current_eligibility_coverage"})


def atomic_candidate_path(live: Path, target: Path, *, repo_root: Path) -> Path:
    """Use the same operation inode via the ledger mount for link and renameat2.

    A bind mount can have the same st_dev yet fail both syscalls with EXDEV.
    Receipts and the operator-facing name remain in artifacts/operations.
    Never redirect to a different working tree or use copy/delete as a swap.
    """
    live = paper_recovery._private_root(live)
    parent = paper_recovery._private_root(target.parent)
    mount = _mount_id(live)
    if _mount_id(live.parent) != mount or target.is_symlink() or target.name in {"", ".", ".."}:
        raise ValueError("invalid live or candidate mount boundary")
    physical = target
    if _mount_id(parent) != mount:
        logical_root = paper_recovery._private_root(repo_root / "artifacts/operations")
        backing = paper_recovery._private_root(repo_root / "service_data/operations")
        if not parent.is_relative_to(logical_root) or not logical_root.samefile(backing):
            raise ValueError("no verified same-mount operations directory")
        alias = paper_recovery._private_root(backing / parent.relative_to(logical_root))
        if not alias.samefile(parent) or _mount_id(alias) != mount:
            raise ValueError("private candidate parent differs across mounts")
        physical = alias / target.name
    if target.exists() or physical.exists() or physical.is_symlink():
        if (not target.is_dir() or not physical.is_dir() or not target.samefile(physical)
                or physical.resolve(strict=True) != physical or _mount_id(physical) != mount
                or _mount_id(target) != _mount_id(parent)):
            raise ValueError("private candidate is redirected or cannot exchange")
    return physical

# Independent of formal journal and broker ledgers. These producers write to
# the same directory and can legitimately advance while the D restore runs.
OBSERVATION_FILES = frozenset({"preopen_readiness.json", "opening_audits/daily.jsonl"})
DAILY_AUDIT_FILES = frozenset({"coverage_summary.json", "latest.json", "scope.json"})


def _audit_day(parts):
    if len(parts) != 2 or parts[0] != "opening_audits":
        return False
    try:
        return date.fromisoformat(parts[1]).isoformat() == parts[1]
    except ValueError:
        return False


def _observation_file(name):
    parts = Path(name).parts
    return name in OBSERVATION_FILES or (_audit_day(parts[:-1]) and parts[-1] in DAILY_AUDIT_FILES)


def _current_file_digest(live, name, facts):
    path = live / name
    if list(paper_recovery._source_stat(path.lstat())) != facts["generation"]:
        raise OSError(f"paper member changed before private capture: {name}")
    digest = paper_recovery._hash(path)
    if list(paper_recovery._source_stat(path.lstat())) != facts["generation"]:
        raise OSError(f"paper member changed during private capture: {name}")
    return digest


def _mode_evidence(state):
    return {key: {k: v for k, v in mode.items() if k not in READINESS_FIELDS}
            for key, mode in state["modes"].items()}


def live_member_manifest(live, archive, captured, bound, *, progress):
    """Distinguish current ACK documents from the exact retained financial input."""
    fence, documents, _ = bound
    if fence["journals"] != captured["fence"]["journals"]:
        raise ValueError("formal journal generation no longer matches the verified D image")
    origin = captured["source_pointers"]
    heads = {str(paper_journal._head_path(live / name).relative_to(live)): name for name in origin}
    if any(paper_journal._pointer(live / name) != expected for name, expected in origin.items()):
        raise ValueError("a bound paper journal head changed")
    observed = paper_recovery.inventory(live)
    live_files, d_files = observed["files"].keys(), archive["files"].keys()
    live_dirs, d_dirs = observed["directories"].keys(), archive["directories"].keys()
    if (d_files - live_files or d_dirs - live_dirs
            or any(not _observation_file(name) for name in live_files - d_files)
            or any(not (_audit_day(Path(name).parts) or name == "opening_audits")
                   for name in live_dirs - d_dirs)):
        raise ValueError("the current file membership differs from the independent D image")
    files = {}
    for key, facts in observed["files"].items():
        if key in fixed.FIXED:
            entry, _, raw = documents[key]
            if tuple(facts["generation"]) != entry.source_stat:
                raise ValueError("current paper projection moved before private capture")
            digest = hashlib.sha256(raw).hexdigest()
        elif key in heads or _observation_file(key):
            digest = _current_file_digest(live, key, facts)
        elif key == paper_recovery.SIGNALS:
            stored = archive["files"][key]
            if (facts["size"] != stored["size"] or stored["stored_offset"] != facts["size"]
                    or stored["sha256"] != captured["signal_logical_sha256"]):
                raise ValueError("D lacks the exact independently decoded logical signal")
            digest = stored["sha256"]
        else:
            stored = archive["files"][key]
            if (facts["size"], facts["mode"]) != (stored["size"], stored["mode"]):
                raise ValueError(f"retained member size/mode changed: {key}")
            # The canonical clone verifies these member hashes on the copied
            # output or exact shared inode; matching stat data is not enough.
            digest = stored["sha256"]
        files[key] = {**facts, "sha256":digest}
    physical = {**observed, "files":{**observed["files"], paper_recovery.SIGNALS:{
        **observed["files"][paper_recovery.SIGNALS],
        "stored_offset":observed["files"][paper_recovery.SIGNALS]["size"]}}}
    physical["stored_bytes"] = sum(paper_recovery._storage_length(v) for v in physical["files"].values())
    growth = paper_recovery.recovery_growth_bounds(physical, allocation_unit=os.statvfs(live).f_frsize)["clone_bytes"]
    progress({"phase":"exact_live_clone_manifest", "members":len(files),
              "new_nonfinancial_observations":sorted(live_files - d_files),
              "maximum_temporary_clone_growth_bytes":growth})
    return {**observed,"files":files,"independent_archive_readback":True},growth


def load_independent_before_image(restore: Path):
    """Verify the existing isolated-engine and D/SQLite receipts, without cloning C."""
    proof = json.loads(read_stable_bytes(restore/"restored.json", maximum=2<<20))
    sqlite = proof["broker_sqlite"]
    if (proof.get("state") != "independent_D_restore_verified_temporary_tree_released"
            or proof.get("original_modified") is not False or proof.get("broker_orders") != 0
            or proof["runtime"].get("complete_mode_values_verified") is not True
            or sqlite.get("integrity_verified") is not True or sqlite.get("nonempty_tables") != []):
        raise ValueError("no complete independent D recovery of the selected paper book")
    if sqlite.get("same_paper_commit_capture_verified") is not True:
        raise ValueError("D rollback must prove SQLite was captured with the paper commit")
    _, archive, captured = independent._from_d(proof["ref"])
    if not captured["fence"].get("broker_sqlite"):
        raise ValueError("the pinned D archive has no paired SQLite capture")
    body = read_stable_bytes(restore/"isolated-engine.state.json", maximum=MAX_SNAPSHOT_BYTES)
    exported = proof["runtime"]["state_export"]
    if hashlib.sha256(body).hexdigest() != exported["sha256"]:
        raise ValueError("D native readback snapshot changed")
    state = private_json_loads(body)
    if (exported["representation"] != "standalone_complete_inline_json" or not isinstance(state, dict)
            or MANIFEST_KEY in state or not isinstance(state.get("modes"), dict)
            or state.get("simulation_only") is not True or state.get("production_order_possible") is not False):
        raise ValueError("D runtime must export a standalone paper-only state")
    return proof, archive, captured, state


def prepare(live: Path, current_state, batch_id: str, *, restore: Path, target: Path, progress):
    """Callback for apply_plans; the caller independently proves and retains D."""
    proof, archive, captured, restored_state = load_independent_before_image(restore)
    physical = atomic_candidate_path(live, target, repo_root=Path(__file__).resolve().parents[1])
    if _mode_evidence(restored_state) != _mode_evidence(current_state):
        raise ValueError("formal mode values have new economic or order data")
    bound = fixed.capture(live)
    if json.loads(bound[1]["state.json"][2]) != current_state:
        raise ValueError("live checkpoint moved during C candidate admission")
    manifest,growth = live_member_manifest(live, archive, captured, bound, progress=progress)
    # The earlier user-authorized temporary exception applies to this
    # isolated build only. A separate mandatory permanent-space test precedes
    # the last apply_plans exchange. Never retain over-floor scratch on failure.
    with fixed.c_capacity(target.parent,growth,key=f"compact-D-adoption:{batch_id}"):
        clone = paper_recovery.clone_candidate(live, physical, manifest,
            verified_detached_signal=captured["source_pointers"][paper_recovery.SIGNALS],progress=progress)
        if not physical.samefile(target):
            raise ValueError("compact candidate mount binding changed")
        rebind = paper_recovery.rebind_fixed_restore(target, archive, captured["source_pointers"])
        broker = independent._sqlite_readback(target, archive)
        # The clone compared these SQLite bytes against the pinned archive.
        # Re-attach the verified capture binding after opening the actual DB.
        broker["same_paper_commit_capture_verified"] = broker["present"]
        if broker != proof["broker_sqlite"]:
            raise ValueError("compact candidate's broker simulation ledger differs from D")
        paper_recovery.validate_shared_observations(live,target,clone)
    return {"contract":"D_fixed_paper_restore_for_atomic_close_v1", "candidate":str(target),
            "independent_archive_readback":True,"D_ref":proof["ref"],"manifest":archive,
            "original_current_durable_revision":bound[0]["state_revision"],
            "journal_rebind":rebind,"compact_live_clone":clone}
