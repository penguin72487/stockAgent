#!/usr/bin/env python3
"""Publish a sanitized systemd snapshot for the hardened public dashboard."""

from __future__ import annotations

import argparse
from datetime import UTC, datetime
import fcntl
import hashlib
import json
import os
import sqlite3
import stat
from pathlib import Path
import sys
import time
import uuid


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

_SHARED_IMPORT_STARTED = time.perf_counter()

from stockagent import private_json  # noqa: E402
from stockagent.live.data_monitor_dashboard import (  # noqa: E402
    _refresh_service_states,
    build_data_monitor_feature_inventory,
    build_data_monitor_public_status,
    feature_source_metadata_sha256,
    project_data_monitor_summary,
)
from stockagent.live.dashboard_updates import metadata_signature  # noqa: E402
from stockagent.live.data_monitor_inventory import (  # noqa: E402
    InventorySnapshot,
    SourceRevisionChanged,
    build_feature_inventory,
    build_record_inventory,
    require_coherent_feature_source,
)
from stockagent.live.data_monitor_feature_shards import FeatureProjectionUnavailable  # noqa: E402
from stockagent.live.data_monitor_feature_receipt import (  # noqa: E402
    FEATURE_SOURCE_PAGES_MAX_BYTES,
    feature_observation_binding as _feature_observation_binding,
    feature_preview_checksum as _feature_preview_checksum,
    feature_revision_binding as _feature_revision_binding,
    feature_reuse_checksum as _feature_reuse_checksum,
    feature_reuse_receipt_path as _feature_reuse_receipt_path,
    feature_source_pages_path as _feature_source_pages_path,
    feature_source_signature as _feature_source_signature,
)
from stockagent.live.data_monitor_feature_pages import (  # noqa: E402
    feature_page_projections,
    valid_feature_page_preview,
    valid_feature_source_pages,
)
from stockagent.live.shioaji_api_dashboard import build_shioaji_public_status  # noqa: E402
from stockagent.live.tick_inventory import build_tick_inventory  # noqa: E402
from stockagent.live.bar_inventory import build_bar_inventory  # noqa: E402

_SHARED_IMPORT_OBSERVATION = {
    "schema_version": 1,
    "wall_ms": round((time.perf_counter() - _SHARED_IMPORT_STARTED) * 1_000, 3),
    "scope": "shared_module_imports_only_excludes_interpreter_and_stdlib_startup",
    "worker_modules_loaded_at_import_completion": {
        name: name in sys.modules for name in (
            "scripts.download_finlab_history",
            "downloader.download_finmind_complement",
            "downloader.download_finmind_sponsor",
        )
    },
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("artifacts/live/data_monitor/refresh_services.json"),
    )
    parser.add_argument(
        "--public-status-output",
        type=Path,
        default=Path("artifacts/live/data_monitor/public_status.json"),
    )
    parser.add_argument(
        "--feature-inventory-output",
        type=Path,
        default=Path("artifacts/live/data_monitor/feature_inventory.json"),
    )
    parser.add_argument("--tick-audit-seconds", type=float, default=2.,
                        help="Bound cold Tick metadata audit per snapshot (0 < seconds <= 30).")
    parser.add_argument("--tick-audit-only", action="store_true",
                        help="Advance only the shared Tick metadata cache; the normal snapshot owner publishes it.")
    parser.add_argument("--bar-audit-seconds", type=float, default=2.,
                        help="Bound incremental observation-date projection work (0 < seconds <= 30).")
    parser.add_argument("--bar-audit-only", action="store_true",
                        help="Advance only minute/day metadata; normal snapshot publication remains the owner.")
    return parser.parse_args()


def _atomic_json(
    path: Path, payload: dict[str, object], *, compact: bool = False,
    strict_json: bool = False, sort_keys: bool = True,
    max_bytes: int | None = None, private_compact: bool = False,
) -> None:
    if private_compact and (not compact or strict_json or not sort_keys or max_bytes is not None):
        raise ValueError("private compact encoding requires the legacy compact cache contract")
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + f".tmp.{uuid.uuid4().hex}")
    try:
        if private_compact:
            temporary.write_bytes(private_json.compact_sorted_bytes(payload) + b"\n")
        else:
            encoded = (
                json.dumps(
                    payload, ensure_ascii=False, indent=None if compact else 2,
                    separators=(",", ":") if compact else None,
                    sort_keys=sort_keys, allow_nan=not strict_json,
                ) + "\n"
            )
            if max_bytes is not None and len(encoded.encode("utf-8")) > max_bytes:
                raise ValueError("atomic JSON exceeds bounded projection size")
            temporary.write_text(encoded, encoding="utf-8")
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


# This producer owns a small private projection. Never forward free text,
# filenames, links, service commands, errors or unrecognised producer fields.
_WORK_FILE = Path("artifacts/operations/architecture-migration-20261212/one-cut/migration-progress.json")
_JOB_IDS = frozenset("routed cold frame reclaim finmind inventory reader partition drive tw "
                     "finmind_reclaim e_reclaim cutover adopt migration export_dedup regenerated pack_review head_review".split())
_WAIT_REASONS = frozenset("capacity reader source worker authorization verification schedule idle "
                          "changed publication dependency transfer evidence private".split())
_JOB_STATES = frozenset("running verifying waiting blocked completed".split())
_JOB_UNITS = frozenset("tables batches files bytes rows objects datasets".split())
_HANDOFF_UNITS = {"cutover": "files", "reclaim": "files", "e_reclaim": "bytes", "export_dedup": "files",
                  "finmind_reclaim": "files", "regenerated": "files", "pack_review": "objects", "head_review": "objects"}
_HANDOFF_STATES = {
    "running": {"running", "verifying"},
    "armed": {"waiting"},
    "blocked": {"blocked"},
    "manual": {"waiting", "blocked"},
}
_HANDOFF_REASONS = frozenset("locks owner backup pins implementation identity approval scan".split())
_REVIEW_JOBS = frozenset(("pack_review", "head_review"))
_REVIEW_REASONS = frozenset(("replace", "newpack", "delta", "adopted"))
_REVIEW_FIELDS = ("candidate_objects", "candidate_bytes", "released_objects", "released_bytes",
                  "verified_objects", "verify_total")


_SCHEDULES_ON_OVERVIEW = frozenset("shioaji_storage cold_metadata_observation lakehouse "
    "public_cold_publish source_local_repack_queue workspace_source_handoff v3_reader_activation "
    "storage_pressure source_repack_retirement packed_transport".split())


_AUTOMATION_ROOT = Path("/var/lib/stockagent")
_TICK_DATASET = "local-tw-index-derivatives-ticks"


def _automation_read(path: Path, limit: int, *, raw=False):
    """Bounded local receipt read. Only derived, allowlisted fields leave this module."""
    if path.resolve(strict=True) != path:
        raise ValueError("redirected receipt")
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        st = os.fstat(stream.fileno())
        if (not stat.S_ISREG(st.st_mode) or st.st_size > limit or st.st_uid != os.geteuid()
                or st.st_mode & 0o022):
            raise ValueError("untrusted receipt")
        body = stream.read(limit + 1)
        if (len(body) != st.st_size or metadata_signature(os.fstat(stream.fileno())) != metadata_signature(st)
                or metadata_signature(path.lstat()) != metadata_signature(st)):
            raise ValueError("unstable receipt")
    if raw:
        return body

    def unique(entries):
        result = dict(entries)
        if len(result) != len(entries):
            raise ValueError("duplicate fields")
        return result
    return json.loads(body, object_pairs_hook=unique)


def _automation_count(value):
    if type(value) is not int or not 0 <= value < 2**53:
        raise ValueError("invalid count")
    return value


def _automation_time(value, now):
    stamp = (datetime.fromtimestamp(value, UTC) if type(value) in (int, float)
             else datetime.fromisoformat(value))
    if stamp.tzinfo is None or (stamp - now).total_seconds() > 10:
        raise ValueError("invalid receipt clock")
    return stamp.astimezone(UTC)


def _automation_ticks(base, service, now):
    """Never join an old worker's progress to a new attempt or infer a committed head."""
    import re

    root = base / "lakehouse-control/dataset-versions"
    head = root / "current.json"
    selected = metadata_signature(head.lstat())
    current = _automation_read(head, 16384)
    operation = Path(current["operation_directory"])
    if (operation.parent != root / "operations" or not re.fullmatch("[a-f0-9]{16}-[a-f0-9]{32}", operation.name)
            or current["contract"] != "all_catalog_incremental_migration_v1"
            or not re.fullmatch("[a-f0-9]{64}", current["plan_sha256"])
            or operation.name[:16] != current["plan_sha256"][:16]):
        raise ValueError("unknown catalog")
    progress = operation / "progress.json"
    owner_stamp = metadata_signature(progress.lstat())
    # This per-operation catalog includes the full history of attempts on all 68 sources.
    # Bound only this verified path, never relax the caps on heartbeat or public receipts.
    catalog = _automation_read(progress, 16 * 1024**2)
    if catalog["contract"] != current["contract"] or catalog["plan_sha256"] != current["plan_sha256"]:
        raise ValueError("catalog changed")
    row = catalog["datasets"][_TICK_DATASET]
    attempt = _automation_count(row["attempts"])
    if row["state"] in {"verified", "migration_committed", "completed"}:
        return None
    if row["state"] != "processing":
        state = {"waiting_retry": "retry", "waiting_source_owner": "owner", "pending": "queued",
                 "recovery": "readback", "recovery_deferred_user_migration": "readback",
                 "migration_committed_scratch_retirement_pending": "scratch",
                 "verified_scratch_retirement_pending": "scratch"}.get(row["state"])
        if not state:
            raise ValueError("unknown catalog state")
        result = dict(attempt=attempt, state=state, owner=service.get("ActiveState") == "active")
        if state == "retry" and type(row.get("retry_at_unix")) in (float, int):
            due = datetime.fromtimestamp(row["retry_at_unix"], UTC)
            if due > now:
                result["retry_after"] = due.isoformat()
        return result
    runtime = catalog["runtime_owner"]
    pid = _automation_count(runtime["pid"])
    if (service.get("ActiveState") != "active" or service.get("SubState") != "running"
            or str(pid) != service.get("MainPID") or not pid or not attempt
            or runtime["active_dataset"] != _TICK_DATASET
            or not runtime["activity_id"] or runtime["activity_id"] != row["owner_activity_id"]
            or not row["attempt_id"] or row["attempt_id"] != runtime["active_attempt_id"]):
        raise ValueError("inactive source")
    receipt = _automation_read(operation / "publication" / (_TICK_DATASET + ".json"), 32768)
    process = (Path("/proc") / str(pid) / "stat").read_bytes().rsplit(b") ", 1)[-1].split()
    if (len(process) < 20 or process[0] in (b"X", b"Z") or _automation_count(runtime["start_ticks"]) != int(process[19])
            or receipt["dataset"] != _TICK_DATASET or receipt["attempt_id"] != row["attempt_id"]
            or receipt["acceptance"] is not False):
        raise ValueError("mismatched publication")
    if selected != metadata_signature(head.lstat()) or owner_stamp != metadata_signature(progress.lstat()):
        raise ValueError("changed storage owner")
    observed = _automation_time(receipt["observed_at_utc"], now)
    if observed < _automation_time(runtime["started_at_utc"], now):
        raise ValueError("publication predates owner")
    stage = receipt["stage"]
    result = dict(attempt=attempt, observed=observed.isoformat(), state="running", phase="processing")
    if stage == "routing_and_hashing":
        count, total = map(_automation_count, (receipt["files_completed"], receipt["files_total"]))
        if not 0 <= count <= total or total == 0:
            raise ValueError("inconsistent file counters")
        result.update(phase="routing", current=count, total=total, unit="files")
    elif stage in {"packing_changed_small_files", "packing_changed_loose_files"}:
        result["phase"] = "packing"
        work = receipt.get("small_pack_work") if stage == "packing_changed_small_files" else None
        if work:
            count, total = map(_automation_count, (work["completed_items"], work["total_items"]))
            if not 0 <= count <= total or total == 0:
                raise ValueError("inconsistent pack counters")
            result.update(current=count, total=total, unit="items")
    elif stage in {"waiting_D_source_capacity", "waiting_D_publication_turn"}:
        result.update(state="capacity" if stage == "waiting_D_source_capacity" else "turn")
    elif stage == "installing_sealed_source_batch":
        result.update(phase="install")
    elif stage in {"verifying_source_stability", "verifying_observation_cohort_stability",
                   "verifying_complete_file_storage", "source_fences_verified"}:
        result["phase"] = "verifying"
    elif stage in {"committing_complete_inventory", "counting_inventory_object_references"}:
        result["phase"] = "inventory"
    if (result["phase"] in {"verifying", "inventory", "packing"} and "current" not in result
            and receipt.get("phase_total_items") and receipt.get("phase_completed_items") is not None):
        count, total = map(_automation_count, (receipt["phase_completed_items"], receipt["phase_total_items"]))
        if count > total:
            raise ValueError("inconsistent phase counters")
        result.update(current=count, total=total, unit="items")
    return result


def _automation_git(base, now):
    import re

    root = base / "daily-git"
    receipt = _automation_read(root / "latest.json", 512 * 1024)
    if (receipt["contract"] != "stockagent_daily_git_v2" or receipt["branch"] != "refs/heads/twRule"
            or receipt["apply"] is not True or receipt["organize"] is not True):
        raise ValueError("unexpected daily Git receipt")
    observed = _automation_time(receipt["finished_at"], now)
    state = receipt["state"]
    if state not in {"pushed", "up_to_date", "deferred", "failed", "review_pending"}:
        raise ValueError("unknown outcome")
    result = dict(observed=observed.isoformat(), status=state)
    if state == "deferred" and receipt.get("reason") == "candidate_tests_failed":
        result["status"] = "tests_failed"
        check = receipt.get("checks", {}).get("pytest", {})
        log = Path(check.get("log", ""))
        if (check.get("exit_code") == 2 and log.name == "pytest.log" and log.parent.parent == root
                and re.fullmatch("checks-[a-zA-Z0-9_-]{1,64}", log.parent.name)):
            # Never forward raw log lines, paths, branch names or ref IDs.
            try:
                text = _automation_read(log, 128 * 1024, raw=True)
            except (OSError, ValueError):
                return result
            match = re.search(rb"Interrupted: (\d{1,5}) errors? during collection", text)
            if match and b"ModuleNotFoundError: No module named 'tools'" in text:
                result.update(status="missing_tools", errors=int(match[1]))
    return result


def _automation_drive(base, now):
    receipt = _automation_read(base / "drive-migration/daily-index/status.json", 65536)
    if receipt["contract"] != "stockagent.drive_daily_index.v1.status":
        raise ValueError("unexpected index")
    observed = _automation_time(receipt["observed_at_epoch"], now)
    pending = _automation_count(receipt["pending"]) + _automation_count(receipt["pending_history"])
    failures = _automation_count(receipt["evidence_failures"])
    status = ("attention" if failures else "pending" if pending else
              "caught_up" if receipt["stage"] == "caught_up" else "unknown")
    result = dict(observed=observed.isoformat(), status=status, pending=pending)
    if type(receipt.get("next_check_at_epoch")) in (int, float):
        due = datetime.fromtimestamp(receipt["next_check_at_epoch"], UTC)
        if 0 < (due - observed).total_seconds() <= 86400:
            result["check_due"] = due.isoformat()
    return result


_COLD_RECEIPT = (REPO_ROOT / "artifacts/operations/architecture-migration-20261212/one-cut"
                 / "single-cold-0134/progress/status.json")
_COLD_UNIT = "stockagent-cold-delta-0134.service"


def _automation_cold(path, unit, now):
    """This single campaign verifies versions only. It never claims space released."""
    import re

    active = unit.get("ActiveState") in {"active", "activating"} and unit.get("SubState") in {"running", "start"}
    try:
        receipt = _automation_read(path, 8192)
    except FileNotFoundError:
        return {"unavailable": True} if active else None
    observed = _automation_time(receipt["observed_at"], now)
    counters = {key: _automation_count(receipt[key])
                for key in ("groups_done", "groups_total", "done", "total", "reused", "read_bytes", "verified_rows")}
    state = receipt["state"]
    if (state not in {"running", "complete", "blocked"} or _automation_count(receipt["released_bytes"])
            or not 0 < counters["total"] or not 0 < counters["groups_total"]
            or counters["done"] > counters["total"] or counters["groups_done"] > counters["groups_total"]):
        raise ValueError("invalid verification receipt")
    if state == "complete":
        if counters["done"] != counters["total"] or counters["groups_done"] != counters["groups_total"]:
            raise ValueError("incomplete verification receipt")
        return None
    result = dict(counters, observed=observed.isoformat(), state=state)
    if state == "running" and not active:
        result["state"] = "unconfirmed"
    elif state == "running" and receipt.get("eta_seconds") is not None:
        result["eta_seconds"] = _automation_count(receipt["eta_seconds"])
    if state == "blocked" and receipt.get("reason") in {
            "worker_failed", "invalid_progress", "stopped", "changed_input", "timed_out"}:
        result["reason"] = receipt["reason"]
    batch = receipt.get("current_batch")
    if isinstance(batch, str) and re.fullmatch(r"(?:binance|okx)-[0-9]{1,3}", batch):
        result["batch"] = batch
    return result


def _automation_schedule(*, now, base=_AUTOMATION_ROOT, units=None, cold_path=None):
    """One batch on the existing refresh timer. Neither the HTTP server nor browser polls units."""
    from stockagent.live.data_monitor_dashboard import _systemd_property_sets, _systemd_time, _systemd_monotonic_time

    pairs = {"git": "stockagent-daily-git", "drive": "stockagent-drive-daily-index",
             "observer": "stockagent-migration-progress"}
    storage = "stockagent-storage-lifecycle.service"
    if units is None:
        names = [name + suffix for name in pairs.values() for suffix in (".service", ".timer")]
        units = _systemd_property_sets(tuple(names + [storage, _COLD_UNIT, pairs["drive"] + ".path"]),
            ("LoadState", "ActiveState", "SubState", "MainPID", "Triggers",
             "NextElapseUSecRealtime", "NextElapseUSecMonotonic"), timeout=1.0)
    result = {"version": 1, "observed": now.isoformat()}
    for key, name in pairs.items():
        service = name + ".service"
        owner = units.get(service, {})
        timer = units.get(name + ".timer", {})
        job = {"active": owner.get("ActiveState") in {"active", "activating", "reloading"}}
        for suffix in (("timer", "path") if key == "drive" else ("timer",)):
            unit = units.get(name + "." + suffix)
            if unit and "ActiveState" in unit and "LoadState" in owner:
                job[suffix] = (unit.get("LoadState") == owner["LoadState"] == "loaded"
                               and unit["ActiveState"] == "active" and service in unit.get("Triggers", "").split())
        if job.get("timer"):
            next_times = (_systemd_time(timer.get("NextElapseUSecRealtime")),
                          _systemd_monotonic_time(timer.get("NextElapseUSecMonotonic")))
            future = [stamp for stamp in next_times if stamp and 0 < (stamp - now).total_seconds() < 86400 * 2]
            if future:
                job["next"] = min(future).isoformat()
        result[key] = job
    if cold_path is None and base == _AUTOMATION_ROOT:
        cold_path = _COLD_RECEIPT
    if cold_path is not None:
        try:
            cold = _automation_cold(cold_path, units.get(_COLD_UNIT, {}), now)
            if cold:
                result["cold_verify"] = cold
        except (OSError, ValueError, TypeError, KeyError, ArithmeticError, RecursionError, AttributeError):
            result["cold_verify"] = {"unavailable": True}
    for key, read in (("git", _automation_git), ("drive", _automation_drive),
                      ("taifex", lambda directory, stamp: _automation_ticks(directory, units.get(storage, {}), stamp))):
        try:
            facts = read(base, now)
            if facts is not None:
                result.setdefault(key, {}).update(facts)
        except (OSError, ValueError, TypeError, KeyError, ArithmeticError, RecursionError, AttributeError):
            result.setdefault(key, {})["unavailable"] = True
    return result


_D_ALLOCATION_RECEIPT = Path("/root/.local/share/stockagent/architecture-migration-20261212/"
                             "d-inventory-1024/summary.json")
_D_ALLOCATION_ROLES = frozenset("primary training protected backup other_current history staging unclassified".split())


def _d_allocation(path: Path, *, now: datetime, total_bytes: int | None = None):
    """Exclusive NTFS allocation by role. Never estimate it from logical reference lengths."""
    try:
        before = path.lstat()
        if before.st_nlink != 1 or stat.S_IMODE(before.st_mode) not in (0o400, 0o600):
            raise ValueError("unexpected inventory mode")
        data = _automation_read(path, 16 * 1024)
        if (metadata_signature(before) != metadata_signature(path.lstat())
                or data["contract"] != "stockagent.d.inventory.1024.v1" or data["hardlinks_once"] is not True
                or type(data["complete"]) is not bool or data["scope"] not in {"packed", "project"}
                or type(data["observed_at_epoch"]) not in (int, float) or data["observed_at_epoch"] <= 0):
            raise ValueError("unexpected inventory receipt")
        stamp = _automation_time(data["observed_at_epoch"], now)
        total = _automation_count(data["allocated_bytes"])
        roles = data["categories"]
        if not isinstance(roles, dict) or not roles or not roles.keys() <= _D_ALLOCATION_ROLES:
            raise ValueError("unexpected allocation classes")
        counts = {name: _automation_count(value) for name, value in roles.items()}
        if sum(counts.values()) != total or (total_bytes is not None and total > _automation_count(total_bytes)):
            raise ValueError("unbalanced inventory")
        return dict(observed_at_utc=stamp.isoformat(), scope=data["scope"], complete=data["complete"],
                    allocated_bytes=total, categories=counts, stale=(now - stamp).total_seconds() > 12 * 3600)
    except (ValueError, TypeError, KeyError, OSError, RecursionError, OverflowError):
        # An incomplete or untrusted observation cannot hide capacity, schedules or other nodes.
        return None


def _storage_preview(repo_root: Path, *, now: datetime) -> dict[str, object]:
    """Use the fleet observer's existing clocks and sanitizers, without its tree or job history."""
    from stockagent.data_sync import storage_monitor as monitor
    from stockagent.service_layout import service_path

    def load(name):
        path = service_path("data_monitor/" + name + ".json", root=repo_root)
        try:
            info = path.lstat()
            if (not stat.S_ISREG(info.st_mode) or info.st_size > monitor.MAX_SNAPSHOT_BYTES
                    or info.st_mode & 0o022 or info.st_uid != os.geteuid()):
                return {}
            return monitor.read_snapshot(path)
        except (OSError, ValueError, RecursionError):
            return {}

    def take(row, keys):
        return {k: row.get(k) for k in keys.split()} if isinstance(row, dict) else None

    snap = load("storage_status")
    if snap.get("contract") != monitor.CONTRACT or not monitor.epoch(snap.get("generated_at_utc")):
        raise ValueError("missing storage observation")
    ops = snap.get("operations") or {}
    # Only evidence needed by the existing disclosure badge enters the task sanitizer.
    tasks = [row for row in ops.get("tasks", []) if isinstance(row, dict)
             and row.get("kind") == "packed_archive_total"]
    schedules = [row for row in ops.get("schedules", []) if isinstance(row, dict)
                 and row.get("id") in _SCHEDULES_ON_OVERVIEW]
    slim = dict(contract=monitor.CONTRACT, generated_at_utc=snap["generated_at_utc"],
                volumes=[take(v, "id capacity contained_in") for v in snap.get("volumes", [])],
                operations={**take(ops, "contract observed_at_utc"), "tasks": tasks, "schedules": schedules},
                d_backup_inventory=load("d_backup_inventory"), d_pack_layout=load("d_pack_layout"))
    projection = monitor.public_status(slim, now=now.timestamp())
    nodes = []
    for node in projection["nodes"]:
        volumes = []
        for volume in node["volumes"]:
            cap = take(volume["capacity"], "state complete observed_at_utc available_bytes used_bytes total_bytes")
            if cap["state"] not in {"measured", "partial", "unavailable", "unknown", "stale"}:
                cap["state"] = "unknown"
            volumes.append({**take(volume, "id label"), "capacity": cap})
        nodes.append({**take(node, "id label"), "volumes": volumes})
    public_ops = projection["operations"]
    current = {}
    for task in public_ops["tasks"]:
        key = (task.get("node_id"), task.get("subject") or task["id"])
        if key not in current or (task["observed_at_utc"] or "") >= (current[key]["observed_at_utc"] or ""):
            current[key] = task
    reclaimed = sum((row.get("metrics") or {}).get("archive_D_reclaimed_bytes") or 0 for row in current.values())
    disk_total = next((v["capacity"]["total_bytes"] for n in nodes if n["id"] == "penguin"
                       for v in n["volumes"] if v["id"] == "penguin-d"), None)
    return dict(version=1, generated_at_utc=projection["generated_at_utc"], nodes=nodes,
                d_allocation=_d_allocation(_D_ALLOCATION_RECEIPT, now=now, total_bytes=disk_total),
                operations={**take(public_ops, "state observed_at_utc"),
                            "reclaimed": monitor.nonnegative(reclaimed) if public_ops["observed_at_utc"] else None,
                            "schedules": [take(row, "id label registered mode timer_active stale owner_state "
                                               "owner_running next_check_at_utc") for row in public_ops["schedules"]]},
                d_backup_inventory=take(projection["d_backup_inventory"], "observed_at_utc stale total_files total_bytes"),
                d_pack_layout=take(projection["d_pack_layout"], "observed_at_utc stale dataset_count incomplete_datasets "
                                   "present_allocated_bytes_hardlinks_once"))


def _work_handoff(row, item, now):
    """Accept only a current owner's explicit signal. A monitor timer never implies a worker."""
    key = row["id"]
    if key == "e_reclaim" and row["unit"] == "bytes":
        split = [item.get(k) for k in ("protected_bytes", "reader_bytes", "reader_tables")]
        if (not row["stale"] and all(type(i) is int and 0 <= i < 2**53 for i in split)
                and row.get("total") is not None and row.get("released_bytes") is not None
                and split[0] + split[1] + row["released_bytes"] == row["total"]):
            row.update(protected_bytes=split[0], reader_bytes=split[1], reader_tables=split[2])
        done, total = item.get("backup_done"), item.get("backup_total")
        if type(done) is int and type(total) is int and 0 <= done <= total < 2**53 and total:
            row.update(backup_done=done, backup_total=total)
            state = item.get("backup_state")
            if isinstance(state, str) and state in {"running", "waiting", "blocked", "completed", "stale"}:
                if state == "completed" and done != total:
                    state = "stale"
                try:
                    stamp = _automation_time(item.get("backup_observed"), now)
                    row["backup_observed"] = stamp.isoformat()
                    backup_limit = 2100 if "reader_tables" in row and state == "completed" else 300
                    row["backup_state"] = state if (now - stamp).total_seconds() <= backup_limit else "stale"
                except (ValueError, TypeError, OverflowError, OSError):
                    row["backup_state"] = "stale"
    if key not in _HANDOFF_UNITS:
        return
    review = key in _REVIEW_JOBS
    if review and any(k in item for k in _REVIEW_FIELDS):
        # Coverage and physical release have different denominators. Never derive either
        # from the other, or merge counters from different receipt generations.
        counts = {k: item.get(k) for k in _REVIEW_FIELDS}
        if (row["unit"] != "objects" or any(type(v) is not int or not 0 <= v < 2**53 for v in counts.values())
                or counts["released_objects"] > counts["candidate_objects"]
                or counts["candidate_objects"] > row.get("total", -1)
                or counts["released_bytes"] > counts["candidate_bytes"]
                or counts["verified_objects"] > counts["verify_total"]
                or (not counts["released_objects"] and counts["released_bytes"])):
            if not row["stale"]:
                row.update(automation="unconfirmed", reason="evidence")
            return
        row.update(counts)
    if row["stale"]:
        return
    reason = item.get("reason")
    if isinstance(reason, str) and (reason in _HANDOFF_REASONS or (review and reason in _REVIEW_REASONS)):
        row["reason"] = reason
    if "automation" not in item or row["state"] == "completed":
        return
    mode = item["automation"]
    if (row["unit"] != _HANDOFF_UNITS[key] or not isinstance(mode, str)
            or row["state"] not in _HANDOFF_STATES.get(mode, ())
            or (mode != "running" and "reason" not in row)
            or (key == "e_reclaim" and (row.get("current") is None
                or row.get("current") != row.get("released_bytes")
                or row.get("total") is None or row.get("total") != row.get("bytes")))):
        row["automation"] = "unconfirmed"
        return
    row["automation"] = mode
    if key == "reclaim" and mode == "blocked" and isinstance(item.get("stopped"), str):
        try:
            stopped = _automation_time(item["stopped"], now)
            if stopped <= datetime.fromisoformat(row["observed"]):
                row["stopped"] = stopped.isoformat()
        except (ValueError, TypeError, OverflowError, OSError):
            pass
    if mode == "armed" and isinstance(item.get("next"), str):
        # Optional event time, never an ETA. Keep an invalid hint local to this job.
        try:
            trigger = datetime.fromisoformat(item["next"])
            if trigger.tzinfo is not None and trigger > now:
                row["next"] = trigger.astimezone(UTC).isoformat()
        except (ValueError, OverflowError):
            pass


def _current_work(repo_root: Path, *, now: datetime) -> dict[str, object]:
    """Attach only validated aggregate counts. An absent source must not block regular publishing."""
    def count(value: object) -> int:
        if type(value) is not int or not 0 <= value < (1 << 53):
            raise ValueError("invalid aggregate")
        return value

    def timestamp(value: str) -> datetime:
        when = datetime.fromisoformat(value)
        if when.tzinfo is None or (when - now).total_seconds() > 10:
            raise ValueError("invalid source clock")
        return when.astimezone(UTC)

    def unique(pairs: list[tuple]) -> dict:
        data = dict(pairs)
        if len(data) != len(pairs):
            raise ValueError("duplicate key")
        return data

    try:
        path = repo_root / _WORK_FILE
        if path.resolve(strict=True) != path:
            raise ValueError("unexpected location")
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        with os.fdopen(os.open(path, flags), "rb") as stream:
            before = os.fstat(stream.fileno())
            if (not stat.S_ISREG(before.st_mode) or before.st_size > 65536 or before.st_nlink != 1
                    or before.st_mode & 0o022 or before.st_uid != os.geteuid()):
                raise ValueError("untrusted projection")
            raw = stream.read(65537)
            if (len(raw) != before.st_size or metadata_signature(before) != metadata_signature(path.lstat())
                    or metadata_signature(before) != metadata_signature(os.fstat(stream.fileno()))):
                raise ValueError("changed projection")
        source = json.loads(raw, object_pairs_hook=unique)
        if count(source["version"]) != 1 or not isinstance(source["jobs"], list) or len(source["jobs"]) > 128:
            raise ValueError("unexpected work contract")
        observed = timestamp(source["observed"])
        latest = {}
        for item in source["jobs"]:
            key = item["id"]
            when = timestamp(item.get("observed", source["observed"]))
            if key not in _JOB_IDS or item["state"] not in _JOB_STATES or when > observed:
                raise ValueError("invalid job identity")
            if key not in latest or when >= latest[key][0]:
                latest[key] = (when, item)
        jobs = []
        for key, (when, item) in latest.items():
            state = item["state"]
            if state == "completed" and key not in _REVIEW_JOBS:
                continue
            if item["unit"] not in _JOB_UNITS:
                raise ValueError("invalid work units")
            row = dict(id=key, observed=when.isoformat(), state=state, unit=item["unit"],
                       stale=(now - when).total_seconds() > (2100 if key in ("pack_review", "head_review") else 300))
            fields = ("current", "total", "bytes")
            if key not in _REVIEW_JOBS:
                fields += ("released_bytes",)
            for field in fields:
                if item.get(field) is not None:
                    row[field] = count(item[field])
            if state == "completed" and (not row.get("total") or row.get("current") != row["total"] or row["unit"] != "objects"):
                continue
            if "total" in row and row.get("current", 0) > row["total"]:
                raise ValueError("invalid progress")
            if isinstance(item.get("reason"), str) and item["reason"] in _WAIT_REASONS:
                row["reason"] = item["reason"]
            _work_handoff(row, item, now)
            eta = item.get("eta_seconds")
            if (state in {"running", "verifying"} and not row["stale"]
                    and row.get("automation") != "unconfirmed"
                    and isinstance(eta, list) and len(eta) == 2
                    and all(type(x) in (float, int) for x in eta)
                    and 0 <= eta[0] <= eta[1] <= 366 * 86400):
                row["eta_seconds"] = [round(x) for x in eta]
            jobs.append(row)
        result = dict(version=1, observed=observed.isoformat(), stale=(now - observed).total_seconds() > 300,
                      jobs=jobs)
        backup = source.get("backup")
        if backup is not None:
            at = timestamp(backup["observed"])
            if at > observed:
                raise ValueError("invalid backup clock")
            result["backup"] = dict(observed=at.isoformat(), objects=count(backup["objects"]),
                                    bytes=count(backup["bytes"]))
        return result
    except (OSError, KeyError, ValueError, TypeError, AttributeError, RecursionError, OverflowError):
        return {"version": 1, "unavailable": True}


def _write_public_summary_snapshot(
    status_path: Path, payload: dict[str, object],
) -> Path:
    """Bind the small first-paint payload to exactly one full status generation."""

    signature = metadata_signature(status_path.stat())
    digest = hashlib.sha256()
    with status_path.open("rb") as stream:
        if metadata_signature(os.fstat(stream.fileno())) != signature:
            raise ValueError("data-monitor status changed before summary read")
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            digest.update(chunk)
        if metadata_signature(os.fstat(stream.fileno())) != signature:
            raise ValueError("data-monitor status changed during summary read")
    if metadata_signature(status_path.stat()) != signature:
        raise ValueError("data-monitor status changed after summary read")
    output = status_path.with_name("public_summary.json")
    _atomic_json(
        output,
        {
            "schema_version": 1,
            "read_only": True,
            "production_control_possible": False,
            "source_signature": list(signature),
            "source_sha256": digest.hexdigest(),
            "projection": project_data_monitor_summary(payload),
        },
        compact=True,
        strict_json=True,
    )
    return output


def _stable_feature_digest(path: Path, expected: list[int]) -> str | None:
    try:
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            if _feature_source_signature(os.fstat(stream.fileno())) != expected:
                return None
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
            if _feature_source_signature(os.fstat(stream.fileno())) != expected:
                return None
        if _feature_source_signature(path.stat()) != expected:
            return None
        return digest.hexdigest()
    except OSError:
        return None


def _write_feature_reuse_receipt(
    path: Path, fields: int, *, validated_contract: bool = False,
    feature_revision: str | None = None,
    source_metadata_sha256: str | None = None,
    source_observation_root: str | None = None,
    source_verified_at_utc: str | None = None,
    preview: dict[str, object] | None = None,
    source_pages: dict[str, list[dict[str, object]]] | None = None,
) -> None:
    """Publish a compact proof only after the complete snapshot is stable."""
    try:
        if not validated_contract:
            def reject_nonfinite(value: str) -> None:
                raise ValueError(f"non-finite feature JSON: {value}")

            payload = json.loads(path.read_bytes(), parse_constant=reject_nonfinite)
            if (
                not isinstance(payload, dict)
                or payload.get("schema_version") != 1
                or payload.get("read_only") is not True
                or payload.get("production_control_possible") is not False
                or not isinstance(payload.get("rows"), list)
                or len(payload["rows"]) != fields
            ):
                return
        signature = _feature_source_signature(path.stat())
        digest = _stable_feature_digest(path, signature)
        if digest is not None:
            revision_binding = _feature_revision_binding(
                signature, digest, fields, feature_revision,
                source_metadata_sha256,
            )
            receipt: dict[str, object] = {
                "schema_version": 3,
                "read_only": True,
                "production_control_possible": False,
                "source_signature": signature,
                "source_sha256": digest,
                "fields": fields,
                "receipt_sha256": _feature_reuse_checksum(signature, digest, fields),
                "feature_revision": feature_revision if revision_binding else None,
                "feature_revision_sha256": revision_binding,
                "source_metadata_sha256": source_metadata_sha256,
            }
            observation_binding = _feature_observation_binding(
                signature, digest, fields, source_observation_root,
            )
            if observation_binding is not None:
                receipt["source_observation_root"] = source_observation_root
                receipt["source_observation_sha256"] = observation_binding
                if source_verified_at_utc is not None:
                    receipt["source_verified_at_utc"] = source_verified_at_utc
            if preview is not None and valid_feature_page_preview(preview, fields=fields):
                receipt["first_page_preview"] = preview
                receipt["first_page_preview_sha256"] = _feature_preview_checksum(
                    digest, preview,
                )
                if source_pages is not None and valid_feature_source_pages(
                    source_pages, fields=fields,
                ):
                    try:
                        pages_path = _feature_source_pages_path(path)
                        _atomic_json(
                            pages_path,
                            {
                                "schema_version": 1,
                                "read_only": True,
                                "production_control_possible": False,
                                "source_signature": signature,
                                "source_sha256": digest,
                                "fields": fields,
                                "pages": source_pages,
                            },
                            compact=True, strict_json=True, sort_keys=False,
                            max_bytes=FEATURE_SOURCE_PAGES_MAX_BYTES,
                        )
                        pages_signature = _feature_source_signature(pages_path.stat())
                        pages_digest = _stable_feature_digest(pages_path, pages_signature)
                        if pages_digest is not None:
                            receipt["source_pages_sha256"] = pages_digest
                    except (OSError, ValueError, UnicodeError, TypeError) as exc:
                        print(json.dumps({
                            "event": "feature_source_pages_projection_failed",
                            "error_type": type(exc).__name__,
                        }), flush=True)
            _atomic_json(_feature_reuse_receipt_path(path), receipt, compact=True)
    except (OSError, ValueError, UnicodeError, TypeError):
        # This is an optional acceleration receipt. The next run will validate
        # and parse the full source rather than weaken the publication gate.
        pass


def _current_feature_snapshot(
    path: Path, *, feature_revision: str | None = None,
    source_metadata_sha256: str | None = None,
    source_observation_root: str | None = None,
    allow_stale_dependencies: bool = False,
) -> int | None:
    """Validate field count; retained generations require an intact prior proof."""

    dependencies = (
        REPO_ROOT / "artifacts/live/data_monitor/record_inventory_cache.json",
        REPO_ROOT / "stockagent/live/data_monitor_inventory.py",
        REPO_ROOT / "stockagent/live/data_monitor_record_store.py",
        REPO_ROOT / "stockagent/live/data_monitor_dashboard.py",
        REPO_ROOT / "stockagent/live/data_monitor_feature_receipt.py",
        REPO_ROOT / "stockagent/live/data_monitor_feature_pages.py",
        REPO_ROOT / "stockagent/live/data_monitor_feature_shards.py",
        REPO_ROOT / "stockagent/live/data_monitor_feature_math.py",
        REPO_ROOT / "stockagent/live/data_monitor_feature_projection.py",
        REPO_ROOT / "configs/data_sync/packed_datasets.json",
        REPO_ROOT / "data_tw_public/dataset_manifest.json",
        Path(__file__),
    )

    def dependencies_current(snapshot_mtime: int, *, revision_bound: bool) -> bool:
        if allow_stale_dependencies:
            return True
        if not revision_bound:
            from stockagent.live.data_monitor_record_store import cache_file
            cache = dependencies[0]
            if cache.exists() and cache_file(cache).stat().st_mtime_ns > snapshot_mtime:
                return False
        return not any(
            dependency.stat().st_mtime_ns > snapshot_mtime
            for dependency in (dependencies[1:] if revision_bound else dependencies)
            if dependency.exists()
        )

    try:
        signature = _feature_source_signature(path.stat())
        snapshot_mtime = signature[3]
        receipt = json.loads(_feature_reuse_receipt_path(path).read_bytes())
        if source_observation_root is not None:
            observation_binding = _feature_observation_binding(
                signature, receipt.get("source_sha256"), receipt.get("fields"), source_observation_root,
            ) if isinstance(receipt, dict) else None
            if (
                not isinstance(receipt, dict)
                or observation_binding is None
                or receipt.get("source_observation_root") != source_observation_root
                or receipt.get("source_observation_sha256") != observation_binding
            ):
                return None
        revision_bound = (
            isinstance(receipt, dict)
            and isinstance(feature_revision, str)
            and len(feature_revision) == 32
            and receipt.get("feature_revision") == feature_revision
            and (
                source_metadata_sha256 is None
                or receipt.get("source_metadata_sha256") == source_metadata_sha256
            )
            and receipt.get("feature_revision_sha256") == _feature_revision_binding(
                signature, receipt.get("source_sha256"), receipt.get("fields"),
                feature_revision, source_metadata_sha256,
            )
        )
        requires_binding = (
            source_metadata_sha256 is not None
            or (
                isinstance(receipt, dict)
                and isinstance(feature_revision, str)
                and receipt.get("feature_revision") is not None
            )
        )
        if requires_binding and not revision_bound:
            return None
        if not dependencies_current(snapshot_mtime, revision_bound=revision_bound):
            return None
        if (
            isinstance(receipt, dict)
            and receipt.get("schema_version") == 3
            and receipt.get("read_only") is True
            and receipt.get("production_control_possible") is False
            and receipt.get("source_signature") == signature
            and isinstance(receipt.get("fields"), int)
            and not isinstance(receipt["fields"], bool)
            and 0 <= receipt["fields"] <= 10_000_000
            and isinstance(receipt.get("source_sha256"), str)
            and len(receipt["source_sha256"]) == 64
            and receipt.get("receipt_sha256") == _feature_reuse_checksum(
                signature, receipt["source_sha256"], receipt["fields"]
            )
            and _stable_feature_digest(path, signature) == receipt["source_sha256"]
            and dependencies_current(snapshot_mtime, revision_bound=revision_bound)
        ):
            return receipt["fields"]
    except (OSError, ValueError, UnicodeError, TypeError):
        pass
    if allow_stale_dependencies:
        # Deferral may retain a previously validated generation, but must not
        # manufacture a new receipt or update its original generation time.
        return None
    if source_metadata_sha256 is not None or source_observation_root is not None:
        # A full JSON parse proves the file contract, not that its labels were
        # projected from today's public metadata and observed source identities.
        # Rebuild on missing/damaged binding; parsing cannot prove provenance.
        return None
    try:
        signature = _feature_source_signature(path.stat())
        with path.open("rb") as stream:
            if _feature_source_signature(os.fstat(stream.fileno())) != signature:
                return None
            encoded = stream.read()
            if _feature_source_signature(os.fstat(stream.fileno())) != signature:
                return None
        if _feature_source_signature(path.stat()) != signature:
            return None
        if not dependencies_current(signature[3], revision_bound=False):
            return None
        def reject_nonfinite(value: str) -> None:
            raise ValueError(f"non-finite feature JSON: {value}")

        payload = json.loads(encoded, parse_constant=reject_nonfinite)
        if (
            isinstance(payload, dict)
            and payload.get("schema_version") == 1
            and payload.get("read_only") is True
            and payload.get("production_control_possible") is False
            and isinstance(payload.get("rows"), list)
        ):
            fields = len(payload["rows"])
            _write_feature_reuse_receipt(
                path, fields, validated_contract=True,
                feature_revision=feature_revision,
            )
            return fields
    except (OSError, ValueError, UnicodeError):
        pass
    return None


def _publish_feature_inventory_snapshot(
    root: Path, output: Path, *, snapshot: InventorySnapshot,
    public_status: dict[str, object], feature_revision: str | None,
    source_metadata_sha256: str, prefer_shards: bool = True,
    expected_source_observation_root: str | None = None,
    factored: bool = False,
) -> dict[str, object]:
    """Canonical incremental publisher; legacy full export is explicit only."""
    stages: dict[str, float] = {}
    inventory_timing: dict[str, float] = {}
    projection_cache: dict[str, object] = {"state": "full_build"}
    source_verified_at_utc = (
        snapshot.verified_features.verified_at_utc if snapshot.verified_features is not None else None
    )
    result = None
    if prefer_shards:
        from stockagent.live.data_monitor_feature_shards import publish_feature_shards

        started = time.perf_counter()
        try:
            result = publish_feature_shards(
                root, output, snapshot=snapshot, monitor_status=public_status,
                expected_source_observation_root=expected_source_observation_root,
                factored=factored,
            )
            projection_cache = {
                "state": "published", "schema_version": 2 if factored else 1,
                "reused_datasets": result.reused_datasets,
                "rebuilt_datasets": result.rebuilt_datasets,
                "object_recovery": "object_recovery_total" in result.timing_ms,
                "reuse_observation": result.reuse_observation,
            }
            inventory_timing.update(result.timing_ms)
        except SourceRevisionChanged:
            raise
        except (OSError, ValueError, TypeError, UnicodeError, sqlite3.Error) as exc:
            raise FeatureProjectionUnavailable(
                f'incremental projection needs repair: {type(exc).__name__}: {exc}') from exc
        stages["shard_attempt"] = round((time.perf_counter() - started) * 1_000, 3)
    if result is not None:
        fields = result.fields
        source_root = result.source_observation_root
        preview, source_pages = result.preview, result.source_pages
        snapshot.payload = None
        snapshot.selected = None
        snapshot.verified_features = None
        snapshot.previous_payload = None
        snapshot.changed_paths = None
    else:
        started = time.perf_counter()
        raw = build_feature_inventory(root, snapshot=snapshot, timing_ms=inventory_timing)
        require_coherent_feature_source(raw, expected_source_observation_root)
        if source_verified_at_utc is None:
            source_verified_at_utc = datetime.now(UTC).isoformat()
        source_root = raw.get("source_observation_root")
        snapshot.payload = None
        snapshot.selected = None
        snapshot.verified_features = None
        stages["footer_projection"] = round((time.perf_counter() - started) * 1_000, 3)
        started = time.perf_counter()
        public = build_data_monitor_feature_inventory(root, monitor_status=public_status, inventory=raw)
        del raw
        stages["public_projection"] = round((time.perf_counter() - started) * 1_000, 3)
        if (
            public.get("schema_version") != 1 or public.get("read_only") is not True
            or public.get("production_control_possible") is not False
            or not isinstance(public.get("rows"), list)
        ):
            raise ValueError("data-monitor feature projection violates public contract")
        started = time.perf_counter()
        preview, source_pages = feature_page_projections(public)
        stages["preview"] = round((time.perf_counter() - started) * 1_000, 3)
        started = time.perf_counter()
        _atomic_json(output, public, compact=True, strict_json=True, sort_keys=False)
        fields = len(public["rows"])
        stages["atomic_write"] = round((time.perf_counter() - started) * 1_000, 3)
        del public
    started = time.perf_counter()
    _write_feature_reuse_receipt(
        output, fields, validated_contract=True, feature_revision=feature_revision,
        source_metadata_sha256=source_metadata_sha256, source_observation_root=source_root,
        source_verified_at_utc=source_verified_at_utc,
        preview=preview, source_pages=source_pages,
    )
    stages["receipt"] = round((time.perf_counter() - started) * 1_000, 3)
    return {"fields": fields, "source_observation_root": source_root,
            "source_verified_at_utc": source_verified_at_utc, "stages_ms": stages,
            "inventory_timing_ms": inventory_timing, "projection_cache": projection_cache}


def publish_feature_inventory_snapshot(
    root: Path, output: Path, *, snapshot: InventorySnapshot,
    public_status: dict[str, object], feature_revision: str | None,
    source_metadata_sha256: str, prefer_shards: bool = True,
    expected_source_observation_root: str | None = None,
    factored: bool = False,
) -> dict[str, object]:
    """Serialize source+receipt publication, not HTTP visitors or providers.

    Another local publisher must not replace JSON between our rename and
    receipt digest/binding. Both cache and full fallback share this one lock.
    Kernel lock ownership ends on process death; no stale PID lock survives.
    """
    output.parent.mkdir(parents=True, exist_ok=True)
    lock_path = output.with_name(f".{output.name}.publication.lock")
    descriptor = os.open(lock_path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(descriptor, "a+b") as handle:
        source_stat = os.fstat(handle.fileno())
        import stat
        if (
            not stat.S_ISREG(source_stat.st_mode) or source_stat.st_uid != os.geteuid()
            or source_stat.st_mode & 0o022 or source_stat.st_nlink != 1
        ):
            raise ValueError("untrusted feature publication lock")
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            return _publish_feature_inventory_snapshot(
                root, output, snapshot=snapshot, public_status=public_status,
                feature_revision=feature_revision, source_metadata_sha256=source_metadata_sha256,
                prefer_shards=prefer_shards,
                expected_source_observation_root=expected_source_observation_root,
                factored=factored,
            )
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def _catalog_snapshot(public_status_output, *, name, builder, observed, audit_seconds, timing_sink=None, **kwargs):
    cache_path = public_status_output.with_name(name + "_inventory_cache.json")
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(cache_path.with_suffix(".lock"), os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(descriptor, "a+b") as handle:
        # Both maintenance and normal publication use the same cache owner.
        # Serialize the read/build/write transaction so neither loses progress.
        lock_started = time.perf_counter()
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        locked_at = time.perf_counter()
        if timing_sink is not None:
            timing_sink["lock_wait"] = round((locked_at - lock_started) * 1000, 3)
        sql_cache = name == "bar" and os.environ.get("STOCKAGENT_BAR_CACHE_FORMAT") == "sqlite_v1"
        if name == "bar" and not sql_cache and cache_path.exists():
            from stockagent.live.incremental_kv_cache import FORMAT
            with cache_path.open("rb") as stream:
                sql_cache = FORMAT.encode() in stream.read(160)
        if sql_cache:
            from stockagent.live.incremental_kv_cache import IncrementalCache
            with IncrementalCache(cache_path, ("sources", "dates", "date_groups", "date_chunks")) as cache:
                previous = cache.read()
                cache_read_at = time.perf_counter()
                queue_acks=[]
                inventory, current = builder(REPO_ROOT, previous=previous, now=observed,
                                             audit_seconds=audit_seconds,queue_acks=queue_acks, **kwargs)
                built_at = time.perf_counter()
                cache.publish(current)
                published_at = time.perf_counter()
                if queue_acks:
                    from stockagent.live.source_event_index import SourceFrame
                    endpoint=os.environ.get('STOCKAGENT_MONITOR_SOURCE_EVENTS_SOCKET')
                    results={}
                    for ack in queue_acks:
                        try:
                            results[ack['owner']]=SourceFrame.request(REPO_ROOT,endpoint,{'op':'finmind_ack',**ack})['ack']
                        except (OSError,ValueError,KeyError) as error:results[ack['owner']]={'state':'retained','reason':str(error)}
                    inventory['collection']['finmind_queue_ack']=results
                if timing_sink is not None:
                    timing_sink.update(
                        cache_read=round((cache_read_at - locked_at) * 1000, 3),
                        build=round((built_at - cache_read_at) * 1000, 3),
                        compare_and_publish=round((published_at - built_at) * 1000, 3),
                        queue_ack=round((time.perf_counter() - published_at) * 1000, 3),
                    )
                return inventory
        try:
            previous = private_json.loads(cache_path.read_bytes())
            if not isinstance(previous, dict):
                previous = {}
        except (OSError, ValueError):
            previous = {}
        cache_read_at = time.perf_counter()
        inventory, current = builder(REPO_ROOT, previous=previous, now=observed,
                                     audit_seconds=audit_seconds, **kwargs)
        built_at = time.perf_counter()
        if current != previous:
            _atomic_json(cache_path, current, compact=True, private_compact=name == "bar")
        if timing_sink is not None:
            timing_sink.update(cache_read=round((cache_read_at - locked_at) * 1000, 3),
                               build=round((built_at - cache_read_at) * 1000, 3),
                               compare_and_publish=round((time.perf_counter() - built_at) * 1000, 3))
        return inventory


def _shioaji_projection(public_status_output, *, observed, timing):
    """Only the regular producer owns this rebuildable scalar receipt cache."""
    path = public_status_output.with_name("shioaji_worker_receipts.v1.json")
    def digest(rows):
        body = json.dumps(rows, separators=(",", ":"), sort_keys=True).encode()
        return hashlib.sha256(body).hexdigest()
    old = {}
    try:
        envelope = json.loads(path.read_bytes())
        if isinstance(envelope, dict) and isinstance(envelope.get("rows"), dict):
            if digest(envelope["rows"]) == envelope.get("digest"):
                old = envelope["rows"]
    except (OSError, ValueError, RecursionError):
        pass
    current = {}
    result = build_shioaji_public_status(REPO_ROOT, now=observed, timing_ms=timing,
                                         worker_cache=(old, current))
    if current != old:
        try:
            _atomic_json(path, {"rows": current, "digest": digest(current)}, compact=True)
        except OSError:
            pass  # A cache write must not block a valid public projection.
    return result


def _tick_inventory_snapshot(public_status_output, *, observed, audit_seconds, timing_sink=None):
    return _catalog_snapshot(public_status_output, name="tick", builder=build_tick_inventory,
                             observed=observed, audit_seconds=audit_seconds, timing_sink=timing_sink)


def _overlap_inventory_reads(observed, *, retained, settings):
    """Only an explicitly enabled, bounded experiment may overlap real reads."""
    if retained or settings.get("STOCKAGENT_MONITOR_AUX_READS") != "overlap_v1":
        return False
    try:
        start = datetime.fromisoformat(settings["STOCKAGENT_MONITOR_AUX_FROM"])
        end = datetime.fromisoformat(settings["STOCKAGENT_MONITOR_AUX_UNTIL"])
        return start <= observed < end and 0 < (end - start).total_seconds() <= 3600
    except (KeyError, TypeError, ValueError, OverflowError):
        return False


def _public_inventory_inputs(shioaji, tick, bar, *, overlap):
    """The authenticated bar frame stays on its owner; other readers own separate caches."""
    def timed(read):
        started = time.perf_counter()
        value = read()
        return value, round((time.perf_counter() - started) * 1000, 3)
    if not overlap:
        return timed(shioaji), timed(tick), timed(bar)
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=2, thread_name_prefix="monitor-local-read") as pool:
        shioaji_result = pool.submit(timed, shioaji)
        tick_result = pool.submit(timed, tick)
        bar_result = timed(bar)
        return shioaji_result.result(), tick_result.result(), bar_result


def _bar_dates_committed(inventory):
    """Do not prune auxiliary source history needed by a rolled-back provider."""
    collection = inventory.get("collection", {}) if isinstance(inventory, dict) else {}
    if "finmind_events" not in collection:
        return True  # The legacy bar path does not consume these auxiliary scopes.
    providers = collection["finmind_events"]
    return all(providers.get(owner, {}).get("state") == "incremental"
               for owner in ("sponsor", "complement"))


def _rejected_observer_context(database):
    """Advisory state immediately after a failed read, never a fresh source proof."""
    from contextlib import closing
    try:
        with closing(sqlite3.connect(database.absolute().as_uri()+"?mode=ro",uri=True,timeout=.1)) as conn:
            row=conn.execute("SELECT body,sha256 FROM source_head WHERE id=1").fetchone()
        if not row or not isinstance(row[0],bytes) or len(row[0])>32*1024 or hashlib.sha256(row[0]).hexdigest()!=row[1]:
            return {"state":"unverified","fresh":False}
        value=private_json.loads(row[0])
        reason=value.get("reason")
        known={None,"enrolling","source opened during process qualification; retry barrier",
               "source changed during identity validation","observer stopped; kernel queue continuity lost",
               "source shared writable mapping requires a new canonical artifact identity"}
        return {"state":"head_observed_after_rejection","fresh":False,"seen_at_ns":time.time_ns(),
                "epoch":value["epoch"],"head_marked_valid":value.get("valid") is True,
                "reason":reason if reason in known else "other rejection"}
    except (OSError,sqlite3.Error,ValueError,TypeError,KeyError):
        return {"state":"unverified","fresh":False}


def _retain_registered_sources(current, previous, *, state):
    old_progress = previous.get("record_inventory_progress") or {}
    last_verified = old_progress.get("last_verified_snapshot_at_utc")
    if not last_verified and not str(old_progress.get("state") or "").startswith("retained_"):
        last_verified = previous.get("generated_at_utc")
    missing = 0
    if state == "retained_observer_unavailable" and last_verified:
        previous_ids = {row["id"] for row in previous.get("sources", []) if isinstance(row, dict) and row.get("id")}
        current_ids = {row["id"] for row in current.get("sources", []) if isinstance(row, dict) and row.get("id")}
        missing = len(previous_ids - current_ids)
        if missing:
            # A partial boot projection cannot retire registered rows. Keep
            # the coherent old generation and its clock until we can read the
            # authoritative registry again. Service clocks are published separately.
            current = {**previous, "bar_inventory": current.get("bar_inventory")}
    current["record_inventory_progress"] = {
        **(current.get("record_inventory_progress") or {}),
        "state": state,
        "last_verified_snapshot_at_utc": last_verified,
    }
    if missing:
        current["record_inventory_progress"]["registry_missing_from_attempt"] = missing
    return current


def _bar_publication_evidence(inventory, frame, *, retained_state=None):
    """An updated outer status timestamp never refreshes a retained census."""
    collection = (inventory or {}).get("collection", {})
    if retained_state is not None:
        state = retained_state
    elif not _bar_dates_committed(inventory) or collection.get("source_errors", 0):
        state = "partial_source"
    else:
        state = "verified" if frame is not None else "unfenced"
    return {
        "state": state,
        "fresh": state == "verified",
        "catalog_observed_at_utc": (inventory or {}).get("observed_at_utc"),
        "catalog_revision": (inventory or {}).get("revision"),
        "source_epoch": frame.head["epoch"] if frame is not None else None,
        "source_sequence": frame.head["sequence"] if frame is not None else None,
        "source_observed_at_ns": frame.head["observed_at_ns"] if frame is not None else None,
        "minute_source_counters": collection.get("finmind_events", {}),
        "date_column_reads": collection.get("date_column_reads"),
        "source_errors": collection.get("source_errors"),
    }


def _sample_refresh_owners(output: Path, observed: datetime) -> dict:
    # The background producer can wait longer than a browser request. A recent
    # original owner sample can bridge one slow minute without renewing its clock.
    services = _refresh_service_states(snapshot_path=output, now=observed, systemd_timeout=10.0)
    sources = {state.get("evidence_source") for state in services.values()}
    if "systemd_live" in sources:
        _atomic_json(output, {"schema_version": 1, "generated_at_utc": observed.isoformat(), "services": services})
    elif "systemd_snapshot" not in sources:
        return {}
    return services


def main() -> int:
    started = time.perf_counter()
    cpu_started = time.process_time()
    args = parse_args()
    output = args.output if args.output.is_absolute() else REPO_ROOT / args.output
    public_status_output = (
        args.public_status_output
        if args.public_status_output.is_absolute()
        else REPO_ROOT / args.public_status_output
    )
    feature_inventory_output = (
        args.feature_inventory_output
        if args.feature_inventory_output.is_absolute()
        else REPO_ROOT / args.feature_inventory_output
    )
    observed = datetime.now(UTC)
    if getattr(args, "tick_audit_only", False):
        inventory = _tick_inventory_snapshot(public_status_output, observed=observed,
                                              audit_seconds=args.tick_audit_seconds)
        print(json.dumps({"tick_audit": inventory["collection"], "revision": inventory["revision"],
                          "elapsed_seconds": round(time.perf_counter() - started, 3)}), flush=True)
        return 0 if inventory["collection"]["source_errors"] == 0 else 1
    if getattr(args, "bar_audit_only", False):
        # Maintenance only advances private date evidence. The canonical
        # publisher supplies fresh record counts; do not rebuild its 184 MB
        # inventory merely to discard this audit's public projection.
        record_inventory = {"datasets": {}}
        audit_snapshot = None
        socket_path = os.environ.get("STOCKAGENT_MONITOR_SOURCE_EVENTS_SOCKET")
        if socket_path:
            from stockagent.live.source_event_index import SourceFrame
            audit_snapshot = InventorySnapshot(REPO_ROOT)
            audit_snapshot.source_frame = SourceFrame.live(REPO_ROOT, socket_path)
            audit_snapshot.selected = audit_snapshot.source_frame.selected
        inventory = _catalog_snapshot(public_status_output, name="bar", builder=build_bar_inventory,
            observed=observed, audit_seconds=args.bar_audit_seconds, record_inventory=record_inventory,
            inventory_snapshot=audit_snapshot, advance_date_groups=False)
        if audit_snapshot is not None:
            audit_snapshot.source_frame.close()
        print(json.dumps({"bar_audit": inventory["collection"], "revision": inventory["revision"],
                          "elapsed_seconds": round(time.perf_counter() - started, 3)}), flush=True)
        return 0 if inventory["collection"]["source_errors"] == 0 else 1
    services = _sample_refresh_owners(output, observed)
    if not services:
        print("[data-refresh-status] systemd properties unavailable", file=sys.stderr)
        return 1
    services_elapsed = time.perf_counter() - started
    inventory_snapshot = InventorySnapshot(REPO_ROOT)
    from stockagent.data.partitioned_parquet import ParquetSourceReferenceChanged
    from stockagent.live.source_event_index import SourceProofUnavailable
    retained = None
    retained_state = None
    retained_reason = None
    rejection_context = None
    try:
        record_inventory = build_record_inventory(
            REPO_ROOT, refresh=True, snapshot=inventory_snapshot, incremental_store=True,
            incremental_metadata=True, incremental_stats=True, incremental_schemas=True,
            incremental_headers=os.environ.get('STOCKAGENT_MONITOR_RECORD_EVENTS')=='1',
            capture_features=True, observer_deadline_seconds=20.0, max_footer_refresh_seconds=8.0,
        )
    except (SourceProofUnavailable, ParquetSourceReferenceChanged) as error:
        # A committed working head can advance while the broad inventory runs.
        # Keep its last verified counts and publish independent owner receipts.
        # The early return leaves the raced observer frame unacknowledged.
        retained_state = ("retained_source_head_advanced" if isinstance(error, ParquetSourceReferenceChanged)
                          else "retained_observer_unavailable")
        retained_reason = str(error)[:240]
        if retained_state=="retained_observer_unavailable":
            rejection_context=_rejected_observer_context(REPO_ROOT/"artifacts/live/data_monitor/source_events.sqlite3")
        if inventory_snapshot.source_frame is not None:
            inventory_snapshot.source_frame.close()
        inventory_snapshot = InventorySnapshot(REPO_ROOT)
        try:
            retained = private_json.loads(public_status_output.read_bytes())
        except (OSError, ValueError):
            retained = {}
        if not isinstance(retained, dict):
            retained = {}
        previous_inventory = retained.get("record_inventory_progress") or {}
        record_inventory = {
            "datasets": {
                row["id"].removeprefix("inventory:"): row["record_stats"]
                for row in retained.get("sources", [])
                if isinstance(row, dict) and row.get("id", "").startswith("inventory:")
                and isinstance(row.get("record_stats"), dict)
            },
            "cached_files": previous_inventory.get("cached_files", 0),
            "refreshed_files": 0,
        }
    inventory_elapsed = time.perf_counter() - started - services_elapsed
    public_status_timing_ms: dict[str, float] = {}
    shioaji_timing_ms: dict[str, float] = {}
    tick_timing_ms: dict[str, float] = {}
    bar_timing_ms: dict[str, float] = {}
    overlap = _overlap_inventory_reads(observed, retained=retained is not None, settings=os.environ)
    aux_started = time.perf_counter()
    (
        (shioaji_status, public_status_timing_ms["shioaji_build"]),
        (tick_inventory, public_status_timing_ms["tick_inventory"]),
        (bar_inventory, public_status_timing_ms["bar_inventory"]),
    ) = _public_inventory_inputs(
        lambda: _shioaji_projection(public_status_output, observed=observed, timing=shioaji_timing_ms),
        lambda: retained.get("tick_inventory") if retained is not None else _tick_inventory_snapshot(
            public_status_output, observed=observed, audit_seconds=getattr(args, "tick_audit_seconds", 2.),
            timing_sink=tick_timing_ms),
        lambda: retained.get("bar_inventory") if retained is not None else _catalog_snapshot(
            public_status_output, name="bar", builder=build_bar_inventory, observed=datetime.now(UTC),
            audit_seconds=getattr(args, "bar_audit_seconds", 2.),record_inventory=record_inventory,
            inventory_snapshot=inventory_snapshot, timing_sink=bar_timing_ms), overlap=overlap,
    )
    public_status_timing_ms["independent_reads_wall"] = round((time.perf_counter() - aux_started) * 1000, 3)
    public_status_timing_ms.update({
        f"shioaji.{key}": value for key, value in shioaji_timing_ms.items()
    })
    public_status_timing_ms.update({f"tick.{key}": value for key, value in tick_timing_ms.items()})
    public_status_timing_ms.update({f"bar.{key}": value for key, value in bar_timing_ms.items()})
    bar_evidence = _bar_publication_evidence(bar_inventory, inventory_snapshot.source_frame,
                                             retained_state=retained_state)
    if isinstance(bar_inventory, dict):
        bar_inventory = {
            **bar_inventory, "collection": {
                **bar_inventory.get("collection", {}),
                "freshness": {name: bar_evidence[name] for name in
                              ("state", "fresh", "catalog_observed_at_utc",
                               "source_sequence", "source_observed_at_ns")},
            },
        }
    from stockagent.live.taifex_snapshot_cache import prime as prime_taifex_snapshots
    prime_taifex_snapshots(REPO_ROOT)
    public_status = build_data_monitor_public_status(
        REPO_ROOT,
        # The file census can take minutes while provider receipts keep
        # advancing. Estimate acquisition from the projection clock.
        now=datetime.now(UTC),
        refresh_services=services,
        shioaji_status=shioaji_status,
        record_inventory=record_inventory,
        tick_inventory=tick_inventory,
        bar_inventory=bar_inventory,
        tej_catalog_snapshot=public_status_output.with_name("tej_catalog_snapshot.json"),
        finlab_receipts=inventory_snapshot.finlab_receipts,
        timing_ms=public_status_timing_ms,
    )
    if retained is not None:
        public_status = _retain_registered_sources(public_status, retained, state=retained_state)
    if isinstance(public_status.get("summary"), dict):
        public_status["summary"]["current_work"] = _current_work(REPO_ROOT, now=datetime.now(UTC))
        try:
            public_status["summary"]["automation_schedule"] = _automation_schedule(now=datetime.now(UTC))
        except Exception:
            # Public monitoring must keep the other independent observations usable.
            public_status["summary"]["automation_schedule"] = {"version": 1, "unavailable": True}
        try:
            public_status["summary"]["storage_preview"] = _storage_preview(REPO_ROOT, now=datetime.now(UTC))
        except Exception as exc:
            # A failed optional preview must not interrupt data collection. The
            # browser falls back to its existing bounded storage endpoint.
            public_status["summary"]["storage_preview"] = {"version": 1, "unavailable": True}
            print(json.dumps({"event": "data_monitor_storage_preview_failed", "error": type(exc).__name__}), flush=True)
    # This snapshot is rebuilt and read every 30 seconds.  Compact encoding
    # lowers both atomic-write traffic and the request-path read without
    # changing any public fields; the small service-state receipt remains
    # indented for operator inspection.
    _atomic_json(public_status_output, public_status, compact=True)
    # Stamp the actual owner return, not the later service-trend journal line.
    publication_clocks = {"contract":"data_monitor_atomic_publication_v1",
                          "public_status_replaced_ns":time.time_ns(),
                          "public_summary_replaced_ns":None,"source_ack_completed_ns":None}
    try:
        if (
            shioaji_status.get("read_only") is not True
            or shioaji_status.get("simulation_only") is not True
            or shioaji_status.get("production_order_possible") is not False
        ):
            raise ValueError("Shioaji status violates read-only public contract")
        _atomic_json(
            public_status_output.with_name("shioaji_status.json"),
            shioaji_status, compact=True, strict_json=True,
        )
    except (OSError, ValueError) as exc:
        # The gateway retains its bounded direct-read fallback if projection
        # publication fails. Do not turn this optional projection into a
        # false claim that the source acquisition itself failed.
        print(json.dumps({
            "event": "shioaji_status_projection_failed",
            "error": type(exc).__name__,
        }), flush=True)
    try:
        _write_public_summary_snapshot(public_status_output, public_status)
        publication_clocks["public_summary_replaced_ns"]=time.time_ns()
    except (OSError, ValueError) as exc:
        # The full status remains authoritative. The gateway falls back to it
        # if this optional latency projection is missing or mismatched.
        print(json.dumps({
            "event": "data_monitor_summary_projection_failed",
            "error": type(exc).__name__,
        }), flush=True)
    public_elapsed = time.perf_counter() - started - services_elapsed
    if retained is not None:
        print(json.dumps({"event": "provider_progress_refreshed_inventory_retained",
                          "public_aux_read_policy":"retained_inventory_serial",
                          "publication_clocks":publication_clocks,
                          "inventory_state": retained_state,
                          "registry_missing_from_attempt": public_status["record_inventory_progress"].get(
                              "registry_missing_from_attempt", 0),
                          "source_barrier_diagnostic":rejection_context,
                          "reason": retained_reason,
                          "observed_at_utc": observed.isoformat(),
                          "bar_publication": bar_evidence,
                          "elapsed_seconds": round(time.perf_counter() - started, 3)}), flush=True)
        return 0
    feature_revision = record_inventory.get("feature_revision")
    source_metadata_sha256 = feature_source_metadata_sha256(
        public_status, record_inventory["datasets"],
    )
    feature_stage_started = time.perf_counter()
    inventory_source_root = record_inventory.get("source_observation_root")
    factored_features = os.environ.get('STOCKAGENT_FEATURE_PUBLICATION_FORMAT') == 'sqlite_v2'
    feature_count = _current_feature_snapshot(
        feature_inventory_output, feature_revision=feature_revision,
        source_metadata_sha256=source_metadata_sha256,
        source_observation_root=inventory_source_root,
    ) if (
        isinstance(inventory_source_root, str)
        and record_inventory.get("source_observation_matches_cache") is True
    ) else None
    feature_stages_ms = {
        "reuse_check": round((time.perf_counter() - feature_stage_started) * 1_000, 3),
    }
    if feature_count is not None and factored_features:
        from stockagent.live.data_monitor_feature_projection import load_feature_projection
        try:
            index = load_feature_projection(feature_inventory_output)
            if index is None:
                feature_count = None  # Explicit one-time format adoption.
            else:
                with index._view():
                    pass
        except (OSError, ValueError, sqlite3.Error):
            feature_count = None
    feature_reused = feature_count is not None
    feature_verified_during_record = inventory_snapshot.verified_features is not None
    feature_verified_at_utc = None
    feature_source_root = inventory_source_root if feature_reused else None
    feature_inventory_timing_ms: dict[str, float] = {}
    feature_projection_cache: dict[str, object] = {"state": "whole_snapshot_reused"}
    if feature_count is None:
        try:
            if (
                not isinstance(inventory_source_root, str)
                or record_inventory.get("source_observation_matches_cache") is not True
            ):
                raise SourceRevisionChanged("record inventory contains unrefreshed source identities")
            publication = publish_feature_inventory_snapshot(
                REPO_ROOT, feature_inventory_output, snapshot=inventory_snapshot,
                public_status=public_status, feature_revision=feature_revision,
                source_metadata_sha256=source_metadata_sha256,
                expected_source_observation_root=inventory_source_root,
                factored=factored_features,
            )
        except (SourceRevisionChanged, FeatureProjectionUnavailable) as exc:
            # Keep the last independently validated projection. The next
            # supervised cycle refreshes changed footers; HTTP readers retain
            # that projection's actual generation time rather than a new stamp.
            feature_count = _current_feature_snapshot(
                feature_inventory_output, allow_stale_dependencies=True,
            )
            feature_projection_cache = {
                "state": "deferred_projection_repair" if isinstance(exc, FeatureProjectionUnavailable) else "deferred_source_revision",
                "reason": str(exc),
            }
        else:
            feature_count = publication["fields"]
            feature_source_root = publication["source_observation_root"]
            feature_verified_at_utc = publication["source_verified_at_utc"]
            feature_stages_ms.update(publication["stages_ms"])
            feature_inventory_timing_ms.update(publication["inventory_timing_ms"])
            feature_projection_cache = publication["projection_cache"]
    feature_elapsed = time.perf_counter() - started - services_elapsed - public_elapsed
    source_ack_started = time.perf_counter()
    source_event_consumers = None
    if inventory_snapshot.source_frame is not None:
        dates_committed = _bar_dates_committed(bar_inventory)
        names = ['dates'] if dates_committed else []
        if record_inventory.get('source_observation_matches_cache') is True:
            names.append('record')
        if feature_projection_cache.get('reuse_observation', {}).get('source_events_consumed') is True:
            names.append('features')
        try:
            from stockagent.live.source_event_consumers import acknowledge
            source_event_consumers = (acknowledge(inventory_snapshot.source_frame, names)
                                      if names else {'state': 'retained', 'consumers': []})
            if not dates_committed:
                source_event_consumers["dates_ack_deferred"] = "provider_projection_not_committed"
        except (OSError, ValueError, sqlite3.Error) as error:
            source_event_consumers = {'state': 'retained', 'reason': str(error)}
    source_ack_elapsed = time.perf_counter() - source_ack_started
    if isinstance(source_event_consumers,dict) and source_event_consumers.get("state")=="acknowledged":
        publication_clocks["source_ack_completed_ns"]=time.time_ns()
    # Reuse this supervised, every-30-second worker instead of installing one
    # more polling daemon. The tracker checks its durable due time before doing
    # any systemd query, and measurement failure cannot invalidate data status.
    sample_lines = []
    try:
        from scripts.track_service_runtime_trends import (
            runtime_sample_journal_lines, sample_service_runtime,
        )

        sample = sample_service_runtime(
            REPO_ROOT / "artifacts/live/data_monitor/all_service_runtime_baseline.json"
        )
        if sample is not None:
            sample_lines = runtime_sample_journal_lines(sample)
    except Exception as exc:
        print(
            json.dumps({
                "event": "all_service_runtime_sample_failed",
                "error_type": type(exc).__name__,
            }),
            flush=True,
        )
    trend_elapsed = time.perf_counter() - started - services_elapsed - public_elapsed - feature_elapsed - source_ack_elapsed
    total_elapsed = time.perf_counter() - started
    # Journal persistence/rotation owns retention; no new unbounded log store.
    # These stages are disjoint. public_s below retains its older inclusive
    # meaning for existing operators, while this receipt supports comparisons.
    print(json.dumps({
        "event": "data_monitor_timing", "schema_version": 1,
        "publication_clocks":publication_clocks,
        "observed_at_utc": observed.isoformat(),
        "bar_publication": bar_evidence,
        "source_observer_transport": getattr(inventory_snapshot.source_frame, "transport_metrics", None),
        "dependency_import_observation": _SHARED_IMPORT_OBSERVATION,
        "total_ms": round(total_elapsed * 1_000, 3),
        "cpu_ms": round((time.process_time() - cpu_started) * 1_000, 3),
        "cpu_clock": "process_time_excludes_subprocesses",
        "stages_ms": {
            "services": round(services_elapsed * 1_000, 3),
            "inventory": round(inventory_elapsed * 1_000, 3),
            "public_projection": round((public_elapsed - inventory_elapsed) * 1_000, 3),
            "feature_projection": round(feature_elapsed * 1_000, 3),
            "source_event_ack": round(source_ack_elapsed * 1_000, 3),
            "service_trend": round(trend_elapsed * 1_000, 3),
        },
        "inventory_stages_ms": record_inventory.get("timing_ms", {}),
        "inventory_cache_encoding": record_inventory.get("cache_encoding_observation"),
        "inventory_cache_payload_reused": record_inventory.get("cache_payload_reused"),
        "inventory_mapping_validation_types": record_inventory.get("mapping_validation_types"),
        "inventory_source_observation_root": record_inventory.get("source_observation_root"),
        "inventory_feature_revision": record_inventory.get("feature_revision"),
        "inventory_fast_index_hit": bool(record_inventory.get("fast_index_hit")),
        "inventory_preflight": record_inventory.get("preflight_observation"),
        "public_projection_stages_ms": public_status_timing_ms,
        "public_aux_read_policy":"overlap_v1" if overlap else "serial",
        "finlab_receipt_projection": ({"qualified_entries":len(inventory_snapshot.finlab_receipts.entries),
            "reused":inventory_snapshot.finlab_receipts.hits,"source_reads_required":inventory_snapshot.finlab_receipts.misses}
            if inventory_snapshot.finlab_receipts is not None else None),
        "feature_inventory_stages_ms": feature_inventory_timing_ms,
        "feature_stages_ms": feature_stages_ms,
        "feature_reused": feature_reused,
        "feature_projection_cache": feature_projection_cache,
        "source_event_consumers": source_event_consumers,
        "feature_source_observation": {
            "schema_version": 1,
            "matches_record": isinstance(inventory_source_root, str)
                and feature_source_root == inventory_source_root,
            "inventory_matches_cache": record_inventory.get("source_observation_matches_cache") is True,
            "verified_during_record": feature_verified_during_record,
            "verified_at_utc": feature_verified_at_utc,
        },
        "sources": len(public_status.get("sources") or ()),
        "features": feature_count,
        "cached_files": record_inventory["cached_files"],
        "refreshed_files": record_inventory["refreshed_files"],
        "changed_dataset_ids": record_inventory.get("changed_dataset_ids"),
        "identity_rechecked_files": record_inventory["identity_rechecked_files"],
        "identity_unbound_files": record_inventory["identity_unbound_files"],
    }, separators=(",", ":")), flush=True)
    print(
        f"[data-refresh-status] services={len(services)} output={output} "
        f"public_status={public_status_output} "
        f"sources={len(public_status.get('sources') or ())}",
        f"features={feature_count}",
        f"elapsed_s={total_elapsed:.3f} services_s={services_elapsed:.3f} "
        f"public_s={public_elapsed:.3f} "
        f"inventory_s={inventory_elapsed:.3f} "
        f"feature_s={feature_elapsed:.3f} trend_s={trend_elapsed:.3f}",
        flush=True,
    )
    for line in sample_lines:
        print(line, flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
