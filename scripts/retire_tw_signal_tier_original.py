#!/usr/bin/env python3
"""Retire only the exact pre-cutover raw signal inode.

The scheduled path requires real opening and independent newest-day backup
receipts. An explicitly requested off-session retirement of the already
verified, still-unchanged closed prefix does not wait for a future session.
Keeps every other old directory, signal object, journal, and backup intact.
"""
from __future__ import annotations

import argparse
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import sys
import uuid
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from downloader.artifact_io import atomic_write_json
from scripts import reload_tw_day_trade_services_if_flat as controller
from scripts.audit_tw_day_trade_restart import committed_financial_fence
from scripts.observe_tw_day_trade_signal_phases import EXPECTED
from stockagent.data_sync.materialized_cache import process_references_many
from stockagent.data_sync.remote_legacy_return import recovery_hold_references
from stockagent.live import paper_journal as journal, paper_signal_tiering as tier
from stockagent.live.day_trade_maintenance import control_lease
from stockagent.live.service_code_release import configured_release

TAIPEI = ZoneInfo("Asia/Taipei")


def now():
    return datetime.now(TAIPEI)


def require_actual_opening_readback(path: Path):
    proof = json.loads(path.read_bytes())
    if (proof.get("contract") != "actual_public_tw_signal_handoff_20261120_v1"
            or proof.get("session_date") != "2026-11-20"
            or (proof.get("native_post_cutover_write") or {}).get("accepted") is not True):
        raise ValueError("actual post-cutover native write proof is not available")
    for name in ("preopen_0830", "opening_0900"):
        phase = proof.get(name) or {}
        if (phase.get("accepted") is not True or phase.get("on_time") is not True
                or phase.get("navigation_count_after_initial") != 0
                or set(phase.get("per_mode") or ()) != EXPECTED):
            raise ValueError("actual eight-mode public phase has not been accepted: " + name)
    return proof


def require_current_e_delta(work, source, snapshot, opening):
    from stockagent.live import paper_signal_daily_archive as archive

    daily = json.loads((work / "daily-signal-archive-accepted.json").read_bytes())
    backup = daily["backup_delta"]
    if (daily.get("contract") != "daily_closed_paper_signal_archive_v1" or daily.get("state") != "accepted"
            or daily.get("session_date", "") < opening["session_date"]
            or backup.get("contract") != archive.CONTRACT or backup.get("readback_without_live_source") is not True
            or backup.get("head") != snapshot.head or backup.get("bytes") != snapshot.size
            or journal.sealed_projection_bytes(source) != snapshot.size):
        raise ValueError("the current closed signal head is not independently archived on E")
    return backup


def require_no_original_equivalence(work, plan):
    path = work / "no-original-equivalence.json"
    if not path.is_file() or path.is_symlink():
        raise ValueError("no isolated read/restart equivalence receipt with the exact original hidden")
    proof = json.loads(path.read_bytes())
    before = proof.get("readback_with_original")
    restart = proof.get("engine_restart") or {}
    if (proof.get("contract") != "tw_closed_signals_without_raw_original_v1"
            or proof.get("closed_head_sha256") != plan["head"]["sha256"]
            or proof.get("logical_sha256") != plan["logical_sha256"]
            or proof.get("hidden_original_generation") != plan["retained_generation"]
            or proof.get("private_namespace_mask_verified") is not True
            or not before or proof.get("readback_without_original") != before
            or set(before.get("modes") or ()) != EXPECTED
            or set(before.get("sessions") or ()) != {"2026-01-05", "2026-08-13", "2026-11-19"}
            or restart.get("status") != "accepted" or restart.get("inventory_restored_exactly") is not True
            or restart.get("complete_mode_values_verified") is not True
            or restart.get("committed_financial_boundary_verified") is not True
            or restart.get("production_state_modified") is not False
            or restart.get("production_order_possible") is not False
            or set(restart.get("markets") or ()) != EXPECTED):
        raise ValueError("isolated retirement equivalence disagrees with the exact closed head, ledger or eight modes")
    for section in before["sessions"].values():
        if (not section.get("signals") or not section.get("positions")
                or not section.get("minute_series_sha256")):
            raise ValueError("retirement readback must cover signal, position and minute APIs")
    for role in ("public", "engine"):
        current = configured_release(ROOT, role=role)
        pin = (proof.get("releases") or {}).get(role) or {}
        if (current is None or str(current) != pin.get("receipt")
                or hashlib.sha256(current.read_bytes()).hexdigest() != pin.get("sha256")):
            raise ValueError(f"retirement readback is not bound to the current {role} code release")
    return path


def recheck_e_delta(backup, source):
    from stockagent.live import paper_signal_daily_archive as archive

    pack, manifest = Path(backup["archive"]), Path(backup["manifest"])
    if (pack.stat().st_dev == source.stat().st_dev
            or archive.generation(pack) != backup["archive_generation"]
            or archive.generation(manifest) != backup["manifest_generation"]
            or archive._digest(manifest) != backup["manifest_sha256"]):
        raise OSError("latest E backup changed since its independent readback")


def verify_exact_installed_closed_prefix(source, snapshot, plan):
    """Check the already restored epoch still exists, not a new day or tail.

    The original independent whole-stream SHA is tied to this head. Re-read
    every encoded object by content address; re-running the E restore cannot
    add evidence about a later day when no later byte exists in this file.
    """
    closed = plan["sealed_prefix_bytes"]
    if (snapshot.path != source or snapshot.head != plan["head"]
            or snapshot.generation != tuple(plan["installed_generation"])
            or snapshot.covered_start != 0 or snapshot.size != closed
            or snapshot.sealed_prefix_bytes != closed or source.stat().st_blocks
            or journal._intent_path(source).exists() or journal._reseal_intent_path(source).exists()):
        raise OSError("the installed prefix is not the exact fully sealed and already restored original")
    members = {item["sha256"]: item["size_bytes"] for item in snapshot.chunks}
    with journal._objects(source.parent) as directory:
        for digest, size in members.items():
            journal._read_object(directory, {"sha256": digest, "size_bytes": size},
                                 cache=False, suffix=".zst")
    if tier._member(source) != snapshot.generation or journal._pointer(source) != snapshot.pointer:
        raise OSError("installed prefix changed during encoded recovery verification")
    return {"closed_prefix_bytes": closed, "unique_encoded_chunks_verified": len(members),
            "encoded_bytes_verified": sum(members.values()), "head": snapshot.head,
            "logical_sha256": plan["logical_sha256"], "additional_e_restore_performed": False}


def windows_c_available_bytes():
    """Report the host volume observation separately from WSL ext4 allocation."""
    drive = Path("/mnt/c")
    try:
        if not drive.is_mount():
            return None
        stat = os.statvfs(drive)
        return stat.f_bavail * stat.f_frsize
    except OSError:
        return None


def perform(args, *, dry_run_name="original-retirement-preflight.json"):
    work = args.work.resolve(strict=True)
    intent, plan, source, original = tier._plan(work)
    successful = json.loads((work / "activation.json").read_bytes())
    if (not source.parent.samefile(controller.STATE_PATH.parent)
            or successful.get("state") != "native_accepted_pending_public_and_natural_append"
            or successful.get("retained_original") != str(original)
            or plan["state"] != "installed_waiting_native_acceptance"):
        raise ValueError("no eligible source representation activation")
    out = work / ("original-retirement.json" if args.apply else dry_run_name)
    if out.exists():
        raise FileExistsError("preserve the exact retirement decision; no repeated unlink")
    prefix_only = getattr(args, "closed_prefix_only", False)
    proof = {"state": "deferred", "observed_at": now().isoformat(), "original": str(original), "reclaimed_bytes": 0,
             "retirement_admission": "exact_installed_closed_prefix" if prefix_only else "actual_opening_and_daily_delta",
             "archive_retained": plan["archive"], "scope": "one qualified raw rollback alias; no CAS or other backups"}
    try:
        opening = None if prefix_only else require_actual_opening_readback(args.opening_readback)
        with control_lease(owner="closed-signal-verified-original-retirement", timeout_seconds=10.):
            equivalence = require_no_original_equivalence(work, plan)
            tier._check_backup(plan)
            current_state = controller.read_object(source.parent / "state.json")
            sync, bot, ack_pair = controller.read_fresh_ack_pair(timeout_seconds=10.)
            controller.reload_plan(current_state, bot, sync, now=now(), engine_only=True, events_path=source.parent / "events.jsonl")
            closed = plan["sealed_prefix_bytes"]
            current = committed_financial_fence(source.parent)
            snapshot = journal.JournalSnapshot(source, minimum_offset=0 if prefix_only else closed - 1)
            if (not ack_pair.get("matched") or not snapshot.extends(plan["head"]["sha256"], closed)
                    or (opening and snapshot.generation[2] < closed + opening["native_post_cutover_write"]["appended_bytes"])
                    or list(snapshot.generation) != current["journals"][source.name]
                    or any(mode.get("open_position_count") for mode in (sync.get("modes") or {}).values())):
                raise OSError("current native ledger does not prove the restored closed head and safe appended tail")
            latest_backup = None if prefix_only else require_current_e_delta(work, source, snapshot, opening)
            if prefix_only:
                proof["closed_prefix_readback"] = verify_exact_installed_closed_prefix(source, snapshot, plan)
            info = original.lstat()
            exact = tuple(plan["retained_generation"])
            if (tier._member(original) != exact or info.st_nlink != 1 or original.samefile(source)
                    or recovery_hold_references(original, ROOT)):
                raise OSError("raw original inode is changed, aliased, or protected")
            # Captured before last unlink to include physical ext4 allocation,
            # not the JSONL's logical length or current Windows VHDX size.
            allocation = info.st_blocks * 512
            proof.update(state="eligible", inode=list(exact), candidate_allocated_bytes=allocation,
                         no_original_equivalence=str(equivalence),
                         native_state_revision=current["state_revision"])
            if opening:
                proof["opening_readback"] = str(args.opening_readback.resolve(strict=True))
            references = process_references_many((original,), inode_keys={exact[:2]})
            if references:
                raise OSError("raw rollback inode is still referenced by a live process")
            tier._check_backup(plan)
            if latest_backup:
                recheck_e_delta(latest_backup, source)
                proof["latest_independent_delta_manifest"] = latest_backup["manifest"]
            if (tier._member(original) != exact or original.lstat().st_nlink != 1
                    or tier._member(source) != snapshot.generation or journal._pointer(source) != snapshot.pointer):
                raise OSError("raw rollback or live signal inode changed after retirement scan")
            if args.apply:
                atomic_write_json(out, {**proof, "state": "qualified_unlink_pending"}, durable=True)
                parent_fd = os.open(original.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                try:
                    if tier._member(original) != exact or os.stat(original.name, dir_fd=parent_fd, follow_symlinks=False).st_nlink != 1:
                        raise OSError("exact original changed at unlink")
                    windows_before = windows_c_available_bytes()
                    before = os.fstatvfs(parent_fd)
                    os.unlink(original.name, dir_fd=parent_fd)
                    os.fsync(parent_fd)
                    after = os.fstatvfs(parent_fd)
                    windows_after = windows_c_available_bytes()
                    if original.exists():
                        raise OSError("retired name reappeared before absence readback")
                    proof.update(state="retired_verified_original", reclaimed_bytes=allocation,
                                 filesystem_available_delta_bytes=(after.f_bavail * after.f_frsize
                                                                   - before.f_bavail * before.f_frsize),
                                 windows_c_available_before_bytes=windows_before,
                                 windows_c_available_after_bytes=windows_after,
                                 windows_c_observed_delta_bytes=None if None in (windows_before, windows_after)
                                 else windows_after - windows_before,
                                 windows_backing_reduction_measured=False)
                finally:
                    os.close(parent_fd)
                tier._check_backup(plan)
                if latest_backup:
                    recheck_e_delta(latest_backup, source)
    except (OSError, ValueError, KeyError, RuntimeError) as exc:
        proof.update(state="deferred_or_incomplete", error_type=type(exc).__name__, reason=str(exc))
        if prefix_only and args.apply and not out.exists():
            out = work / f"closed-prefix-retirement-deferred-{uuid.uuid4().hex}.json"
    atomic_write_json(out, proof, durable=True)
    return proof


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--opening-readback", type=Path)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--scheduled", action="store_true", help="fresh dry-run then one exact unlink only once the real proofs exist")
    parser.add_argument("--closed-prefix-only", action="store_true",
                        help="one authorized early retirement for the unchanged restored closed prefix")
    args = parser.parse_args()
    if args.closed_prefix_only:
        if args.scheduled or args.opening_readback:
            parser.error("closed-prefix-only is a manual, separately scoped operation")
        result = perform(args, dry_run_name=f"closed-prefix-retirement-preflight-{uuid.uuid4().hex}.json")
        print(json.dumps(result, ensure_ascii=False), flush=True)
        return 0 if result["state"] in {"eligible", "retired_verified_original"} else 75
    if not args.opening_readback:
        parser.error("--opening-readback is required for ordinary retirement")
    if args.scheduled:
        if args.apply:
            parser.error("scheduled retirement determines apply from its own fresh dry-run")
        work = args.work.resolve(strict=True)
        final = work / "original-retirement.json"
        if final.exists():
            # An interrupted unlink is not a fresh retirement plan.
            print(json.dumps({"state": "existing_decision_retained", "receipt": str(final)}), flush=True)
            return 0
        observed = now()
        if (observed.hour, observed.minute) < (14, 55) or not (work / "daily-signal-archive-accepted.json").is_file():
            print(json.dumps({"state": "waiting_for_accepted_daily_archive"}), flush=True)
            return 75
        try:
            require_actual_opening_readback(args.opening_readback)
        except (OSError, TypeError, ValueError, KeyError) as error:
            print(json.dumps({"state": "actual_trading_observation_not_accepted", "reason": str(error)}), flush=True)
            return 75
        dry = perform(args, dry_run_name=f"original-retirement-preflight-{uuid.uuid4().hex}.json")
        if dry["state"] != "eligible":
            print(json.dumps(dry, ensure_ascii=False), flush=True)
            return 75
        args.apply = True
    result = perform(args)
    print(json.dumps(result, ensure_ascii=False), flush=True)
    return 0 if result["state"] in {"eligible", "retired_verified_original"} else 75


if __name__ == "__main__":
    raise SystemExit(main())
